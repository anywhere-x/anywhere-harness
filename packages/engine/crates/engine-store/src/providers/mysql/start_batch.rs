//! Share SQL statements for independent first starts and result intakes. Any unsupported member
//! returns the group to the ordinary per-session path after rollback.
use super::*;
use crate::store::start_queue::{FirstStart, START_INPUT_BYTES};
use super::super::lease::{lock_starts, check_starts, install_start_leases};

#[path = "start_writes.rs"]
mod writes;

#[derive(Default)]
pub(super) struct Draft {
    pub(super) facts: Vec<IntakeFact>,
    pub(super) config: String,
    pub(super) mcp_config_source: Option<i64>,
    pub(super) update_permissions: bool,
}

struct IntakePlan<'a> {
    product_id: &'a str,
    target: Target<'a>,
    run_id: &'a str,
    result_step: Option<u64>,
    input: &'a InboxInput,
    facts: Vec<IntakeFact>,
    cards: Vec<CardWrite>,
    receipt: StepIntake,
    occurred_at: f64,
    previous_head: i64,
    config: String,
    mcp_config_source: Option<i64>,
    permission_metadata: Option<&'a str>,
}

// Only one ordinary waking message is eligible. Select at most two arrivals
// per session under the fences, then lock by primary key in request order.
async fn read_inputs(conn: &mut MySqlConnection, requests: &[&StartRequest]) -> Result<Vec<InboxInput>, StoreError> {
    let keys: Vec<_> = requests.iter().map(|r| (&r.session_id, &r.agent_id)).collect();
    let rows = query(concat!(inbox_columns!("NULL"), ", CAST(wanted.ordinal AS SIGNED) AS position_in_batch
        FROM JSON_TABLE(?, '$[*]' COLUMNS (
            ordinal FOR ORDINALITY,
            session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
            agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR
        )) AS wanted
        JOIN LATERAL (
            SELECT MIN(one_or_two.arrival) AS arrival FROM LATERAL (
                SELECT arrival FROM inbox FORCE INDEX (inbox_run_intake)
                WHERE product_id = ? AND session_id = wanted.session_id AND agent_id = wanted.agent_id
                LIMIT 2
            ) AS one_or_two HAVING COUNT(*) = 1
        ) AS selected ON TRUE
        STRAIGHT_JOIN inbox AS i FORCE INDEX (PRIMARY) ON i.arrival = selected.arrival
        LEFT JOIN inbox_receipt AS r ON r.arrival = i.arrival
        WHERE i.attachments IS NULL AND i.kind = 'user_message'
          AND i.wake = 1 AND i.into_model_input AND NOT i.compaction_intent
          AND OCTET_LENGTH(i.source_key) + OCTET_LENGTH(i.source_principal) + OCTET_LENGTH(i.config)
            + OCTET_LENGTH(i.title) + OCTET_LENGTH(i.body) + OCTET_LENGTH(i.request_id)
            + COALESCE(OCTET_LENGTH(i.metadata), 0) + COALESCE(OCTET_LENGTH(i.origin), 0) <= ?
        ORDER BY wanted.ordinal FOR UPDATE OF i NOWAIT"))
        .bind(serde_json::to_string(&keys).map_err(StoreError::backend)?)
        .bind(&requests[0].product_id)
        .bind((START_INPUT_BYTES / requests.len()) as u32)
        .fetch_all(conn).await.map_err(backend)?;
    if rows.len() != requests.len() {
        return Err(StoreError::RequestConflict);
    }
    rows.into_iter().enumerate().map(|(i, row)| {
        let ordinal: i64 = row.try_get("position_in_batch").map_err(backend)?;
        if ordinal as usize != i + 1 { return Err(StoreError::RequestConflict); }
        let input = inbox_input(row).map_err(backend)?;
        if !input.can_start || !input.into_model_input || input.compaction_intent || !eligible_input(&input)
            || is_config_update(&input) || input.attachments.is_some() || input.body.is_empty()
        {
            return Err(StoreError::RequestConflict);
        }
        Ok(input)
    }).collect()
}

// The ordinary input decoder checks the origin against the locked parent.
// Attachments, patches and inherited snapshots keep the full start path.
pub(super) fn eligible_input(input: &InboxInput) -> bool {
    FirstStart::eligible_input(&input.kind, input.input_format, input.origin.is_some())
}

pub(super) async fn write(
    conn: &mut MySqlConnection, requests: &[&StartRequest],
) -> Result<Vec<ClaimedRun>, StoreError> {
    for r in requests { r.guard.check()?; }
    let (mut grants, mut heads): (Vec<_>, Vec<_>) = lock_starts(conn, requests).await?.into_iter().unzip();
    if heads.len() != requests.len() { return Err(StoreError::InconsistentState); }
    let inputs = read_inputs(conn, requests).await?;
    let mut plans = Vec::with_capacity(requests.len());
    let mut bytes = 0usize;
    let mut budget = START_INPUT_BYTES;
    for ((&request, head), input) in requests.iter().zip(&mut heads).zip(&inputs) {
        let state = &head.state;
        let basis = head.intake_basis.take().ok_or(StoreError::RequestConflict)?;
        let previous_head = head.session_head.ok_or(StoreError::RequestConflict)?;
        let child = state.parent_agent_id.is_some();
        if child != basis.parent_revision.is_some() { return Err(StoreError::RequestConflict); }
        FirstStart {
            child, journal_head: previous_head, version: state.version, config_seq: state.config_seq,
            has_mcp_source: state.mcp_config_source.is_some(), has_rewind: head.rewind_seq()?.is_some(),
            empty_snapshot: basis.empty_snapshot,
        }.check(input.origin.is_some())?;
        budget = budget.min(usize::try_from(basis.packet).unwrap_or(0).saturating_sub(8192));
        let mut baseline = IntakeBaseline::decode(basis, state)?;
        baseline.session_head = head.session_head;
        let occurred_at = baseline.occurred_at;
        let run_id = &request.proposed_run_id;
        let prepared = prepare_inputs(std::slice::from_ref(input), run_id, state, None, &request.guard, false)?;
        if prepared[0].is_err() || (request.prepare_boundary && start_hook_config(input, state.parent_agent_id.as_deref(), None, &request.guard)?
            .as_ref().is_some_and(has_step_boundary)) {
            return Err(StoreError::RequestConflict);
        }
        let target = Target { session_id: &request.session_id, agent_id: &request.agent_id };
        let start = IntakeRunStart { waking: input, purpose: RunPurpose::Normal };
        let mut draft = Draft::default();
        let receipt = write_intake(conn, target, Some(run_id), state, &[input], prepared, baseline,
            Some(start), &request.guard, None, Some(&mut draft)).await?;
        let mut cards = Vec::new();
        for fact in &draft.facts {
            intake_cards(TimelineFact {
                session_id: target.session_id, agent_id: target.agent_id, seq: fact.seq,
                rev: receipt.version.revision, run_id: fact.run_id.as_deref(), step: fact.step,
                kind: fact.kind, content: &fact.content, occurred_at,
            }, &mut cards)?;
        }
        bytes += draft.facts.iter().map(|f| f.content.len()).sum::<usize>()
            + cards.iter().map(|c| c.payload.len()).sum::<usize>() + draft.config.len()
            + input.source_principal.len() + input.source_key.len() + input.request_id.len()
            + input.metadata.as_ref().map_or(0, String::len) + request.session_id.len()
            + request.agent_id.len() + run_id.len() + 512;
        if bytes > budget { return Err(StoreError::AtCapacity); }
        plans.push(IntakePlan {
            product_id: &request.product_id, target, run_id, result_step: None, input, facts: draft.facts, cards, receipt, occurred_at, previous_head: sql_sequence(previous_head)?,
            config: draft.config, mcp_config_source: draft.mcp_config_source,
            permission_metadata: input.metadata.as_deref().filter(|_| draft.update_permissions),
        });
    }
    // Admission is the last local cancellation check. A stop arriving while the
    // business writes run cannot revoke it. The final database fence still applies.
    for request in requests { request.guard.check()?; }
    install_start_leases(conn, requests, &mut grants).await?;
    writes::persist(conn, &plans, budget).await?;
    let clocks = check_starts(conn, requests, &grants).await?;
    plans.into_iter().zip(heads).zip(grants).zip(clocks).zip(requests).map(|((((plan, head), grant), clock), request)| {
        request.finish_first_start(head.state.parent_agent_id.is_none(), head.state.context_archive_seq,
            plan.receipt, clock, grant)
    }).collect()
}


pub(super) fn eligible_result(input: &InboxInput) -> bool {
    ResultIntake::eligible_input(&input.kind, input.input_format, input.origin.is_some())
        && input.attachments.is_none()
        && input.into_model_input && !input.compaction_intent
}

// A hint from the empty-step probe is not authority. Under the session
// fences, use the normal selection, decoding and usage calculation. Any
// additional input or state change returns the batch to individual intake.
pub(super) async fn consume_results(
    conn: &mut MySqlConnection, requests: &[&ResultIntake],
) -> Result<Vec<StepIntake>, StoreError> {
    // All main rows are fenced. Check at most two inbox keys per session
    // before taking any payload across the wire, including the locked config.
    // Every input kind counts: even a notice is enough to use ordinary intake.
    let keys: Vec<_> = requests.iter().map(|r| (&r.session_id, &r.agent_id)).collect();
    let keys = serde_json::to_string(&keys).map_err(StoreError::backend)?;
    let sizes: Vec<i64> = query_scalar(
        "SELECT CAST(COALESCE(OCTET_LENGTH(a.config), 0) + OCTET_LENGTH(i.body)
           + OCTET_LENGTH(i.config) + OCTET_LENGTH(i.title) + OCTET_LENGTH(i.source_key)
           + OCTET_LENGTH(i.source_principal) + OCTET_LENGTH(i.request_id)
           + COALESCE(OCTET_LENGTH(i.metadata), 0) + COALESCE(OCTET_LENGTH(i.origin), 0) AS SIGNED)
         FROM JSON_TABLE(?, '$[*]' COLUMNS (
           sid LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
           aid LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR
         )) AS r
         STRAIGHT_JOIN view_agent a FORCE INDEX (PRIMARY)
           ON a.session_id = r.sid AND a.agent_id = r.aid AND a.product_id = ?
          AND a.creation_state = 'created' AND a.parent_agent_id IS NULL
         JOIN LATERAL (
            SELECT MIN(pair.arrival) AS arrival FROM LATERAL (
                SELECT arrival FROM inbox FORCE INDEX (inbox_run_intake)
                WHERE product_id = a.product_id AND session_id = a.session_id AND agent_id = a.agent_id
                LIMIT 2
            ) AS pair HAVING COUNT(*) = 1
         ) AS selected ON TRUE
         STRAIGHT_JOIN inbox i FORCE INDEX (PRIMARY) ON i.arrival = selected.arrival
         WHERE i.kind = 'subagent_result' AND i.attachments IS NULL AND i.into_model_input AND NOT i.compaction_intent"
    ).bind(keys).bind(&requests[0].product_id).fetch_all(&mut *conn).await.map_err(backend)?;
    if sizes.len() != requests.len() || sizes.iter().sum::<i64>() > 192 * 1024 {
        return Err(StoreError::RequestConflict);
    }
    let mut locked = Vec::with_capacity(requests.len());
    let mut budget = 192 * 1024;
    let mut bytes = 0;
    for r in requests {
        r.guard.check()?;
        let target = Target { session_id: &r.session_id, agent_id: &r.agent_id };
        let (state, basis, mut inputs) = lock_step_intake(conn, target, &r.run_id, &r.token).await?;
        if state.product_id != r.product_id || state.parent_agent_id.is_some()
            || basis.parent_revision.is_some() || inputs.len() != 1 || !eligible_result(&inputs[0]) {
            return Err(StoreError::RequestConflict);
        }
        let input = inputs.pop().ok_or(StoreError::RequestConflict)?;
        budget = budget.min(usize::try_from(basis.packet).unwrap_or(0).saturating_sub(8192));
        bytes += input.body.len() + input.config.len() + input.title.len() + input.source_key.len()
            + input.source_principal.len() + input.request_id.len() + input.origin.as_ref().map_or(0, String::len)
            + input.metadata.as_ref().map_or(0, String::len) + basis.config.as_ref().map_or(0, String::len)
            + r.session_id.len() + r.agent_id.len() + r.run_id.len() + r.token.0.len() + 512;
        if bytes > budget { return Err(StoreError::AtCapacity); }
        locked.push((state, Some(basis), input));
    }
    let mut plans = Vec::with_capacity(requests.len());
    for (&r, (state, basis, input)) in requests.iter().zip(&mut locked) {
        let input = &*input;
        let target = Target { session_id: &r.session_id, agent_id: &r.agent_id };
        let baseline = IntakeBaseline::decode(basis.take().ok_or(StoreError::RequestConflict)?, state)?;
        let previous_head = sql_sequence(baseline.session_head.ok_or(StoreError::RequestConflict)?)?;
        let occurred_at = baseline.occurred_at;
        let prepared = prepare_inputs(std::slice::from_ref(input), &r.run_id, state, baseline.config.as_ref(), &r.guard, true)?;
        let mut draft = Draft::default();
        let receipt = write_intake(conn, target, Some(&r.run_id), state, &[input], prepared, baseline,
            None, &r.guard, None, Some(&mut draft)).await?;
        let mut cards = Vec::new();
        for fact in &draft.facts {
            intake_cards(TimelineFact {
                session_id: target.session_id, agent_id: target.agent_id, seq: fact.seq,
                rev: receipt.version.revision, run_id: fact.run_id.as_deref(), step: fact.step,
                kind: fact.kind, content: &fact.content, occurred_at,
            }, &mut cards)?;
        }
        bytes += draft.facts.iter().map(|f| f.content.len()).sum::<usize>()
            + cards.iter().map(|c| c.payload.len()).sum::<usize>()
            + receipt.messages.iter().map(|m| m.to_string().len()).sum::<usize>();
        if bytes > budget { return Err(StoreError::AtCapacity); }
        plans.push(IntakePlan {
            product_id: &r.product_id, target, run_id: &r.run_id, result_step: Some(state.step),
            input, facts: draft.facts, cards, receipt, occurred_at, previous_head,
            config: draft.config, mcp_config_source: draft.mcp_config_source, permission_metadata: None,
        });
    }
    for r in requests { r.guard.check()?; }
    writes::persist(conn, &plans, budget).await?;
    // Test the whole set at one fresh DB clock, after every write. Each
    // exact lease row was locked by lock_step_intake and remains locked.
    let mut check = QueryBuilder::<MySql>::new("SELECT COUNT(*) FROM lease WHERE product_id = ");
    check.push_bind(&requests[0].product_id).push(" AND (session_id, agent_id, token) IN ");
    check.push_tuples(requests, |mut row, r| {
        row.push_bind(&r.session_id).push_bind(&r.agent_id).push_bind(&r.token.0);
    });
    check.push(" AND expires_at > ").push(comparison_now!());
    let current: i64 = check.build_query_scalar().fetch_one(conn).await.map_err(backend)?;
    if current != requests.len() as i64 { return Err(StoreError::LeaseDenied); }
    Ok(plans.into_iter().map(|plan| plan.receipt).collect())
}
