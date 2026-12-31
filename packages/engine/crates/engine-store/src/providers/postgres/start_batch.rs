//! Single-input transactions under independent session locks. Starts and
//! child results share inbox selection and timeline insertion. Each path
//! validates its own locked head and fences the lease after all writes.
use super::*;
use crate::store::{LeaseGrant, start_queue::{FirstStart, START_INPUT_BYTES}};

type StartMember = Member<StartRequest>;

pub(super) async fn open_group(
    conn: &mut PgConnection, members: &[StartMember],
) -> Result<Vec<ClaimedRun>, StoreError> {
    for member in members {
        member.request.guard.check()?;
    }
    let grants = super::super::lease::install_starts(conn, members).await?;
    let keys: Vec<_> = members.iter().zip(&grants).map(|(member, grant)| InputKey {
        session: &member.request.session_id, agent: &member.request.agent_id,
        run: &member.request.proposed_run_id, token: &grant.token,
    }).collect();
    let heads = lock_inputs(conn, &members[0].request.product_id, &keys, true).await?;
    let mut receipts = Vec::with_capacity(members.len());
    let mut drafts = Vec::with_capacity(members.len());
    for (member, (state, input)) in members.iter().zip(&heads) {
        let mut draft = None;
        receipts.push(Box::pin(start(conn, &member.request, state, input, &mut draft)).await?);
        drafts.push(draft.ok_or(StoreError::InconsistentState)?);
    }
    for member in members { member.request.guard.check()?; }
    persist(conn, &members[0].request.product_id, &drafts, &mut receipts).await?;
    let clocks = check_starts(conn, members, &grants).await?;
    let mut outcomes = Vec::with_capacity(members.len());
    for (i, ((receipt, grant), (archive, clock))) in receipts.into_iter().zip(grants).zip(clocks).enumerate() {
        outcomes.push(members[i].request.finish_first_start(
            heads[i].0.parent_agent_id.is_none(), archive, receipt, clock, grant,
        )?);
    }
    Ok(outcomes)
}

struct InputKey<'a> {
    session: &'a str,
    agent: &'a str,
    run: &'a str,
    token: &'a LeaseToken,
}

pub(super) async fn consume_results(
    conn: &mut PgConnection, members: &[Member<ResultIntake>],
) -> Result<Vec<StepIntake>, StoreError> {
    use crate::store::{LeaseStatus, lease::LeaseCheck};
    let product = &members[0].request.product_id;
    let keys: Vec<_> = members.iter().map(|m| InputKey {
        session: &m.request.session_id, agent: &m.request.agent_id,
        run: &m.request.run_id, token: &m.request.token,
    }).collect();
    let heads = lock_inputs(conn, product, &keys, false).await?;
    let mut receipts = Vec::with_capacity(members.len());
    let mut drafts = Vec::with_capacity(members.len());
    for ((member, key), (state, input)) in members.iter().zip(&keys).zip(&heads) {
        let inputs = std::slice::from_ref(input);
        let guard = &member.request.guard;
        let prepared = prepare_inputs(inputs, key.run, state, guard, true)?;
        if !matches!(prepared.as_slice(), [Ok(_)]) { return Err(StoreError::RequestConflict); }
        let target = Target { session_id: key.session, agent_id: key.agent };
        let mut draft = None;
        let receipt = Box::pin(write_intake(conn, target, Some(key.run), state, inputs, prepared,
            None, guard, None, Some(&mut draft))).await?;
        if receipt.parent_revision.is_some() || receipt.intent_through.is_some() || receipt.config.is_some()
            || receipt.messages.len() != 1 || !receipt.tool_state.is_empty()
        {
            return Err(StoreError::RequestConflict);
        }
        receipts.push(receipt);
        drafts.push(draft.ok_or(StoreError::InconsistentState)?);
    }
    for member in members { member.request.guard.check()?; }
    persist(conn, product, &drafts, &mut receipts).await?;
    let checks = keys.iter().map(|k| LeaseCheck(k.session.into(), k.agent.into(), k.token.0.clone())).collect();
    let statuses = super::super::lease::read_statuses(conn, checks).await?;
    if statuses.len() != members.len() || statuses.iter().any(|s| matches!(s, LeaseStatus::Lost)) {
        return Err(StoreError::LeaseDenied);
    }
    Ok(receipts)
}

// Folded facts and receipts use the same database clock as the durable rows.
// Per-input auxiliary projections remain in this transaction, before its tail.
async fn persist(
    conn: &mut PgConnection, product: &str, drafts: &[DeferredIntake], receipts: &mut [StepIntake],
) -> Result<(), StoreError> {
    if drafts.len() != receipts.len() { return Err(StoreError::InconsistentState); }
    let writes: Vec<_> = drafts.iter().map(|d| &d.write).collect();
    let stored = intake_writes::write(conn, product, &writes).await?;
    let mut results = Vec::with_capacity(drafts.len());
    let mut projection = super::super::observe::IntakeProjection::default();
    for ((draft, receipt), stored) in drafts.iter().zip(receipts).zip(stored) {
        let head = &draft.write;
        for message in &mut receipt.messages { stamp_context_message(message, stored.occurred_at); }
        receipt.parent_revision = stored.parent_revision.map(|revision| {
            Ok::<_, StoreError>(crate::store::observe::docs::ParentRevision {
                agent_id: head.parent.clone().ok_or(StoreError::InconsistentState)?, revision,
            })
        }).transpose()?;
        for fact in &draft.facts {
            if let Some(result) = crate::store::observe::input_result::project(
                fact.kind, fact.source_key.as_deref(), &fact.content,
            )? {
                results.push(super::super::input_result::ResultWrite {
                    session_id: head.sid.clone(), agent_id: head.aid.clone(), seq: signed(fact.seq)?, result,
                });
            }
            projection.push(conn, product, TimelineFact {
                session_id: &head.sid, agent_id: &head.aid, seq: fact.seq, rev: receipt.version.revision,
                run_id: fact.run_id.as_deref(), step: fact.step, kind: fact.kind, content: &fact.content,
                occurred_at: stored.occurred_at,
            }, head.is_main).await?;
        }
    }
    projection.write(conn, product).await?;
    super::super::input_result::record_group(conn, product, &results).await?;
    Ok(())
}

// The unlocked probe is only a hint. Recheck every credential, product, Run
// and archive marker and count at most two keys under the session fences.
// A second arrival of any kind sends the group back to ordinary ordered intake.
async fn lock_inputs(
    conn: &mut PgConnection, product: &str, keys: &[InputKey<'_>], opening: bool,
) -> Result<Vec<(AgentState, InboxInput)>, StoreError> {
    // Keep the authorization product on the requested keys so all row locks
    // can be taken by full identity, not by scanning the product first.
    let rows = query(concat!(
        "WITH wanted AS MATERIALIZED (
             SELECT $1::text AS owner_id, request.*
             FROM unnest($2::text[], $3::text[], $4::text[], $6::text[])
                  WITH ORDINALITY AS request(sid, aid, token, rid, pos)
         )
         SELECT wanted.pos, a.product_id, a.status, a.run_id, a.step, a.rev, a.folded_through,
                a.config_seq, a.context_used, a.model_metrics, a.config, a.open_model_seq, a.open_model_outcome,
                a.open_tools, a.last_step_end_seq, a.environment_notice_step, a.parent_agent_id,
                a.last_outcome, a.blocks IS NOT NULL AS has_pending_blocks, NULL::text AS last_model_transport,
                main.journal_head, a.rewind_seq IS NOT NULL AS has_rewind,
                (a.config_sources ->> 'mcps')::bigint AS mcp_config_source,
                $7 AND NOT EXISTS (SELECT 1 FROM view_context c WHERE c.product_id=a.product_id
                    AND c.session_id=a.session_id AND c.agent_id=a.agent_id AND c.state='active')
                AND NOT EXISTS (SELECT 1 FROM view_tool_state t WHERE t.product_id=a.product_id
                    AND t.session_id=a.session_id AND t.agent_id=a.agent_id) AS empty_snapshot,
                i.arrival, i.source_key, i.title, i.body, i.wake, i.config AS input_config, i.request_id,
                i.source_principal, i.metadata, COALESCE(r.received_at, 0.0) AS received_at, i.attachments,
                i.compaction_intent, i.into_model_input, i.kind, i.origin,
                COALESCE(i.requested_wake, i.wake) AS requested_wake, i.input_format::bigint AS input_format
         FROM wanted
         JOIN lease l ON l.product_id=wanted.owner_id AND l.session_id=wanted.sid AND l.agent_id=wanted.aid AND l.token=wanted.token
         JOIN view_agent a ON a.product_id=wanted.owner_id AND a.session_id=wanted.sid AND a.agent_id=wanted.aid
              AND a.creation_state='created'
              AND (($7 AND a.status='idle') OR (NOT $7 AND a.status='running' AND a.run_id=wanted.rid
                   AND a.parent_agent_id IS NULL AND a.open_model_seq IS NULL))
         JOIN view_agent main ON main.product_id=wanted.owner_id AND main.session_id=wanted.sid
              AND main.parent_agent_id IS NULL AND main.creation_state='created'
              AND (a.agent_id=main.agent_id OR a.parent_agent_id=main.agent_id)
         JOIN LATERAL (
             SELECT min(pair.arrival) AS arrival FROM (
                 SELECT arrival FROM inbox WHERE product_id=wanted.owner_id AND session_id=wanted.sid AND agent_id=wanted.aid LIMIT 2
             ) pair HAVING count(*)=1
         ) selected ON true
         JOIN inbox i ON i.arrival=selected.arrival AND i.product_id=wanted.owner_id AND i.session_id=wanted.sid AND i.agent_id=wanted.aid
         LEFT JOIN inbox_receipt r ON r.arrival=i.arrival
         WHERE i.attachments IS NULL AND i.into_model_input
           AND (($7 AND i.kind='user_message' AND i.wake) OR (NOT $7 AND i.kind='subagent_result'))
           AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.product_id=wanted.owner_id AND b.session_id=wanted.sid)
           AND NOT i.compaction_intent AND l.expires_at > ", comparison_now!(), "
           AND coalesce(octet_length(a.config),0)::bigint + octet_length(i.source_key) + octet_length(i.config)
             + octet_length(i.source_principal) + octet_length(i.title) + octet_length(i.body)
             + octet_length(i.request_id) + coalesce(octet_length(i.metadata),0) + coalesce(octet_length(i.origin),0) <= $5
         ORDER BY wanted.pos FOR NO KEY UPDATE OF l, a FOR UPDATE OF i"
    ))
    .bind(product)
    .bind(keys.iter().map(|k| k.session).collect::<Vec<_>>())
    .bind(keys.iter().map(|k| k.agent).collect::<Vec<_>>())
    .bind(keys.iter().map(|k| k.token.0.as_str()).collect::<Vec<_>>())
    .bind((START_INPUT_BYTES / keys.len()) as i64)
    .bind(keys.iter().map(|k| k.run).collect::<Vec<_>>())
    .bind(opening)
    .fetch_all(conn).await.map_err(StoreError::backend)?;
    if rows.len() != keys.len() { return Err(StoreError::RequestConflict); }
    rows.iter().enumerate().map(|(index, row)| {
        let pos: i64 = row.try_get("pos").map_err(StoreError::backend)?;
        if pos != index as i64 + 1 { return Err(StoreError::InconsistentState); }
        let mut state = agent_state(row)?;
        state.mcp_config_source = row.try_get::<Option<i64>, _>("mcp_config_source").map_err(StoreError::backend)?
            .map(|v| NonZeroU64::new(unsigned(v)?).filter(|n| n.get() <= state.config_seq)
                .ok_or(StoreError::InconsistentState)).transpose()?;
        let input = decode_input(row)?;
        if !opening {
            if !ResultIntake::eligible_input(input.kind.as_str(), input.input_format, input.origin.is_some()) {
                return Err(StoreError::RequestConflict);
            }
            state.require_active(keys[index].run)?;
            return Ok((state, input));
        }
        if input.body.is_empty() || !FirstStart::eligible_input(input.kind.as_str(), input.input_format, input.origin.is_some()) {
            return Err(StoreError::RequestConflict);
        }
        FirstStart {
            child: state.parent_agent_id.is_some(), journal_head: state.journal_head,
            version: state.version, config_seq: state.config_seq,
            has_mcp_source: state.mcp_config_source.is_some(),
            has_rewind: row.try_get("has_rewind").map_err(StoreError::backend)?,
            empty_snapshot: row.try_get("empty_snapshot").map_err(StoreError::backend)?,
        }.check(input.origin.is_some())?;
        Ok((state, input))
    }).collect()
}

async fn start(
    conn: &mut PgConnection, request: &StartRequest, state: &AgentState, input: &InboxInput,
    deferred: &mut Option<DeferredIntake>,
) -> Result<StepIntake, StoreError> {
    let inputs = std::slice::from_ref(input);
    let prepared = prepare_inputs(inputs, &request.proposed_run_id, state, &request.guard, false)?;
    if !matches!(prepared.as_slice(), [Ok(_)]) { return Err(StoreError::RequestConflict); }
    if request.prepare_boundary {
        let current = state.read_config()?;
        let config = start_hook_config(input, state.parent_agent_id.as_deref(), current.as_ref(), &request.guard)?;
        if config.as_ref().is_some_and(has_step_boundary) { return Err(StoreError::RequestConflict); }
    }
    let target = Target { session_id: &request.session_id, agent_id: &request.agent_id };
    write_intake(conn, target, Some(&request.proposed_run_id), state, inputs, prepared,
        Some(input), &request.guard, None, Some(deferred)).await
}

// L-04: sample the clock after every member's last write. An absent, replaced
// or expired lease refuses the entire group before the commit can be issued.
async fn check_starts(
    conn: &mut PgConnection, members: &[StartMember], grants: &[LeaseGrant],
) -> Result<Vec<(u64, (f64, f64, bool))>, StoreError> {
    let rows: Vec<(i64, i64, f64, Option<f64>, bool, bool)> = query_as(concat!(
        "SELECT r.pos, a.context_archive_seq, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision,
                a.started_at, ", crate::store::run::empty_archive_directory_sql!(), ", l.expires_at > ", comparison_now!(), "
         FROM unnest($2::text[], $3::text[], $4::text[], $5::text[]) WITH ORDINALITY AS r(sid,aid,token,rid,pos)
         JOIN lease l ON l.product_id=$1 AND l.session_id=r.sid AND l.agent_id=r.aid AND l.token=r.token
         JOIN view_agent a ON a.product_id=$1 AND a.session_id=r.sid AND a.agent_id=r.aid AND a.run_id=r.rid
              AND a.status='running' AND a.run_purpose='normal' AND a.rewind_seq IS NULL
         ORDER BY r.pos"
    ))
    .bind(&members[0].request.product_id)
    .bind(members.iter().map(|m| m.request.session_id.as_str()).collect::<Vec<_>>())
    .bind(members.iter().map(|m| m.request.agent_id.as_str()).collect::<Vec<_>>())
    .bind(grants.iter().map(|g| g.token.0.as_str()).collect::<Vec<_>>())
    .bind(members.iter().map(|m| m.request.proposed_run_id.as_str()).collect::<Vec<_>>())
    .fetch_all(conn).await.map_err(StoreError::backend)?;
    if rows.len() != members.len() { return Err(StoreError::LeaseDenied); }
    rows.into_iter().enumerate().map(|(i, (pos, archive, now, started_at, empty, held))| {
        if pos != i as i64 + 1 { return Err(StoreError::InconsistentState); }
        if !held { return Err(StoreError::LeaseDenied); }
        let (now, elapsed) = crate::store::run::sample_clock(now, started_at)?;
        Ok((unsigned(archive)?, (now, elapsed, empty)))
    }).collect()
}
