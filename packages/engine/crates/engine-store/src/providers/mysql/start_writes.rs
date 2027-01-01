use super::super::super::observe::insert_subagent_detail_rows;
use super::super::*;
use super::IntakePlan;

use crate::store::{ai_review::ReviewInputRow, observe::input_result};
use sqlx_core::error::Error as SqlxError;
use sqlx_mysql::MySqlDatabaseError;

pub(super) async fn persist(
    conn: &mut MySqlConnection,
    plans: &[IntakePlan<'_>],
    budget: usize,
) -> Result<(), StoreError> {
    let Some(first) = plans.first() else {
        return Ok(());
    };
    let product_id = first.product_id;
    let result_batch = first.result_step.is_some();
    let child_batch = first.receipt.parent_revision.is_some();
    let mut sessions = HashSet::new();
    if plans.len() > crate::store::start_queue::MAX_GROUP_SIZE
        || plans.iter().any(|plan| {
            plan.product_id != product_id
                || plan.result_step.is_some() != result_batch
                || plan.receipt.parent_revision.is_some() != child_batch
                || !sessions.insert(plan.target.session_id)
        })
    {
        return Err(StoreError::RequestConflict);
    }

    let mut facts = Vec::new();
    let mut results = Vec::new();
    let mut reviews = Vec::new();
    let mut details = Vec::new();
    let mut contexts = Vec::with_capacity(plans.len());
    let mut agents = Vec::with_capacity(plans.len());
    let mut projection_bytes = product_id.len() + 32;
    for plan in plans {
        let first_seq = u64::try_from(plan.previous_head).ok().and_then(|v| v.checked_add(1));
        let received = match (plan.result_step, plan.facts.as_slice()) {
            (None, [started, received]) if first_seq == Some(started.seq)
                && started.seq.checked_add(1) == Some(received.seq)
                && started.kind == "run.started" && started.step.is_none() && started.source_key.is_none()
                && received.step == Some(0) && plan.receipt.config_seq == received.seq => received,
            (Some(step), [received]) if first_seq == Some(received.seq) && received.step == Some(step)
                && !child_batch && super::eligible_result(plan.input) && plan.receipt.config.is_none() => received,
            _ => return Err(StoreError::RequestConflict),
        };
        let ([message], [coordinate]) = (
            plan.receipt.messages.as_slice(),
            plan.receipt.message_coordinates.as_slice(),
        ) else {
            return Err(StoreError::RequestConflict);
        };
        let run_id = plan.run_id;
        let previous = plan.receipt.previous;
        let previous_seq = batch_sequence(previous.journal_seq)?;
        let previous_rev = batch_sequence(previous.revision)?;
        let parent = plan.receipt.parent_revision.as_ref();
        if previous_seq <= 0
            || plan.previous_head < previous_seq
            || received.kind != "input.received"
            || received.source_key.as_deref() != Some(plan.input.source_key.as_str())
            || coordinate.seq != received.seq
            || coordinate.idx != 0
            || plan.receipt.version.journal_seq != received.seq
            || previous.revision.checked_add(1) != Some(plan.receipt.version.revision)
            || parent.is_some_and(|parent| {
                parent.revision <= 0 || parent.agent_id == plan.target.agent_id
            })
            || plan.receipt.intent_through.is_some()
            || !plan.receipt.tool_state.is_empty()
        {
            return Err(StoreError::RequestConflict);
        }
        let seq = batch_sequence(received.seq)?;
        let rev = batch_sequence(plan.receipt.version.revision)?;
        let used = plan.receipt.context_used.map(batch_sequence).transpose()?;
        for fact in &plan.facts {
            if fact.run_id.as_deref() != Some(run_id) {
                return Err(StoreError::RequestConflict);
            }
            let fact_seq = batch_sequence(fact.seq)?;
            let step = fact.step.map(batch_sequence).transpose()?;
            facts.push((plan, fact, fact_seq, step));
            if child_batch
                && let Some(detail) = SubagentDetail::project(
                    TimelineFact {
                        session_id: plan.target.session_id,
                        agent_id: plan.target.agent_id,
                        seq: fact.seq,
                        rev: plan.receipt.version.revision,
                        run_id: fact.run_id.as_deref(),
                        step: fact.step,
                        kind: fact.kind,
                        content: &fact.content,
                        occurred_at: plan.occurred_at,
                    },
                    None,
                )?
            {
                details.push(detail);
            }
            if let Some((request_id, rejected)) =
                input_result::project(fact.kind, fact.source_key.as_deref(), &fact.content)
                    .map_err(|_| StoreError::RequestConflict)?
            {
                let digest = input_result::key(&request_id);
                results.push((plan, fact_seq, request_id, digest, rejected));
            }
        }
        if let Some(review) = ReviewInputRow::project(TimelineFact {
            session_id: plan.target.session_id,
            agent_id: plan.target.agent_id,
            seq: received.seq,
            rev: plan.receipt.version.revision,
            run_id: received.run_id.as_deref(),
            step: received.step,
            kind: received.kind,
            content: &received.content,
            occurred_at: plan.occurred_at,
        }).map_err(|_| StoreError::RequestConflict)? {
            reviews.push(review);
        }
        contexts.push((plan, seq, format!("ctx:{seq}:0"), message.to_string()));
        agents.push((plan, seq, rev, used, previous_seq, previous_rev));
        projection_bytes += plan.target.session_id.len()
            + plan.target.agent_id.len()
            + run_id.len()
            + plan.input.title.len()
            + plan.config.len()
            + plan.input.request_id.len()
            + plan.input.source_principal.len()
            + plan.permission_metadata.map_or(0, str::len)
            + parent.map_or(0, |parent| parent.agent_id.len())
            + 256;
    }
    // The caller's budget leaves room for SQL text and protocol overhead.
    if projection_bytes > budget
        || reviews.iter().map(|review| review.bytes(product_id)).sum::<usize>() > budget
        || details
            .iter()
            .map(|detail| detail.bytes(product_id))
            .sum::<usize>()
            > budget
    {
        return Err(StoreError::AtCapacity);
    }

    if !result_batch {
        let mut statement =
            QueryBuilder::<MySql>::new("INSERT INTO run_identity (product_id, session_id, run_id) ");
        statement.push_values(plans, |mut row, plan| {
            row.push_bind(plan.product_id)
                .push_bind(plan.target.session_id)
                .push_bind(plan.run_id);
        });
        write(conn, statement, plans.len()).await?;
    }

    let arrivals = plans
        .iter()
        .map(|plan| plan.input.arrival)
        .collect::<Vec<_>>();
    let arrivals = serde_json::to_string(&arrivals).map_err(|_| StoreError::RequestConflict)?;
    let mut statement = QueryBuilder::<MySql>::new("DELETE i FROM JSON_TABLE(");
    statement.push_bind(arrivals).push(
        ", '$[*]' COLUMNS (arrival BIGINT PATH '$' ERROR ON ERROR)) AS ids
         STRAIGHT_JOIN inbox AS i FORCE INDEX (PRIMARY) ON i.arrival = ids.arrival
         WHERE i.product_id = ",
    );
    statement
        .push_bind(first.product_id)
        .push(" AND (i.arrival, i.session_id, i.agent_id, i.source_key) IN ");
    statement.push_tuples(plans, |mut row, plan| {
        row.push_bind(plan.input.arrival)
            .push_bind(plan.target.session_id)
            .push_bind(plan.target.agent_id)
            .push_bind(&plan.input.source_key);
    });
    write(conn, statement, plans.len()).await?;

    let mut statement = QueryBuilder::<MySql>::new(
        "INSERT INTO journal (product_id, session_id, agent_id, seq, type, run_id, step,
            source_key, occurred_at, format_version, content, content_digest, delivery_digest) ",
    );
    statement.push_values(&facts, |mut row, (plan, fact, seq, step)| {
        row.push_bind(plan.product_id)
            .push_bind(plan.target.session_id)
            .push_bind(plan.target.agent_id)
            .push_bind(*seq)
            .push_bind(fact.kind)
            .push_bind(fact.run_id.as_deref())
            .push_bind(*step)
            .push_bind(fact.source_key.as_deref())
            .push_bind(plan.occurred_at)
            .push_bind(fact.format_version)
            .push_bind(&fact.content)
            .push_bind(&fact.digest)
            .push_bind(fact.delivery_digest.as_deref());
    });
    write(conn, statement, facts.len()).await?;

    if !results.is_empty() {
        let mut statement = QueryBuilder::<MySql>::new(
            "INSERT INTO view_input_result
                (product_id, session_id, agent_id, request_digest, request_id, seq, rejected) ",
        );
        statement.push_values(
            &results,
            |mut row, (plan, seq, request_id, digest, rejected)| {
                row.push_bind(plan.product_id)
                    .push_bind(plan.target.session_id)
                    .push_bind(plan.target.agent_id)
                    .push_bind(digest.as_slice())
                    .push_bind(request_id)
                    .push_bind(*seq)
                    .push_bind(*rejected);
            },
        );
        statement.push(
            " AS incoming ON DUPLICATE KEY UPDATE rejected = incoming.rejected, seq = incoming.seq",
        );
        let affected = statement
            .build()
            .execute(&mut *conn)
            .await
            .map_err(write_error)?
            .rows_affected();
        // MySQL counts a changed duplicate as two rows. With FOUND_ROWS
        // (enabled by SQLx), an unchanged duplicate counts as one.
        let count = results.len() as u64;
        if !(count..=2 * count).contains(&affected) {
            return Err(StoreError::RequestConflict);
        }
    }

    if !reviews.is_empty() {
        let mut statement = QueryBuilder::<MySql>::new(
            "INSERT INTO view_review_input
                (product_id, session_id, agent_id, run_id, seq, content, content_digest) ",
        );
        statement.push_values(&reviews, |mut row, review| {
            row.push_bind(product_id)
                .push_bind(&review.session_id)
                .push_bind(&review.agent_id)
                .push_bind(&review.run_id)
                .push_bind(review.seq)
                .push_bind(&review.content)
                .push_bind(&review.digest);
        });
        write(conn, statement, reviews.len()).await?;
    }

    insert_subagent_detail_rows(conn, product_id, &details).await?;
    let card_count = plans.iter().map(|plan| plan.cards.len()).sum();
    if card_count != 0 {
        let mut statement = QueryBuilder::<MySql>::new(
            "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key,
                last_seq, rev, run_id, step, kind, request_id, payload, ended_at, completed) ",
        );
        statement.push_values(
            agents.iter().flat_map(|(plan, _, rev, ..)| {
                plan.cards.iter().map(move |card| (plan, *rev, card))
            }),
            |mut row, (plan, rev, card)| {
                row.push_bind(plan.product_id)
                    .push_bind(plan.target.session_id)
                    .push_bind(plan.target.agent_id)
                    .push_bind(card.seq)
                    .push_bind(card.idx)
                    .push_bind(&card.entry_key)
                    .push_bind(card.seq)
                    .push_bind(rev)
                    .push_bind(card.run_id.as_deref())
                    .push_bind(card.step)
                    .push_bind(card.kind.name())
                    .push_bind(card.request_id.as_deref())
                    .push_bind(&card.payload)
                    .push_bind(card.ended_at)
                    .push_bind(card.completed);
            },
        );
        write(conn, statement, card_count).await?;
    }
    let mut statement = QueryBuilder::<MySql>::new(
        "INSERT INTO view_context
            (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, message) ",
    );
    statement.push_values(&contexts, |mut row, (plan, seq, key, message)| {
        row.push_bind(plan.product_id)
            .push_bind(plan.target.session_id)
            .push_bind(plan.target.agent_id)
            .push_bind(*seq)
            .push("0")
            .push_bind(key)
            .push_bind(*seq)
            .push_bind(message);
    });
    write(conn, statement, contexts.len()).await?;

    if result_batch {
        let changes: Vec<_> = agents.iter().map(|(plan, seq, rev, used, previous_seq, previous_rev)| (
            plan.target.session_id, plan.target.agent_id, plan.run_id, plan.previous_head,
            previous_seq, previous_rev, seq, rev, used,
        )).collect();
        let changes = serde_json::to_string(&changes).map_err(StoreError::backend)?;
        if changes.len() > budget { return Err(StoreError::AtCapacity); }
        // Drive the update from the bounded batch. PRIMARY alone permits a
        // product-prefix scan, which can lock another intake's session before
        // checking its sid/aid and deadlock two otherwise disjoint groups.
        let mut statement = QueryBuilder::<MySql>::new("UPDATE JSON_TABLE(");
        statement.push_bind(changes).push(", '$[*]' COLUMNS (
            sid LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
            aid LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
            rid LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR,
            prev_head BIGINT PATH '$[3]' ERROR ON ERROR, prev_seq BIGINT PATH '$[4]' ERROR ON ERROR,
            prev_rev BIGINT PATH '$[5]' ERROR ON ERROR, seq BIGINT PATH '$[6]' ERROR ON ERROR,
            rev BIGINT PATH '$[7]' ERROR ON ERROR, used BIGINT PATH '$[8]' ERROR ON ERROR
        )) AS v STRAIGHT_JOIN view_agent AS a FORCE INDEX (PRIMARY)
          ON a.session_id = v.sid AND a.agent_id = v.aid AND a.run_id = v.rid
          AND a.journal_head = v.prev_head AND a.folded_through = v.prev_seq AND a.rev = v.prev_rev
        SET a.journal_head = v.seq, a.folded_through = v.seq, a.rev = v.rev, a.agent_rev = v.rev,
            a.inbox_rev = v.rev, a.context_used = v.used
        WHERE a.parent_agent_id IS NULL AND a.creation_state = 'created' AND a.status = 'running'
          AND a.open_model_seq IS NULL AND a.product_id = ").push_bind(product_id);
        return write(conn, statement, plans.len()).await;
    }

    // Never start from the idle-status range: the update itself changes
    // that index. Both main and child requests already own the exact rows.
    let mut statement = QueryBuilder::<MySql>::new("UPDATE (");
    let mut incoming = statement.separated(" UNION ALL ");
    for (plan, seq, rev, used, previous_seq, previous_rev) in &agents {
        incoming
            .push("SELECT CAST(")
            .push_bind_unseparated(plan.target.session_id)
            .push_unseparated(
                " AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_bin AS session_id, CAST(",
            )
            .push_bind_unseparated(plan.target.agent_id)
            .push_unseparated(
                " AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_bin AS agent_id, CAST(",
            )
            .push_bind_unseparated(plan.run_id)
            .push_unseparated(" AS CHAR CHARACTER SET utf8mb4) AS run_id, CAST(")
            .push_bind_unseparated(&plan.input.title)
            .push_unseparated(" AS CHAR CHARACTER SET utf8mb4) AS title, CAST(")
            .push_bind_unseparated(plan.occurred_at)
            .push_unseparated(" AS DOUBLE) AS occurred_at, CAST(")
            .push_bind_unseparated(&plan.config)
            .push_unseparated(" AS CHAR CHARACTER SET utf8mb4) AS config, CAST(")
            .push_bind_unseparated(&plan.input.request_id)
            .push_unseparated(" AS CHAR CHARACTER SET utf8mb4) AS request_id, CAST(")
            .push_bind_unseparated(&plan.input.source_principal)
            .push_unseparated(" AS CHAR CHARACTER SET utf8mb4) AS principal, CAST(")
            .push_bind_unseparated(plan.permission_metadata)
            .push_unseparated(" AS CHAR CHARACTER SET utf8mb4) AS permission_metadata, CAST(")
            .push_bind_unseparated(plan.mcp_config_source)
            .push_unseparated(" AS SIGNED) AS mcp_source, CAST(")
            .push_bind_unseparated(*seq)
            .push_unseparated(" AS SIGNED) AS seq, CAST(")
            .push_bind_unseparated(*rev)
            .push_unseparated(" AS SIGNED) AS revision, CAST(")
            .push_bind_unseparated(*used)
            .push_unseparated(" AS SIGNED) AS context_used, CAST(")
            .push_bind_unseparated(plan.previous_head)
            .push_unseparated(" AS SIGNED) AS previous_head, CAST(")
            .push_bind_unseparated(*previous_seq)
            .push_unseparated(" AS SIGNED) AS previous_seq, CAST(")
            .push_bind_unseparated(*previous_rev)
            .push_unseparated(" AS SIGNED) AS previous_rev");
        if let Some(parent) = &plan.receipt.parent_revision {
            incoming
                .push_unseparated(", CAST(")
                .push_bind_unseparated(&parent.agent_id)
                .push_unseparated(
                    " AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_bin AS parent_agent_id, CAST(",
                )
                .push_bind_unseparated(parent.revision)
                .push_unseparated(" AS SIGNED) AS parent_revision");
        }
    }
    let parent_join = if child_batch {
        "STRAIGHT_JOIN view_agent AS m FORCE INDEX (PRIMARY)
            ON m.product_id = a.product_id AND m.session_id = a.session_id
           AND m.agent_id = a.parent_agent_id AND m.agent_id = incoming.parent_agent_id
           AND m.parent_agent_id IS NULL AND m.creation_state = 'created'
           AND m.journal_head = incoming.previous_head AND m.rev = incoming.parent_revision - 1"
    } else {
        ""
    };
    statement.push(format!(
        ") AS incoming STRAIGHT_JOIN view_agent AS a FORCE INDEX (PRIMARY)
            ON a.session_id = incoming.session_id AND a.agent_id = incoming.agent_id
         {parent_join}
         SET a.status = 'running', a.run_id = incoming.run_id, a.step = 0,"
    ));
    statement.push(
        "    a.environment_notice_step = NULL, a.open_model_seq = NULL, a.open_model_outcome = NULL,
             a.open_tools = NULL, a.tool_sources = NULL, a.last_step_end_seq = NULL,
             a.step_recovery = NULL, a.last_model_transport = NULL, a.last_title = incoming.title,
             a.subagent_result = NULL, a.answer_seq = NULL, a.started_at = incoming.occurred_at,
             a.finished_at = NULL, a.last_outcome = NULL, a.last_reason = NULL,
             a.dispatch_run = CASE
                 WHEN JSON_TYPE(JSON_EXTRACT(a.dispatch_run, '$.run_id')) = 'NULL'
                   AND CAST(JSON_UNQUOTE(JSON_EXTRACT(a.dispatch_run, '$.trigger_request_id')) AS BINARY)
                       = CAST(incoming.request_id AS BINARY)
                 THEN JSON_SET(a.dispatch_run, '$.run_id', CAST(incoming.run_id AS CHAR CHARACTER SET utf8mb4),
                     '$.started_at', CAST(incoming.occurred_at AS DOUBLE))
                 ELSE a.dispatch_run END,
             a.run_purpose = 'normal', a.compaction_count = 0, a.compaction_intent_seq = NULL,
             a.reactive_overflow_step = NULL, a.reactive_compaction_outcome = NULL,
             a.config = incoming.config, a.config_seq = incoming.seq,
             a.config_sources = CASE WHEN incoming.mcp_source IS NULL THEN a.config_sources
                 ELSE JSON_SET(a.config_sources, '$.mcps', incoming.mcp_source) END,
             a.config_request_id = incoming.request_id, a.config_occurred_at = incoming.occurred_at,
             a.source_principal = COALESCE(incoming.principal, a.source_principal),
             a.metadata = CASE WHEN incoming.permission_metadata IS NULL THEN a.metadata
                 ELSE JSON_SET(COALESCE(a.metadata, '{}'),
                     '$.permission_policy', JSON_EXTRACT(incoming.permission_metadata, '$.permission_policy'),
                     '$.permission_fragment', JSON_EXTRACT(incoming.permission_metadata, '$.permission_fragment')) END,
             a.context_used = incoming.context_used, a.folded_through = incoming.seq,
             a.agent_rev = incoming.revision, a.inbox_rev = incoming.revision,
             a.rev = incoming.revision",
    );
    if child_batch {
        statement.push(
            ", a.first_round_started_at = COALESCE(a.first_round_started_at, incoming.occurred_at),
               a.subagent_change_rev = incoming.parent_revision,
               m.journal_head = incoming.seq, m.rev = incoming.parent_revision",
        );
    } else {
        statement.push(", a.journal_head = incoming.seq");
    }
    statement.push(
        " WHERE a.creation_state = 'created' AND a.status = 'idle' AND a.run_id IS NULL
           AND a.started_at IS NULL AND a.folded_through = incoming.previous_seq
           AND a.rev = incoming.previous_rev AND a.product_id = ",
    ).push_bind(product_id);
    if !child_batch {
        statement
            .push(" AND a.parent_agent_id IS NULL AND a.journal_head = incoming.previous_head");
    }
    if statement.sql().len() + 1 > budget.saturating_add(8192) {
        return Err(StoreError::AtCapacity);
    }
    let rows_per_plan = if child_batch { 2 } else { 1 };
    write(conn, statement, plans.len() * rows_per_plan).await
}

fn batch_sequence(seq: u64) -> Result<i64, StoreError> {
    sql_sequence(seq).map_err(|_| StoreError::RequestConflict)
}

async fn write(
    conn: &mut MySqlConnection,
    mut statement: QueryBuilder<'_, MySql>,
    expected: usize,
) -> Result<(), StoreError> {
    let result = statement.build().execute(conn).await.map_err(write_error)?;
    if result.rows_affected() != expected as u64 {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

fn write_error(error: SqlxError) -> StoreError {
    if let SqlxError::Database(problem) = &error
        && let Some(problem) = problem.try_downcast_ref::<MySqlDatabaseError>()
        && (matches!(problem.number(), 1153 | 1390 | 1406 | 2020)
            || problem.code().is_some_and(|code| code.starts_with("22")))
    {
        return StoreError::RequestConflict;
    }
    super::super::super::internal_inbox::identity_insert_error(error)
}
