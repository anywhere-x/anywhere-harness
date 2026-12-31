//! Lock the main row through the session fence before its subject. NOWAIT
//! lets a contended group fall back without holding other sessions hostage.
use super::*;

const HEADS: &str = "SELECT CAST(r.pos AS SIGNED) AS ordinal,
    a.status COLLATE utf8mb4_0900_ai_ci AS status,
    a.run_id COLLATE utf8mb4_0900_ai_ci AS run_id,
    a.step, a.rev, a.folded_through, a.config_seq, a.context_used, a.model_metrics, a.last_step_end_seq, a.step_recovery,
    a.environment_notice_step, m.journal_head AS session_head,
    JSON_VALUE(a.config_sources, '$.mcps' RETURNING SIGNED ERROR ON ERROR) AS mcp_config_source,
    a.parent_agent_id COLLATE utf8mb4_0900_ai_ci AS parent_agent_id,
    a.open_model_seq, a.open_model_outcome COLLATE utf8mb4_0900_ai_ci AS open_model_outcome,
    a.open_tools, a.product_id = ? AS owns_subject,
    a.product_id COLLATE utf8mb4_0900_ai_ci AS product_id,
    a.tool_sources AS stored_tool_sources, a.inherited_subagents, a.config AS step_config,
    a.config_request_id COLLATE utf8mb4_0900_ai_ci AS config_request_id,
    a.metadata, a.last_title, a.started_at, a.last_input_at, a.blocks IS NOT NULL AS has_blocks,
    a.last_completed IS NOT NULL AS has_previous_completion, a.context_archive_seq,
    (a.parent_agent_id IS NULL AND a.run_purpose = 'normal' AND a.compaction_intent_seq IS NULL
      AND a.dispatch_run IS NULL AND a.first_round_started_at IS NULL) AS simple_terminal,
    (a.parent_agent_id IS NOT NULL AND a.run_purpose = 'normal' AND a.compaction_intent_seq IS NULL) AS child_terminal,
    IF(a.parent_agent_id=m.agent_id,m.rev,NULL) AS locked_parent_rev, CASE WHEN ? THEN a.source_principal END AS source_principal,
    CAST(NULL AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_ai_ci AS prior_answer,
    CAST(NULL AS SIGNED) AS prior_answer_seq,
    CASE WHEN ? THEN CASE WHEN a.config IS NOT NULL AND NOT JSON_VALID(a.config) THEN ''
         ELSE CAST(JSON_EXTRACT(a.config, '$.subagents') AS CHAR CHARACTER SET utf8mb4) END END AS subagent_definitions, CAST(@@SESSION.max_allowed_packet AS SIGNED) AS max_packet
    FROM JSON_TABLE(?, '$[*]' COLUMNS (pos FOR ORDINALITY,
        session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
        agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[4]' ERROR ON ERROR
    )) AS r STRAIGHT_JOIN view_agent m FORCE INDEX (view_agent_session_fence)
      ON m.main_session_id=r.session_id AND m.product_id=? AND m.creation_state='created'
    STRAIGHT_JOIN view_agent a FORCE INDEX (PRIMARY)
      ON a.session_id=m.session_id AND a.product_id=m.product_id AND a.agent_id=r.agent_id
     AND (a.agent_id=m.agent_id OR a.parent_agent_id=m.agent_id)
     AND a.creation_state='created' AND a.status='running' AND a.blocks IS NULL
    ORDER BY r.pos FOR UPDATE OF m, a NOWAIT";

// This statement starts after all fences are held. Recover a replay, archive,
// missing lease or source conflict through the ordinary per-request classifier.
const CLOCKS: &str = concat!(
    "SELECT CAST(r.pos AS SIGNED), ",
    db_now!(),
    ", l.expires_at - ",
    comparison_now!(),
    ",
        (EXISTS (SELECT 1 FROM products p WHERE p.id=l.product_id AND p.status != 'enabled')
         OR EXISTS (SELECT 1 FROM view_timeline t FORCE INDEX (view_timeline_compaction)
                    WHERE t.product_id=l.product_id AND t.session_id=l.session_id AND t.kind='context.compaction')
         OR EXISTS (SELECT 1 FROM view_agent c FORCE INDEX (view_agent_subagent_changes)
                    WHERE c.product_id=l.product_id AND c.session_id=l.session_id AND c.parent_agent_id=l.agent_id
                      AND c.subagent_change_rev > r.publication_floor)
         OR EXISTS (SELECT 1 FROM view_agent c FORCE INDEX (view_agent_child_pending)
                    WHERE c.product_id=l.product_id AND c.session_id=l.session_id AND c.parent_agent_id=l.agent_id
                      AND c.child_directory_pending=TRUE)),
        CASE WHEN r.step_key IS NOT NULL THEN NOT EXISTS (SELECT 1 FROM view_agent active
              WHERE active.product_id=l.product_id AND active.session_id=l.session_id
                AND active.agent_id != l.agent_id AND active.status='running') ELSE FALSE END
     FROM JSON_TABLE(?, '$[*]' COLUMNS (pos FOR ORDINALITY,
        session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
        token LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
        first_key LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR,
        last_key LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[3]' ERROR ON ERROR,
        agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[4]' ERROR ON ERROR,
        publication_floor BIGINT UNSIGNED PATH '$[5]' ERROR ON ERROR,
        middle_key LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[6]' ERROR ON ERROR,
        call_id TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[7]' ERROR ON ERROR,
        step_key LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[8]' ERROR ON ERROR,
        result_key LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[9]' ERROR ON ERROR
     )) AS r STRAIGHT_JOIN lease l FORCE INDEX (PRIMARY)
       ON l.product_id=? AND l.session_id=r.session_id AND l.agent_id=r.agent_id AND l.token=r.token
     WHERE NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.product_id=l.product_id AND b.session_id=l.session_id)
       AND NOT EXISTS (SELECT 1 FROM run_source_identity j FORCE INDEX (run_source_identity_key)
           WHERE j.product_id=l.product_id AND j.session_id=l.session_id AND j.agent_id=l.agent_id AND ",
    journal_source_matches!(j, "r.first_key"),
    ")
       AND NOT EXISTS (SELECT 1 FROM run_source_identity j FORCE INDEX (run_source_identity_key)
           WHERE j.product_id=l.product_id AND j.session_id=l.session_id AND j.agent_id=l.agent_id AND ",
    journal_source_matches!(j, "r.last_key"),
    ")
       AND (r.middle_key IS NULL OR NOT EXISTS (SELECT 1 FROM run_source_identity j FORCE INDEX (run_source_identity_key)
           WHERE j.product_id=l.product_id AND j.session_id=l.session_id AND j.agent_id=l.agent_id AND ",
    journal_source_matches!(j, "r.middle_key"),
    "))
       AND (r.call_id IS NULL OR NOT EXISTS (SELECT 1 FROM tool_result_identity t
           WHERE t.product_id=l.product_id AND t.session_id=l.session_id AND t.agent_id=l.agent_id
             AND t.call_id=r.call_id))
       AND (r.result_key IS NULL OR NOT EXISTS (SELECT 1 FROM run_source_identity j FORCE INDEX (run_source_identity_key)
                WHERE j.product_id=l.product_id AND j.session_id=l.session_id AND j.agent_id=l.agent_id AND ",
    journal_source_matches!(j, "r.result_key"),
    "))
       AND (r.step_key IS NULL OR (
            NOT EXISTS (SELECT 1 FROM run_source_identity j FORCE INDEX (run_source_identity_key)
                WHERE j.product_id=l.product_id AND j.session_id=l.session_id AND j.agent_id=l.agent_id AND ",
    journal_source_matches!(j, "r.step_key"),
    ")
            AND NOT EXISTS (SELECT 1 FROM inbox i FORCE INDEX (inbox_compaction_intake)
                WHERE i.product_id=l.product_id AND i.session_id=l.session_id AND i.agent_id=l.agent_id
                  AND i.kind='user_message' AND i.compaction_intent=1)
            AND NOT EXISTS (SELECT 1 FROM inbox i FORCE INDEX (inbox_hook_run)
                WHERE i.product_id=l.product_id AND i.session_id=l.session_id AND i.agent_id=l.agent_id
                  AND i.hook_run_id IS NOT NULL)))
     ORDER BY r.pos FOR SHARE OF l NOWAIT"
);

pub(super) async fn lock<'a>(
    provider: &MysqlProvider,
    conn: &mut MySqlConnection,
    members: &'a [Member],
) -> Result<(Vec<CommitHead<'a>>, Vec<(f64, f64, bool, bool)>), StoreError> {
    let first = &members[0].request;
    let group: Vec<_> = members
        .iter()
        .map(|job| {
            let r = &job.request;
            (
                &r.session_id,
                &r.lease.0,
                &r.rows[0].source_key,
                &r.rows.last().unwrap().source_key,
                &r.agent_id,
                // A stale caller can only widen the checked interval. The
                // locked head rejects a revision ahead of the database.
                r.expected.revision,
                (r.rows.len() > 2).then(|| &r.rows[1].source_key),
                // Match the single writer's model-call identity probe. The
                // projection can be absent even when a result already exists.
                r.proposed_call(),
                (r.rows.len() >= 4).then(|| &r.rows[2].source_key),
                (r.rows.len() == 5).then(|| &r.rows[3].source_key),
            )
        })
        .collect();
    let data = serde_json::to_string(&group).map_err(StoreError::backend)?;
    if data.len() + HEADS.len().max(CLOCKS.len()) + first.product_id.len() * 2 + first.agent_id.len() + 256
        > provider.packet_limit().min(256 * 1024)
    {
        return Err(StoreError::AtCapacity);
    }
    let rows = measure(
        Phase::Lock,
        query(HEADS)
            .bind(&first.product_id)
            .bind(matches!(members[0].kind, CheckpointKind::ChildTerminal | CheckpointKind::ChildDispatch))
            .bind(members[0].kind == CheckpointKind::ChildDispatch)
            .bind(&data)
            .bind(&first.product_id)
            .fetch_all(&mut *conn),
    )
    .await
    .map_err(backend)?;
    if rows.len() != members.len() {
        return Err(StoreError::RequestConflict);
    }
    let mut heads = Vec::with_capacity(rows.len());
    for (pos, (member, row)) in members.iter().zip(rows).enumerate() {
        if row.try_get::<i64, _>("ordinal").map_err(backend)? != (pos + 1) as i64 {
            return Err(StoreError::InconsistentState);
        }
        let terminal = member.kind.terminal();
        let park = member.kind == CheckpointKind::InboxPark;
        let create = member.kind == CheckpointKind::ChildDispatch;
        let role = if member.kind == CheckpointKind::ChildTerminal { "child_terminal" } else { "simple_terminal" };
        if (terminal || park || create) && !row.try_get::<bool, _>(role).map_err(backend)? {
            return Err(StoreError::RequestConflict);
        }
        let resolves = member.request.resolves_tools();
        let Guarded::Fresh(head) = decode_commit_head(
            row,
            &member.request,
            &provider.masks,
            terminal,
            resolves,
            member.request.observation_capture(member.delivery.is_some()),
        )?
        else {
            return Err(StoreError::InconsistentState);
        };
        if head.version.journal_seq != member.request.expected.journal_seq
            || head.open.is_some() != (member.kind == CheckpointKind::ToolClose)
            || head.step_config.is_none()
        {
            return Err(StoreError::RequestConflict);
        }
        heads.push(head);
    }
    let rows: Vec<(i64, f64, f64, bool, bool)> = query_as(CLOCKS)
        .bind(data)
        .bind(&first.product_id)
        .fetch_all(conn)
        .await
        .map_err(backend)?;
    if rows.len() != members.len() {
        return Err(StoreError::RequestConflict);
    }
    let mut clocks = Vec::with_capacity(rows.len());
    for (pos, (ordinal, now, remaining, withheld, last_running)) in rows.into_iter().enumerate() {
        if ordinal != (pos + 1) as i64 || !remaining.is_finite() || remaining <= 0.0 {
            return Err(StoreError::LeaseDenied);
        }
        clocks.push((now, remaining, withheld, last_running));
    }
    Ok((heads, clocks))
}
