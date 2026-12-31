WITH clock AS MATERIALIZED (
    SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision AS now
), heads AS MATERIALIZED (
    SELECT $1::text AS owner_id, input.* FROM unnest(
        $3::text[], $4::text[], $5::text[], $6::bigint[], $7::bigint[],
        $8::bigint[], $9::bigint[], $10::bigint[], $11::text[], $12::text[],
        $13::bigint[], $14::boolean[], $15::text[], $16::text[], $17::boolean[],
        $18::text[], $19::bigint[], $20::boolean[], $21::text[], $22::double precision[],
        $23::boolean[], $24::bigint[], $25::text[], $26::text[], $27::boolean[],
        $28::text[], $29::bigint[], $30::boolean[], $31::bigint[], $32::boolean[],
        $33::bigint[], $56::text[], $57::boolean[], $58::bytea[], $59::bigint[], $60::text[]
    ) WITH ORDINALITY AS input(
        sid, aid, rid, first_seq, last_seq, revision,
        next_step, model_seq, model_outcome, tools, last_end, changed,
        outcome, reason, set_transport, transport, meter, set_blocks,
        pending_blocks, deadline, inbox_wait, overflow, dispatch_key, dispatch_digest,
        processes, catalogue, notice, retire, previous_head, is_main,
        archive_seq, parent_to_raise, set_answer, answer_body, answer_locator, metrics, slot
    )
), draft AS MATERIALIZED (
    SELECT * FROM unnest(
        $34::bigint[], $35::bigint[], $36::bigint[], $37::text[], $38::text[], $39::text[],
        $40::text[], $41::text[], $42::boolean[], $43::text[], $44::text[]
    ) AS x(slot, seq, step, kind, source_key, content, digest, call_id, retained, approval_config, approval_config_digest)
), recorded AS (
    INSERT INTO journal (session_id, agent_id, seq, type, run_id, step, source_key, occurred_at,
                         format_version, content, content_digest, call_id, commit_first_seq,
                         commit_revision, delivery_digest, product_id)
    SELECT h.sid, h.aid, seq, kind, h.rid, step, source_key, now, $2, content, digest, call_id,
           CASE WHEN seq = h.last_seq THEN h.first_seq::bigint END, CASE WHEN seq = h.last_seq THEN h.revision::bigint END,
           CASE WHEN source_key = h.dispatch_key THEN h.dispatch_digest::text END, $1
      FROM draft JOIN heads h USING (slot) CROSS JOIN clock ORDER BY slot, seq
    ON CONFLICT (product_id, session_id, agent_id, source_key) WHERE source_key IS NOT NULL AND NOT imported DO NOTHING
    RETURNING session_id, agent_id, seq
), retire_steps AS (
    DELETE FROM view_run_step r USING heads h
    WHERE h.retire AND r.product_id=h.owner_id AND r.session_id=h.sid AND r.agent_id=h.aid AND r.seq<h.first_seq
), recovery AS (
    INSERT INTO view_run_step (product_id, session_id, agent_id, seq, run_id, type, step,
                               source_key, format_version, content, content_digest, occurred_at,
                               approval_config, approval_config_digest)
    SELECT $1, h.sid, h.aid, d.seq, h.rid, d.kind, d.step, d.source_key, $2, d.content, d.digest, clock.now,
           d.approval_config, d.approval_config_digest
    FROM draft d JOIN heads h USING (slot)
    JOIN recorded j ON j.session_id=h.sid AND j.agent_id=h.aid AND j.seq=d.seq
    CROSS JOIN clock WHERE d.retained
    RETURNING session_id
), session_head AS (
    -- SV-10: the child is already locked. Moving the main row's session
    -- head also advances its directory revision once per transaction.
    UPDATE view_agent SET journal_head = h.last_seq,
        rev = CASE WHEN h.parent_to_raise IS NOT NULL THEN rev + 1 ELSE rev END
    FROM heads h WHERE NOT h.is_main AND product_id = h.owner_id AND session_id = h.sid
      AND parent_agent_id IS NULL AND creation_state = 'created' AND journal_head = h.previous_head
      AND (h.parent_to_raise IS NULL OR agent_id = h.parent_to_raise)
    RETURNING h.slot, CASE WHEN h.parent_to_raise IS NOT NULL THEN rev END AS parent_rev
), revised AS (
    UPDATE view_agent SET step = h.next_step, open_model_seq = h.model_seq, open_model_outcome = h.model_outcome,
      open_tools = h.tools, last_step_end_seq = h.last_end, folded_through = h.last_seq, rev = h.revision,
      subagent_change_rev = COALESCE((SELECT m.parent_rev FROM session_head m WHERE m.slot = h.slot), subagent_change_rev),
      subagent_result = CASE WHEN h.set_answer THEN h.answer_body ELSE subagent_result END,
      answer_seq = CASE WHEN h.set_answer THEN h.answer_locator ELSE answer_seq END,
      agent_rev = CASE WHEN h.changed THEN h.revision ELSE agent_rev END,
      processes_rev = CASE WHEN h.processes THEN h.revision ELSE processes_rev END,
      status = CASE WHEN h.outcome::text IS NULL THEN status ELSE 'idle' END,
      last_outcome = COALESCE(h.outcome, last_outcome), last_reason = COALESCE(h.reason::text, last_reason),
      finished_at = CASE WHEN h.outcome IS NULL THEN finished_at ELSE clock.now END,
      first_round_finished_at = CASE WHEN h.outcome IS NOT NULL AND first_round_started_at IS NOT NULL
          THEN COALESCE(first_round_finished_at, clock.now) ELSE first_round_finished_at END,
      dispatch_run = CASE WHEN h.outcome IS NOT NULL AND dispatch_run ->> 'run_id' = h.rid::text
          AND dispatch_run ->> 'finished_at' IS NULL
          THEN dispatch_run || jsonb_build_object('outcome', h.outcome::text, 'finished_at', clock.now)
          ELSE dispatch_run END,
      last_completed = CASE WHEN h.outcome = 'completed' THEN clock.now ELSE last_completed END,
      last_model_transport = CASE WHEN h.set_transport THEN h.transport ELSE last_model_transport END,
      model_metrics = COALESCE(h.metrics, model_metrics), context_used = h.meter, context_archive_seq = COALESCE(h.archive_seq::bigint, context_archive_seq),
      blocks = CASE WHEN h.set_blocks THEN h.pending_blocks ELSE blocks END,
      block_deadline = CASE WHEN h.set_blocks THEN h.deadline ELSE block_deadline END,
      block_inbox_wait = CASE WHEN h.set_blocks THEN h.inbox_wait ELSE block_inbox_wait END,
      reactive_overflow_step = COALESCE(h.overflow::bigint, reactive_overflow_step),
      tool_sources = COALESCE(h.catalogue, tool_sources), environment_notice_step = h.notice,
      -- The session head lives on the main row. A main-agent batch already
      -- updates that row here, so the assignment is in this SET. A subagent
      -- batch updates a different row; `session_head` below moves the main
      -- row, and `h.is_main` makes the two updates mutually exclusive so one
      -- statement never writes the same row twice.
      journal_head = CASE WHEN h.is_main::boolean THEN h.last_seq ELSE journal_head END
    FROM heads h CROSS JOIN clock WHERE session_id = h.sid AND agent_id = h.aid AND product_id = h.owner_id
      AND (NOT h.set_answer OR run_id = h.rid)
      AND (h.overflow::bigint IS NULL OR (run_purpose = 'normal'
           AND reactive_overflow_step IS NULL AND reactive_compaction_outcome IS NULL))
      AND (h.parent_to_raise IS NULL OR parent_agent_id = h.parent_to_raise)
      AND (NOT h.is_main::boolean OR (parent_agent_id IS NULL AND creation_state = 'created' AND journal_head = h.previous_head))
    RETURNING h.slot
), tool_puts AS (
    INSERT INTO view_tool_state (product_id, session_id, agent_id, key, value, updated_run, updated_step)
    SELECT $1, t.sid, t.aid, t.key, t.value, t.updated_run, t.updated_step
    FROM unnest($50::text[], $51::text[], $52::text[], $53::text[], $54::text[], $55::bigint[])
        AS t(sid, aid, key, value, updated_run, updated_step)
    ON CONFLICT (product_id, session_id, agent_id, key) DO UPDATE SET
        value = excluded.value, updated_run = excluded.updated_run, updated_step = excluded.updated_step
), context_written AS (
    INSERT INTO view_context (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, message)
    SELECT $1, h.sid, h.aid, x.seq, x.idx, x.entry_key, x.seq,
           replace(x.message, '[' || chr(9) || ']', (to_jsonb(clock.now))::text)
    FROM unnest($45::bigint[], $46::bigint[], $47::bigint[], $48::text[], $49::text[])
         AS x(slot, seq, idx, entry_key, message)
    JOIN heads h USING (slot) JOIN revised USING (slot) CROSS JOIN clock
    WHERE h.is_main OR EXISTS (SELECT 1 FROM session_head m WHERE m.slot=h.slot)
    RETURNING session_id
)
SELECT h.slot, (SELECT count(*) FROM recorded j WHERE j.session_id=h.sid),
       (SELECT count(*) FROM recovery r WHERE r.session_id=h.sid),
       (SELECT count(*) FROM revised a WHERE a.slot=h.slot), clock.now,
       CASE WHEN h.outcome IS NOT NULL THEN NOT EXISTS (
           SELECT 1 FROM view_agent
           WHERE product_id = $1 AND session_id = h.sid AND agent_id != h.aid AND status = 'running'
       ) ELSE FALSE END,
       (SELECT count(*) FROM session_head m WHERE m.slot=h.slot),
       (SELECT count(*) FROM context_written c WHERE c.session_id=h.sid),
       (SELECT m.parent_rev FROM session_head m WHERE m.slot=h.slot)
FROM heads h CROSS JOIN clock ORDER BY h.slot
