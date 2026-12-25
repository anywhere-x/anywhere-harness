//! Persist prepared intake intervals in one statement, in the session order
//! supplied by Store's bounded group. SQL owns the clock and row counts.
use super::*;
use serde::Serialize;

#[derive(Serialize)]
pub(super) struct Incoming {
    pub(super) arrival: i64,
    pub(super) source_key: String,
    pub(super) content: String,
    pub(super) digest: String,
    pub(super) fingerprint: Option<String>,
    pub(super) reason: Option<String>,
    pub(super) format_version: i64,
}

#[derive(Serialize)]
pub(super) struct ContextWrite {
    pub(super) seq: i64,
    pub(super) idx: i64,
    pub(super) entry_key: String,
    pub(super) message: String,
}

#[derive(Serialize)]
pub(super) struct IntakeWrite {
    pub(super) sid: String,
    pub(super) aid: String,
    pub(super) rid: Option<String>,
    pub(super) inputs: Vec<Incoming>,
    pub(super) first_input: i64,
    pub(super) step: i64,
    pub(super) start: Option<String>,
    pub(super) start_digest: Option<String>,
    pub(super) title_hex: Option<String>,
    pub(super) config: Option<String>,
    pub(super) request_id: Option<String>,
    pub(super) principal: Option<String>,
    pub(super) next_seq: i64,
    pub(super) revision: i64,
    pub(super) purpose: String,
    pub(super) intent: Option<i64>,
    pub(super) meter: Option<i64>,
    pub(super) config_seq: i64,
    pub(super) metadata: Option<String>,
    pub(super) changed_mcp: bool,
    pub(super) mcp_seq: Option<i64>,
    pub(super) trigger_request: Option<String>,
    pub(super) previous_head: i64,
    pub(super) is_main: bool,
    // The ordinary path raises the parent after all of its projections. A
    // deferred group can raise it while moving that same main row's head.
    pub(super) parent: Option<String>,
    pub(super) context: Vec<ContextWrite>,
}

pub(super) struct DeferredIntake {
    pub(super) write: IntakeWrite,
    pub(super) facts: Vec<crate::store::intake::IntakeFact>,
}

pub(super) struct StoredIntake {
    pub(super) occurred_at: f64,
    pub(super) parent_revision: Option<i64>,
}

pub(super) async fn write(
    conn: &mut PgConnection, product: &str, writes: &[&IntakeWrite],
) -> Result<Vec<StoredIntake>, StoreError> {
    if writes.is_empty() || writes.windows(2).any(|pair| pair[0].sid >= pair[1].sid) {
        return Err(StoreError::InconsistentState);
    }
    let payloads = writes.iter().map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>().map_err(StoreError::backend)?;
    let rows: Vec<(i64, i64, i64, i64, i64, f64, i64, i64, Option<i64>)> = query_as(SQL)
        .bind(product).bind(payloads)
        .bind(JOURNAL_FORMAT_VERSION)
        .fetch_all(conn).await.map_err(StoreError::backend)?;
    if rows.len() != writes.len() { return Err(StoreError::InconsistentState); }
    rows.into_iter().enumerate().map(|(i, (slot, registered, removed, recorded, revised, occurred_at, moved, context, parent_revision))| {
        let head = writes[i];
        if slot != i as i64 + 1 { return Err(StoreError::InconsistentState); }
        if head.start.is_some() && registered != 1 { return Err(StoreError::RequestConflict); }
        if removed != head.inputs.len() as i64 || recorded != removed + i64::from(head.start.is_some())
            || revised != 1 || moved != i64::from(!head.is_main) || context != head.context.len() as i64
            || parent_revision.is_some() != head.parent.is_some()
        {
            return Err(StoreError::InconsistentState);
        }
        Ok(StoredIntake { occurred_at, parent_revision })
    }).collect()
}

// The array exposes the small batch cardinality to the planner. Bind the
// trusted product once and join on full keys, never on a product prefix.
const SQL: &str = "WITH clock AS MATERIALIZED (
    SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision AS now
), heads AS MATERIALIZED (
    SELECT $1::text AS owner_id, h.*, item.slot
    FROM unnest($2::text[]) WITH ORDINALITY AS item(payload, slot)
    CROSS JOIN LATERAL jsonb_to_record(item.payload::jsonb) AS h(
        sid text, aid text, rid text, inputs jsonb, first_input bigint, step bigint,
        start text, start_digest text, title_hex text, config text, request_id text, principal text,
        next_seq bigint, revision bigint, purpose text, intent bigint, meter bigint, config_seq bigint,
        metadata text, changed_mcp boolean, mcp_seq bigint, trigger_request text, previous_head bigint,
        is_main boolean, parent text, context jsonb)
), registered AS (
    INSERT INTO run_identity (product_id, session_id, run_id)
    SELECT $1, sid, rid FROM heads WHERE start IS NOT NULL ORDER BY slot
    ON CONFLICT (product_id, session_id, run_id) DO NOTHING RETURNING session_id, run_id
), incoming AS MATERIALIZED (
    SELECT h.slot, h.sid, h.aid, x.*, h.first_input + x.ord - 1 AS seq
    FROM heads h CROSS JOIN LATERAL ROWS FROM (jsonb_to_recordset(h.inputs) AS (
        arrival bigint, source_key text, content text, digest text, fingerprint text,
        reason text, format_version bigint)) WITH ORDINALITY AS x(
        arrival,source_key,content,digest,fingerprint,reason,format_version,ord)
), removed AS (
    DELETE FROM inbox i USING incoming x, heads h WHERE h.slot=x.slot AND i.product_id=h.owner_id
      AND i.session_id=h.sid AND i.agent_id=h.aid AND i.arrival=x.arrival
      AND (h.start IS NULL OR EXISTS (SELECT 1 FROM registered r WHERE r.session_id=h.sid AND r.run_id=h.rid))
    RETURNING i.session_id, i.agent_id, i.arrival
), facts AS MATERIALIZED (
    SELECT h.slot, h.sid, h.aid, x.seq, CASE WHEN x.reason IS NOT NULL THEN 'input.rejected' ELSE 'input.received' END AS kind,
           CASE WHEN x.reason IS NULL AND h.rid IS NOT NULL THEN h.step END AS step,
           x.source_key, x.content, x.digest, x.fingerprint,
           CASE WHEN x.reason IS NULL THEN h.rid END AS rid, x.format_version
    FROM incoming x JOIN heads h USING (slot)
    JOIN removed i ON i.session_id=h.sid AND i.agent_id=h.aid AND i.arrival=x.arrival
    UNION ALL SELECT h.slot, h.sid, h.aid, h.first_input-1, 'run.started', NULL, NULL,
           h.start, h.start_digest, NULL, h.rid, $3
    FROM heads h JOIN registered r ON r.session_id=h.sid AND r.run_id=h.rid
), recorded AS (
    INSERT INTO journal (session_id, agent_id, seq, type, run_id, step, source_key, occurred_at,
                         format_version, content, content_digest, delivery_digest, product_id)
    SELECT sid, aid, seq, kind, rid, step, source_key, clock.now,
           format_version, content, digest, fingerprint, $1
    FROM facts CROSS JOIN clock ORDER BY slot, seq RETURNING session_id
), session_head AS (
    UPDATE view_agent SET journal_head=h.next_seq,
        rev=CASE WHEN h.parent IS NOT NULL THEN rev+1 ELSE rev END
    FROM heads h WHERE NOT h.is_main AND product_id=h.owner_id AND session_id=h.sid
      AND parent_agent_id IS NULL AND creation_state='created' AND journal_head=h.previous_head
      AND (h.parent IS NULL OR agent_id=h.parent)
    RETURNING h.slot, CASE WHEN h.parent IS NOT NULL THEN rev END AS parent_revision
), revised AS (
    UPDATE view_agent a SET status=CASE WHEN h.start IS NULL THEN status ELSE 'running' END,
      run_id=CASE WHEN h.start IS NULL THEN run_id ELSE h.rid END,
      step=CASE WHEN h.start IS NULL THEN a.step ELSE 0 END,
      environment_notice_step=CASE WHEN h.start IS NULL THEN environment_notice_step END,
      run_purpose=CASE WHEN h.start IS NULL THEN run_purpose ELSE h.purpose END,
      compaction_count=CASE WHEN h.start IS NULL THEN compaction_count ELSE 0 END,
      compaction_intent_seq=CASE WHEN h.start IS NULL THEN COALESCE(h.intent,compaction_intent_seq) ELSE h.intent END,
      reactive_overflow_step=CASE WHEN h.start IS NULL THEN reactive_overflow_step END,
      reactive_compaction_outcome=CASE WHEN h.start IS NULL THEN reactive_compaction_outcome END,
      context_used=h.meter,
      open_model_seq=CASE WHEN h.start IS NULL THEN open_model_seq END,
      open_model_outcome=CASE WHEN h.start IS NULL THEN open_model_outcome END,
      open_tools=CASE WHEN h.start IS NULL THEN open_tools END,
      tool_sources=CASE WHEN h.start IS NULL THEN tool_sources END,
      last_step_end_seq=CASE WHEN h.start IS NULL THEN last_step_end_seq END,
      last_model_transport=CASE WHEN h.start IS NULL THEN last_model_transport END,
      last_title=COALESCE(decode(h.title_hex,'hex'),last_title),
      subagent_result=CASE WHEN h.start IS NULL THEN subagent_result END,
      answer_seq=CASE WHEN h.start IS NULL THEN answer_seq END,
      started_at=CASE WHEN h.start IS NULL THEN started_at ELSE clock.now END,
      first_round_started_at=CASE WHEN h.start IS NOT NULL AND parent_agent_id IS NOT NULL
          THEN COALESCE(first_round_started_at,clock.now) ELSE first_round_started_at END,
      dispatch_run=CASE WHEN h.start IS NOT NULL AND dispatch_run->>'trigger_request_id'=h.trigger_request
          AND dispatch_run->>'run_id' IS NULL
          THEN dispatch_run||jsonb_build_object('run_id',h.rid,'started_at',clock.now) ELSE dispatch_run END,
      finished_at=CASE WHEN h.start IS NULL THEN finished_at END,
      last_outcome=CASE WHEN h.start IS NULL THEN last_outcome END,
      last_reason=CASE WHEN h.start IS NULL THEN last_reason END,
      config=COALESCE(h.config,a.config), config_seq=h.config_seq,
      config_sources=CASE WHEN NOT h.changed_mcp THEN config_sources
          WHEN h.mcp_seq IS NULL THEN config_sources-'mcps'
          ELSE jsonb_set(config_sources,'{mcps}',to_jsonb(h.mcp_seq)) END,
      config_request_id=CASE WHEN h.config IS NULL THEN config_request_id ELSE h.request_id END,
      source_principal=CASE WHEN h.config IS NULL THEN source_principal ELSE h.principal END,
      config_occurred_at=CASE WHEN h.config IS NULL THEN config_occurred_at ELSE clock.now END,
      metadata=COALESCE(h.metadata,a.metadata), folded_through=h.next_seq, rev=h.revision,
      agent_rev=h.revision, inbox_rev=h.revision,
      subagent_change_rev=COALESCE((SELECT s.parent_revision FROM session_head s WHERE s.slot=h.slot),subagent_change_rev),
      journal_head=CASE WHEN h.is_main THEN h.next_seq ELSE journal_head END
    FROM heads h CROSS JOIN clock WHERE product_id=h.owner_id AND session_id=h.sid AND agent_id=h.aid
      AND (h.start IS NULL OR EXISTS (SELECT 1 FROM registered r WHERE r.session_id=h.sid AND r.run_id=h.rid))
      AND (h.parent IS NULL OR parent_agent_id=h.parent)
      AND (NOT h.is_main OR (parent_agent_id IS NULL AND creation_state='created' AND journal_head=h.previous_head))
    RETURNING h.slot
), context_written AS (
    INSERT INTO view_context (product_id,session_id,agent_id,seq,idx,entry_key,last_seq,message)
    SELECT $1,h.sid,h.aid,x.seq,x.idx,x.entry_key,x.seq,
           replace(x.message,'[' || chr(9) || ']',(to_jsonb(clock.now))::text)
    FROM heads h JOIN revised USING (slot) CROSS JOIN clock
    CROSS JOIN LATERAL jsonb_to_recordset(h.context) AS x(seq bigint,idx bigint,entry_key text,message text)
    WHERE h.is_main OR EXISTS (SELECT 1 FROM session_head s WHERE s.slot=h.slot)
    RETURNING session_id
)
SELECT h.slot,
       (SELECT count(*) FROM registered r WHERE r.session_id=h.sid),
       (SELECT count(*) FROM removed r WHERE r.session_id=h.sid),
       (SELECT count(*) FROM recorded r WHERE r.session_id=h.sid),
       (SELECT count(*) FROM revised r WHERE r.slot=h.slot), clock.now,
       (SELECT count(*) FROM session_head r WHERE r.slot=h.slot),
       (SELECT count(*) FROM context_written r WHERE r.session_id=h.sid),
       (SELECT s.parent_revision FROM session_head s WHERE s.slot=h.slot)
FROM heads h CROSS JOIN clock ORDER BY h.slot";
