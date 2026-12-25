//! Apply new child identities under the group's already locked session fences.
use super::*;
use crate::store::{
    delivery::{ChildDispatch, child_agent_id_for},
    journal::{JOURNAL_FORMAT_VERSION, canonical_object},
};

pub(super) struct Creation<'a> {
    row: &'a StoredDelivery,
    dispatch: ChildDispatch,
    call: String,
    metadata: String,
    principal: Option<String>,
    content: String,
    digest: String,
}

impl<'a> Creation<'a> {
    pub(super) fn new(
        row: &'a StoredDelivery,
        dispatch: ChildDispatch,
        call: String,
        principal: Option<&Map<String, Value>>,
    ) -> Result<Self, StoreError> {
        if child_agent_id_for(&row.session_id, &call)? != row.target_agent {
            return Err(StoreError::RequestConflict);
        }
        let fact = dispatch.creation_fact(&row.product_id, &row.source_agent, &call, principal)?;
        Ok(Self {
            row,
            dispatch,
            call,
            metadata: fact.metadata_json(),
            principal: principal.map(canonical_object),
            content: fact.content,
            digest: fact.digest,
        })
    }
}

pub(super) async fn create(conn: &mut MySqlConnection, creates: &[Creation<'_>]) -> Result<(), StoreError> {
    let Some(first) = creates.first() else { return Ok(()) };
    let product = &first.row.product_id;
    let keys: Vec<_> = creates.iter().map(|c| (
        &c.row.session_id, &c.row.target_agent, &c.row.source_agent, &c.call,
        &c.dispatch.definition_name, c.dispatch.title.as_deref(),
    )).collect();
    let keys = serde_json::to_string(&keys).map_err(StoreError::backend)?;
    if keys.len() > 192 * 1024 { return Err(StoreError::AtCapacity); }
    // Replays, conflicts, and a missing creation placeholder all require the
    // exact individual outcome. Do not advance a head on any of those paths.
    let heads: Vec<(i64, i64)> = query_as(
        "SELECT CAST(r.ord AS SIGNED), m.journal_head
         FROM JSON_TABLE(?, '$[*]' COLUMNS (
            ord FOR ORDINALITY,
            session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
            agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
            parent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR,
            parent_call LONGTEXT CHARACTER SET utf8mb4 PATH '$[3]' ERROR ON ERROR,
            definition_name LONGTEXT CHARACTER SET utf8mb4 PATH '$[4]' ERROR ON ERROR,
            title LONGTEXT CHARACTER SET utf8mb4 PATH '$[5]' ERROR ON ERROR
         )) AS r
         STRAIGHT_JOIN view_agent AS m FORCE INDEX (view_agent_main)
           ON m.product_id = ? AND m.main_session_id = r.session_id AND m.agent_id = r.parent_id
          AND m.parent_agent_id IS NULL AND m.creation_state = 'created' AND m.journal_head > 0
         STRAIGHT_JOIN view_agent AS c FORCE INDEX (PRIMARY)
           ON c.product_id = m.product_id AND c.session_id = r.session_id AND c.agent_id = r.agent_id
          AND c.parent_agent_id = m.agent_id AND c.creation_state = 'dispatched'
          AND BINARY c.parent_call_id = BINARY r.parent_call
          AND BINARY c.definition_name = BINARY r.definition_name
          AND BINARY c.task_title <=> BINARY r.title
         ORDER BY r.ord FOR UPDATE OF c NOWAIT",
    ).bind(keys).bind(product).fetch_all(&mut *conn).await.map_err(backend)?;
    if heads.len() != creates.len() { return Err(StoreError::RequestConflict); }
    let mut patches = Vec::with_capacity(creates.len());
    let mut contexts = Vec::new();
    let mut bytes = 0;
    for (i, (c, &(ordinal, head))) in creates.iter().zip(&heads).enumerate() {
        if ordinal != i as i64 + 1 { return Err(StoreError::RequestConflict); }
        let seq = head.checked_add(1).ok_or(StoreError::InconsistentState)?;
        patches.push((&c.row.session_id, &c.row.target_agent, seq, &c.metadata, &c.principal, &c.call, &c.row.delivery_id));
        for (idx, message) in c.dispatch.background.iter().enumerate() {
            let message = message.to_string();
            bytes += message.len() + product.len() + c.row.session_id.len() + c.row.target_agent.len() + 160;
            if bytes > 192 * 1024 { return Err(StoreError::AtCapacity); }
            contexts.push((c.row, seq, idx as i64, format!("ctx:{seq}:{idx}"), message));
        }
    }
    let patches = serde_json::to_string(&patches).map_err(StoreError::backend)?;
    if patches.len() > 192 * 1024 { return Err(StoreError::AtCapacity); }
    let mut append = QueryBuilder::<MySql>::new(
        "INSERT INTO journal (product_id,session_id,agent_id,seq,type,source_key,occurred_at,format_version,content,content_digest) ",
    );
    append.push_values(creates.iter().zip(&heads), |mut out, (c, (_, head))| {
        out.push_bind(product).push_bind(&c.row.session_id).push_bind(&c.row.target_agent)
            .push_bind(head + 1).push("'session.created'").push_bind(&c.row.delivery_id)
            .push(db_now!()).push_bind(JOURNAL_FORMAT_VERSION).push_bind(&c.content).push_bind(&c.digest);
    });
    let inserted = append.build().execute(&mut *conn).await.map_err(identity_insert_error)?;
    if inserted.rows_affected() != creates.len() as u64 { return Err(StoreError::InconsistentState); }
    // Bind the allocated sequence explicitly on both sides. Multi-table UPDATE
    // does not guarantee a particular order of assignments.
    let updated = query(
        "UPDATE view_agent AS m JOIN JSON_TABLE(?, '$[*]' COLUMNS (
            session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
            agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
            seq BIGINT PATH '$[2]' ERROR ON ERROR,
            metadata LONGTEXT CHARACTER SET utf8mb4 PATH '$[3]' ERROR ON ERROR,
            principal LONGTEXT CHARACTER SET utf8mb4 PATH '$[4]' ERROR ON ERROR,
            parent_call LONGTEXT CHARACTER SET utf8mb4 PATH '$[5]' ERROR ON ERROR,
            delivery_id LONGTEXT CHARACTER SET utf8mb4 PATH '$[6]' ERROR ON ERROR
         )) AS r ON m.main_session_id = r.session_id AND m.product_id = ?
         JOIN view_agent AS c ON c.product_id = m.product_id AND c.session_id = m.session_id
            AND c.agent_id = r.agent_id AND c.parent_agent_id = m.agent_id
         SET m.journal_head = r.seq, c.creation_state = 'created', c.metadata = r.metadata,
             c.source_principal = r.principal, c.folded_through = r.seq, c.rev = 1, c.agent_rev = 1,
             c.dispatch_run = JSON_OBJECT('parent_call_id', r.parent_call, 'trigger_request_id', r.delivery_id,
                'run_id', NULL, 'outcome', NULL, 'started_at', NULL, 'finished_at', NULL)
         WHERE m.journal_head = r.seq - 1 AND m.creation_state = 'created' AND c.creation_state = 'dispatched'",
    ).bind(patches).bind(product).execute(&mut *conn).await.map_err(backend)?;
    if updated.rows_affected() != 2 * creates.len() as u64 { return Err(StoreError::RequestConflict); }
    if !contexts.is_empty() {
        let mut insert = QueryBuilder::<MySql>::new(
            "INSERT INTO view_context (product_id,session_id,agent_id,seq,idx,entry_key,last_seq,message) ",
        );
        insert.push_values(&contexts, |mut out, (row, seq, idx, key, message)| {
            out.push_bind(product).push_bind(&row.session_id).push_bind(&row.target_agent)
                .push_bind(*seq).push_bind(*idx).push_bind(key).push_bind(*seq).push_bind(message);
        });
        let inserted = insert.build().execute(conn).await.map_err(backend)?;
        if inserted.rows_affected() != contexts.len() as u64 { return Err(StoreError::InconsistentState); }
    }
    Ok(())
}
