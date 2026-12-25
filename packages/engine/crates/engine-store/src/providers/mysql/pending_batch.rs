//! SK-03. Group independent session inputs, keeping authorization, source
//! identities and receipts per member. Any miss returns to single admission
//! after the shared transaction rolls back.
use super::*;
use std::fmt::Write as _;
use crate::providers::mysql::delivery::{READ_RECEIPTS, WRITE_RECEIPTS};
use sqlx_core::query_builder::QueryBuilder;
use sqlx_mysql::MySql;

const LOCK_MAINS: &str = "SELECT CAST(scope.ordinal AS SIGNED),
        a.agent_id COLLATE utf8mb4_0900_ai_ci, a.rev, CAST(@@SESSION.max_allowed_packet AS SIGNED)
    FROM JSON_TABLE(?, '$[*]' COLUMNS (
        ordinal FOR ORDINALITY,
        session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$' ERROR ON ERROR
    )) AS scope
    STRAIGHT_JOIN view_agent AS a FORCE INDEX (view_agent_session_fence)
        ON a.main_session_id = scope.session_id AND a.product_id = ? AND a.creation_state = 'created'
    ORDER BY scope.ordinal FOR UPDATE OF a NOWAIT";

// Check pending inputs in a fresh statement after every session fence is held.
// Even a digest collision falls back to the full byte comparison. A shared
// product row with matching versions must cover the earliest caller expiry.
const CHECK_INPUTS: &str = concat!(
    "SELECT CAST(scope.ordinal AS SIGNED)
     FROM products AS p
     CROSS JOIN JSON_TABLE(?, '$[*]' COLUMNS (
        ordinal FOR ORDINALITY,
        session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
        agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
        digest CHAR(64) PATH '$[2]' ERROR ON ERROR
     )) AS scope",
    product_predicate!(),
    " AND NOT EXISTS (SELECT 1 FROM archive_block b
                      WHERE b.product_id = p.id AND b.session_id = scope.session_id)
      AND NOT EXISTS (SELECT 1 FROM inbox i FORCE INDEX (inbox_input_result_request)
                      WHERE i.product_id = p.id AND i.session_id = scope.session_id
                        AND i.agent_id = scope.agent_id AND i.request_digest = UNHEX(scope.digest)
                        AND i.kind = 'user_message' AND i.input_format IN (2, 3, 4, 5, 6))
      ORDER BY scope.ordinal FOR SHARE OF p NOWAIT"
);

const PROJECT: &str = "UPDATE view_agent AS a FORCE INDEX (PRIMARY) JOIN JSON_TABLE(?, '$[*]' COLUMNS (
    session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
    agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
    previous_rev BIGINT PATH '$[2]' ERROR ON ERROR,
    next_rev BIGINT PATH '$[3]' ERROR ON ERROR,
    received DOUBLE PATH '$[4]' ERROR ON ERROR
  )) AS change_row ON a.product_id = ? AND a.session_id = change_row.session_id
      AND a.agent_id = change_row.agent_id AND a.rev = change_row.previous_rev
      AND a.parent_agent_id IS NULL AND a.creation_state = 'created'
  SET a.rev = change_row.next_rev, a.agent_rev = change_row.next_rev,
      a.inbox_rev = change_row.next_rev, a.last_input_at = COALESCE(change_row.received, a.last_input_at)";

pub(in crate::providers::mysql) async fn write_pending_group(
    conn: &mut MySqlConnection, requests: &[&Arc<PendingMessage>],
) -> Result<Vec<(String, ScheduledAdmission)>, StoreError> {
    let auth = &requests[0].product;
    let mut expiry = auth.expires_at;
    for r in requests {
        if r.product.id != auth.id || r.product.auth_version != auth.auth_version
            || r.product.key_version != auth.key_version {
            return Err(StoreError::RequestConflict);
        }
        expiry = expiry.min(r.product.expires_at);
    }
    let sessions: Vec<_> = requests.iter().map(|r| &r.session_id).collect();
    if sessions.windows(2).any(|pair| pair[0] >= pair[1]) { return Err(StoreError::RequestConflict); }
    let sessions = serde_json::to_string(&sessions).map_err(StoreError::backend)?;
    let locked: Vec<(i64, String, i64, i64)> = query_as(LOCK_MAINS)
        .bind(&sessions).bind(&auth.id).fetch_all(&mut *conn).await.map_err(backend)?;
    let n = requests.len();
    if locked.len() != n || locked.iter().enumerate().any(|(i, row)| row.0 != i as i64 + 1) {
        return Err(StoreError::RequestConflict);
    }
    let limit = usize::try_from(locked[0].3).unwrap_or(0).saturating_sub(8192);
    if requests.iter().map(|r| r.payload_bytes() + 1024).sum::<usize>() > limit {
        return Err(StoreError::RequestConflict);
    }
    let checks: Vec<_> = requests.iter().zip(&locked).map(|(r, (_, agent, _, _))| {
        let digest = crate::store::observe::input_result::key(&r.request_id);
        let mut hex = String::with_capacity(64);
        for byte in digest { write!(hex, "{byte:02x}").expect("writing to a String"); }
        (&r.session_id, agent, hex)
    }).collect();
    let checks = serde_json::to_string(&checks).map_err(StoreError::backend)?;
    if checks.len() > limit { return Err(StoreError::RequestConflict); }
    let allowed: Vec<i64> = query_scalar(CHECK_INPUTS).bind(checks).bind(&auth.id)
        .bind(auth.auth_version).bind(auth.key_version).bind(expiry)
        .fetch_all(&mut *conn).await.map_err(backend)?;
    if allowed.into_iter().ne(1..=n as i64) { return Err(StoreError::RequestConflict); }

    let mut messages = Vec::with_capacity(n);
    for (r, (_, agent, _, _)) in requests.iter().zip(&locked) {
        messages.push(AdmitMessage::pending(agent.clone(), fresh_pending_source_key()?, r.as_ref().clone()));
    }
    let keys: Vec<_> = messages.iter().map(|m| (&m.session_id, &m.agent_id, &m.source_key)).collect();
    let keys = serde_json::to_string(&keys).map_err(StoreError::backend)?;
    if keys.len() > limit { return Err(StoreError::RequestConflict); }
    let mut insert = QueryBuilder::<MySql>::new(
        "INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake,
         config, request_id, source_principal, metadata, attachments, compaction_intent, into_model_input, input_format) "
    );
    insert.push_values(&messages, |mut out, m| {
        out.push_bind(&m.product.id).push_bind(&m.session_id).push_bind(&m.agent_id)
            .push_bind(&m.source_key).push("'user_message'").push_bind(&m.title).push_bind(&m.body)
            .push("1").push_bind(&m.config).push_bind(&m.request_id).push_bind(&m.provenance)
            .push_bind(m.metadata.as_deref()).push_bind(m.attachments.as_deref())
            .push_bind(m.compaction_intent).push_bind(m.into_model_input).push_bind(m.input_format);
    });
    if insert.build().execute(&mut *conn).await.map_err(backend)?.rows_affected() != n as u64 {
        return Err(StoreError::RequestConflict);
    }
    // Reuse delivery receipt SQL. Resolve actual auto-increment values by
    // exact scope and random source key, never by arithmetic on the first ID.
    if query(WRITE_RECEIPTS).bind(&keys).bind(&auth.id).execute(&mut *conn)
        .await.map_err(backend)?.rows_affected() != n as u64 {
        return Err(StoreError::RequestConflict);
    }
    let receipts: Vec<(i64, i64, f64, bool)> = query_as(READ_RECEIPTS).bind(&keys).bind(&auth.id)
        .fetch_all(&mut *conn).await.map_err(backend)?;
    if receipts.len() != n { return Err(StoreError::RequestConflict); }
    let mut changes = Vec::with_capacity(n);
    let mut results = Vec::with_capacity(n);
    for (i, (ordinal, arrival, received_at, runnable)) in receipts.into_iter().enumerate() {
        if ordinal != i as i64 + 1 || arrival <= 0 || !received_at.is_finite() || received_at < 0.0 {
            return Err(StoreError::RequestConflict);
        }
        let m = &messages[i];
        let previous = locked[i].2;
        let next = previous.checked_add(1).ok_or(StoreError::InconsistentState)?;
        changes.push((&m.session_id, &m.agent_id, previous, next,
            (!is_config_update(m.input_format)).then_some(received_at)));
        results.push((m.agent_id.clone(), ScheduledAdmission {
            admission: MessageAdmission::Delivered(InboxReceipt { arrival, received_at }),
            wake: runnable.then(|| WakeTarget {
                session_id: m.session_id.clone(), agent_id: m.agent_id.clone(), product_id: auth.id.clone(),
            }),
            projection: Some(ReceiptVersions::new(previous, next)?),
        }));
    }
    let changes = serde_json::to_string(&changes).map_err(StoreError::backend)?;
    if changes.len() > limit || query(PROJECT).bind(changes).bind(&auth.id)
        .execute(conn).await.map_err(backend)?.rows_affected() != n as u64 {
        return Err(StoreError::RequestConflict);
    }
    Ok(results)
}
