use sqlx_core::{
    error::Error as SqlxError, query::query, query_as::query_as, query_builder::QueryBuilder,
    query_scalar::query_scalar, row::Row,
};
use sqlx_mysql::{MySql, MySqlConnection, MySqlDatabaseError, MySqlRow};

use crate::store::{
    LeaseClaim, LeaseGrant, LeaseStatus, LeaseStore, LeaseToken, PendingStop, StoreError,
    lease::{LEASE_SECONDS, check_lease_archive, lease_owner_rejection, validate_lease_identity},
};

use super::database::{
    Checkout, MysqlProvider, backend, comparison_now, db_now,
    read_batch::BatchRead,
};
use super::{
    run::StartRequest,
    run_state::{RunSnapshotHead, claim_head_columns, head_from_claim_row},
};

impl LeaseStore for MysqlProvider {
    async fn acquire_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> Result<Option<LeaseGrant>, StoreError> {
        validate_lease_identity(&[session_id, agent_id, holder])?;
        self.bounded(async {
            let mut conn = self.begin_locked(session_id).await?;
            let grant = acquire(&mut conn, session_id, agent_id, holder).await?;
            conn.commit().await?;
            Ok(grant)
        })
        .await
    }

    async fn renew_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        self.bounded(async {
            let mut conn = self.begin_locked(session_id).await?;
            let status = renew(&mut conn, session_id, agent_id, token).await?;
            conn.commit().await?;
            Ok(status)
        })
        .await
    }

    async fn lease_status(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        self.bounded(async {
            let Some(check) = LeaseCheck::bounded(session_id, agent_id, token) else {
                return read_status(self.checkout().await?, session_id, agent_id, &token.0).await;
            };
            self.lease_batcher.read(self, check).await
        })
        .await
    }

    async fn has_pending_stop(&self, hint: PendingStop<'_>) -> Result<bool, StoreError> {
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let pending: bool = query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM delivery_outbox AS delivery
                     JOIN view_agent AS agent
                       ON agent.product_id = delivery.product_id AND agent.session_id = delivery.session_id
                      AND agent.agent_id = delivery.target_agent
                     WHERE delivery.delivery_id_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
                       AND CAST(delivery.delivery_id AS BINARY) = CAST(? AS BINARY)
                       AND delivery.product_id = ? AND delivery.session_id = ? AND delivery.target_agent = ?
                       AND delivery.kind = 'stop_subagent'
                       AND CAST(JSON_UNQUOTE(JSON_EXTRACT(delivery.content, '$.data.hint_run_id')) AS BINARY) = CAST(? AS BINARY)
                       AND agent.run_id = ? AND agent.status = 'running'
                 )",
            ).bind(hint.delivery_id).bind(hint.delivery_id).bind(hint.product_id)
                .bind(hint.session_id).bind(hint.agent_id).bind(hint.run_id).bind(hint.run_id)
                .fetch_one(&mut *conn).await.map_err(backend)?;
            conn.finish_autocommit_read().await?;
            Ok(pending)
        }).await
    }

    async fn release_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<bool, StoreError> {
        self.bounded(async {
            let mut conn = self.begin_locked(session_id).await?;
            // L-05 permits releasing the exact credential even after expiry or archive.
            let deleted =
                query("DELETE FROM lease WHERE session_id = ? AND agent_id = ? AND token = ?")
                    .bind(session_id)
                    .bind(agent_id)
                    .bind(&token.0)
                    .execute(&mut *conn)
                    .await
                    .map_err(backend)?;
            conn.commit().await?;
            Ok(deleted.rows_affected() == 1)
        })
        .await
    }
}

pub(super) async fn lock_matching(
    conn: &mut MySqlConnection,
    session_id: &str,
    agent_id: &str,
    token: &LeaseToken,
) -> Result<bool, StoreError> {
    // Commit does not call this. Every lease writer takes the session main-row
    // lock first, and the commit guard holds that lock, so a separate lease
    // `FOR UPDATE` would only repeat it.
    // UTC_TIMESTAMP is fixed at statement start. Wait for this record before
    // issuing a statement that tests its deadline against the database clock.
    let locked = query_scalar::<_, i64>(
        "SELECT CAST(1 AS SIGNED) FROM lease
         WHERE session_id = ? AND agent_id = ? AND token = ? FOR UPDATE",
    )
    .bind(session_id)
    .bind(agent_id)
    .bind(&token.0)
    .fetch_optional(conn)
    .await
    .map_err(backend)?;
    Ok(locked.is_some())
}

pub(super) async fn lock_current(
    conn: &mut MySqlConnection,
    session_id: &str,
    agent_id: &str,
    token: &LeaseToken,
) -> Result<(), StoreError> {
    if !lock_matching(conn, session_id, agent_id, token).await? {
        return Err(StoreError::LeaseDenied);
    }
    require_current(conn, session_id, agent_id, token).await
}

/// The commit tail updated zero receipt rows. The credential is still the one
/// this transaction can see: lease writers queue on the session lock the guard
/// holds, and this read runs before that lock is released. A live match means
/// the receipt row itself was wrong; anything else is a lost lease.
pub(super) async fn classify_seal_miss(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    token: &LeaseToken,
) -> StoreError {
    match query_scalar::<_, bool>(concat!(
        "SELECT EXISTS (SELECT 1 FROM lease WHERE product_id = ? AND session_id = ? AND agent_id = ?
          AND token = ? AND expires_at > ",
        comparison_now!(),
        ")"
    ))
    .bind(product_id)
    .bind(session_id)
    .bind(agent_id)
    .bind(&token.0)
    .fetch_one(&mut *conn)
    .await
    {
        Ok(true) => StoreError::InconsistentState,
        Ok(false) => StoreError::LeaseDenied,
        Err(error) => backend(error),
    }
}

pub(super) async fn require_current(
    conn: &mut MySqlConnection,
    session_id: &str,
    agent_id: &str,
    token: &LeaseToken,
) -> Result<(), StoreError> {
    current_lease_product(conn, session_id, agent_id, token)
        .await
        .map(drop)
}

/// Resolve the declared product of the exact live credential.
pub(super) async fn current_lease_product(
    conn: &mut MySqlConnection,
    session_id: &str,
    agent_id: &str,
    token: &LeaseToken,
) -> Result<String, StoreError> {
    query_scalar(concat!(
        "SELECT product_id COLLATE utf8mb4_0900_ai_ci FROM lease
         WHERE session_id = ? AND agent_id = ? AND token = ? AND expires_at > ",
        comparison_now!()
    ))
    .bind(session_id)
    .bind(agent_id)
    .bind(&token.0)
    .fetch_optional(conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::LeaseDenied)
}

pub(super) async fn require_product_current(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    token: &LeaseToken,
) -> Result<(), StoreError> {
    let valid: bool = query_scalar(concat!(
        "SELECT EXISTS (SELECT 1 FROM lease WHERE product_id = ? AND session_id = ? AND agent_id = ?
          AND token = ? AND expires_at > ",
        comparison_now!(),
        ")"
    ))
    .bind(product_id)
    .bind(session_id)
    .bind(agent_id)
    .bind(&token.0)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    if !valid {
        return Err(StoreError::LeaseDenied);
    }
    Ok(())
}

pub(super) async fn release_current(
    conn: &mut MySqlConnection,
    session_id: &str,
    agent_id: &str,
    token: &LeaseToken,
) -> Result<(), StoreError> {
    let deleted = query(concat!(
        "DELETE FROM lease WHERE session_id = ? AND agent_id = ? AND token = ? AND expires_at > ",
        comparison_now!()
    ))
    .bind(session_id)
    .bind(agent_id)
    .bind(&token.0)
    .execute(conn)
    .await
    .map_err(backend)?;
    if deleted.rows_affected() != 1 {
        return Err(StoreError::LeaseDenied);
    }
    Ok(())
}

// Both entry points check the product and lock the lease before any write.
macro_rules! claim_sql {
    ($columns:expr, $join:expr, $lock:literal) => { concat!(
        "SELECT /*+ JOIN_FIXED_ORDER() */
                EXISTS (SELECT 1 FROM archive_block WHERE product_id = ? AND session_id = ?) AS archived,
                owner.agent_id IS NOT NULL AS owned,
                EXISTS (SELECT 1 FROM view_agent other
                    WHERE other.session_id = ? AND other.agent_id = ? AND other.creation_state = 'created') AS agent_exists,
                l.expires_at <= ", comparison_now!(), " AS expired,
                CAST(CASE WHEN l.expires_at > ", comparison_now!(),
                " THEN NULL ELSE HEX(RANDOM_BYTES(16)) END AS CHAR CHARACTER SET utf8mb4)
                 COLLATE utf8mb4_0900_ai_ci AS claim_token",
        $columns,
        " FROM (SELECT 1) AS target
         LEFT JOIN lease AS l ON l.product_id = ? AND l.session_id = ? AND l.agent_id = ?
         LEFT JOIN view_agent AS owner ON owner.product_id = ? AND owner.session_id = ? AND owner.agent_id = ?
            AND owner.creation_state = 'created'",
        $join, " FOR UPDATE OF l", $lock, " NOWAIT"
    ) };
}

async fn read_claim(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    sql: &str,
) -> Result<MySqlRow, StoreError> {
    query(sql)
        .bind(product_id)
        .bind(session_id)
        .bind(session_id)
        .bind(agent_id)
        .bind(product_id)
        .bind(session_id)
        .bind(agent_id)
        .bind(product_id)
        .bind(session_id)
        .bind(agent_id)
        .fetch_one(conn)
        .await
        .map_err(backend)
}

async fn grant_claim(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    holder: &str,
    row: &MySqlRow,
) -> Result<LeaseClaim, StoreError> {
    check_lease_archive(row.try_get("archived").map_err(backend)?)?;
    let owned = row.try_get("owned").map_err(backend)?;
    let exists = row.try_get("agent_exists").map_err(backend)?;
    if let Some(rejected) = lease_owner_rejection(owned, exists)? {
        return Ok(rejected);
    }
    let expired = row.try_get("expired").map_err(backend)?;
    let token = row.try_get("claim_token").map_err(backend)?;
    Ok(upsert(
        conn, product_id, session_id, agent_id, holder, expired, token,
    )
    .await?
    .into())
}

pub(super) async fn claim(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    holder: &str,
) -> Result<LeaseClaim, StoreError> {
    let row = read_claim(conn, product_id, session_id, agent_id, claim_sql!("", "", "")).await?;
    grant_claim(conn, product_id, session_id, agent_id, holder, &row).await
}

pub(super) enum RunClaim {
    Granted(LeaseGrant, Box<RunSnapshotHead>),
    Busy,
    ProductMismatch,
}

pub(super) async fn claim_with_head(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    holder: &str,
) -> Result<RunClaim, StoreError> {
    // Run data is joined only for a claimable lease. The caller holds the
    // session fence and NOWAIT prevents the clock sample from preceding a row wait.
    let row = read_claim(conn, product_id, session_id, agent_id, claim_sql!(
        concat!(", ", claim_head_columns!()),
        concat!(" LEFT JOIN view_agent AS a ON a.product_id = owner.product_id
            AND a.session_id = owner.session_id AND a.agent_id = owner.agent_id
            AND (l.expires_at IS NULL OR l.expires_at <= ", comparison_now!(), ")"),
        ", a"
    )).await?;
    Ok(match grant_claim(conn, product_id, session_id, agent_id, holder, &row).await? {
        LeaseClaim::Granted(grant) => RunClaim::Granted(grant, Box::new(head_from_claim_row(row)?)),
        LeaseClaim::Busy => RunClaim::Busy,
        LeaseClaim::ProductMismatch => RunClaim::ProductMismatch,
    })
}

macro_rules! start_targets {
    ($columns:literal) => {
        concat!(
            "JSON_TABLE(?, '$[*]' COLUMNS (
                ordinal FOR ORDINALITY,
                session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
                agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR",
            $columns,
            ")) AS r"
        )
    };
}

/// First operation in a fresh write transaction. The caller retains all fences
/// through startup and rolls back the group on any error before retrying singly.
pub(super) async fn lock_starts(
    conn: &mut MySqlConnection,
    requests: &[&StartRequest],
) -> Result<Vec<(LeaseGrant, RunSnapshotHead)>, StoreError> {
    let first = requests.first().ok_or(StoreError::RequestConflict)?;
    if requests.iter().any(|r| r.product_id != first.product_id)
        || requests
            .windows(2)
            .any(|pair| pair[0].session_id >= pair[1].session_id)
    {
        return Err(StoreError::RequestConflict);
    }
    let mut targets = Vec::with_capacity(requests.len());
    for r in requests {
        validate_lease_identity(&[
            &r.product_id,
            &r.session_id,
            &r.agent_id,
            &r.proposed_run_id,
            &r.holder,
        ])
        .map_err(|_| StoreError::RequestConflict)?;
        targets.push((r.session_id.as_str(), r.agent_id.as_str()));
    }
    let targets = serde_json::to_string(&targets).map_err(StoreError::backend)?;

    let locked = query_scalar::<MySql, i64>(concat!(
        "SELECT CAST(r.ordinal AS SIGNED) FROM ",
        start_targets!(""),
        " STRAIGHT_JOIN view_agent AS a FORCE INDEX (view_agent_session_fence)
            ON a.main_session_id = r.session_id AND a.product_id = ?
            AND a.creation_state = 'created'
          ORDER BY r.ordinal FOR UPDATE OF a NOWAIT"
    ))
    .bind(&targets)
    .bind(&first.product_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(start_lock_error)?;
    if locked.len() != requests.len() {
        return Err(StoreError::RequestConflict);
    }

    // Read the history and absent lease after locking. All writers of these
    // facts take the same session fence, including writers of a new lease row.
    let rows = query(concat!(
        "SELECT CAST(r.ordinal AS SIGNED) AS ordinal,
                CAST(HEX(RANDOM_BYTES(16)) AS CHAR CHARACTER SET utf8mb4)
                    COLLATE utf8mb4_0900_ai_ci AS claim_token, ",
        claim_head_columns!(),
        " FROM ",
        start_targets!(""),
        " STRAIGHT_JOIN view_agent AS a FORCE INDEX (PRIMARY)
            ON a.product_id = ? AND a.session_id = r.session_id AND a.agent_id = r.agent_id
          WHERE a.creation_state = 'created' AND a.status = 'idle' AND a.run_id IS NULL
            AND a.step = 0 AND a.blocks IS NULL AND a.config IS NULL AND a.config_seq = 0
            AND ((a.parent_agent_id IS NULL AND a.journal_head = 1 AND a.folded_through = 1
                  AND NOT EXISTS (SELECT 1 FROM run_identity AS h
                      WHERE h.product_id = a.product_id AND h.session_id = a.session_id))
              OR (a.parent_agent_id IS NOT NULL AND a.folded_through > 1
                  AND a.first_round_started_at IS NULL AND a.dispatch_run IS NOT NULL))
            AND a.open_model_seq IS NULL AND a.started_at IS NULL AND a.last_outcome IS NULL
            AND a.last_completed IS NULL AND a.last_step_end_seq IS NULL
            AND a.step_recovery IS NULL AND a.rewind_seq IS NULL
            AND NOT EXISTS (SELECT 1 FROM archive_block AS b
                WHERE b.product_id = a.product_id AND b.session_id = a.session_id)
            AND NOT EXISTS (SELECT 1 FROM lease AS l
                WHERE l.product_id = a.product_id AND l.session_id = a.session_id AND l.agent_id = a.agent_id)
            AND NOT EXISTS (SELECT 1 FROM view_context AS c
                WHERE c.product_id = a.product_id AND c.session_id = a.session_id AND c.agent_id = a.agent_id)
          ORDER BY r.ordinal FOR UPDATE OF a NOWAIT"
    ))
    .bind(&targets)
    .bind(&first.product_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(start_lock_error)?;
    if rows.len() != requests.len() {
        return Err(StoreError::RequestConflict);
    }

    let mut claimed = Vec::with_capacity(rows.len());
    for (index, row) in rows.into_iter().enumerate() {
        if row.try_get::<i64, _>("ordinal").map_err(backend)? != (index + 1) as i64 {
            return Err(StoreError::InconsistentState);
        }
        // The ordinary head also checks tool state. The query above rejects
        // archived context too, which is outside the ordinary active snapshot.
        if !row
            .try_get::<bool, _>("intake_empty_snapshot")
            .map_err(backend)?
        {
            return Err(StoreError::RequestConflict);
        }
        let token = row.try_get("claim_token").map_err(backend)?;
        let head = head_from_claim_row(row)?;
        claimed.push((LeaseGrant::from_parts(token, LEASE_SECONDS as f64), head));
    }

    Ok(claimed)
}

/// Fences are already held. Only reserve credentials after every input has
/// been admitted and the complete batch is known to fit the statement budget.
pub(super) async fn install_start_leases(
    conn: &mut MySqlConnection,
    requests: &[&StartRequest],
    grants: &mut [LeaseGrant],
) -> Result<(), StoreError> {
    if grants.len() != requests.len() || grants.is_empty() {
        return Err(StoreError::InconsistentState);
    }
    let inserted = {
        let mut insert = QueryBuilder::<MySql>::new(
            "INSERT INTO lease (token, holder, expires_at, product_id, session_id, agent_id) ",
        );
        insert.push_values(requests.iter().zip(grants.iter()), |mut row, (r, grant)| {
            row.push_bind(&grant.token.0)
                .push_bind(&r.holder)
                .push(db_now!())
                .push_unseparated(" + ")
                .push_bind_unseparated(LEASE_SECONDS)
                .push_bind(&r.product_id)
                .push_bind(&r.session_id)
                .push_bind(&r.agent_id);
        });
        insert.build().execute(&mut *conn).await.map_err(backend)?
    };
    if inserted.rows_affected() != requests.len() as u64 {
        return Err(StoreError::InconsistentState);
    }

    #[cfg(feature = "database-contract-tests")]
    {
        // Match the single claim's readback with the comparison-only offset.
        let credentials: Vec<_> = requests
            .iter()
            .zip(grants.iter())
            .map(|(r, grant)| (&r.session_id, &r.agent_id, &grant.token.0))
            .collect();
        let remaining = query_scalar::<_, Option<f64>>(LeaseCheck::SQL)
            .bind(serde_json::to_string(&credentials).map_err(StoreError::backend)?)
            .fetch_all(&mut *conn)
            .await
            .map_err(backend)?;
        if remaining.len() != grants.len() {
            return Err(StoreError::InconsistentState);
        }
        for (grant, remaining) in grants.iter_mut().zip(remaining) {
            grant.remaining_seconds = remaining.ok_or(StoreError::InconsistentState)?;
        }
    }
    Ok(())
}

fn start_lock_error(error: SqlxError) -> StoreError {
    if let SqlxError::Database(database) = &error
        && database
            .try_downcast_ref::<MySqlDatabaseError>()
            .is_some_and(|e| e.number() == 3572)
    {
        return StoreError::RequestConflict;
    }
    backend(error)
}

/// Sample the database clock after startup writes, with the session fences
/// still held. Any missing or expired credential rejects the transaction.
pub(super) async fn check_starts(
    conn: &mut MySqlConnection,
    requests: &[&StartRequest],
    grants: &[LeaseGrant],
) -> Result<Vec<(f64, f64, bool)>, StoreError> {
    if requests.len() != grants.len() {
        return Err(StoreError::InconsistentState);
    }
    let Some(first) = requests.first() else {
        return Ok(Vec::new());
    };
    if requests.iter().any(|r| r.product_id != first.product_id) {
        return Err(StoreError::RequestConflict);
    }
    let targets: Vec<_> = requests
        .iter()
        .zip(grants)
        .map(|(r, grant)| (&r.session_id, &r.agent_id, &grant.token.0))
        .collect();
    let targets = serde_json::to_string(&targets).map_err(StoreError::backend)?;
    let rows: Vec<(i64, bool, f64, Option<f64>, bool)> = query_as(concat!(
        "SELECT CAST(r.ordinal AS SIGNED), COALESCE(l.expires_at > ", comparison_now!(),
        " AND a.agent_id IS NOT NULL, FALSE)",
        ", ", db_now!(), ", a.started_at, COALESCE(",
        crate::store::run::empty_archive_directory_sql!(), ", FALSE) FROM ",
        start_targets!(", token LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR"),
        " LEFT JOIN lease AS l FORCE INDEX (PRIMARY)
            ON l.product_id = ? AND l.session_id = r.session_id AND l.agent_id = r.agent_id AND l.token = r.token
          LEFT JOIN view_agent AS a FORCE INDEX (PRIMARY)
            ON a.product_id = l.product_id AND a.session_id = l.session_id AND a.agent_id = l.agent_id
          ORDER BY r.ordinal"
    ))
    .bind(targets)
    .bind(&first.product_id)
    .fetch_all(conn)
    .await
    .map_err(backend)?;
    if rows.len() != requests.len() {
        return Err(StoreError::InconsistentState);
    }
    rows.into_iter()
        .enumerate()
        .map(|(index, (ordinal, held, now, started_at, empty))| {
            if ordinal != (index + 1) as i64 {
                return Err(StoreError::InconsistentState);
            }
            if !held {
                return Err(StoreError::LeaseDenied);
            }
            crate::store::run::sample_clock(now, started_at).map(|(now, elapsed)| (now, elapsed, empty))
        })
        .collect()
}

/// The compatibility entry point can only name a uniquely identified agent.
async fn acquire(
    conn: &mut MySqlConnection,
    session_id: &str,
    agent_id: &str,
    holder: &str,
) -> Result<Option<LeaseGrant>, StoreError> {
    let owners: Vec<String> = query_scalar(
        "SELECT product_id COLLATE utf8mb4_0900_ai_ci FROM view_agent
         WHERE session_id = ? AND agent_id = ? LIMIT 2",
    )
    .bind(session_id)
    .bind(agent_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend)?;
    let product_id = match owners.as_slice() {
        [product_id] => product_id,
        [] => {
            super::database::require_unarchived(conn, session_id).await?;
            return Err(StoreError::AgentNotFound);
        }
        _ => return Err(StoreError::InvalidIdentity),
    };
    let (archived, expired, token): (bool, Option<bool>, Option<String>) = query_as(concat!(
        "SELECT EXISTS (SELECT 1 FROM archive_block WHERE product_id = ? AND session_id = ?),
                l.expires_at <= ",
        comparison_now!(),
        ", CAST(CASE WHEN l.expires_at > ",
        comparison_now!(),
        " THEN NULL ELSE HEX(RANDOM_BYTES(16)) END AS CHAR CHARACTER SET utf8mb4)
                 COLLATE utf8mb4_0900_ai_ci
         FROM (SELECT 1) AS target
         LEFT JOIN lease AS l ON l.product_id = ? AND l.session_id = ? AND l.agent_id = ?
         FOR UPDATE OF l NOWAIT"
    ))
    .bind(product_id)
    .bind(session_id)
    .bind(product_id)
    .bind(session_id)
    .bind(agent_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(backend)?;
    check_lease_archive(archived)?;
    upsert(
        conn, product_id, session_id, agent_id, holder, expired, token,
    )
    .await
}

/// Phase two shared by both entry points: insert or replace the lease row the
/// locked read has already decided is claimable.
async fn upsert(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    holder: &str,
    expired: Option<bool>,
    token: Option<String>,
) -> Result<Option<LeaseGrant>, StoreError> {
    if expired == Some(false) {
        return Ok(None);
    }
    let token = token.ok_or(StoreError::InconsistentState)?;
    // The session lock protects even the absent row. The explicit read decides
    // which write is legal, independently of MySQL's FOUND_ROWS capability.
    match expired {
        None => {
            query(concat!(
                "INSERT INTO lease (token, holder, expires_at, product_id, session_id, agent_id)
                 VALUES (?, ?, ",
                db_now!(),
                " + ?, ?, ?, ?)"
            ))
            .bind(&token)
            .bind(holder)
            .bind(LEASE_SECONDS)
            .bind(product_id)
            .bind(session_id)
            .bind(agent_id)
            .execute(&mut *conn)
            .await
            .map_err(backend)?;
        }
        Some(_) => {
            query(concat!(
                "UPDATE lease SET token = ?, holder = ?, expires_at = ",
                db_now!(),
                " + ? WHERE product_id = ? AND session_id = ? AND agent_id = ?"
            ))
            .bind(&token)
            .bind(holder)
            .bind(LEASE_SECONDS)
            .bind(product_id)
            .bind(session_id)
            .bind(agent_id)
            .execute(&mut *conn)
            .await
            .map_err(backend)?;
        }
    }
    let remaining_seconds = new_lease_remaining(conn, session_id, agent_id, &token).await?;
    Ok(Some(LeaseGrant::from_parts(token, remaining_seconds)))
}

async fn renew(
    conn: &mut MySqlConnection,
    session_id: &str,
    agent_id: &str,
    token: &LeaseToken,
) -> Result<LeaseStatus, StoreError> {
    if !lock_matching(conn, session_id, agent_id, token).await? {
        return Ok(LeaseStatus::Lost);
    }
    let updated = query(concat!(
        "UPDATE lease SET expires_at = ",
        db_now!(),
        " + ? WHERE session_id = ? AND agent_id = ? AND token = ? AND expires_at > ",
        comparison_now!(),
        " AND NOT EXISTS (SELECT 1 FROM archive_block AS b
                            WHERE b.product_id = lease.product_id AND b.session_id = lease.session_id)"
    ))
    .bind(LEASE_SECONDS)
    .bind(session_id)
    .bind(agent_id)
    .bind(&token.0)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    // SQLx requests FOUND_ROWS, so this counts matches even within one clock tick.
    if updated.rows_affected() != 1 {
        return Ok(LeaseStatus::Lost);
    }
    let remaining = new_lease_remaining(conn, session_id, agent_id, &token.0).await?;
    Ok(LeaseStatus::from_remaining(Some(remaining)))
}

pub(super) use crate::store::lease::LeaseCheck;

impl BatchRead for LeaseCheck {
    type Output = LeaseStatus;
    // The credential key is unique. The left join returns one row per
    // request even if its credential was replaced or never existed.
    const SQL: &'static str = concat!(
        "SELECT matched.expires_at - ", comparison_now!(),
        " FROM JSON_TABLE(?, '$[*]' COLUMNS (
            ordinal FOR ORDINALITY,
            session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
            agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
            token LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR
        )) AS requested
        LEFT JOIN lease AS matched ON matched.session_id = requested.session_id
            AND matched.agent_id = requested.agent_id AND matched.token = requested.token
        ORDER BY requested.ordinal"
    );

    fn execution_session(&self) -> Option<&str> { self.session() }

    async fn read_one(self, conn: Checkout) -> Result<LeaseStatus, StoreError> {
        let Self(session_id, agent_id, token) = self;
        read_status(conn, &session_id, &agent_id, &token).await
    }

    async fn read_batch(mut conn: Checkout, json: String) -> Result<Vec<LeaseStatus>, StoreError> {
        let remaining = query_scalar::<_, Option<f64>>(Self::SQL)
        .bind(json)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend)?;
        conn.finish_autocommit_read().await?;
        Ok(remaining.into_iter().map(LeaseStatus::from_positive_remaining).collect())
    }
}

async fn read_status(
    mut conn: Checkout,
    session_id: &str,
    agent_id: &str,
    token: &str,
) -> Result<LeaseStatus, StoreError> {
    let remaining = remaining_time(&mut conn, session_id, agent_id, token).await?;
    conn.finish_autocommit_read().await?;
    Ok(LeaseStatus::from_positive_remaining(remaining))
}

async fn remaining_time(
    conn: &mut MySqlConnection,
    session_id: &str,
    agent_id: &str,
    token: &str,
) -> Result<Option<f64>, StoreError> {
    query_scalar(concat!(
        "SELECT expires_at - ", comparison_now!(),
        " FROM lease WHERE session_id = ? AND agent_id = ? AND token = ?",
    ))
    .bind(session_id)
    .bind(agent_id)
    .bind(token)
    .fetch_optional(conn)
    .await
    .map_err(backend)
}

async fn new_lease_remaining(
    _conn: &mut MySqlConnection,
    _session_id: &str,
    _agent_id: &str,
    _token: &str,
) -> Result<f64, StoreError> {
    // Production knows the TTL written in the same locked transaction.
    // Contract tests read it back to account for the comparison-only offset.
    #[cfg(feature = "database-contract-tests")]
    {
        remaining_time(_conn, _session_id, _agent_id, _token).await?
            .ok_or(StoreError::InconsistentState)
    }
    #[cfg(not(feature = "database-contract-tests"))]
    Ok(LEASE_SECONDS as f64)
}

#[cfg(all(test, feature = "database-contract-tests"))]
mod tests {
    use std::{env, num::NonZeroU32, time::Duration};

    use sqlx_core::connection::{ConnectOptions, Connection};
    use sqlx_mysql::MySqlConnectOptions;

    use super::*;
    use crate::store::RunClaimStore;

    #[tokio::test]
    async fn same_local_ids_have_independent_mysql_leases() {
        let options = env::var("ANYWHERE_TEST_MYSQL_URL")
            .expect("requires an isolated MySQL fixture")
            .parse::<MySqlConnectOptions>()
            .unwrap()
            .disable_statement_logging();
        let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
        let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))")
            .fetch_one(&mut admin)
            .await
            .unwrap();
        assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
        let database = format!("lease_isolation_{suffix}");
        query(&format!("CREATE DATABASE {database}"))
            .execute(&mut admin)
            .await
            .unwrap();
        let result = tokio::spawn(check_isolation(options.database(&database))).await;
        query(&format!("DROP DATABASE {database}"))
            .execute(&mut admin)
            .await
            .unwrap();
        result.unwrap();
    }

    async fn check_isolation(options: MySqlConnectOptions) {
        let provider =
            MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
                .await
                .unwrap();
        provider.initialize_schema().await.unwrap();
        let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
        query(
            "INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                                     folded_through, journal_head, rev, agent_rev, inbox_rev)
             VALUES ('one', 'session', 'agent', 'created', 'idle', 1, 1, 1, 1, 0),
                    ('two', 'session', 'agent', 'created', 'idle', 1, 1, 1, 1, 0)",
        )
        .execute(&mut inspect)
        .await
        .unwrap();

        assert!(matches!(
            provider.acquire_lease("session", "agent", "legacy").await,
            Err(StoreError::InvalidIdentity)
        ));
        assert!(matches!(
            provider
                .claim_lease("foreign", "session", "agent", "node")
                .await
                .unwrap(),
            LeaseClaim::ProductMismatch
        ));
        let LeaseClaim::Granted(one) = provider
            .claim_lease("one", "session", "agent", "node")
            .await
            .unwrap()
        else {
            panic!("first product must acquire its own lease");
        };
        let LeaseClaim::Granted(two) = provider
            .claim_lease("two", "session", "agent", "node")
            .await
            .unwrap()
        else {
            panic!("second product must acquire its own lease");
        };
        assert_ne!(one.token, two.token);
        assert_eq!(
            current_lease_product(&mut inspect, "session", "agent", &one.token)
                .await
                .unwrap(),
            "one"
        );
        assert!(matches!(
            require_product_current(&mut inspect, "two", "session", "agent", &one.token).await,
            Err(StoreError::LeaseDenied)
        ));
        assert!(
            provider
                .release_lease("session", "agent", &one.token)
                .await
                .unwrap()
        );
        assert_eq!(
            provider
                .lease_status("session", "agent", &one.token)
                .await
                .unwrap(),
            LeaseStatus::Lost
        );
        query(
            "INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
             VALUES ('one', 'session', 'agent', 1)",
        )
        .execute(&mut inspect)
        .await
        .unwrap();
        assert!(matches!(
            provider
                .claim_lease("one", "session", "agent", "node")
                .await,
            Err(StoreError::SessionArchived)
        ));
        assert!(matches!(
            provider
                .renew_lease("session", "agent", &two.token)
                .await
                .unwrap(),
            LeaseStatus::Held { .. }
        ));
    }
}
