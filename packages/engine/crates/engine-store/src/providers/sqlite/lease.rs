use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::store::{
    LeaseClaim, LeaseGrant, LeaseStatus, LeaseToken, RunWriteGuard, StoreError,
    lease::{LEASE_SECONDS, lease_owner_rejection, validate_lease_identity},
};

use super::database::{SqliteStore, comparison_now, require_product_unarchived, require_unarchived};

/// The lease upsert, inside a transaction that has already established the
/// caller's right to claim. Returns `None` while another holder's lease is valid.
fn leased(
    transaction: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    holder: &str,
) -> Result<Option<LeaseGrant>, StoreError> {
    Ok(transaction
        .query_row(
            concat!("INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
             VALUES (?5, ?1, ?2, hex(randomblob(16)), ?3, unixepoch('subsec') + ?4)
             ON CONFLICT (product_id, session_id, agent_id) DO UPDATE SET
                 token = excluded.token, holder = excluded.holder, expires_at = excluded.expires_at
             WHERE lease.expires_at <= ", comparison_now!(), "
             RETURNING token, expires_at - ", comparison_now!()),
            params![session_id, agent_id, holder, LEASE_SECONDS, product_id],
            |row| Ok(LeaseGrant::from_parts(row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

impl SqliteStore {
    /// L-01. Claim an absent or expired lease. `None` means contention was lost.
    /// The holder identifies the node for diagnostics and does not grant authority.
    pub fn acquire_lease(
        &mut self,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> Result<Option<LeaseGrant>, StoreError> {
        validate_lease_identity(&[session_id, agent_id, holder])?;
        self.write_guarded(&RunWriteGuard::unrestricted(), |transaction| {
            let mut statement = transaction.prepare_cached(
                "SELECT product_id FROM view_agent
                 WHERE session_id = ?1 AND agent_id = ?2 LIMIT 2",
            )?;
            let mut owners = statement.query(params![session_id, agent_id])?;
            let Some(owner) = owners.next()? else {
                require_unarchived(transaction, session_id)?;
                return Err(StoreError::AgentNotFound);
            };
            let product_id: String = owner.get(0)?;
            if owners.next()?.is_some() {
                return Err(StoreError::InvalidIdentity);
            }
            require_product_unarchived(transaction, &product_id, session_id)?;
            leased(transaction, &product_id, session_id, agent_id, holder)
        })
    }

    /// L-01 under a declared product. The agent's committed `product_id` is read
    /// inside the same `BEGIN IMMEDIATE` transaction, after the archive check
    /// and before the lease upsert; on a mismatch the lease row is never
    /// touched. `product_id` is the caller's declaration, never defaulted.
    pub fn claim_lease(
        &mut self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> Result<LeaseClaim, StoreError> {
        validate_lease_identity(&[product_id, session_id, agent_id, holder])?;
        self.write_guarded(&RunWriteGuard::unrestricted(), |transaction| {
            require_product_unarchived(transaction, product_id, session_id)?;
            // BEGIN IMMEDIATE excludes every other writer, and product_id is
            // write-once at INSERT, so this read is the committed owner.
            let (owned, exists): (bool, bool) = transaction
                .prepare_cached(
                    "SELECT EXISTS (SELECT 1 FROM view_agent
                             WHERE product_id = ?3 AND session_id = ?1 AND agent_id = ?2
                               AND creation_state = 'created'),
                            EXISTS (SELECT 1 FROM view_agent
                             WHERE session_id = ?1 AND agent_id = ?2 AND creation_state = 'created')",
                )?
                .query_row(params![session_id, agent_id, product_id], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?;
            if let Some(rejected) = lease_owner_rejection(owned, exists)? {
                return Ok(rejected);
            }
            Ok(leased(transaction, product_id, session_id, agent_id, holder)?.into())
        })
    }

    /// L-02 and L-03. Extend a matching, unexpired credential from SQLite's current time.
    pub fn renew_lease(
        &mut self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        self.write_guarded(&RunWriteGuard::unrestricted(), |transaction| {
            let remaining = transaction
                .query_row(
                    concat!("UPDATE lease SET expires_at = unixepoch('subsec') + ?4
                 WHERE session_id = ?1 AND agent_id = ?2 AND token = ?3
                   AND expires_at > ", comparison_now!(), "
                   AND NOT EXISTS (SELECT 1 FROM archive_block b
                        WHERE b.session_id = lease.session_id AND b.product_id = lease.product_id)
                 RETURNING expires_at - ", comparison_now!()),
                    params![session_id, agent_id, &token.0, LEASE_SECONDS],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(LeaseStatus::from_remaining(remaining))
        })
    }

    /// Read whether the credential is still held and its remaining time in one statement.
    pub fn lease_status(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        use rusqlite::ErrorCode::{DatabaseBusy, DatabaseLocked};

        let remaining = current_lease(self.connection()?, session_id, agent_id, token)
            .map_err(|error| match error.sqlite_error_code() {
                Some(DatabaseBusy | DatabaseLocked) => StoreError::Retryable(Box::new(error)),
                _ => StoreError::backend(error),
            })?
            .map(|(remaining, _)| remaining);
        Ok(LeaseStatus::from_remaining(remaining))
    }

    /// L-05. Release only the matching credential. A handoff with a CP-09
    /// registration expires the claim and leaves the operation for its successor.
    pub fn release_lease(
        &mut self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<bool, StoreError> {
        self.write_guarded(&RunWriteGuard::unrestricted(), |tx| {
            let deleted = tx.execute(
                "DELETE FROM lease WHERE session_id = ?1 AND agent_id = ?2 AND token = ?3
                   AND compaction IS NULL",
                params![session_id, agent_id, &token.0],
            )?;
            if deleted == 1 {
                return Ok(true);
            }
            let expired = tx.execute(
                concat!("UPDATE lease SET expires_at = unixepoch('subsec')
                 WHERE session_id = ?1 AND agent_id = ?2 AND token = ?3
                   AND compaction IS NOT NULL AND expires_at > ", comparison_now!()),
                params![session_id, agent_id, &token.0],
            )?;
            Ok(expired == 1)
        })
    }

    /// L-04. Check execution authority inside the caller's write transaction.
    /// The caller holds the write lock and must return without committing when this check fails.
    /// Returns the credential's remaining seconds as this check read them: the
    /// value a commit receipt declares as its execution-right sample.
    pub fn require_lease(
        transaction: &Transaction<'_>,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<f64, StoreError> {
        Self::require_lease_product(transaction, session_id, agent_id, token)
            .map(|(_, remaining)| remaining)
    }

    /// Locate the exact live lease and return its stored product ownership
    /// with the remaining seconds the same statement read.
    pub(super) fn require_lease_product(
        transaction: &Transaction<'_>,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<(String, f64), StoreError> {
        current_lease(transaction, session_id, agent_id, token)?
            .map(|(remaining, product_id)| (product_id, remaining))
            .ok_or(StoreError::LeaseDenied)
    }
}

fn current_lease(
    connection: &Connection,
    session_id: &str,
    agent_id: &str,
    token: &LeaseToken,
) -> rusqlite::Result<Option<(f64, String)>> {
    connection
        .query_row(
            concat!("SELECT expires_at - ", comparison_now!(), ", product_id FROM lease
         WHERE session_id = ?1 AND agent_id = ?2 AND token = ?3
           AND expires_at > ", comparison_now!()),
            params![session_id, agent_id, &token.0],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
}
