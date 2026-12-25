use std::{fmt, future::Future};

use super::{LeaseClaim, StoreError, valid_identifier};

pub(crate) const LEASE_SECONDS: i64 = 30;

pub(crate) fn validate_lease_identity(identifiers: &[&str]) -> Result<(), StoreError> {
    if identifiers.iter().copied().all(valid_identifier) {
        Ok(())
    } else {
        Err(StoreError::InvalidIdentity)
    }
}

pub(crate) fn check_lease_archive(archived: bool) -> Result<(), StoreError> {
    if archived {
        Err(StoreError::SessionArchived)
    } else {
        Ok(())
    }
}

/// `None` permits the claim to proceed for the declared product.
pub(crate) fn lease_owner_rejection(
    owned: bool,
    exists: bool,
) -> Result<Option<LeaseClaim>, StoreError> {
    match (owned, exists) {
        (true, _) => Ok(None),
        (false, true) => Ok(Some(LeaseClaim::ProductMismatch)),
        (false, false) => Err(StoreError::AgentNotFound),
    }
}

// Purpose labels for `lease_status` reads (commit-round-trips step 0.4).
// A read either confirms authority immediately before an external dispatch
// that a fresh commit receipt could cover (`receipt_coverable`), or stands on
// its own with no adjacent commit to borrow from (`independent`). The label
// rides the existing benchmark trace; it never changes the read itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaseReadPurpose {
    /// Dispatch confirmation a commit receipt's authority sample may replace.
    ReceiptCoverable,
    /// A read with no adjacent commit of this Run to cover it.
    Independent,
}

// The purpose a caller declares for its `lease_status` reads. A scope is
// task-local and synchronous: enter it around one dispatch confirmation (or
// one background watcher), and every lease read that starts inside it is
// counted under that purpose by the trace observer. Reads outside any scope
// are independent by definition. The label never changes the read itself.
tokio::task_local! {
    static LEASE_READ_PURPOSE: LeaseReadPurpose;
}

/// Run `body` with every `lease_status` read it starts labeled `purpose`.
pub fn lease_read_scope<T>(purpose: LeaseReadPurpose, body: impl FnOnce() -> T) -> T {
    LEASE_READ_PURPOSE.sync_scope(purpose, body)
}

/// The purpose declared for reads starting on this task, if any.
pub fn current_lease_read_purpose() -> Option<LeaseReadPurpose> {
    LEASE_READ_PURPOSE.try_with(|purpose| *purpose).ok()
}

/// Opaque execution credential. It belongs only in the lease table and memory.
#[derive(Clone, PartialEq, Eq)]
pub struct LeaseToken(pub(crate) String);

impl LeaseToken {
    /// Reconstruct a credential read from an isolated test database when the
    /// contract test drives the lease owner as an external process.
    #[cfg(feature = "database-contract-tests")]
    #[doc(hidden)]
    pub fn from_test_database(token: String) -> Self {
        Self(token)
    }

    /// Identifies a volatile observation owner without exporting the SQL credential.
    /// This hash cannot be used as a lease or to confirm authority.
    pub fn observation_owner(&self) -> String {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(b"anywhere-engine/live-owner/v1\0");
        hash.update(self.0.as_bytes());
        format!("{:x}", hash.finalize())
    }
}

impl fmt::Debug for LeaseToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LeaseToken([redacted])")
    }
}

#[derive(Debug)]
pub struct LeaseGrant {
    pub token: LeaseToken,
    /// Time remaining as reported by the provider in the acquisition statement.
    pub remaining_seconds: f64,
}

impl LeaseGrant {
    pub(crate) fn from_parts(token: String, remaining_seconds: f64) -> Self {
        Self {
            token: LeaseToken(token),
            remaining_seconds,
        }
    }
}

/// The database's decision for a credential, separate from storage failure.
#[derive(Clone, Copy, Debug, PartialEq)]
#[must_use]
pub enum LeaseStatus {
    Held { remaining_seconds: f64 },
    Lost,
}

/// One independently fenced read. Bound the queued payload on both network
/// stores; exceptional identifiers keep the provider's ordinary point lookup.
#[derive(serde::Serialize)]
pub(crate) struct LeaseCheck(pub(crate) String, pub(crate) String, pub(crate) String);

impl LeaseCheck {
    pub(crate) fn bounded(session: &str, agent: &str, token: &LeaseToken) -> Option<Self> {
        [session, agent, &token.0]
            .iter()
            .all(|id| id.len() <= super::read_batch::MAX_IDENTIFIER_BYTES && !id.contains('\0'))
            .then(|| Self(session.into(), agent.into(), token.0.clone()))
    }

    pub(crate) fn session(&self) -> Option<&str> {
        Some(&self.0)
    }
}

impl LeaseStatus {
    /// For a read that reports the remaining time even for an expired row.
    pub(crate) fn from_positive_remaining(remaining: Option<f64>) -> Self {
        Self::from_remaining(remaining.filter(|remaining| *remaining > 0.0))
    }

    pub(crate) fn from_remaining(remaining: Option<f64>) -> Self {
        match remaining {
            Some(remaining_seconds) => Self::Held { remaining_seconds },
            None => Self::Lost,
        }
    }
}

/// Coordinates of a durable stop delivery offered as an advisory Run hint.
#[derive(Clone, Copy)]
pub struct PendingStop<'a> {
    pub product_id: &'a str,
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub run_id: &'a str,
    pub delivery_id: &'a str,
}

/// Ordinary execution leases. All changes depend on the provider's database clock.
pub trait LeaseStore: Send + Sync {
    fn acquire_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> impl Future<Output = Result<Option<LeaseGrant>, StoreError>> + Send;

    fn renew_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> impl Future<Output = Result<LeaseStatus, StoreError>> + Send;

    fn lease_status(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> impl Future<Output = Result<LeaseStatus, StoreError>> + Send;

    fn has_pending_stop(
        &self,
        _hint: PendingStop<'_>,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send {
        async { Ok(false) }
    }

    fn release_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;
}
