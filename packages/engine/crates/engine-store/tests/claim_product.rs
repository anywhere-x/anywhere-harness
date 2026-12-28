// @proves L-01 MB-01
// @scenario wake-decision@43beb1696f54a838
//! A claim names the product it believes the agent belongs to. The Store checks
//! that against the agent's committed row inside the claim transaction, before
//! any lease write. This contract runs against every provider: with no lease,
//! with a valid lease and with an expired lease, a wrong product leaves the
//! lease row exactly as it was, and the owning product is granted only when the
//! lease is actually claimable.
#[cfg(feature = "database-contract-tests")]
#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::time::{SystemTime, UNIX_EPOCH};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ArchiveError, ArchiveSession, ArchiveStore, ClaimedRun, CreateSessionWithBackground, CreationBackground,
        LeaseClaim, NewSession, ProductSource, RunClaimStore, RunWriteGuard, SessionAdmission, StoreError,
    },
};
use rusqlite::OptionalExtension;

const OWNER: &str = "claim-product-fixture";
const OTHER: &str = "other-product";
const SESSION: &str = "claim-product-session";
const AGENT: &str = "m";
const RUN: &str = "claim-product-run";

/// The lease row as stored, compared field by field across a rejected claim.
#[derive(Clone, Debug, PartialEq)]
struct LeaseRow {
    token: String,
    holder: String,
    expires_at: f64,
}

/// The lease state the fixture installs before each scenario.
#[derive(Clone, Copy, Debug, PartialEq)]
enum LeaseState {
    Absent,
    /// Expires far in the future: another holder's valid credential.
    Valid,
    /// Expired long ago: claimable by whoever is allowed.
    Expired,
}

impl LeaseState {
    fn expires_at(self) -> Option<f64> {
        match self {
            LeaseState::Absent => None,
            LeaseState::Valid => Some(now() + 3600.0),
            LeaseState::Expired => Some(now() - 3600.0),
        }
    }
}

fn now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs_f64()
}

/// Per-provider setup and inspection. `reset` installs the agent under `OWNER`
/// and the lease for `state`; `lease_row` reads the stored lease row back.
/// `install_products` seeds both products with the auth/key versions the real
/// admission entry verifies; `lease_count` reads the lease table size;
/// `lease_row_for` reads one agent's lease by session ID; `purge` removes every
/// hand-written trace of the fixture session so the real admission entry can
/// create it from scratch.
trait Fixture {
    async fn reset(&mut self, state: LeaseState);
    async fn lease_row(&mut self) -> Option<LeaseRow>;
    async fn install_products(&mut self);
    async fn lease_count(&mut self) -> i64;
    async fn lease_row_for(&mut self, session: &str) -> Option<LeaseRow>;
    async fn purge(&mut self);
}

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: OWNER,
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

/// Products as the real admission and archive entries verify them.
fn products_sql(product_upsert: &str) -> String {
    format!(
        "INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version, product_key_version)
         VALUES ('{OWNER}', 'owner', 'synthetic', '2026-01-01T00:00:00Z', 1, 1),
                ('{OTHER}', 'other', 'synthetic', '2026-01-01T00:00:00Z', 1, 1)
         {product_upsert};",
    )
}

/// Remove every hand-written trace of the fixture session. The real admission
/// entry then creates it from scratch with its own journal facts.
fn purge_sql() -> String {
    format!(
        "DELETE FROM lease WHERE product_id = '{OWNER}' AND session_id = '{SESSION}';
         DELETE FROM inbox WHERE product_id = '{OWNER}' AND session_id = '{SESSION}';
         DELETE FROM archive_block WHERE product_id = '{OWNER}' AND session_id = '{SESSION}';
         DELETE FROM view_agent WHERE product_id = '{OWNER}' AND session_id = '{SESSION}';
         DELETE FROM journal WHERE product_id = '{OWNER}' AND session_id = '{SESSION}';",
    )
}

/// Archive precedence for a claim (L-01, S-05 archive gate). The session is
/// created through the real admission entry and archived through the real
/// archive entry under the owning product. A claim under that product is refused
/// as archived. A foreign product has no agent at those coordinates, and neither
/// refusal creates a lease.
async fn archived_contract<S>(store: &S, fixture: &mut impl Fixture)
where
    S: RunClaimStore + ArchiveStore + CreateSessionWithBackground,
{
    fixture.install_products().await;
    fixture.purge().await;
    // The real admission entry creates the session under the owning product and
    // assigns its ID; the claim and archive calls below use that ID.
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession { product: PRODUCT, request_id: "claim-product-create", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fixture should create a session");
    };
    assert!(!session.is_empty() && session != SESSION, "the Store assigns a fresh session ID");

    // Before archiving, the owning product claims normally and holds a lease.
    let LeaseClaim::Granted(grant) = store.claim_lease(OWNER, &session, AGENT, "early-node").await.unwrap() else {
        panic!("the owning product claims an unarchived session");
    };
    assert_eq!(fixture.lease_count().await, 1);
    // Before archiving, a foreign product is still refused as a product
    // mismatch, not as archived: the archive gate has nothing to say yet.
    assert!(
        matches!(store.claim_lease(OTHER, &session, AGENT, "early-node").await, Ok(LeaseClaim::ProductMismatch)),
        "before archiving the refusal is the product mismatch"
    );

    // The archive entry is authorized by product: to a foreign product the
    // session is invisible, so it cannot be archived. The archive below only
    // happens because the owning product asked for it.
    let foreign = ProductSource { product_id: OTHER, ..PRODUCT };
    let refused = store
        .archive_current(
            ArchiveSession {
                target: anywhere_engine_store::store::ArchiveTarget { product: foreign, session_id: &session },
                retention_seconds: 60.0,
                close_active: true,
                holder: "archive-node",
            },
            "claim-product-foreign-archive",
        )
        .await;
    assert!(
        matches!(refused, Err(ArchiveError::SessionNotFound)),
        "a foreign product must not see the session to archive: {refused:?}"
    );
    // The refused archive changed nothing: the early lease is still there.
    assert!(fixture.lease_row_for(&session).await.is_some(), "a refused archive leaves the lease alone");

    store
        .archive_current(
            ArchiveSession {
                target: anywhere_engine_store::store::ArchiveTarget { product: PRODUCT, session_id: &session },
                retention_seconds: 60.0,
                close_active: true,
                holder: "archive-node",
            },
            "claim-product-owner-archive",
        )
        .await
        .unwrap();
    let after_archive = fixture.lease_count().await;
    let _ = grant;
    // `close_active` closed the early Run and released its lease with the archive.
    assert_eq!(after_archive, 0, "archiving with close_active releases the lease in the same transaction");

    let owner_claim = store.claim_lease(OWNER, &session, AGENT, "late-node").await;
    assert!(matches!(owner_claim, Err(StoreError::SessionArchived)), "{owner_claim:?}");
    let foreign_claim = store.claim_lease(OTHER, &session, AGENT, "late-node").await;
    assert!(matches!(foreign_claim, Err(StoreError::AgentNotFound)), "{foreign_claim:?}");
    let owner_open = store
        .claim_and_open_run_guarded(OWNER, &session, AGENT, RUN, "late-node", RunWriteGuard::unrestricted())
        .await;
    assert!(matches!(owner_open, Err(StoreError::SessionArchived)), "{owner_open:?}");
    let foreign_open = store
        .claim_and_open_run_guarded(OTHER, &session, AGENT, RUN, "late-node", RunWriteGuard::unrestricted())
        .await;
    assert!(matches!(foreign_open, Err(StoreError::AgentNotFound)), "{foreign_open:?}");
    // Neither refusal touched the lease table.
    assert_eq!(fixture.lease_count().await, after_archive, "a refused claim on an archived session writes no lease");
}

/// The provider-agnostic contract (L-01 under MB-01).
async fn contract<S: RunClaimStore, F: Fixture>(store: &S, fixture: &mut F) {
    for state in [LeaseState::Absent, LeaseState::Valid, LeaseState::Expired] {
        fixture.reset(state).await;
        let before = fixture.lease_row().await;
        assert_eq!(before.is_some(), state != LeaseState::Absent, "fixture seeded the expected lease state");

        // The wrong product is refused under every lease state, and the row is
        // left exactly as it was: not created, not reused, not replaced.
        let wrong = store
            .claim_and_open_run_guarded(OTHER, SESSION, AGENT, RUN, "intruder", RunWriteGuard::unrestricted())
            .await
            .unwrap();
        assert!(
            matches!(wrong, ClaimedRun::ProductMismatch),
            "{state:?}: a wrong product must be refused, got {wrong:?}"
        );
        assert_eq!(
            fixture.lease_row().await,
            before,
            "{state:?}: a refused claim must leave the lease row untouched"
        );

        // The owning product is granted only when the lease is claimable. The
        // bare claim isolates the lease decision from opening a Run, which needs a
        // full agent history this fixture deliberately does not seed.
        let right = store.claim_lease(OWNER, SESSION, AGENT, "worker").await.unwrap();
        let after = fixture.lease_row().await;
        match state {
            // A valid lease held by someone else stays theirs, untouched.
            LeaseState::Valid => {
                assert!(matches!(right, LeaseClaim::Busy), "{state:?}: got {right:?}");
                assert_eq!(after, before, "a valid lease must not be replaced by the owner either");
            }
            // Absent or expired: the owner takes over on a fresh credential.
            LeaseState::Absent | LeaseState::Expired => {
                assert!(matches!(right, LeaseClaim::Granted(_)), "{state:?}: the owning product must be granted, got {right:?}");
                let held = after.expect("the owning product holds a lease once allowed");
                assert_eq!(held.holder, "worker");
                if let Some(previous) = &before {
                    assert_ne!(held.token, previous.token, "a takeover issues a fresh token");
                }
            }
        }
    }

    // An agent that does not exist is an error, never a lease.
    assert!(matches!(
        store.claim_lease(OWNER, "claim-product-missing", AGENT, "worker").await,
        Err(StoreError::AgentNotFound)
    ));
    // The product is validated like the other identifiers; there is no default.
    assert!(matches!(
        store.claim_lease("", SESSION, AGENT, "worker").await,
        Err(StoreError::InvalidIdentity)
    ));
    // The bare claim under the owning product is granted or busy, never a mismatch.
    fixture.reset(LeaseState::Absent).await;
    assert!(matches!(
        store.claim_lease(OWNER, SESSION, AGENT, "worker").await,
        Ok(LeaseClaim::Granted(_))
    ));
}

struct SqliteFixture {
    connection: rusqlite::Connection,
}

impl SqliteFixture {
    fn open(path: &std::path::Path) -> Self {
        Self { connection: rusqlite::Connection::open(path).unwrap() }
    }

    fn sql(state: LeaseState) -> String {
        let mut sql = format!(
            "INSERT OR IGNORE INTO products (id, name, public_key_pem, created_at)
             VALUES ('{OWNER}', 'fixture', 'synthetic', '2026-01-01T00:00:00Z');
             INSERT OR REPLACE INTO view_agent (session_id, agent_id, product_id, creation_state,
                status, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('{SESSION}', '{AGENT}', '{OWNER}', 'created', 'idle', 0, 1, 1, 0);
             DELETE FROM lease WHERE product_id = '{OWNER}' AND session_id = '{SESSION}' AND agent_id = '{AGENT}';",
        );
        if let Some(expires_at) = state.expires_at() {
            sql.push_str(&format!(
                "INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
                 VALUES ('{OWNER}', '{SESSION}', '{AGENT}', 'seeded-token', 'seeded-holder', {expires_at});",
            ));
        }
        sql
    }
}

impl Fixture for SqliteFixture {
    async fn reset(&mut self, state: LeaseState) {
        self.connection.execute_batch(&Self::sql(state)).unwrap();
    }

    async fn lease_row(&mut self) -> Option<LeaseRow> {
        self.connection
            .query_row(
                "SELECT token, holder, expires_at FROM lease WHERE session_id = ?1 AND agent_id = ?2",
                rusqlite::params![SESSION, AGENT],
                |row| Ok(LeaseRow { token: row.get(0)?, holder: row.get(1)?, expires_at: row.get(2)? }),
            )
            .optional()
            .expect("read the lease row")
    }

    async fn install_products(&mut self) {
        self.connection.execute_batch(&products_sql("ON CONFLICT (id) DO NOTHING")).unwrap();
    }

    async fn lease_count(&mut self) -> i64 {
        self.connection.query_row("SELECT count(*) FROM lease", [], |row| row.get(0)).unwrap()
    }

    async fn lease_row_for(&mut self, session: &str) -> Option<LeaseRow> {
        self.connection
            .query_row(
                "SELECT token, holder, expires_at FROM lease WHERE session_id = ?1 AND agent_id = ?2",
                rusqlite::params![session, AGENT],
                |row| Ok(LeaseRow { token: row.get(0)?, holder: row.get(1)?, expires_at: row.get(2)? }),
            )
            .optional()
            .expect("read the lease row")
    }

    async fn purge(&mut self) {
        self.connection.execute_batch(&purge_sql()).unwrap();
    }
}

// @scenario startup-history-bounded@7858309bde68d74f
#[tokio::test]
async fn sqlite_claim_refuses_a_wrong_product_without_touching_the_lease() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("claim-product.db");
    let store = SqliteProvider::open(&path, std::num::NonZeroU16::new(2).unwrap()).await.unwrap();
    let mut fixture = SqliteFixture::open(&path);
    contract(&store, &mut fixture).await;
}

// @proves L-01
#[tokio::test]
async fn sqlite_archive_limits_lease_claims_to_its_product() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("claim-product-archive.db");
    let store = SqliteProvider::open(&path, std::num::NonZeroU16::new(2).unwrap()).await.unwrap();
    let mut fixture = SqliteFixture::open(&path);
    archived_contract(&store, &mut fixture).await;
}

#[cfg(feature = "database-contract-tests")]
#[path = "claim_product/network.rs"]
mod network;
