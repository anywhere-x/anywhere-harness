//! The intake projection's two write shapes, for the contract test that holds
//! them row for row equal (`tests/postgres_intake_projection_equivalence.rs`).
//!
//! Compiled only with `database-contract-tests`. Nothing here is a copy of a
//! production path: it forwards to the two shapes themselves, so the test
//! compares what the provider really writes.

use sqlx_postgres::PgConnection;

use super::observe::{IntakeProjection, project_intake_fact};
use crate::store::{StoreError, observe::projection::TimelineFact};

pub use super::observe::IntakeProjection as Batched;

/// The actual statement sent by the general 59-parameter journal writer.
pub fn journal_batch_statement() -> &'static str {
    &super::commit::WRITE_BATCH
}

pub fn context_clock_template(message: &serde_json::Value) -> Result<String, StoreError> {
    super::commit::journal_clock_message(message)
}

/// The statement a wake `.sql` template becomes once the provider renders its
/// idle-wake predicate into it: the same text `wake.rs` sends, so a contract
/// test that explains or executes the template reads what production reads.
pub fn wake_statement(template: &str) -> String {
    super::wake::wake_template(template)
}

/// One journal fact of an intake, as the provider's intake hands it to the
/// projector: the same scope, sequence, revision and time as the journal row.
#[derive(Clone, Copy)]
pub struct Fact<'a> {
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub seq: u64,
    pub rev: u64,
    pub run_id: Option<&'a str>,
    pub step: Option<u64>,
    pub kind: &'a str,
    pub content: &'a str,
    pub occurred_at: f64,
}

impl<'a> Fact<'a> {
    fn timeline(self) -> TimelineFact<'a> {
        TimelineFact {
            session_id: self.session_id,
            agent_id: self.agent_id,
            seq: self.seq,
            rev: self.rev,
            run_id: self.run_id,
            step: self.step,
            kind: self.kind,
            content: self.content,
            occurred_at: self.occurred_at,
        }
    }
}

/// One intake fact written fact by fact: its review row, its detail row and
/// each of its cards with a statement of their own. This is the shape the
/// single-session intake wrote before it collected them (`project_cards` per
/// card), kept reachable so the contract test can compare against it.
pub async fn per_fact(
    conn: &mut PgConnection,
    product_id: &str,
    fact: Fact<'_>,
    declared_main: bool,
) -> Result<(), StoreError> {
    project_intake_fact(conn, product_id, fact.timeline(), declared_main, None, None, None).await
}

/// Collect one fact into a batched projection.
pub async fn collect(
    projection: &mut IntakeProjection,
    conn: &mut PgConnection,
    product_id: &str,
    fact: Fact<'_>,
    declared_main: bool,
) -> Result<(), StoreError> {
    projection.push(conn, product_id, fact.timeline(), declared_main).await
}

/// Write a collected projection: one statement per table.
pub async fn write(
    projection: IntakeProjection,
    conn: &mut PgConnection,
    product_id: &str,
) -> Result<(), StoreError> {
    projection.write(conn, product_id).await
}
