use sqlx_core::{query_as::query_as, query_scalar::query_scalar};
use sqlx_postgres::PgConnection;

use crate::store::{
    BlockPatrolChange, BlockRun, InboxWaitStatus, StoreError,
    blocking::projection::{
        InboxWaitAttempt, InboxWaitCandidate, InboxWaitPointers, InboxWaitStep,
        retry_expired_inbox_wait,
    },
};

use super::{PostgresProvider, Target, comparison_clock, end_pending, lock_blocked_agent};
use super::super::delivery::waitable_delivery;
// `idle_wake_input!` expands its two sibling macros by bare name, so a caller
// from another module brings all three into scope, as `wake.rs` does.
use super::super::delivery_intake::{idle_wake_input, idle_wake_outcome, idle_wake_row};

// A-06/W-06/DV-18. The wake flag has one meaning: only a delivery row that
// carries it releases the mailbox wait and yields the foreground. A row
// without it stays for intake at a normal step boundary.
macro_rules! inbox_has_content {
    ($session:literal, $agent:literal, $product:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM inbox AS i WHERE i.session_id = ",
            $session,
            " AND i.agent_id = ",
            $agent,
            " AND i.product_id = ", $product, "
             AND i.wake AND i.kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process'))"
        )
    };
}
pub(super) use inbox_has_content;

pub(super) async fn resolve(
    provider: &PostgresProvider,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
) -> Result<Option<BlockPatrolChange>, StoreError> {
    retry_expired_inbox_wait(|step| attempt(provider, product_id, session_id, agent_id, step)).await
}

async fn attempt(
    provider: &PostgresProvider,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    expected_step: Option<InboxWaitStep>,
) -> Result<InboxWaitAttempt, StoreError> {
    let (session, agent) = (session_id.to_owned(), agent_id.to_owned());
    let product = product_id.to_owned();
    let (session, agent, product, ready) = provider.read(move |connection| Box::pin(async move {
        let ready = probe(connection, &product, &session, &agent).await?;
        Ok((session, agent, product, ready))
    })).await?;
    let Some(ready) = ready.filter(|ready| ready.matches_step(expected_step.as_ref())) else {
        return Ok(InboxWaitAttempt::NoChange);
    };
    provider.write(Some(session_id), move |connection| Box::pin(async move {
        let target = Target { session_id: &session, agent_id: &agent };
        let Some(current) = lock_blocked_agent(connection, target, &product).await? else {
            return Ok(InboxWaitAttempt::NoChange);
        };
        if current.product_id != product || !current.pending.contains(&ready.block)
            || !ready.is_current(current.state.run_id.as_deref(), current.state.open_pointers()?.as_ref())
        {
            return Ok(InboxWaitAttempt::NoChange);
        }
        let has_input: bool = query_scalar(concat!("SELECT ", inbox_has_content!("$1", "$2", "$3")))
            .bind(target.session_id).bind(target.agent_id).bind(&product)
            .fetch_one(&mut *connection).await.map_err(StoreError::backend)?;
        if !has_input {
            return Ok(InboxWaitAttempt::NoChange);
        }
        let Some(end) = ready.block.inbox_resolution(comparison_clock(connection).await?) else {
            return Ok(ready.expired());
        };
        let (version, wake) = end_pending(connection, target, &current.state, &ready.block, &end).await?;
        Ok(InboxWaitAttempt::Resolved(BlockPatrolChange {
            session_id: session,
            agent_id: agent,
            product_id: current.product_id,
            version,
            wake,
        }))
    })).await
}

async fn probe(
    connection: &mut PgConnection,
    product: &str,
    session_id: &str,
    agent_id: &str,
) -> Result<Option<InboxWaitCandidate>, StoreError> {
    type ProbeRow = (String, Option<i64>, Option<String>, Option<String>, i64, i64, f64);
    let row: Option<ProbeRow> = query_as(concat!(
        "SELECT a.run_id, a.open_model_seq, a.open_model_outcome, a.open_tools, a.step,
                a.folded_through, ", super::comparison_now!(), "
         FROM view_agent AS a
         WHERE a.session_id = $1 AND a.agent_id = $2 AND a.product_id = $3 AND a.run_id IS NOT NULL
           AND a.creation_state = 'created' AND a.status = 'running'
           AND a.block_inbox_wait IS NOT NULL AND a.blocks IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = a.session_id AND product_id = a.product_id)
           AND ", inbox_has_content!("a.session_id", "a.agent_id", "a.product_id")
    )).bind(session_id).bind(agent_id).bind(product).fetch_optional(connection).await.map_err(StoreError::backend)?;
    let Some((run_id, model_seq, outcome, tools, step, through, now)) = row else { return Ok(None) };
    let open = InboxWaitPointers { model_seq, outcome, tools, step, through }.decode()?
        .ok_or(StoreError::InconsistentState)?;
    InboxWaitCandidate::from_open(run_id, &open, now)
}

// Check the claim, then prefer already received input over any durable source.
// A-07③'s "wakeable task" in an idle child's inbox is D-07's wakeable inbox
// item: the same `idle_wake_input` predicate every idle wake on this provider
// uses (the wake flag, and a machine delivery only when the child's last run
// completed), so the wait criterion is never narrower than the wake it waits
// for. SQLite and MySQL read the same predicate in their wait status.
const STATUS: &str = concat!(
    "SELECT CASE
       WHEN EXISTS (SELECT 1 FROM archive_block WHERE session_id = $1 AND product_id = owned.product_id) THEN 'archived'
       WHEN owned.token IS NULL OR owned.expires_at <=
            ", super::comparison_now!(), " THEN 'lease_lost'
       WHEN a.status IS NULL THEN 'agent_missing'
       WHEN a.status <> 'running' OR a.run_id IS DISTINCT FROM $4 THEN 'run_changed'
       WHEN ", inbox_has_content!("$1", "$2", "a.product_id"), " OR ($5 AND EXISTS (
           SELECT 1 FROM inbox WHERE session_id = $1 AND agent_id = $2
             AND product_id = a.product_id AND kind = 'system_notice' AND hook_run_id = $4
       )) THEN 'ready'
       WHEN $5 THEN 'no_source'
       WHEN ", waitable_delivery!("$1", "$2", "a.product_id"), " OR EXISTS (
           SELECT 1 FROM background_process WHERE session_id = $1 AND agent_id = $2 AND product_id = a.product_id
       ) OR EXISTS (
           SELECT 1 FROM view_agent AS child
            WHERE child.session_id = $1 AND child.parent_agent_id = $2 AND child.product_id = a.product_id
              AND child.creation_state = 'created'
              AND (child.status = 'running' OR (child.status = 'idle' AND EXISTS (
                  SELECT 1 FROM inbox AS i WHERE i.session_id = child.session_id
                    AND i.agent_id = child.agent_id AND i.product_id = child.product_id AND ",
                    idle_wake_input!("child.last_outcome"), "
              )))
       ) THEN 'waitable'
       ELSE 'no_source'
     END
     FROM (SELECT 1) AS scope
     LEFT JOIN lease AS owned ON owned.session_id = $1 AND owned.agent_id = $2 AND owned.token = $3
     LEFT JOIN view_agent AS a ON a.session_id = $1 AND a.agent_id = $2
       AND a.product_id = owned.product_id AND a.creation_state = 'created'",
);

pub(super) async fn status(
    connection: &mut PgConnection,
    run: BlockRun<'_>,
    for_yield: bool,
) -> Result<InboxWaitStatus, StoreError> {
    let status: String = query_scalar(STATUS)
        .bind(run.session_id)
        .bind(run.agent_id)
        .bind(&run.lease.0)
        .bind(run.run_id)
        .bind(for_yield)
        .fetch_one(connection)
        .await
        .map_err(StoreError::backend)?;
    match status.as_str() {
        "ready" => Ok(InboxWaitStatus::Ready),
        "waitable" => Ok(InboxWaitStatus::Waitable),
        "no_source" => Ok(InboxWaitStatus::NoSource),
        "archived" => Err(StoreError::SessionArchived),
        "lease_lost" => Err(StoreError::LeaseDenied),
        "agent_missing" => Err(StoreError::AgentNotFound),
        "run_changed" => Err(StoreError::RequestConflict),
        _ => Err(StoreError::InconsistentState),
    }
}
