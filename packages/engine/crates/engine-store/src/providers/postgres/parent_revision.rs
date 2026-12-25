//! SV-10. Raise the main agent's revision when one of its subagents commits.
//!
//! The subagent directory (`docs.subagents`) is versioned by the **parent's**
//! document revision. A connection watching the main agent only sees a child's
//! status change if that child's commit also advances the parent's `rev`, in the
//! same transaction. See `store::observe::SubagentsSnapshot` and `views.md` SV-10.
//!
//! # At most once per transaction
//! A commit is one transaction and raises the parent's revision exactly once,
//! however many statements inside it touch the child's agent-state document, so a
//! retry never counts twice. Paths that touch it more than once (`open_run` on a
//! failed start, a `create_subagent` delivery) pass [`ParentAdvance`] to say
//! which statement is the first; only that one raises.
//!
//! # Lock order
//! Every path here locks the **child** row first (the lease fence or the
//! delivery's own `FOR NO KEY UPDATE`) and the **parent** row last. Two children
//! committing at once only queue on the parent row. No path may lock a parent and
//! then a child, or the two orders could wait on each other.

use sqlx_core::query_scalar::query_scalar;
use sqlx_postgres::PgConnection;

use crate::store::StoreError;
pub(super) use crate::store::commit::writes::ParentAdvance;

use super::database::query_error;

/// Raise the parent's revision and mark the changed child with that revision.
/// `parent` is `parent_agent_id` of the committing subagent. Returns the
/// revision the parent was raised to: the value a subagent commit's receipt
/// names as its parent revision.
///
/// The check that `child` really is a subagent of `parent` runs **before** the
/// write. The parent row is addressed by its identity only: its revision is a
/// plain counter, and no writer compares it (a writer's expectation is checked
/// against the agent it holds the lease on, which here is the child).
pub(super) async fn raise(
    connection: &mut PgConnection,
    product_id: &str,
    session_id: &str,
    child: &str,
    parent: &str,
) -> Result<i64, StoreError> {
    let committed: Option<i64> = query_scalar(
        "WITH raised AS (
            UPDATE view_agent SET rev = rev + 1
            WHERE session_id = $1 AND agent_id = $3 AND product_id = $4
              AND EXISTS (SELECT 1 FROM view_agent AS child
                          WHERE child.session_id = $1 AND child.agent_id = $2
                            AND child.parent_agent_id = $3 AND child.product_id = $4)
            RETURNING rev
         )
         UPDATE view_agent SET subagent_change_rev = raised.rev FROM raised
         WHERE session_id = $1 AND agent_id = $2 AND parent_agent_id = $3 AND product_id = $4
         RETURNING subagent_change_rev",
    )
    .bind(session_id)
    .bind(child)
    .bind(parent)
    .bind(product_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(query_error)?;
    committed.ok_or(StoreError::InconsistentState)
}
