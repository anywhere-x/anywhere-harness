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
//! Every path here locks the **child** row first (the commit guard holds the
//! session main row, then the child) and the **parent** row last. Two children
//! committing at once only queue on the parent row. No path may lock a parent
//! and then a child, or the two orders could wait on each other.

use sqlx_mysql::MySqlConnection;

use crate::store::StoreError;
pub(super) use crate::store::commit::writes::ParentAdvance;

use super::database::backend;

/// Raise the parent's revision by one, inside the transaction that changed one of
/// its subagents. `parent` is `parent_agent_id` of the committing subagent.
///
/// The check that `child` really is a subagent of `parent` is the `EXISTS`: a
/// mismatch changes no row. Returns the parent's new revision, the value a
/// subagent commit's receipt names.
///
/// MySQL has no `UPDATE ... RETURNING`. An `UPDATE` OK packet does not carry
/// `LAST_INSERT_ID(rev + 1)` (it stays 0), and stamping that 0 hides the
/// directory change from `committed_docs` (V-20). The increment and the child's
/// stamp are two statements; the new `rev` is read back from the parent row the
/// increment just locked. The subquery is a derived table so MySQL accepts the
/// self-check (error 1093). It names only the committing child: a derived table
/// with no filter would materialize every `view_agent` row on each child commit.
/// `LIMIT` keeps MySQL from merging that table back into the updated one.
pub(super) async fn raise_for_product(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    child: &str,
    parent: &str,
) -> Result<i64, StoreError> {
    let raised = sqlx_core::query::query(
        "UPDATE view_agent
         SET rev = rev + 1
         WHERE product_id = ? AND session_id = ? AND agent_id = ?
           AND EXISTS (
             SELECT 1 FROM (
               SELECT parent_agent_id FROM view_agent
               WHERE product_id = ? AND session_id = ? AND agent_id = ?
               LIMIT 1
             ) AS child
             WHERE child.parent_agent_id = view_agent.agent_id
           )",
    )
    .bind(product_id)
    .bind(session_id)
    .bind(parent)
    .bind(product_id)
    .bind(session_id)
    .bind(child)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    if raised.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    let committed: i64 = sqlx_core::query_scalar::query_scalar(
        "SELECT rev FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?",
    )
    .bind(product_id)
    .bind(session_id)
    .bind(parent)
    .fetch_one(&mut *conn)
    .await
    .map_err(backend)?;
    if committed <= 0 {
        return Err(StoreError::InconsistentState);
    }
    let stamped = sqlx_core::query::query(
        "UPDATE view_agent
         SET subagent_change_rev = ?
         WHERE product_id = ? AND session_id = ? AND agent_id = ? AND parent_agent_id = ?",
    )
    .bind(committed)
    .bind(product_id)
    .bind(session_id)
    .bind(child)
    .bind(parent)
    .execute(conn)
    .await
    .map_err(backend)?;
    if stamped.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(committed)
}
