//! SV-10. Raise the main agent's revision when one of its subagents commits.
//!
//! The subagent directory (`docs.subagents`) is versioned by the **parent's**
//! document revision. A connection watching the main agent therefore only sees a
//! child's status change if that child's commit also advances the parent's `rev`,
//! in the same transaction. See `store::observe::SubagentsSnapshot` for the read
//! side, and `views.md` SV-10 for the three moments this applies to.
//!
//! # At most once per transaction
//! A commit is one transaction. The parent's revision must rise by exactly one for
//! it, however many projection statements inside that transaction touch the child's
//! agent-state document, so that a retry or a replay of the same commit never
//! counts twice and the publisher can name the interval as `(rev - 1, rev]`.
//! Several paths write the child's `agent_rev` more than once in one transaction
//! (`open_run` on a failed start, a `create_subagent` delivery). Each takes
//! [`ParentAdvance`] to say whether this statement is the first to raise the
//! parent, and only the first one does.

use rusqlite::{Transaction, params};

use crate::store::StoreError;
pub(super) use crate::store::commit::writes::ParentAdvance;

/// Raise the parent's revision by one, inside the transaction that changed one of
/// its subagents. `parent` is `parent_agent_id` of the committing subagent.
///
/// The check that `child` really is a subagent of `parent` runs **before** the
/// write: a guard wrapped around a statement with a side effect cannot undo it.
/// The parent row is addressed by its identity only. Its revision is a plain
/// counter and no writer compares it: a writer's expectation is checked against
/// the agent it holds the lease on, which here is the child.
pub(super) fn raise(
    tx: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
    child: &str,
    parent: &str,
) -> Result<(i64, i64), StoreError> {
    // SQLite's RETURNING sees the row as the statement leaves it, so `rev` is the
    // new revision and `rev - 1` the one before.
    let (previous, committed): (i64, i64) = tx.prepare_cached(
        "UPDATE view_agent AS parent SET rev = rev + 1
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3
           AND EXISTS (SELECT 1 FROM view_agent AS child
                       WHERE child.product_id = parent.product_id AND child.session_id = parent.session_id
                         AND child.parent_agent_id = parent.agent_id AND child.agent_id = ?4)
         RETURNING rev - 1, rev",
    )?.query_row(params![session_id, parent, product_id, child], |row| Ok((row.get(0)?, row.get(1)?)))?;
    let stamped = tx.prepare_cached(
        "UPDATE view_agent SET subagent_change_rev = ?5
         WHERE session_id = ?1 AND agent_id = ?2 AND parent_agent_id = ?3 AND product_id = ?4",
    )?.execute(params![session_id, child, parent, product_id, committed])?;
    if stamped != 1 || committed != previous + 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok((previous, committed))
}
