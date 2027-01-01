use std::{collections::HashSet, future::Future};

use super::{StoreError, valid_identifier};

pub(crate) const MAX_RUNNABLE_AGENTS: usize = 100;
const MAX_WAKE_TARGETS: usize = 100;

pub(crate) fn wake_keys<'a>(targets: &[WakeLookup<'a>]) -> Result<Vec<WakeLookup<'a>>, StoreError> {
    if targets.len() > MAX_WAKE_TARGETS {
        return Err(StoreError::InvalidIdentity);
    }
    let mut seen = HashSet::with_capacity(targets.len());
    let mut keys = Vec::with_capacity(targets.len());
    for lookup in targets {
        if !valid_identifier(lookup.product_id)
            || !valid_identifier(lookup.session_id)
            || !valid_identifier(lookup.agent_id)
        {
            return Err(StoreError::InvalidIdentity);
        }
        // Deduplicate on the full scheduling identity: the same pair under two
        // products is two lookups, and only an exact repeat collapses.
        if seen.insert((lookup.product_id, lookup.session_id, lookup.agent_id)) {
            keys.push(*lookup);
        }
    }
    Ok(keys)
}

/// One requested point in a wake batch: the product, session and agent the
/// caller claims are runnable. The Store answers only when the agent row exists
/// under exactly that product, so a hint naming the wrong product wakes nothing
/// (W-02, MB-01). There is no default product.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WakeLookup<'a> {
    pub product_id: &'a str,
    pub session_id: &'a str,
    pub agent_id: &'a str,
}

/// Identity needed to schedule a separate lease claim.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WakeTarget {
    pub session_id: String,
    pub agent_id: String,
    pub product_id: String,
}

impl WakeTarget {
    /// The lookup that names this target.
    pub fn lookup(&self) -> WakeLookup<'_> {
        WakeLookup {
            product_id: &self.product_id,
            session_id: &self.session_id,
            agent_id: &self.agent_id,
        }
    }
}

/// Ordering key from the last candidate read by the Store.
#[derive(Clone, Debug, PartialEq)]
pub struct RunnableCursor {
    pub(crate) expires_at: Option<f64>,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) product_id: String,
}

#[derive(Debug, Default, PartialEq)]
pub struct RunnablePage {
    pub targets: Vec<WakeTarget>,
    /// Continue after this key even when dispatch failed. `None` wraps to the start.
    pub next_cursor: Option<RunnableCursor>,
    // The Store alone knows which candidates have exactly the same deadline.
    tied: Vec<std::ops::Range<usize>>,
}

/// Pagination continues in exactly one of two ordered ranges. The database
/// supplies the comparison clock, the Store selects the range and page budget.
pub(crate) struct RunnableScan {
    pub limit: usize,
    pub seek: RunnableSeek,
}

pub(crate) enum RunnableSeek {
    First,
    Expired(RunnableCursor, f64),
    Unleased(RunnableCursor),
}

impl RunnableScan {
    pub(crate) fn plan(limit: usize, after: Option<&RunnableCursor>) -> Option<Self> {
        if limit == 0 {
            return None;
        }
        let seek = match after {
            None => RunnableSeek::First,
            Some(cursor) => match cursor.expires_at {
                Some(at) => RunnableSeek::Expired(cursor.clone(), at),
                None => RunnableSeek::Unleased(cursor.clone()),
            },
        };
        Some(Self { limit: limit.min(MAX_RUNNABLE_AGENTS), seek })
    }
}

/// Both cloud stores return one ordered statement snapshot. A non-null
/// deadline precedes all unleased work. Neither result confers ownership.
pub(crate) type RunnableRow = (String, String, String, Option<f64>);

impl RunnablePage {
    pub(crate) fn from_rows(limit: usize, rows: Vec<RunnableRow>) -> Self {
        let mut expired = Vec::new();
        let mut unleased = Vec::new();
        for (session_id, agent_id, product_id, expiry) in rows {
            let target = WakeTarget { session_id, agent_id, product_id };
            match expiry {
                Some(at) => expired.push((target, at)),
                None => unleased.push(target),
            }
        }
        Self::from_targets(limit, expired, unleased)
    }

    /// Vary the local launch order only within a group of equally urgent
    /// candidates that cannot fit in one startup window. Pagination always
    /// continues from the original Store order, even after a failed claim.
    pub fn stagger_ties(&mut self, offset: usize, capacity: usize) {
        for group in &self.tied {
            if group.len() > capacity {
                self.targets[group.clone()].rotate_left(offset % group.len());
            }
        }
    }

    pub(crate) fn from_targets(
        limit: usize,
        expired: Vec<(WakeTarget, f64)>,
        unleased: Vec<WakeTarget>,
    ) -> Self {
        let next_cursor = if limit > 0 && expired.len() + unleased.len() == limit {
            unleased
                .last()
                .map(|target| (target, None))
                .or_else(|| {
                    expired
                        .last()
                        .map(|(target, expiry)| (target, Some(*expiry)))
                })
                .map(|(target, expires_at)| RunnableCursor {
                    expires_at,
                    session_id: target.session_id.clone(),
                    agent_id: target.agent_id.clone(),
                    product_id: target.product_id.clone(),
                })
        } else {
            None
        };
        let mut tied = Vec::new();
        let mut start = 0;
        for group in expired.chunk_by(|a, b| a.1 == b.1) {
            if group.len() > 1 {
                tied.push(start..start + group.len());
            }
            start += group.len();
        }
        if unleased.len() > 1 {
            tied.push(start..start + unleased.len());
        }
        Self {
            tied,
            targets: expired
                .into_iter()
                .map(|(target, _)| target)
                .chain(unleased)
                .collect(),
            next_cursor,
        }
    }
}

/// W-02 and W-06. Observe work without granting execution authority.
/// A matching lease must still be acquired and the work rechecked before advancing.
pub trait WakeStore: Send + Sync {
    fn wake_target(
        &self,
        session_id: &str,
        agent_id: &str,
    ) -> impl Future<Output = Result<Option<WakeTarget>, StoreError>> + Send;

    /// Check up to 100 `(product_id, session_id, agent_id)` lookups in one read,
    /// keeping the first occurrence of each requested identity in input order.
    /// A row answers only when the agent exists under exactly the requested
    /// product; a wrong product yields no answer for that lookup, never an error
    /// and never another product's agent. An invalid key or oversized batch
    /// fails with `StoreError::InvalidIdentity`.
    fn wake_targets(
        &self,
        targets: &[WakeLookup<'_>],
    ) -> impl Future<Output = Result<Vec<WakeTarget>, StoreError>> + Send;

    /// P-02. Expired leases come first, ordered by the database deadline. Both
    /// groups break ties by session and agent ID. A new scan starts with `None`.
    fn runnable_page(
        &self,
        limit: usize,
        after: Option<&RunnableCursor>,
    ) -> impl Future<Output = Result<RunnablePage, StoreError>> + Send;

    /// Returns up to `min(limit, 100)` distinct targets, ordered by session and agent ID.
    fn runnable_agents(
        &self,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<WakeTarget>, StoreError>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

    // @proves P-02
    #[test]
    fn peers_spread_equal_deadlines_without_changing_priority_or_cursor() {
        let target = |id: &str| WakeTarget {
            product_id: "p".into(),
            session_id: id.into(),
            agent_id: "a".into(),
        };
        let page = || {
            RunnablePage::from_targets(
                8,
                vec![
                    (target("a"), 1.0),
                    (target("b"), 2.0),
                    (target("c"), 2.0),
                    (target("d"), 2.0),
                    (target("e"), 2.0),
                ],
                vec![target("f"), target("g"), target("h")],
            )
        };
        let first = page();
        for offset in 0..3 {
            let mut rotated = page();
            rotated.stagger_ties(offset, 1);
            assert_eq!(rotated.next_cursor, first.next_cursor);
            assert_eq!(rotated.targets[0], target("a"));
            assert_eq!(rotated.targets[5], first.targets[5 + offset]);
        }
        let mut peer = page();
        peer.stagger_ties(2, 2);
        assert_eq!(peer.next_cursor, first.next_cursor);
        assert_eq!(
            peer.targets,
            ["a", "d", "e", "b", "c", "h", "f", "g"].map(target)
        );
        let mut small = page();
        small.stagger_ties(2, 4);
        assert_eq!(small, first);
    }
}
