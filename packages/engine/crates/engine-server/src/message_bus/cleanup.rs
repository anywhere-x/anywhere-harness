//! SV-03: bounded maintenance of nonempty volatile Run state.

use std::collections::HashSet;

use super::{LiveBinding, LiveSnapshot, Target, live::LiveIdentity};

pub(crate) const MAX_LIVE_SCAN_PAGE: usize = 100;

/// A provider-owned position in the nonempty Run directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LiveScanKey(pub(crate) String);

pub(crate) struct LiveRunCandidate {
    pub(crate) scan_key: LiveScanKey,
    pub(crate) product_id: String,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) run_id: String,
}

/// Captured before querying SQL. Providers compare this exact live state again
/// after the caller has read committed facts for the same Run.
pub(crate) struct LiveRetirementFence {
    pub(crate) product_id: String,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) run_id: String,
    pub(crate) binding: LiveBinding,
    pub(crate) compare: String,
}

impl LiveRetirementFence {
    /// The caller has verified that this is the captured snapshot. Leave any
    /// excess steps in the nonempty Run directory for the next sweep.
    pub(crate) fn model_items(&self, snapshot: &LiveSnapshot, through_step: u64) -> Vec<LiveIdentity> {
        const MAX_RETIREMENT_STEPS: usize = 100;
        let mut steps = HashSet::new();
        snapshot.items.values()
            .filter(|item| item.run_id == self.run_id && item.step <= through_step && item.is_model_progress())
            .filter(|item| steps.contains(&item.step) || (steps.len() < MAX_RETIREMENT_STEPS && steps.insert(item.step)))
            .map(LiveIdentity::from)
            .collect()
    }

    pub(crate) fn target(&self) -> Target<'_> {
        Target {
            product_id: &self.product_id,
            session_id: &self.session_id,
            agent_id: &self.agent_id,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RetirementCue {
    Committed(i64),
    ModelCommitted { revision: i64, through_step: u64 },
    Archived,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LiveRetirementOutcome {
    Retired,
    Stale,
}
