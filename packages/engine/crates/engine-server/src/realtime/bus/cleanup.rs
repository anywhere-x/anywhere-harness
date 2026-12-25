//! Stable, bounded paging over only the in-memory Run documents with live items.

use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Included, Unbounded},
};

use crate::message_bus::{BusError, LiveRunCandidate, LiveScanKey, MAX_LIVE_SCAN_PAGE, Target};

#[derive(Default)]
pub(super) struct LiveDirectory {
    sequence: u64,
    runs: BTreeMap<u64, LiveRunCandidate>,
}

impl LiveDirectory {
    pub(super) fn insert(&mut self, target: Target<'_>, run_id: &str) -> Result<u64, BusError> {
        let index = self.sequence.checked_add(1).ok_or(BusError::AtCapacity)?;
        self.sequence = index;
        self.runs.insert(
            index,
            LiveRunCandidate {
                scan_key: scan_key(index),
                product_id: target.product_id.to_owned(),
                session_id: target.session_id.to_owned(),
                agent_id: target.agent_id.to_owned(),
                run_id: run_id.to_owned(),
            },
        );
        Ok(index)
    }

    pub(super) fn remove(&mut self, index: u64) {
        self.runs.remove(&index);
    }

    pub(super) fn boundary(&self) -> Option<LiveScanKey> {
        self.runs
            .last_key_value()
            .map(|(_, run)| run.scan_key.clone())
    }

    pub(super) fn page(
        &self,
        after: Option<&LiveScanKey>,
        until: &LiveScanKey,
        limit: usize,
    ) -> Result<Vec<LiveRunCandidate>, BusError> {
        let after = after.map(parse_key).transpose()?;
        let until = parse_key(until)?;
        if after.is_some_and(|after| after >= until) {
            return Ok(Vec::new());
        }
        let start = after.map_or(Unbounded, Excluded);
        Ok(self
            .runs
            .range((start, Included(until)))
            .take(limit.min(MAX_LIVE_SCAN_PAGE))
            .map(|(_, run)| LiveRunCandidate {
                scan_key: run.scan_key.clone(),
                product_id: run.product_id.clone(),
                session_id: run.session_id.clone(),
                agent_id: run.agent_id.clone(),
                run_id: run.run_id.clone(),
            })
            .collect())
    }
}

fn scan_key(index: u64) -> LiveScanKey {
    LiveScanKey(format!("m{index:016x}"))
}

fn parse_key(key: &LiveScanKey) -> Result<u64, BusError> {
    let digits = key.0.strip_prefix('m').ok_or(BusError::LiveUnavailable)?;
    if digits.len() != 16
        || !digits
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(BusError::LiveUnavailable);
    }
    u64::from_str_radix(digits, 16).map_err(|_| BusError::LiveUnavailable)
}
