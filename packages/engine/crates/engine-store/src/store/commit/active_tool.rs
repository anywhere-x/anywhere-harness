//! R-06 / MB-05: at most one projected dispatch, owned by the current claim.
//! Only the stored, masked card is eligible, not a draft or a public frame.

use std::{fmt, sync::Arc};

use super::{PreparedRunCommit, RunRowKind};
use crate::store::{
    RunVersion,
    observe::{TimelineKind, projection::{CardWrites, PriorCard}},
};

#[derive(PartialEq)]
pub struct ActiveToolCard {
    product: String,
    session: String,
    agent: String,
    run: String,
    owner: String,
    version: RunVersion,
    seq: i64,
    idx: i64,
    key: String,
    payload: String,
}

impl fmt::Debug for ActiveToolCard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActiveToolCard").field("version", &self.version).finish_non_exhaustive()
    }
}

impl ActiveToolCard {
    pub(crate) fn capture(request: &PreparedRunCommit, cards: &CardWrites) -> Option<Arc<Self>> {
        if request.rows.len() != 3 || request.tail().releases_lease() {
            return None;
        }
        let call = request.proposed_call()?;
        let card = cards.inserts.iter().find(|card| card.kind == TimelineKind::ToolDispatch)?;
        if card.run_id.as_deref() != Some(&request.run_id)
            || card.entry_key != format!("tool:{call}")
            || card.payload.len() > super::checkpoint::MAX_MEMBER_BYTES
        {
            return None;
        }
        Some(Arc::new(Self {
            product: request.product_id.clone(),
            session: request.session_id.clone(),
            agent: request.agent_id.clone(),
            run: request.run_id.clone(),
            owner: request.lease.observation_owner(),
            version: RunVersion {
                journal_seq: card.last_seq.try_into().ok()?,
                revision: card.rev.try_into().ok()?,
            },
            key: card.entry_key.clone(),
            seq: card.seq,
            idx: card.idx,
            payload: card.payload.clone(),
        }))
    }

    /// A new input, a rollback/retry at another position, or a different
    /// credential selects the ordinary transactional read, not a stale base.
    pub(crate) fn matches(&self, request: &PreparedRunCommit, locked: RunVersion) -> bool {
        let [tool, end] = request.rows.as_slice() else { return false };
        tool.kind == RunRowKind::ToolEnded && end.kind == RunRowKind::StepEnded
            && self.version == locked && self.version == request.expected
            && self.product == request.product_id && self.session == request.session_id
            && self.agent == request.agent_id && self.run == request.run_id
            && self.owner == request.lease.observation_owner()
    }

    pub(crate) fn prior(&self, keys: &[String]) -> Option<(PriorCard, &str)> {
        (keys == std::slice::from_ref(&self.key)).then(|| (PriorCard {
            seq: self.seq, idx: self.idx, run_id: Some(self.run.clone()),
            last_seq: self.version.journal_seq as i64, kind: TimelineKind::ToolDispatch.name().into(),
            payload: self.payload.clone(), rewind_to_seq: None,
        }, self.payload.as_str()))
    }
}
