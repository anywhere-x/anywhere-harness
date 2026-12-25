//! Plan one group of independent tool checkpoints. Providers fetch the ordered
//! keys once, then store the inserts and updates. No SQL or database clock here.
use super::{CardBatch, CardWrites, PriorCard, TimelineFact, TimelineKind};
use crate::store::{
    StoreError,
    commit::{checkpoint::CheckpointKind, queue::MAX_CLOSES},
    observe::OutputMask,
};

#[derive(serde::Serialize)]
pub(crate) struct CardKey<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) agent_id: &'a str,
    pub(crate) entry_key: &'a str,
}

struct Member {
    session_id: String,
    agent_id: String,
    batch: CardBatch,
}

#[derive(Default)]
pub(crate) struct ToolCardGroup {
    product_id: Option<String>,
    members: Vec<Member>,
}

pub(crate) struct MemberWrites {
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) cards: CardWrites,
}

impl ToolCardGroup {
    pub(crate) fn push(
        &mut self,
        product_id: &str,
        kind: CheckpointKind,
        facts: &[(TimelineFact<'_>, Option<OutputMask>)],
    ) -> Result<(), StoreError> {
        let (first, _) = facts.first().ok_or(StoreError::InconsistentState)?;
        let batch = CardBatch::plan(facts)?;
        match kind {
            // A catalogue can add a warning, never amend a prior card. An
            // environment notice alone still occupies its own member slot.
            CheckpointKind::Boundary
                if batch.prior_keys.is_empty()
                    && batch
                        .patches
                        .iter()
                        .all(|(_, p)| p.kind == TimelineKind::McpSourceWarning) => {}
            // The tool proposal and its dispatch must fold within this member.
            CheckpointKind::ToolDispatch
                if batch.prior_keys.is_empty()
                    && batch
                        .patches
                        .last()
                        .is_some_and(|(_, p)| p.kind == TimelineKind::ToolDispatch) => {}
            // A park or child dispatch amends the proposal in this checkpoint,
            // never a stored card or another member's equally named call.
            CheckpointKind::InboxPark | CheckpointKind::ChildDispatch => {
                let [.., (_, proposal), (_, dispatch), (_, tail)] = batch.patches.as_slice() else {
                    return Err(StoreError::InconsistentState);
                };
                if !batch.prior_keys.is_empty()
                    || proposal.kind != TimelineKind::ToolProposal
                    || dispatch.kind != TimelineKind::ToolDispatch
                    || proposal.key != dispatch.key
                    || proposal.key != tail.key
                    || !matches!(
                        (kind, tail.kind),
                        (CheckpointKind::InboxPark, TimelineKind::WaitStart)
                            | (CheckpointKind::ChildDispatch, TimelineKind::ToolEnd)
                    )
                {
                    return Err(StoreError::InconsistentState);
                }
            }
            CheckpointKind::ToolClose
                if batch.prior_keys.len() == 1
                    && matches!(batch.patches.as_slice(), [(_, patch)] if patch.kind == TimelineKind::ToolEnd) =>
                {}
            _ => return Err(StoreError::InconsistentState),
        }
        self.add(product_id, *first, batch)
    }

    fn add(
        &mut self,
        product_id: &str,
        first: TimelineFact<'_>,
        batch: CardBatch,
    ) -> Result<(), StoreError> {
        if self.members.len() >= MAX_CLOSES
            || self
                .members
                .iter()
                .any(|m| m.session_id == first.session_id)
            || self
                .product_id
                .as_deref()
                .is_some_and(|id| id != product_id)
            || first.run_id.is_none()
        {
            return Err(StoreError::InconsistentState);
        }
        self.product_id.get_or_insert_with(|| product_id.to_owned());
        self.members.push(Member {
            session_id: first.session_id.to_owned(),
            agent_id: first.agent_id.to_owned(),
            batch,
        });
        Ok(())
    }

    pub(crate) fn keys(&self) -> Vec<CardKey<'_>> {
        self.members
            .iter()
            .flat_map(|member| {
                member.batch.prior_keys.iter().map(|key| CardKey {
                    session_id: &member.session_id,
                    agent_id: &member.agent_id,
                    entry_key: key,
                })
            })
            .collect()
    }

    // Both providers join the requested keys on all scope columns and return
    // their ordinals. Never pair a missing result with the next session's card.
    pub(crate) fn resolve(
        self,
        product_id: &str,
        prior: Vec<(i64, PriorCard)>,
    ) -> Result<Vec<MemberWrites>, StoreError> {
        if self.product_id.as_deref() != Some(product_id) {
            return Err(StoreError::InconsistentState);
        }
        let mut prior = prior.into_iter().enumerate();
        let mut writes = Vec::with_capacity(self.members.len());
        for Member {
            session_id,
            agent_id,
            batch,
        } in self.members
        {
            let mut stored = std::collections::HashMap::new();
            let amends = !batch.prior_keys.is_empty();
            if let Some(key) = batch.prior_keys.first() {
                let (index, (ordinal, card)) = prior.next().ok_or(StoreError::InconsistentState)?;
                if ordinal != index as i64 + 1
                    || !matches!(
                        TimelineKind::parse(&card.kind)?,
                        TimelineKind::ToolProposal
                            | TimelineKind::ToolDispatch
                            | TimelineKind::ApprovalStart
                            | TimelineKind::ApprovalEnd
                            | TimelineKind::WaitStart
                            | TimelineKind::WaitEnd
                    )
                {
                    return Err(StoreError::InconsistentState);
                }
                stored.insert(key.clone(), card);
            }
            let cards = batch.resolve(stored)?;
            if amends && cards.updates.len() != 1 {
                return Err(StoreError::InconsistentState);
            }
            writes.push(MemberWrites {
                session_id,
                agent_id,
                cards,
            });
        }
        if prior.next().is_some() {
            return Err(StoreError::InconsistentState);
        }
        Ok(writes)
    }
}
