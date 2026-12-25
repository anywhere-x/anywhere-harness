//! A bounded publication assembled from one authorized head. The adapter
//! supplies fields and cards from that head's snapshot, never inferred state.
use super::*;
use crate::store::observe::{ContextSnapshot, ContextWireInput, external_waits::WaitHead};

pub(crate) const PUBLICATION_CONTEXT_ROWS: usize = 32;
pub(crate) const PUBLICATION_CONTEXT_MESSAGE_BYTES: usize = 8192;

pub(crate) struct PublicationHead {
    pub(crate) rev: i64,
    pub(crate) agent_rev: i64,
    pub(crate) inbox_rev: i64,
    pub(crate) children_changed: bool,
    pub(crate) inbox_count: i64,
    pub(crate) card_count: i64,
    pub(crate) card_bytes: i64,
    pub(crate) needs_archive_directory: bool,
    pub(crate) pending: WaitHead,
}

pub(crate) struct PublicationPage {
    scope: DocsScope,
    pub(crate) coverage: DocsCoverage,
    agent: Option<AgentSnapshot>,
    pub(crate) estimate: Option<ContextWireInput>,
    inbox: Option<InboxSnapshot>,
    pub(crate) count: i64,
    pending: WaitHead,
}

impl PublicationPage {
    pub(crate) fn prepare(
        request: &PublicationRead,
        head: PublicationHead,
        budget: &mut usize,
        tool_sources: Option<&str>,
        snapshot: impl FnOnce() -> Result<(AgentSnapshot, Option<ContextWireInput>), ObserveError>,
    ) -> Result<Option<Self>, ObserveError> {
        let PublicationRead(product, session, agent_id, from, min) = request;
        let window = PublicationWindow::new(*from, *min)?;
        let plan = window.plan(
            head.rev,
            head.agent_rev,
            head.inbox_rev,
            head.children_changed,
        )?;
        window.check_timeline_budget(head.card_count, head.card_bytes)?;
        if head.card_count < 0 || head.inbox_count < 0 {
            return Err(StoreError::InconsistentState.into());
        }
        if head.card_bytes as usize > *budget || plan.children || head.inbox_count != 0 {
            return Ok(None);
        }
        let mut estimate = None;
        let agent = if plan.agent {
            let (mut snapshot, wire) = snapshot()?;
            if let Some(mut wire) = wire {
                if head.needs_archive_directory {
                    return Ok(None);
                }
                if let Some(usage) = snapshot.context_usage.as_mut() {
                    usage.used = wire.usage_baseline();
                    if usage.used.is_none() {
                        if wire.bind_resolved_tools(tool_sources).is_none() {
                            return Ok(None);
                        }
                        estimate = Some(wire);
                    }
                }
            }
            Some(snapshot)
        } else {
            None
        };
        *budget -= head.card_bytes as usize;
        Ok(Some(Self {
            scope: DocsScope::new(
                ObserveTarget {
                    session_id: session,
                    agent_id,
                },
                product,
            ),
            coverage: plan.coverage,
            agent,
            estimate,
            count: head.card_count,
            inbox: plan.inbox.then_some(InboxSnapshot {
                rev: head.inbox_rev,
                items: Vec::new(),
            }),
            pending: head.pending,
        }))
    }

    pub(crate) fn finish(
        mut self,
        entries: Vec<TimelineEntry>,
        context: Option<ContextSnapshot>,
    ) -> Result<Option<DocsBatch>, ObserveError> {
        if usize::try_from(self.count) != Ok(entries.len()) {
            return Err(StoreError::InconsistentState.into());
        }
        if let Some(wire) = self.estimate.take() {
            let Some(mut snapshot) = context else {
                return Ok(None);
            };
            snapshot.wire = Some(wire);
            self.agent
                .as_mut()
                .and_then(|agent| agent.context_usage.as_mut())
                .ok_or(StoreError::InconsistentState)?
                .projection = Some(Box::new(snapshot));
        }
        let waits = if super::super::external_waits::changed(&entries) {
            if self.pending.plan()?.needs_details() {
                return Ok(None);
            }
            Some(super::super::external_waits::ExternalWaits::new(
                self.coverage.to_rev,
            ))
        } else {
            None
        };
        Ok(Some(DocsBatch::from_changes(
            self.scope,
            self.coverage,
            self.agent,
            self.inbox,
            Vec::new(),
            waits,
            entries,
        )?))
    }
}
