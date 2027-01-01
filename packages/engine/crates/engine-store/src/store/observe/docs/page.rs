//! A bounded publication assembled from one authorized head. The adapter
//! supplies fields and cards from that head's snapshot, never inferred state.
use super::*;
use crate::store::observe::{ContextEntry, ContextSnapshot, ContextWireInput, external_waits::WaitHead};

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

/// A hint to obtain a complete, independently authorized interval in a
/// second statement. The first snapshot contributes no document contents.
#[derive(Clone, Copy)]
pub(crate) enum PublicationSupplement {
    Inbox,
    Directory,
}

impl PublicationHead {
    pub(crate) fn supplement(&self, request: &PublicationRead) -> Option<PublicationSupplement> {
        if self.card_count != 0 || self.agent_rev > request.3 {
            return None;
        }
        match (self.children_changed, self.inbox_rev > request.3) {
            (true, false) if !self.pending.pending_children => Some(PublicationSupplement::Directory),
            (false, true) if self.inbox_count > 0 => Some(PublicationSupplement::Inbox),
            _ => None,
        }
    }
}

impl PublicationRead {
    pub(crate) fn inbox_only(
        &self,
        rev: i64,
        agent_rev: i64,
        inbox: InboxSnapshot,
    ) -> Result<Option<DocsBatch>, ObserveError> {
        let Self(product, session_id, agent_id, from, min) = self;
        let plan = PublicationWindow::new(*from, *min)?.plan(rev, agent_rev, inbox.rev, false)?;
        if plan.agent || !plan.inbox {
            return Ok(None);
        }
        let scope = DocsScope::new(ObserveTarget { session_id, agent_id }, product);
        Ok(Some(DocsBatch::from_changes(scope, plan.coverage, None, Some(inbox), Vec::new(), None, Vec::new())?))
    }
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

/// Input order is not a transport guarantee for aggregated database rows.
/// Restore the committed order before lifting summary entries to the front.
pub(crate) fn decode_inline_context(
    raw: Option<&str>,
) -> Result<Option<Vec<ContextEntry>>, ObserveError> {
    let Some(raw) = raw else { return Ok(None); };
    let mut rows: Vec<(String, i64, i64, Option<String>)> = serde_json::from_str(raw)
        .map_err(|_| StoreError::InconsistentState)?;
    if rows.len() > PUBLICATION_CONTEXT_ROWS || rows.iter().any(|(_, _, _, message)| message.is_none()) {
        return Ok(None);
    }
    rows.sort_unstable_by_key(|(_, seq, idx, _)| (*seq, *idx));
    let mut summaries = Vec::new();
    let mut messages = Vec::new();
    for (key, seq, _, message) in rows {
        match ContextEntry::from_stored(key, seq, message.as_deref()) {
            Ok(Some(entry)) if entry.message.get("role").and_then(Value::as_str) == Some("summary-info") => summaries.push(entry),
            Ok(Some(entry)) => messages.push(entry),
            Ok(None) => {}
            Err(_) => return Ok(None),
        }
    }
    summaries.extend(messages);
    Ok(Some(summaries))
}

impl PublicationPage {
    /// One authorized statement per group. Discard incomplete intervals
    /// without spending a sibling's budget. The caller must repeat all reads
    /// and authority checks for such an interval in a fresh snapshot.
    pub(crate) fn inline(
        request: &PublicationRead,
        head: PublicationHead,
        budget: &mut usize,
        tool_sources: Option<&str>,
        snapshot: impl FnOnce() -> Result<(AgentSnapshot, Option<ContextWireInput>), ObserveError>,
        context: Option<&str>,
        cards: impl FnOnce(i64) -> Result<Option<Vec<super::super::card::Card>>, ObserveError>,
    ) -> Result<Option<DocsBatch>, ObserveError> {
        let mut remaining = *budget;
        let Some(page) = Self::prepare(request, head, &mut remaining, tool_sources, snapshot)? else {
            return Ok(None);
        };
        let context = if page.estimate.is_some() {
            let Some(entries) = decode_inline_context(context)? else { return Ok(None); };
            Some(ContextSnapshot::new(page.coverage.to_rev, entries))
        } else {
            None
        };
        let Some(cards) = cards(page.count)? else { return Ok(None); };
        let entries = cards.into_iter()
            .map(|card| super::super::card::public_entry(&request.2, card, page.coverage.to_rev))
            .collect::<Result<Vec<_>, _>>()?;
        let answer = page.finish(entries, context)?;
        if answer.is_some() {
            *budget = remaining;
        }
        Ok(answer)
    }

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
        if head.inbox_count == -1 {
            return Err(ObserveError::FrameTooLarge);
        }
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
