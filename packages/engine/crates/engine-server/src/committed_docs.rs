//! MB-01, SV-03. Read one committed projection for the whole watching scope.

use std::sync::Arc;

use anywhere_engine_store::store::{
    RunVersion, StoreError,
    observe::{ObserveError, ObserveTarget, docs::{CommittedDocsStore, DocsBatch, DocsCoverage, ParentRevision}},
};

use crate::message_bus::{BusError, MessageBus, ObservationEvent, PublishOutcome, Target, live::MAX_LIVE_DOCUMENT_BYTES};

#[derive(Clone)]
pub(crate) struct CommitCue {
    from: i64,
    revision: i64,
    projection: Option<Arc<DocsBatch>>,
    child_change: bool,
}

impl CommitCue {
    pub(crate) fn from_receipt(previous: RunVersion, committed: RunVersion) -> Option<Self> {
        Self::new(i64::try_from(previous.revision).ok()?, i64::try_from(committed.revision).ok()?)
    }

    pub(crate) fn new(from: i64, revision: i64) -> Option<Self> {
        (0 <= from && from < revision).then_some(Self { from, revision, projection: None, child_change: false })
    }

    pub(crate) fn child_change(mut self) -> Self {
        self.child_change = true;
        self
    }

    /// Only combine pending reads. A ready projection is already a complete
    /// interval and must stay on the direct publication path.
    pub(crate) fn extend_read(&mut self, next: &Self) -> bool {
        if self.projection.is_some() || next.projection.is_some() || self.revision != next.from {
            return false;
        }
        self.child_change &= next.child_change;
        self.revision = next.revision;
        true
    }

    /// Retire a fully covered read or advance the start of a partially covered one.
    pub(crate) fn apply_coverage(&mut self, coverage: DocsCoverage) -> bool {
        if self.projection.is_some() || !(coverage.from_rev..coverage.to_rev).contains(&self.from) {
            return false;
        }
        if self.revision <= coverage.to_rev {
            return true;
        }
        self.from = coverage.to_rev;
        false
    }

    pub(crate) fn with_projection(mut self, projection: Option<&Arc<DocsBatch>>) -> Self {
        self.projection = projection.cloned();
        self
    }

    pub(crate) fn ready(&self, target: Target<'_>) -> Option<&Arc<DocsBatch>> {
        self.projection.as_ref().filter(|batch| {
            let coverage = batch.coverage();
            target.matches_docs(batch.scope()) && coverage.from_rev == self.from
                && coverage.to_rev == self.revision && batch.ready_for_publication()
        })
    }
}

pub(crate) struct CommitPublication {
    pub(crate) outcome: PublishOutcome,
    /// Complete interval actually appended to the watched pipe.
    pub(crate) coverage: Option<DocsCoverage>,
}

impl CommitPublication {
    fn skipped() -> Self {
        Self { outcome: PublishOutcome::Skipped, coverage: None }
    }
}

/// MB-08. Check interest before constructing documents. The provider rechecks
/// the subscription atomically with the append.
pub(crate) async fn publish(
    store: &impl CommittedDocsStore,
    bus: &dyn MessageBus,
    target: Target<'_>,
    cue: CommitCue,
) -> Result<PublishOutcome, BusError> {
    Ok(publish_with_coverage(store, bus, target, cue).await?.outcome)
}

pub(crate) async fn publish_with_coverage(
    store: &impl CommittedDocsStore,
    bus: &dyn MessageBus,
    target: Target<'_>,
    cue: CommitCue,
) -> Result<CommitPublication, BusError> {
    // A complete projection is already materialized by the Store producer. The
    // Redis append still performs its atomic watcher check, so a separate
    // has_watch round trip only duplicates that final gate. Keep the preflight
    // for lazy cues, where it prevents an unnecessary SQL document read.
    if cue.ready(target).is_none() && !bus.has_watch(target).await? {
        return Ok(CommitPublication::skipped());
    }
    publish_watched(store, bus, target, cue).await
}

/// The caller checked this scope after the commit. The append still checks
/// the current leases atomically; no interest decision survives this call.
pub(crate) async fn publish_watched(
    store: &impl CommittedDocsStore,
    bus: &dyn MessageBus,
    target: Target<'_>,
    cue: CommitCue,
) -> Result<CommitPublication, BusError> {
    let CommitCue { from, revision, child_change, .. } = cue;
    let event = if let Some(batch) = cue.ready(target) {
        ObservationEvent::DocsBatch(batch.clone())
    } else {
        let scope = ObserveTarget { session_id: target.session_id, agent_id: target.agent_id };
        let docs = if child_change {
            store.committed_parent_docs(target.product_id, scope, from, revision).await
        } else {
            store.committed_docs(target.product_id, scope, from, revision).await
        };
        match docs {
            Ok(batch) if target.matches_docs(batch.scope()) => {
                let coverage = batch.coverage();
                if coverage.from_rev != from || coverage.to_rev < revision {
                    return Err(BusError::Unavailable);
                }
                ObservationEvent::DocsBatch(Arc::new(crate::observe::usage::committed(batch).await))
            }
            Ok(_) => return Err(BusError::Unavailable),
            // Revocation or removal of the target has no document to hand off.
            Err(ObserveError::Store(
                StoreError::SessionArchived | StoreError::AgentNotFound | StoreError::UnverifiedProduct | StoreError::Forbidden,
            )) => return Ok(CommitPublication::skipped()),
            // The reader's existing bounded SQL recovery handles a gap or a lost batch.
            Err(_) => ObservationEvent::Docs { revision },
        }
    };
    let coverage = match &event {
        // The local bus may replace a larger batch with a revision cue. Reuse
        // only coverage that both transports can append as a document batch.
        ObservationEvent::DocsBatch(batch) if batch.encoded_len() <= MAX_LIVE_DOCUMENT_BYTES => {
            Some(batch.coverage())
        }
        _ => None,
    };
    let outcome = bus.publish_observation(target, event).await?;
    Ok(CommitPublication {
        outcome,
        coverage: coverage.filter(|_| outcome == PublishOutcome::Published),
    })
}

/// SV-10. Resolve the parent of the subagent `agent_id` and the interval its
/// commit has to be appended to on that parent's event pipe, the main agent's.
/// The parent's connection reads only the parent's own pipe, and a child's
/// commit raises the parent's revision in the same transaction; this interval is
/// what tells that pipe about it.
///
/// The child's commit names an interval of the parent's revision of width one
/// (`rev - 1, rev`]: a commit raises the parent exactly once, and a main agent
/// that has moved on since only makes `rev` larger, which still covers the
/// directory, because the directory is versioned by the parent's revision and is
/// always read whole. A reader that is further behind than that falls back to its
/// own catch-up. A main agent, or a child of an archived session, has no parent.
///
/// Used by paths without a fresh commit receipt (the pump, a stop, a block
/// resolution). The caller checks interest before reading the documents.
pub(crate) async fn parent_pipe(
    store: &impl CommittedDocsStore,
    target: Target<'_>,
) -> Result<Option<(ParentRevision, CommitCue)>, BusError> {
    let parent = store.parent_revision(target.product_id, target.session_id, target.agent_id)
        .await.map_err(|_| BusError::Unavailable)?;
    let Some(parent) = parent else {
        return Ok(None);
    };
    let Some(cue) = CommitCue::new(parent.revision.saturating_sub(1), parent.revision) else {
        return Ok(None);
    };
    Ok(Some((parent, cue.child_change())))
}
