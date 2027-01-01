//! MB-01/02/06/07/08: Event transport and advisory run hints shared by the deployment modes.

mod cleanup;
pub(crate) mod live;
#[cfg(test)]
pub(crate) mod tests;

use std::{fmt, future::Future, pin::Pin, sync::Arc};

use anywhere_engine_store::store::observe::docs::{DocsBatch, DocsScope};
use anywhere_engine_store::store::process_reads::ProcessDirectoryBatch;
use serde::{Deserialize, Serialize};

pub(crate) use cleanup::{
    LiveRetirementFence, LiveRetirementOutcome, LiveRunCandidate, LiveScanKey, MAX_LIVE_SCAN_PAGE,
    RetirementCue,
};
pub(crate) use live::{LiveBinding, LiveChallenge, LiveEvent, LiveMutation, LiveSnapshot};

pub(crate) type BusFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, BusError>> + Send + 'a>>;
pub(crate) type SharedMessageBus = Arc<dyn MessageBus>;

pub(crate) const RETAINED_OBSERVATIONS: usize = 256;
// Support one observer per Run at the largest supported deployment size.
// This is a connection cap, independent of the history retained per target.
pub(crate) const MAX_OBSERVERS: usize = crate::config::MAX_ACTIVE_RUNS_LIMIT;
pub(crate) const HINT_CAPACITY: usize = 512;

/// An observation scope. The Store authorizes access before a subscriber can use it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Target<'a> {
    pub(crate) product_id: &'a str,
    pub(crate) session_id: &'a str,
    pub(crate) agent_id: &'a str,
}

impl Target<'_> {
    pub(crate) fn matches_docs(self, scope: &DocsScope) -> bool {
        scope.product_id == self.product_id
            && scope.session_id == self.session_id
            && scope.agent_id == self.agent_id
    }
}

/// Only the provider interprets the position. It must be checked against the same
/// target and retention state used to read later records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Cursor(String);

impl Cursor {
    pub(crate) fn new(value: &str) -> Option<Self> {
        if value.is_empty()
            || value.len() > 160
            || !value.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return None;
        }
        Some(Self(value.to_owned()))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BusError {
    Unavailable,
    AtCapacity,
    LiveUnavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PublishOutcome {
    Published,
    Skipped,
    Dropped,
}

pub(crate) enum ObservationEvent {
    Docs {
        revision: i64,
    },
    DocsBatch(Arc<DocsBatch>),
    ProcessDirectory(Arc<ProcessDirectoryBatch>),
    /// A committed write whose public receipt does not include a view revision.
    Refresh,
    Live(LiveMutation),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ObservationRecord {
    Docs { revision: i64 },
    DocsBatch(#[serde(with = "shared_docs")] Arc<DocsBatch>),
    ProcessDirectory(ProcessDirectoryBatch),
    Live(LiveEvent),
}

mod shared_docs {
    use super::*;

    pub(super) fn serialize<S: serde::Serializer>(
        batch: &Arc<DocsBatch>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        batch.as_ref().serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Arc<DocsBatch>, D::Error> {
        DocsBatch::deserialize(deserializer).map(Arc::new)
    }
}

pub(crate) enum ObservationRead {
    Event {
        cursor: Cursor,
        event: ObservationRecord,
    },
    CheckStore,
    /// The provider returned after a bounded wait with no new records.
    Idle,
    RetentionLost,
    Closed,
}

pub(crate) struct ObservationSubscription {
    pub(crate) reader: Box<dyn ObservationReader>,
    pub(crate) start: Cursor,
}

/// Dropping a reader releases the subscription. An interrupted wait is safe to retry
/// with the same `after`. Coalescing is allowed only for consecutive docs hints.
pub(crate) trait ObservationReader: Send {
    fn next<'a>(&'a mut self, after: &'a Cursor) -> BusFuture<'a, ObservationRead>;

    /// Only the next live record from the same immutable page returned by
    /// `next`. No I/O, renewal or acknowledgement. Consume it only when the
    /// caller can deliver it synchronously alongside its predecessor.
    fn visit_buffered_live(&mut self, _after: &Cursor, _accept: &mut dyn FnMut(&Cursor, LiveEvent) -> bool) {}

    /// Test-only: make the next acknowledgement reach the provider's renewal.
    #[cfg(test)]
    fn due_for_renewal(&mut self) {}

    /// Transport progress for this subscriber. This does not confirm SDK application.
    fn ack<'a>(&'a mut self, _after: &'a Cursor) -> BusFuture<'a, ()> {
        Box::pin(std::future::ready(Ok(())))
    }

    /// Capture the provider's current tail inside this same subscription, after the
    /// reader's position was trimmed. `Ok(Some(cursor))` relocates the reader and the
    /// caller continues with the returned position; it never takes another observer slot,
    /// so a subscription at the observer cap can still recover in place. `Ok(None)` means
    /// this provider has no in-place relocation and the caller must subscribe anew.
    /// No caller-supplied position is accepted: the provider alone chooses the new one.
    fn reanchor<'a>(&'a mut self) -> BusFuture<'a, Option<Cursor>> {
        Box::pin(std::future::ready(Ok(None)))
    }

    fn close(&mut self) -> BusFuture<'_, ()> {
        Box::pin(std::future::ready(Ok(())))
    }
}

/// MB-01 and MB-07 carry both optional identities explicitly, plus the product
/// declared by the producer from the verified row it acted on. There is no
/// default product and the dispatcher never resolves one from the IDs: the
/// scheduler keys its in-flight tasks by `(product, session, agent)`. A receiver
/// queries the Store and checks its lease before acting on either kind of hint.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Hint {
    Wake {
        product_id: String,
        session_id: String,
        agent_id: String,
    },
    Stopped {
        product_id: String,
        session_id: String,
        agent_id: String,
        run_id: Option<String>,
        delivery_id: Option<String>,
    },
}

pub(crate) trait HintReader: Send {
    fn next(&mut self) -> BusFuture<'_, Option<Hint>>;
}

/// SV-13. A single preflight for one confirmed step. Do not poll the removal
/// until docs have been published (or no reader exists). Only a definite
/// conflict permits rechecking the captured identities.
pub(crate) struct StepCapture<'a> {
    pub(crate) watched: bool,
    pub(crate) identities: Vec<live::LiveIdentity>,
    pub(crate) remove: Option<BusFuture<'a, StepRemoval>>,
}

pub(crate) enum StepRemoval {
    Applied,
    Conflict,
}

/// One acknowledged item owned by a single Run's progress consumer. A provider
/// must compare its version with the current document before using it.
pub(crate) struct ConfirmedPreview {
    /// A size/traffic hint only. Never a subscription or authorization grant.
    pub(crate) published: bool,
    pub(crate) etag: String,
    pub(crate) encoded_item: String,
    /// Only a tool start acknowledged together with this preview proves
    /// that its private Stop evidence was stored under the same version.
    pub(crate) evidence: Option<live::LiveItem>,
    pub(crate) rev: u64,
    pub(crate) count: usize,
    pub(crate) bytes: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct PublicationStats {
    pub(crate) docs: ChannelStats,
    pub(crate) live: ChannelStats,
    pub(crate) hints: ChannelStats,
}

/// Confirmed publications on this node. Byte counts cover the stream's fields
/// and values or the Pub/Sub payload. Unconfirmed attempts can include lost replies.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct ChannelStats {
    pub(crate) count: u64,
    pub(crate) bytes: u64,
    pub(crate) unconfirmed: u64,
}

pub(crate) trait MessageBus: Send + Sync {
    #[cfg(feature = "database-contract-tests")]
    fn publication_stats(&self) -> Option<PublicationStats> {
        None
    }

    /// In-memory readers register while taking the tail. Other providers perform the
    /// same retention check and tail capture as one operation in their storage.
    fn subscribe<'a>(
        &'a self,
        target: Target<'a>,
    ) -> BusFuture<'a, ObservationSubscription>;

    /// Reads progress only. A target with no live state has an empty snapshot.
    fn observation_snapshot<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, LiveSnapshot>;

    /// Optional immutable identity for sharing an encoded public snapshot on this node.
    fn preview_snapshot<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, (LiveSnapshot, Option<String>)> {
        Box::pin(async move { Ok((self.observation_snapshot(target).await?, None)) })
    }

    /// An atomic internal capture for Stop. The Store independently checks its scope and lease.
    fn stop_snapshot<'a>(
        &'a self,
        _target: Target<'a>,
    ) -> BusFuture<'a, Option<(LiveBinding, LiveSnapshot)>> {
        Box::pin(std::future::ready(Err(BusError::LiveUnavailable)))
    }

    fn prepare_live<'a>(&'a self, _target: Target<'a>) -> BusFuture<'a, LiveChallenge> {
        Box::pin(std::future::ready(Err(BusError::LiveUnavailable)))
    }

    /// The caller verifies the Store lease before and after activation. The provider compares
    /// the challenge and replaces the binding together with the volatile document. `owner`
    /// is the Store's non-reversible observation witness, never the lease credential itself.
    fn activate_live<'a>(
        &'a self,
        _target: Target<'a>,
        _challenge: &'a LiveChallenge,
        _owner: &'a str,
    ) -> BusFuture<'a, LiveBinding> {
        Box::pin(std::future::ready(Err(BusError::LiveUnavailable)))
    }

    /// Test-only: read the binding a live writer currently holds. No production
    /// path asks a bus for it (the stop path reads the snapshot instead); the
    /// live-retirement and stream fixtures use it to assert a binding is gone.
    #[cfg(test)]
    fn live_binding<'a>(&'a self, _target: Target<'a>) -> BusFuture<'a, Option<LiveBinding>> {
        Box::pin(std::future::ready(Err(BusError::LiveUnavailable)))
    }

    /// Docs and refresh are disposable hints. Live writes require atomic application to the
    /// document and stream by a configured live store. An unavailable store rejects the write.
    fn publish_observation<'a>(
        &'a self,
        target: Target<'a>,
        event: ObservationEvent,
    ) -> BusFuture<'a, PublishOutcome>;

    fn publish_progress<'a>(
        &'a self, target: Target<'a>, mutation: LiveMutation, preview: &'a mut Option<ConfirmedPreview>,
    ) -> BusFuture<'a, PublishOutcome> {
        *preview = None;
        self.publish_observation(target, ObservationEvent::Live(mutation))
    }

    /// Apply the ordered replacement. `None` means no change was made.
    fn try_model_transition<'a>(
        &'a self, target: Target<'a>, binding: &'a LiveBinding, keys: &'a [String],
        item: &'a live::LiveItem, remove_first: bool, preview: &'a mut Option<ConfirmedPreview>,
    ) -> BusFuture<'a, Option<PublishOutcome>> {
        self.try_model_transition_with_tool(target, binding, keys, item, remove_first, None, preview)
    }

    /// If the very first tool fragment already identifies the call, also
    /// install its preview after the evidence and attempt-marker removal.
    fn try_model_transition_with_tool<'a>(
        &'a self,
        _target: Target<'a>,
        _binding: &'a LiveBinding,
        _keys: &'a [String],
        _item: &'a live::LiveItem,
        _remove_first: bool,
        _first_tool: Option<&'a live::LiveItem>,
        preview: &'a mut Option<ConfirmedPreview>,
    ) -> BusFuture<'a, Option<PublishOutcome>> {
        *preview = None;
        Box::pin(std::future::ready(Ok(None)))
    }

    /// An exact, already watched base and a complete projection can be
    /// settled atomically. False means nothing was written. An error never
    /// authorizes another speculative attempt.
    fn try_publish_step<'a>(
        &'a self, _target: Target<'a>, _binding: &'a LiveBinding, _run_id: &'a str, _step: u64,
        _preview: &'a ConfirmedPreview, _docs: &'a DocsBatch,
    ) -> BusFuture<'a, bool> {
        Box::pin(std::future::ready(Ok(false)))
    }

    /// An exact terminal preview may retire together with its writer.
    /// Without a document this is allowed only if the same operation
    /// establishes that nobody is watching. False means no mutation.
    fn try_finish_preview<'a>(
        &'a self, _target: Target<'a>, _binding: &'a LiveBinding, _run_id: &'a str,
        _preview: &'a ConfirmedPreview, _docs: Option<&'a DocsBatch>,
    ) -> BusFuture<'a, bool> {
        Box::pin(std::future::ready(Ok(false)))
    }

    /// A provider may combine the step snapshot with the interest check.
    /// Only the complete, still-current base may retire immediately, and
    /// only if that same atomic operation sees no observer.
    /// None leaves both operations to the ordinary publication path.
    fn try_capture_step<'a>(
        &'a self, _target: Target<'a>, _binding: &'a LiveBinding, _run_id: &'a str, _step: u64,
        _preview: Option<ConfirmedPreview>,
    ) -> BusFuture<'a, Option<StepCapture<'a>>> {
        Box::pin(std::future::ready(Ok(None)))
    }

    /// An advisory preflight for constructing a batch. The provider rechecks
    /// subscription validity atomically with append.
    fn has_watch<'a>(&'a self, _target: Target<'a>) -> BusFuture<'a, bool> {
        Box::pin(std::future::ready(Err(BusError::Unavailable)))
    }

    fn live_scan_boundary(&self) -> BusFuture<'_, Option<LiveScanKey>> {
        Box::pin(std::future::ready(Err(BusError::LiveUnavailable)))
    }

    /// Return at most `limit` candidates after the cursor and through `until`,
    /// in scan-key order. An empty page ends this round.
    fn live_scan_page<'a>(
        &'a self,
        _after: Option<&'a LiveScanKey>,
        _until: &'a LiveScanKey,
        _limit: usize,
    ) -> BusFuture<'a, Vec<LiveRunCandidate>> {
        Box::pin(std::future::ready(Err(BusError::LiveUnavailable)))
    }

    fn capture_live_retirement<'a>(
        &'a self,
        _target: Target<'a>,
        _run_id: &'a str,
    ) -> BusFuture<'a, Option<LiveRetirementFence>> {
        Box::pin(std::future::ready(Err(BusError::LiveUnavailable)))
    }

    /// `cue` is the SQL closure established for this exact Run. On a matching
    /// fence, retire only that Run and order any remove after its terminal docs cue.
    fn retire_terminal_live<'a>(
        &'a self,
        _fence: &'a LiveRetirementFence,
        _cue: RetirementCue,
    ) -> BusFuture<'a, LiveRetirementOutcome> {
        Box::pin(std::future::ready(Err(BusError::LiveUnavailable)))
    }

    fn subscribe_hints(&self) -> BusFuture<'_, Box<dyn HintReader>>;
    fn publish_hint(&self, hint: Hint) -> BusFuture<'_, PublishOutcome>;
    fn ready(&self) -> BusFuture<'_, bool>;
    fn close(&self);
}
