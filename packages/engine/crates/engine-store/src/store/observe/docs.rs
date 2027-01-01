//! MB-01, SV-03, V-20. A shared, bounded committed-documents batch.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    io::{self, Write},
    sync::Arc,
};

use serde::{Deserialize, Deserializer, Serialize, Serializer, ser::SerializeMap};
use serde_json::{Map, Value};

use super::{
    AgentSnapshot, InboxSnapshot, MAX_TIMELINE_CHANGES, ObserveError, ObserveTarget,
    TimelineChanges, TimelineEntry, TimelineKind, decode_public_metadata, timeline_fields,
};
use crate::store::{StoreError, valid_identifier};

mod page;
pub(crate) use page::{
    PUBLICATION_CONTEXT_MESSAGE_BYTES, PUBLICATION_CONTEXT_ROWS, PublicationHead, PublicationPage, PublicationSupplement, decode_inline_context,
};

pub const MAX_DOCS_REVISION: i64 = (1 << 53) - 1;
pub(crate) const MAX_SUBAGENT_CHANGES: usize = 512;
pub const MAX_DOCS_BATCH_BYTES: usize = 16 * 1024 * 1024;

pub(crate) fn directory_read_limit(after: Option<i64>) -> i64 {
    if after.is_some() {
        MAX_SUBAGENT_CHANGES as i64 + 1
    } else {
        i64::MAX
    }
}

/// Trusted publisher port. The caller checks for an active subscription and uses
/// the scope and versions from a committed write receipt. Providers read the
/// current owner, document versions, and content inside one read-only snapshot.
pub trait CommittedDocsStore: Send + Sync {
    fn committed_docs(
        &self,
        product_id: &str,
        target: ObserveTarget<'_>,
        from_rev: i64,
        min_committed_rev: i64,
    ) -> impl std::future::Future<Output = Result<DocsBatch, ObserveError>> + Send;

    /// SV-10. A child announced a revision on the parent's pipe. The hint
    /// never proves that this is the only change. Return the same authorized
    /// document interval as committed_docs, including concurrent parent writes.
    fn committed_parent_docs(
        &self,
        product_id: &str,
        target: ObserveTarget<'_>,
        from_rev: i64,
        min_committed_rev: i64,
    ) -> impl std::future::Future<Output = Result<DocsBatch, ObserveError>> + Send {
        self.committed_docs(product_id, target, from_rev, min_committed_rev)
    }

    /// SV-10. After a subagent's commit, the parent whose event pipe must be told,
    /// with that parent's current document revision. `None` when `agent_id` is not a
    /// subagent of an unarchived session (a main agent has no parent to notify).
    ///
    /// Read after the subagent's transaction has committed, so the revision is at
    /// least the one that transaction gave the parent; a later one is equally valid
    /// because each changed child is read through the latest committed parent revision.
    /// The default reports no parent, which is correct for a store without subagents.
    fn parent_revision(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
    ) -> impl std::future::Future<Output = Result<Option<ParentRevision>, StoreError>> + Send {
        let _ = (product_id, session_id, agent_id);
        async { Ok(None) }
    }
}

/// The parent a subagent commit has to be announced to (SV-10).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParentRevision {
    pub agent_id: String,
    /// The parent's `rev`: the revision its event pipe is caught up to once this
    /// commit has been delivered.
    pub revision: i64,
}

/// One slot per committed child lookup, including missing and archived parents.
#[derive(Serialize)]
pub(crate) struct ParentCheck(pub(crate) String, pub(crate) String, pub(crate) String);

impl ParentCheck {
    pub(crate) fn bounded(product: &str, session: &str, agent: &str) -> Option<Self> {
        [product, session, agent]
            .iter()
            .all(|id| id.len() <= crate::store::read_batch::MAX_IDENTIFIER_BYTES)
            .then(|| Self(product.into(), session.into(), agent.into()))
    }

    pub(crate) fn result((agent, rev): (Option<String>, Option<i64>)) -> Option<ParentRevision> {
        agent
            .zip(rev)
            .map(|(agent_id, revision)| ParentRevision { agent_id, revision })
    }
}

/// One authorized publication interval. Repeated subjects with different
/// floors are separate requests, never a union of their visible changes.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct PublicationRead(
    pub(crate) String,
    pub(crate) String,
    pub(crate) String,
    pub(crate) i64,
    pub(crate) i64,
);

impl PublicationRead {
    pub(crate) const GROUP_LIMIT: usize = 8;

    pub(crate) fn bounded(&self) -> bool {
        [&self.0, &self.1, &self.2]
            .iter()
            .all(|id| id.len() <= crate::store::read_batch::MAX_IDENTIFIER_BYTES)
    }
}

/// A child cue is a hint, not evidence that the parent had no other changes.
/// An adapter supplies an authorized head only after proving the complete changed
/// child interval, no parent cards and no pending child blocks in the same statement.
#[derive(Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct DirectoryRead(pub(crate) PublicationRead);

/// None requires a fresh authorized snapshot, never a partial publication.
pub(crate) type DirectoryAnswer = Option<Result<DocsBatch, ObserveError>>;

impl DirectoryRead {
    pub(crate) fn bounded(
        product: &str,
        session: &str,
        agent: &str,
        from: i64,
        min: i64,
    ) -> Option<Self> {
        [product, session, agent]
            .iter()
            .all(|id| id.len() <= crate::store::read_batch::MAX_IDENTIFIER_BYTES)
            .then(|| {
                Self(PublicationRead(
                    product.into(),
                    session.into(),
                    agent.into(),
                    from,
                    min,
                ))
            })
    }

    pub(crate) fn project(
        &self,
        rev: i64,
        agent_rev: i64,
        inbox_rev: i64,
        blocks: Option<&str>,
        config: Option<&str>,
        decode: impl FnOnce(
            &str,
            Option<&super::RawFields<'_>>,
            i64,
        ) -> Result<super::SubagentsSnapshot, ObserveError>,
    ) -> Result<Option<DocsBatch>, ObserveError> {
        let PublicationRead(product, session, agent, from, min) = &self.0;
        let plan = PublicationWindow::new(*from, *min)?.plan(rev, agent_rev, inbox_rev, true)?;
        if plan.agent || plan.inbox {
            return Ok(None);
        }
        let pending = crate::store::blocking::projection::decode_pending(blocks)?;
        if !super::external_waits::external_keys(&pending).is_empty() {
            return Ok(None);
        }
        let config = config.map(super::raw_fields).transpose()?;
        let children = decode(agent, config.as_ref(), rev)?;
        if children.rev != rev
            || children.items.is_empty()
            || children.items.len() > MAX_SUBAGENT_CHANGES
            || children.items.iter().any(|child| !plan.coverage.includes(child.change_rev))
        {
            return Err(StoreError::InconsistentState.into());
        }
        let scope = DocsScope::new(
            ObserveTarget {
                session_id: session,
                agent_id: agent,
            },
            product,
        );
        Ok(Some(DocsBatch::from_changes(
            scope,
            plan.coverage,
            None,
            None,
            children.items,
            Some(super::external_waits::ExternalWaits::new(rev)),
            Vec::new(),
        )?))
    }

    // SQL can omit a denied or ineligible interval. Keep its own slot for a
    // fresh read; neither duplicates nor adjacent windows may shift replies.
    pub(crate) fn answers<R>(
        requests: &[Self],
        rows: Vec<R>,
        slot: impl Fn(&R) -> Result<i64, StoreError>,
        decode: impl Fn(&Self, &R) -> Result<Option<DocsBatch>, ObserveError>,
    ) -> Result<Vec<DirectoryAnswer>, StoreError> {
        let mut ordered: Vec<_> = requests.iter().map(|_| None).collect();
        for row in rows {
            let index = usize::try_from(slot(&row)?)
                .ok()
                .and_then(|n| n.checked_sub(1))
                .filter(|&i| i < requests.len())
                .ok_or(StoreError::InconsistentState)?;
            if ordered[index].replace(row).is_some() {
                return Err(StoreError::InconsistentState);
            }
        }
        Ok(requests
            .iter()
            .zip(ordered)
            .map(|(request, row)| row.and_then(|row| decode(request, &row).transpose()))
            .collect())
    }
}

/// The provider supplies revisions and an indexed directory probe from
/// one snapshot. Only documents changed after the consumer's floor are read.
pub(crate) struct PublicationPlan {
    pub(crate) coverage: DocsCoverage,
    pub(crate) agent: bool,
    pub(crate) inbox: bool,
    pub(crate) children: bool,
}

pub(crate) struct PublicationWindow {
    pub(crate) from_rev: i64,
    min_committed_rev: i64,
}

impl PublicationWindow {
    pub(crate) fn new(from_rev: i64, min_committed_rev: i64) -> Result<Self, ObserveError> {
        if from_rev < 0 || min_committed_rev > MAX_DOCS_REVISION || from_rev >= min_committed_rev {
            return Err(ObserveError::InvalidArgument);
        }
        Ok(Self {
            from_rev,
            min_committed_rev,
        })
    }

    pub(crate) fn coverage(
        &self,
        rev: i64,
        agent_rev: i64,
        inbox_rev: i64,
    ) -> Result<DocsCoverage, ObserveError> {
        if !(self.min_committed_rev..=MAX_DOCS_REVISION).contains(&rev)
            || ![agent_rev, inbox_rev]
                .into_iter()
                .all(|doc_rev| (0..=rev).contains(&doc_rev))
        {
            return Err(StoreError::InconsistentState.into());
        }
        Ok(DocsCoverage {
            from_rev: self.from_rev,
            to_rev: rev,
        })
    }

    pub(crate) fn plan(
        &self,
        rev: i64,
        agent_rev: i64,
        inbox_rev: i64,
        children_changed: bool,
    ) -> Result<PublicationPlan, ObserveError> {
        Ok(PublicationPlan {
            coverage: self.coverage(rev, agent_rev, inbox_rev)?,
            agent: agent_rev > self.from_rev,
            inbox: inbox_rev > self.from_rev,
            children: children_changed,
        })
    }

    pub(crate) fn check_timeline_budget(&self, count: i64, bytes: i64) -> Result<(), ObserveError> {
        if count > MAX_TIMELINE_CHANGES as i64 {
            return Err(ObserveError::ChangeLimitExceeded);
        }
        if !(0..=MAX_DOCS_BATCH_BYTES as i64).contains(&bytes) {
            return Err(ObserveError::FrameTooLarge);
        }
        Ok(())
    }
}

impl From<DocsBatchError> for ObserveError {
    fn from(error: DocsBatchError) -> Self {
        match error {
            DocsBatchError::TooLarge => Self::FrameTooLarge,
            _ => StoreError::InconsistentState.into(),
        }
    }
}

/// Internal scope. The producer takes product identity from the persisted session owner.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DocsScope {
    pub session_id: String,
    pub agent_id: String,
    pub product_id: String,
}

impl DocsScope {
    pub fn new(target: ObserveTarget<'_>, product_id: &str) -> Self {
        Self {
            session_id: target.session_id.to_owned(),
            agent_id: target.agent_id.to_owned(),
            product_id: product_id.to_owned(),
        }
    }

    fn valid(&self) -> bool {
        [&self.session_id, &self.agent_id, &self.product_id]
            .into_iter()
            .all(|identity| valid_identifier(identity))
    }
}

/// Covers the complete set of changes in `(from_rev, to_rev]` at the final version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DocsCoverage {
    pub from_rev: i64,
    pub to_rev: i64,
}

impl DocsCoverage {
    fn includes(self, revision: i64) -> bool {
        self.from_rev < revision && revision <= self.to_rev
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DocsBatchError {
    InvalidCoverage,
    ScopeMismatch,
    InvalidDocument,
    Gap,
    Conflict,
    TooLarge,
}

impl fmt::Display for DocsBatchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidCoverage => "invalid committed document coverage",
            Self::ScopeMismatch => "committed document scope mismatch",
            Self::InvalidDocument => "invalid committed document shape",
            Self::Gap => "gap between committed document batches",
            Self::Conflict => "conflicting committed document batches",
            Self::TooLarge => "committed document batch exceeds its resource limits",
        })
    }
}

impl std::error::Error for DocsBatchError {}

pub enum DocsDelivery<'a> {
    AlreadyCovered,
    NeedsCatchUp,
    Send(DocsFrame<'a>),
}

/// A commit can supply its own timeline and agent, but not a pending-wait
/// document. Missing evidence leaves the entire interval to the authorized reader.
pub(crate) struct CommitDocs {
    scope: DocsScope,
    coverage: DocsCoverage,
    entries: Vec<TimelineEntry>,
}

/// Facts from the same statement snapshot, or a post-lock probe when the
/// initial snapshot can predate a lock wait. A child can write on another node.
#[derive(Clone, Copy)]
pub(crate) struct PublicationScope {
    pub owner_enabled: bool,
    pub children_changed: bool,
    pub pending_children: bool,
}

impl PublicationScope {
    pub(crate) fn current(self) -> bool {
        self.owner_enabled && !self.children_changed && !self.pending_children
    }
}

/// A receipt can supply cards and the agent, never the inbox or blocked waits.
#[derive(Clone, Copy)]
pub(crate) struct CommitHead {
    pub owner_enabled: bool,
    pub main: bool,
    pub suspended: bool,
    pub rev: i64,
    pub agent_rev: i64,
    pub inbox_rev: i64,
    pub last_child_change: Option<i64>,
    pub pending_children: bool,
}

impl CommitHead {
    pub(crate) fn direct_plan(self, previous: i64, version: i64) -> Option<PublicationPlan> {
        let scope = PublicationScope {
            owner_enabled: self.owner_enabled,
            children_changed: self.last_child_change.is_some_and(|rev| !(0..=previous).contains(&rev)),
            pending_children: self.pending_children,
        };
        if !self.main || self.suspended || self.rev != version || !scope.current() {
            return None;
        }
        let plan = PublicationWindow::new(previous, version).ok()?
            .plan(self.rev, self.agent_rev, self.inbox_rev, scope.children_changed).ok()?;
        (!plan.inbox).then_some(plan)
    }
}

impl CommitDocs {
    pub(crate) fn capture(
        scope: DocsScope,
        from_rev: i64,
        to_rev: i64,
        card_count: usize,
        decode: impl FnOnce() -> Option<Vec<TimelineEntry>>,
    ) -> Option<Self> {
        let coverage = DocsCoverage { from_rev, to_rev };
        // Reject oversized projections before cloning or decoding their cards.
        DocsBatch::validate_bounds(&scope, coverage, card_count).ok()?;
        let entries = decode()?;
        if entries.len() != card_count || super::external_waits::changed(&entries) {
            return None;
        }
        Some(Self {
            scope,
            coverage,
            entries,
        })
    }

    pub(crate) fn finish(self, agent: Option<AgentSnapshot>) -> Option<Arc<DocsBatch>> {
        DocsBatch::from_changes(
            self.scope,
            self.coverage,
            agent,
            None,
            Vec::new(),
            None,
            self.entries,
        )
        .ok()
        .map(Arc::new)
    }
}

/// Internal record. Cloning shares the same immutable projection across subscribers.
#[derive(Clone)]
pub struct DocsBatch {
    packet: Arc<Packet>,
    encoded_len: usize,
    // Private input captured with the batch. Serialization only uses `packet`.
    context_projection: Option<Arc<super::ContextSnapshot>>,
}

impl PartialEq for DocsBatch {
    fn eq(&self, other: &Self) -> bool {
        self.packet == other.packet
    }
}

impl fmt::Debug for DocsBatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DocsBatch")
            .field("coverage", &self.coverage())
            .field("encoded_len", &self.encoded_len)
            .finish_non_exhaustive()
    }
}

impl DocsBatch {
    /// The caller has read the complete interval after `from_rev` in a single
    /// committed Store snapshot. The snapshot's revision is the batch endpoint.
    pub fn from_snapshot(
        scope: DocsScope,
        from_rev: i64,
        snapshot: TimelineChanges,
    ) -> Result<Self, DocsBatchError> {
        // The caller read the snapshot and its child rows in one transaction.
        Self::from_changes(
            scope,
            DocsCoverage {
                from_rev,
                to_rev: snapshot.rev,
            },
            Some(snapshot.agent),
            Some(snapshot.inbox),
            snapshot.subagents.items,
            Some(snapshot.external_waits),
            snapshot.entries,
        )
    }

    /// Provider entry point for a projection that read only the changed documents.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_changes(
        scope: DocsScope,
        coverage: DocsCoverage,
        agent: Option<AgentSnapshot>,
        inbox: Option<InboxSnapshot>,
        subagents: Vec<super::SubagentRow>,
        external_waits: Option<super::external_waits::ExternalWaits>,
        entries: Vec<TimelineEntry>,
    ) -> Result<Self, DocsBatchError> {
        Self::validate_bounds(&scope, coverage, entries.len())?;
        if agent
            .as_ref()
            .is_some_and(|agent| agent.agent_id != scope.agent_id)
        {
            return Err(DocsBatchError::ScopeMismatch);
        }
        let snapshot_rev_valid = |rev| (0..=coverage.to_rev).contains(&rev);
        if agent
            .as_ref()
            .is_some_and(|agent| !snapshot_rev_valid(agent.summary.rev))
            || inbox
                .as_ref()
                .is_some_and(|inbox| !snapshot_rev_valid(inbox.rev))
        {
            return Err(DocsBatchError::InvalidCoverage);
        }
        let mut agent = agent.filter(|agent| coverage.includes(agent.summary.rev));
        let context_projection = agent
            .as_mut()
            .and_then(AgentSnapshot::take_context_projection)
            .map(Arc::from);
        let docs = Documents {
            agent: agent.map(|agent| {
                let last_activity_at = agent.last_activity_at;
                let mut document = agent.into_json(false);
                document["last_activity_at"] = serde_json::json!(last_activity_at);
                Snapshot(document)
            }),
            inbox: inbox
                .filter(|inbox| coverage.includes(inbox.rev))
                .map(|inbox| Snapshot(inbox.into_json())),
            subagents: subagents
                .into_iter()
                .filter(|row| row.change_rev > coverage.from_rev)
                .map(|row| SubagentChange {
                    rev: row.change_rev,
                    item: row.into_json(),
                })
                .collect(),
            external_waits: external_waits.filter(|waits| coverage.includes(waits.rev)),
            timeline: entries.into_iter().map(Entry::from).collect(),
        };
        let mut batch = Self::try_from(Packet {
            scope,
            from_rev: coverage.from_rev,
            to_rev: coverage.to_rev,
            docs,
        })?;
        batch.context_projection = context_projection;
        Ok(batch)
    }

    pub fn take_context_projection(&mut self) -> Option<Arc<super::ContextSnapshot>> {
        self.context_projection.take()
    }

    /// A receipt can go straight to the bus only after all public fields are ready.
    pub fn ready_for_publication(&self) -> bool {
        self.context_projection.is_none()
            && self.packet.docs.agent.as_ref().is_none_or(|agent| {
                let usage = &agent.0["context_usage"];
                usage.is_null() || usage["used"].is_u64()
            })
    }

    pub fn set_context_estimate(&mut self, estimate: super::ContextUsageEstimate) {
        let mut packet = (*self.packet).clone();
        let Some(usage) = packet
            .docs
            .agent
            .as_mut()
            .and_then(|agent| agent.0.get_mut("context_usage"))
            .and_then(Value::as_object_mut)
        else {
            return;
        };
        if usage.get("used").is_none_or(|used| !used.is_null()) {
            return;
        }
        usage.insert("used".into(), serde_json::json!(estimate.used));
        usage.insert("complete".into(), serde_json::json!(estimate.complete));
        usage.insert("reason".into(), Value::Null);
        if let Ok(batch) = Self::try_from(packet) {
            *self = batch;
        }
    }

    pub fn scope(&self) -> &DocsScope {
        &self.packet.scope
    }

    pub fn coverage(&self) -> DocsCoverage {
        DocsCoverage {
            from_rev: self.packet.from_rev,
            to_rev: self.packet.to_rev,
        }
    }

    pub fn encoded_len(&self) -> usize {
        self.encoded_len
    }

    /// Call after the connection has checked its original principal and target
    /// through the current database authorization point read.
    pub fn delivery_after(
        &self,
        expected_scope: &DocsScope,
        safe_rev: i64,
        authorized_rev: i64,
    ) -> Result<DocsDelivery<'_>, DocsBatchError> {
        if self.scope() != expected_scope {
            return Err(DocsBatchError::ScopeMismatch);
        }
        let coverage = self.coverage();
        if !(0..=MAX_DOCS_REVISION).contains(&authorized_rev)
            || !(0..=authorized_rev).contains(&safe_rev)
            || coverage.to_rev > authorized_rev
        {
            return Err(DocsBatchError::InvalidCoverage);
        }
        if coverage.to_rev <= safe_rev {
            return Ok(DocsDelivery::AlreadyCovered);
        }
        if safe_rev < coverage.from_rev {
            return Ok(DocsDelivery::NeedsCatchUp);
        }
        Ok(DocsDelivery::Send(DocsFrame {
            batch: self,
            safe_rev,
        }))
    }

    /// Fold adjacent or overlapping coverage. Each document is a replacement, and
    /// each timeline key retains both its original coordinate and its latest body.
    pub fn merge(&self, other: &Self) -> Result<Self, DocsBatchError> {
        if self.scope() != other.scope() {
            return Err(DocsBatchError::ScopeMismatch);
        }
        let left = self.coverage();
        let right = other.coverage();
        if left.to_rev < right.from_rev || right.to_rev < left.from_rev {
            return Err(DocsBatchError::Gap);
        }
        let left_docs = &self.packet.docs;
        let right_docs = &other.packet.docs;
        let agent = reconcile(
            left_docs.agent.as_ref(),
            right_docs.agent.as_ref(),
            left,
            right,
        )?
        .cloned();
        let inbox = reconcile(
            left_docs.inbox.as_ref(),
            right_docs.inbox.as_ref(),
            left,
            right,
        )?
        .cloned();
        let mut children =
            BTreeMap::<&str, (Option<&SubagentChange>, Option<&SubagentChange>)>::new();
        for change in &left_docs.subagents {
            children.entry(change.id()).or_default().0 = Some(change);
        }
        for change in &right_docs.subagents {
            children.entry(change.id()).or_default().1 = Some(change);
        }
        if children.len() > MAX_SUBAGENT_CHANGES {
            return Err(DocsBatchError::TooLarge);
        }
        let mut subagents = Vec::with_capacity(children.len());
        for (left_change, right_change) in children.into_values() {
            subagents.extend(reconcile(left_change, right_change, left, right)?.cloned());
        }
        let external_waits = reconcile(
            left_docs.external_waits.as_ref(),
            right_docs.external_waits.as_ref(),
            left,
            right,
        )?
        .cloned();
        let mut pairs = BTreeMap::<&str, (Option<&Entry>, Option<&Entry>)>::new();
        for entry in &left_docs.timeline {
            pairs.entry(&entry.entry_key).or_default().0 = Some(entry);
        }
        for entry in &right_docs.timeline {
            pairs.entry(&entry.entry_key).or_default().1 = Some(entry);
        }
        if pairs.len() > MAX_TIMELINE_CHANGES {
            return Err(DocsBatchError::TooLarge);
        }
        let mut timeline = Vec::with_capacity(pairs.len());
        for (older, newer) in pairs.into_values() {
            if let (Some(older), Some(newer)) = (older, newer)
                && (older.coordinate() != newer.coordinate() || older.run_id != newer.run_id)
            {
                return Err(DocsBatchError::Conflict);
            }
            timeline.extend(reconcile(older, newer, left, right)?.cloned());
        }
        Self::try_from(Packet {
            scope: self.scope().clone(),
            from_rev: left.from_rev.min(right.from_rev),
            to_rev: left.to_rev.max(right.to_rev),
            docs: Documents {
                agent,
                inbox,
                subagents,
                external_waits,
                timeline,
            },
        })
    }

    pub fn encode(&self) -> Result<Vec<u8>, DocsBatchError> {
        let mut output = Vec::with_capacity(self.encoded_len);
        serde_json::to_writer(&mut output, self).map_err(|_| DocsBatchError::InvalidDocument)?;
        Ok(output)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, DocsBatchError> {
        if bytes.len() > MAX_DOCS_BATCH_BYTES {
            return Err(DocsBatchError::TooLarge);
        }
        let packet: Packet =
            serde_json::from_slice(bytes).map_err(|_| DocsBatchError::InvalidDocument)?;
        Self::try_from(packet)
    }

    fn validate_bounds(
        scope: &DocsScope,
        coverage: DocsCoverage,
        entries: usize,
    ) -> Result<(), DocsBatchError> {
        if !scope.valid() {
            return Err(DocsBatchError::ScopeMismatch);
        }
        if coverage.from_rev < 0
            || coverage.to_rev > MAX_DOCS_REVISION
            || coverage.from_rev >= coverage.to_rev
        {
            return Err(DocsBatchError::InvalidCoverage);
        }
        if entries > MAX_TIMELINE_CHANGES {
            return Err(DocsBatchError::TooLarge);
        }
        Ok(())
    }
}

impl Serialize for DocsBatch {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.packet.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for DocsBatch {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::try_from(Packet::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

/// Public SSE body. Scope ownership and the coverage start remain internal.
pub struct DocsFrame<'a> {
    batch: &'a DocsBatch,
    safe_rev: i64,
}

impl DocsFrame<'_> {
    pub fn revision(&self) -> i64 {
        self.batch.coverage().to_rev
    }

    pub fn to_json(&self) -> Value {
        serde_json::to_value(self).expect("committed document fields are JSON")
    }

    /// Stage the next baseline until the consumer has encoded the update.
    /// An unchanged directory can travel with the candidate by ownership;
    /// restore it on failure. No async work intervenes in the handoff.
    pub fn try_session_update<T, E>(
        &self, snapshot: &mut Value, encode: impl FnOnce(&Value) -> Result<T, E>,
    ) -> Result<T, E> {
        let unchanged = !self.batch.packet.docs.subagents.iter().any(|row| row.rev > self.safe_rev);
        let directory = unchanged.then(|| snapshot.get_mut("subagents").map(Value::take)).flatten();
        let mut candidate = snapshot.clone();
        let moved = directory.is_some();
        if let Some(directory) = directory {
            candidate["subagents"] = directory;
        }
        let data = self.session_update(&mut candidate);
        match encode(&data) {
            Ok(encoded) => {
                *snapshot = candidate;
                Ok(encoded)
            }
            Err(error) => {
                if moved {
                    snapshot["subagents"] = candidate["subagents"].take();
                }
                Err(error)
            }
        }
    }

    pub fn session_update(&self, snapshot: &mut Value) -> Value {
        let docs = &self.batch.packet.docs;
        let mut changed = false;
        let mut last_activity_at = snapshot["status_summary"]["last_activity_at"].clone();
        if let Some(agent) = docs
            .agent
            .as_ref()
            .filter(|value| value.revision() > self.safe_rev)
        {
            super::apply_session_agent(snapshot, &self.batch.scope().agent_id, &agent.0);
            last_activity_at = agent.0["last_activity_at"].clone();
            changed = true;
        }
        if let Some(inbox) = docs
            .inbox
            .as_ref()
            .filter(|value| value.revision() > self.safe_rev)
        {
            snapshot["queued_inputs"] = inbox.0["items"].clone();
            changed = true;
        }
        let upserts: Vec<_> = docs
            .subagents
            .iter()
            .filter(|row| row.rev > self.safe_rev)
            .collect();
        if !upserts.is_empty() {
            super::apply_subagent_upserts(snapshot, upserts.iter().map(|row| &row.item));
            changed = true;
        }
        let waits = docs
            .external_waits
            .as_ref()
            .filter(|value| value.rev > self.safe_rev);
        if let Some(waits) = waits {
            snapshot["pending_blocks"] = serde_json::json!(waits.items);
            changed = true;
        }
        let entries: Vec<_> = docs
            .timeline
            .iter()
            .filter(|entry| entry.rev > self.safe_rev)
            .map(TimelineEntry::from)
            .flat_map(TimelineEntry::into_session_items)
            .collect();
        let mut update = serde_json::json!({});
        if changed {
            snapshot["rev"] = serde_json::json!(self.revision());
            super::sync_subagent_directory_revision(snapshot);
            super::apply_session_status_summary(snapshot, last_activity_at, waits);
            update = super::session_update_snapshot(
                snapshot,
                &upserts.iter().map(|row| &row.item).collect::<Vec<_>>(),
            );
        }
        if !entries.is_empty() {
            update["upsert_items"] = Value::Array(entries);
        }
        update
    }
}

impl Serialize for DocsFrame<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let documents = &self.batch.packet.docs;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("agent_id", &self.batch.scope().agent_id)?;
        map.serialize_entry("rev", &self.revision())?;
        for (key, snapshot) in [("agent", &documents.agent), ("inbox", &documents.inbox)] {
            if let Some(snapshot) = snapshot
                .as_ref()
                .filter(|snapshot| snapshot.revision() > self.safe_rev)
            {
                if key == "agent" {
                    let mut document = snapshot.0.clone();
                    document
                        .as_object_mut()
                        .expect("validated agent document")
                        .remove("last_activity_at");
                    map.serialize_entry(key, &document)?;
                } else {
                    map.serialize_entry(key, snapshot)?;
                }
            }
        }
        let children: Vec<_> = documents
            .subagents
            .iter()
            .filter(|row| row.rev > self.safe_rev)
            .collect();
        if let Some(rev) = children.iter().map(|row| row.rev).max() {
            let items: Vec<_> = children.iter().map(|row| &row.item).collect();
            map.serialize_entry(
                "subagents",
                &serde_json::json!({"rev": rev, "items": items}),
            )?;
        }
        if let Some(waits) = documents
            .external_waits
            .as_ref()
            .filter(|waits| waits.rev > self.safe_rev)
        {
            map.serialize_entry("pending", waits)?;
            map.serialize_entry("waits", &waits.waits_json())?;
        }
        let entries: Vec<_> = documents
            .timeline
            .iter()
            .filter(|entry| entry.rev > self.safe_rev)
            .map(Entry::public)
            .collect();
        if !entries.is_empty() {
            map.serialize_entry("timeline", &entries)?;
        }
        map.end()
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Packet {
    scope: DocsScope,
    from_rev: i64,
    to_rev: i64,
    docs: Documents,
}

impl TryFrom<Packet> for DocsBatch {
    type Error = DocsBatchError;

    fn try_from(mut packet: Packet) -> Result<Self, Self::Error> {
        let coverage = DocsCoverage {
            from_rev: packet.from_rev,
            to_rev: packet.to_rev,
        };
        let docs = &mut packet.docs;
        Self::validate_bounds(&packet.scope, coverage, docs.timeline.len())?;
        if docs.subagents.len() > MAX_SUBAGENT_CHANGES {
            return Err(DocsBatchError::TooLarge);
        }
        let mut children = BTreeSet::new();
        if docs
            .agent
            .as_ref()
            .is_some_and(|agent| !valid_agent(&agent.0))
            || docs
                .inbox
                .as_ref()
                .is_some_and(|inbox| !valid_inbox(&inbox.0))
            || docs.subagents.iter().any(|row| {
                !valid_subagent(&row.item)
                    || row.id() == packet.scope.agent_id
                    || !children.insert(row.id())
            })
            || docs
                .external_waits
                .as_ref()
                .is_some_and(|waits| !waits.valid_for_publication())
        {
            return Err(DocsBatchError::InvalidDocument);
        }
        let mut revisions = docs
            .agent
            .iter()
            .chain(&docs.inbox)
            .map(Revisioned::revision)
            .chain(docs.subagents.iter().map(Revisioned::revision))
            .chain(docs.external_waits.iter().map(Revisioned::revision))
            .collect::<Vec<_>>();
        let mut keys = BTreeSet::new();
        let mut coordinates = BTreeSet::new();
        for entry in &docs.timeline {
            entry.validate(&packet.scope)?;
            if !keys.insert(entry.entry_key.as_str()) || !coordinates.insert(entry.coordinate()) {
                return Err(DocsBatchError::Conflict);
            }
            revisions.push(entry.rev);
        }
        if revisions.iter().any(|&rev| !coverage.includes(rev))
            || revisions.into_iter().max() != Some(coverage.to_rev)
        {
            return Err(DocsBatchError::InvalidCoverage);
        }
        docs.subagents.sort_unstable_by(|a, b| a.id().cmp(b.id()));
        docs.timeline.sort_unstable_by_key(Entry::coordinate);
        let mut measure = Measure(0);
        serde_json::to_writer(&mut measure, &packet).map_err(|_| DocsBatchError::TooLarge)?;
        Ok(Self {
            packet: Arc::new(packet),
            encoded_len: measure.0,
            context_projection: None,
        })
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Documents {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    agent: Option<Snapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inbox: Option<Snapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    subagents: Vec<SubagentChange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    external_waits: Option<super::external_waits::ExternalWaits>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    timeline: Vec<Entry>,
}

/// Existing public snapshots keep one serializer. The trusted transport decoder
/// checks its shapes again before the same values can be handed to SSE.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
struct Snapshot(Value);

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SubagentChange {
    rev: i64,
    item: Value,
}

impl SubagentChange {
    fn id(&self) -> &str {
        self.item["agent_id"]
            .as_str()
            .expect("validated child identity")
    }
}

impl Revisioned for SubagentChange {
    fn revision(&self) -> i64 {
        self.rev
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    agent_id: String,
    seq: i64,
    idx: i64,
    entry_key: String,
    last_seq: i64,
    rev: i64,
    run_id: Option<String>,
    step: Option<i64>,
    kind: String,
    payload: Map<String, Value>,
    replaces: Vec<String>,
}

impl From<TimelineEntry> for Entry {
    fn from(entry: TimelineEntry) -> Self {
        Self {
            agent_id: entry.agent_id,
            seq: entry.coordinate.seq,
            idx: entry.coordinate.idx,
            entry_key: entry.entry_key,
            last_seq: entry.last_seq,
            rev: entry.rev,
            run_id: entry.run_id,
            step: entry.step,
            kind: entry.kind.name().to_owned(),
            payload: entry.payload.0,
            replaces: entry.replaces,
        }
    }
}

impl From<&Entry> for TimelineEntry {
    fn from(entry: &Entry) -> Self {
        Self {
            agent_id: entry.agent_id.clone(),
            coordinate: super::TimelineCoordinate {
                seq: entry.seq,
                idx: entry.idx,
            },
            entry_key: entry.entry_key.clone(),
            last_seq: entry.last_seq,
            rev: entry.rev,
            run_id: entry.run_id.clone(),
            step: entry.step,
            kind: TimelineKind::parse(&entry.kind).expect("validated entry type"),
            replaces: entry.replaces.clone(),
            payload: super::PublicFields(entry.payload.clone()),
        }
    }
}

impl Entry {
    fn coordinate(&self) -> (i64, i64) {
        (self.seq, self.idx)
    }

    /// The entry as every reader-facing frame serializes it. Kept as a named
    /// choke point for the delivery frames; the payload is already public.
    fn public(&self) -> Self {
        self.clone()
    }

    fn validate(&self, scope: &DocsScope) -> Result<(), DocsBatchError> {
        if self.agent_id != scope.agent_id {
            return Err(DocsBatchError::ScopeMismatch);
        }
        let kind = TimelineKind::parse(&self.kind).map_err(|_| DocsBatchError::InvalidDocument)?;
        if self.seq <= 0
            || self.idx < 0
            || self.last_seq < self.seq
            || self.step.is_some_and(|step| step < 0)
            || !valid_identifier(&self.entry_key)
            || self
                .run_id
                .as_deref()
                .is_some_and(|run| !valid_identifier(run))
            || self.replaces.iter().any(|key| !valid_identifier(key))
            || timeline_fields(kind, &self.payload).0 != self.payload
        {
            return Err(DocsBatchError::InvalidDocument);
        }
        Ok(())
    }
}

trait Revisioned {
    fn revision(&self) -> i64;
}

impl Revisioned for Snapshot {
    fn revision(&self) -> i64 {
        self.0["rev"].as_i64().expect("validated document revision")
    }
}

impl Revisioned for Entry {
    fn revision(&self) -> i64 {
        self.rev
    }
}

impl Revisioned for super::external_waits::ExternalWaits {
    fn revision(&self) -> i64 {
        self.rev
    }
}

fn reconcile<'a, T: Revisioned + PartialEq>(
    left: Option<&'a T>,
    right: Option<&'a T>,
    left_range: DocsCoverage,
    right_range: DocsCoverage,
) -> Result<Option<&'a T>, DocsBatchError> {
    let left_rev = left.map(Revisioned::revision);
    let right_rev = right.map(Revisioned::revision);
    if left_rev.is_some_and(|rev| right_range.includes(rev) && right_rev < Some(rev))
        || right_rev.is_some_and(|rev| left_range.includes(rev) && left_rev < Some(rev))
        || (left_rev == right_rev && left != right)
    {
        return Err(DocsBatchError::Conflict);
    }
    Ok(if left_rev >= right_rev { left } else { right })
}

struct Measure(usize);

impl Write for Measure {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .filter(|&size| size <= MAX_DOCS_BATCH_BYTES)
            .ok_or_else(|| io::Error::other("committed documents exceed budget"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn valid_agent(agent: &Value) -> bool {
    only_keys(
        agent,
        &[
            "rev",
            "metadata",
            "status",
            "run_id",
            "suspended",
            "last_title",
            "last_outcome",
            "started_at",
            "finished_at",
            "last_completed",
            "inherited_subagents",
            "step",
            "stage",
            "tool_sources",
            "config_request_id",
            "pending_config",
            "model",
            "permission",
            "workspace",
            "context_usage",
            "last_call",
            "run_usage",
            "session_usage",
            "last_activity_at",
        ],
    ) && agent["rev"].as_i64().is_some()
        && agent["step"].as_i64().is_some_and(|step| step >= 0)
        && matches!(
            agent["status"].as_str(),
            Some("idle" | "running" | "dispatched")
        )
        && agent["suspended"].is_boolean()
        && checked_metadata(&agent["metadata"])
        && ["run_id", "last_title", "last_outcome", "config_request_id"]
            .into_iter()
            .all(|key| string_or_null(&agent[key]))
        && ["started_at", "finished_at", "last_activity_at"]
            .into_iter()
            .all(|key| agent[key].is_null() || agent[key].is_number())
        && agent["pending_config"].is_null()
        && ["run_usage", "session_usage"].iter().all(|key| {
            let u = &agent[*key];
            u.is_null() || (only_keys(u, &["prompt_tokens", "completion_tokens", "cached_tokens", "cache_hit_rate"])
                && ["prompt_tokens","completion_tokens","cached_tokens"].iter().all(|k| u[*k].is_null() || u[*k].is_u64())
                && (u["cache_hit_rate"].is_null() || u["cache_hit_rate"].as_f64().is_some_and(|v| (0.0..=1.0).contains(&v))))
        })
        && (agent["last_call"].is_null() || (only_keys(&agent["last_call"], &[
            "prompt_tokens", "completion_tokens", "cached_tokens", "cache_creation_tokens", "first_token_ms",
            "text_first_ms", "duration_ms", "tokens_per_s"])
            && agent["last_call"]["duration_ms"].is_number()
            && agent["last_call"].as_object().is_some_and(|obj| obj.values().all(|v| v.is_null() || v.as_f64().is_some_and(|x| x >= 0.)))))
        && valid_workspace(&agent["workspace"])
        && super::super::rewind_fork::InheritedSubagent::valid_list(&agent["inherited_subagents"])
        && super::ToolSourceSummary::valid_list(&agent["tool_sources"])
        && (agent["last_completed"].is_null()
            || (only_keys(&agent["last_completed"], &["run_id", "outcome", "ended_at"])
                && agent["last_completed"]["run_id"].is_string()
                && agent["last_completed"]["outcome"] == "completed"
                && agent["last_completed"]["ended_at"].is_number()))
        && (agent["stage"].is_null()
            || (only_keys(&agent["stage"], &["kind", "call_ids"])
                && agent["stage"]["kind"] == "tool"
                && agent["stage"]["call_ids"]
                    .as_array()
                    .is_some_and(|calls| calls.iter().all(Value::is_string))))
        && string_record(
            &agent["model"],
            &["id", "name", "provider", "thinking_level"],
        )
        && string_record(
            &agent["permission"],
            &["preset", "name", "presence", "attitude"],
        )
        && (agent["context_usage"].is_null()
            || (only_keys(
                &agent["context_usage"],
                &[
                    "used",
                    "window",
                    "compact_at",
                    "basis",
                    "complete",
                    "reason",
                ],
            ) && agent["context_usage"]["window"].as_u64().is_some()
                && agent["context_usage"]["compact_at"].as_u64().is_some()
                && ((agent["context_usage"]["used"].is_null()
                    && agent["context_usage"]["basis"] == "estimate"
                    && agent["context_usage"]["complete"] == false
                    && agent["context_usage"]["reason"] == "projection_unavailable")
                    || (agent["context_usage"]["used"].as_u64().is_some()
                        && ((agent["context_usage"]["basis"] == "usage"
                            && agent["context_usage"]["complete"] == true)
                            || (agent["context_usage"]["basis"] == "estimate"
                                && agent["context_usage"]["complete"].is_boolean()))
                        && agent["context_usage"]["reason"].is_null()))))
}

fn valid_workspace(workspace: &Value) -> bool {
    if workspace.is_null() {
        return true;
    }
    let Some(id) = workspace["id"].as_str().filter(|id| !id.is_empty()) else {
        return false;
    };
    let Some(cwd) = workspace["cwd"].as_str().filter(|cwd| !cwd.is_empty()) else {
        return false;
    };
    only_keys(workspace, &["id", "cwd", "cwd_uri", "list"])
        && workspace["list"].as_array().is_some_and(|entries| {
            entries.iter().all(|entry| {
                only_keys(
                    entry,
                    &["id", "cwd", "root_uri", "cwd_uri", "device", "name"],
                ) && ["id", "cwd"]
                    .into_iter()
                    .all(|key| entry[key].as_str().is_some_and(|value| !value.is_empty()))
                    && ["root_uri", "cwd_uri"].into_iter().all(|key| {
                        entry.get(key).is_none_or(|uri| {
                            uri.as_str().is_some_and(|text| text.starts_with("file://"))
                        })
                    })
                    && ["device", "name"]
                        .into_iter()
                        .all(|key| entry.get(key).is_none_or(Value::is_string))
            }) && entries.iter().any(|entry| {
                entry["id"] == id
                    && entry["cwd"] == cwd
                    && entry.get("cwd_uri") == workspace.get("cwd_uri")
            })
        })
}

/// The SV-10 row shape, shared with the public opening and history page.
fn valid_subagent(item: &Value) -> bool {
    only_keys(item, &SUBAGENT_KEYS)
        && item["agent_id"].as_str().is_some_and(valid_identifier)
        && ["name"].into_iter().all(|key| item[key].is_string())
        && [
            "label",
            "agent_name",
            "run_id",
            "last_title",
            "last_outcome",
            "last_reason",
        ]
        .into_iter()
        .all(|key| string_or_null(&item[key]))
        && matches!(
            item["status"].as_str(),
            Some("idle" | "running" | "dispatched")
        )
        && item["suspended"].is_boolean()
        && item["parent_call_id"]
            .as_str()
            .is_some_and(valid_identifier)
        && [
            "started_at",
            "finished_at",
            "first_round_started_at",
            "first_round_finished_at",
        ]
        .into_iter()
        .all(|key| item[key].is_null() || item[key].as_f64().is_some_and(f64::is_finite))
        && valid_dispatch_run(&item["dispatch_run"], item["parent_call_id"].as_str())
        && item["result_preview"].as_str().is_some_and(|preview| {
            preview.is_empty()
                || (item["status"] == "idle"
                    && item["last_outcome"] == "completed"
                    && preview.chars().count() <= super::subagents::RESULT_PREVIEW_CHARS)
        })
}

fn valid_dispatch_run(value: &Value, parent_call_id: Option<&str>) -> bool {
    const FIELDS: &[&str] = &[
        "parent_call_id",
        "trigger_request_id",
        "run_id",
        "outcome",
        "started_at",
        "finished_at",
    ];
    value.is_null()
        || (FIELDS.iter().all(|key| value.get(key).is_some())
            && super::subagents::DispatchRun::deserialize(value)
                .is_ok_and(|run| run.valid_for(parent_call_id)))
}

const SUBAGENT_KEYS: &[&str] = &[
    "agent_id",
    "name",
    "label",
    "agent_name",
    "status",
    "run_id",
    "last_title",
    "last_outcome",
    "suspended",
    "parent_call_id",
    "started_at",
    "finished_at",
    "dispatch_run",
    "first_round_started_at",
    "first_round_finished_at",
    "last_reason",
    "result_preview",
    "awaits_product",
];

fn valid_inbox(inbox: &Value) -> bool {
    use crate::store::{InboxOrigin, InternalInboxKind};

    if !only_keys(inbox, &["rev", "items"]) || inbox["rev"].as_i64().is_none() {
        return false;
    }
    let Some(items) = inbox["items"].as_array() else {
        return false;
    };
    let mut previous = 0;
    items.iter().all(|item| {
        let Some(arrival) = item["arrival"]
            .as_i64()
            .filter(|&arrival| arrival > previous)
        else {
            return false;
        };
        previous = arrival;
        only_keys(
            item,
            &[
                "arrival",
                "received_at",
                "kind",
                "title",
                "content",
                "request_id",
                "attachments",
                "metadata",
                "origin",
                "compaction_intent",
            ],
        ) && item.get("compaction_intent").is_none_or(Value::is_boolean)
            && ["title", "content", "request_id", "kind"]
                .into_iter()
                .all(|name| item[name].is_string())
            && item["kind"] != "system_notice"
            && item["attachments"].as_array().is_some_and(Vec::is_empty)
            && (item["received_at"].is_null() || item["received_at"].is_number())
            && checked_metadata(&item["metadata"])
            && (item["origin"].is_null()
                || item["kind"].as_str().is_some_and(|kind| {
                    // The public body omits wake. Validate the envelope and category here;
                    // the Store validates the producer's wake flag when it admits the row.
                    InternalInboxKind::from_stored(kind).is_ok_and(|kind| {
                        serde_json::to_string(&item["origin"])
                            .is_ok_and(|raw| InboxOrigin::decode(kind, false, &raw).is_ok())
                    })
                }))
    })
}

fn string_record(value: &Value, keys: &[&str]) -> bool {
    value.is_null()
        || (only_keys(value, keys) && keys.iter().all(|key| string_or_null(&value[*key])))
}

fn string_or_null(value: &Value) -> bool {
    value.is_string() || value.is_null()
}

fn only_keys(value: &Value, keys: &[&str]) -> bool {
    value
        .as_object()
        .is_some_and(|object| object.keys().all(|key| keys.contains(&key.as_str())))
}

fn checked_metadata(value: &Value) -> bool {
    value.is_null()
        || value.as_object().is_some_and(|original| {
            decode_public_metadata(&value.to_string())
                .is_ok_and(|parsed| parsed.as_ref() == Some(original))
        })
}

#[cfg(test)]
mod tests;
