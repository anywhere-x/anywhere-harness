//! CF-30. The model-output mask one step is projected with.
//!
//! A public timeline card is masked with the configuration in force for the
//! step that produced the fact, never with the reader's current list: a term
//! added later must not reach an older card, and a term removed later must not
//! unmask one. The replacer is built by the deployment (engine-server owns the
//! sealed-value opening and the CF-29/30 matching); the Store only freezes it
//! per step and hands it to the projection.
//!
//! Freezing is per step, not per row: an approval or an external wait answered
//! inside an already-open step keeps the rules that step started with, exactly
//! as the tool it dispatches keeps the frozen configuration of that step.

use std::sync::{Arc, Mutex, OnceLock};

use serde_json::{Map, Value};

use super::StoreError;
use crate::store::observe::OutputMask;

/// Builds the model-output replacer of one Runtime-shaped effective
/// configuration. `None` means the configuration declares nothing to mask.
/// The deployment supplies this; the Store never opens a sealed value itself.
pub struct OutputMaskFactory(Arc<dyn Fn(&Map<String, Value>) -> Option<OutputMask> + Send + Sync>);

impl OutputMaskFactory {
    pub fn new(
        build: impl Fn(&Map<String, Value>) -> Option<OutputMask> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(build))
    }

    /// Build the replacer of one configuration as the Store recorded it (the
    /// product declaration, with or without the `__input_format` marker).
    ///
    /// A declared configuration that cannot be resolved is **refused**, never
    /// treated as "nothing declared": a term could be hidden in what was not
    /// understood, so the caller must reject the projection (`Err`) rather than
    /// pass the text. `Ok(None)` means only what the factory says it means —
    /// the resolved configuration declares nothing to mask.
    pub fn for_config(&self, config: &str) -> Result<Option<OutputMask>, StoreError> {
        let shape = crate::store::observe::runtime_shape(config)?;
        let shape = shape.ok_or(StoreError::InconsistentState)?;
        Ok((self.0)(&shape))
    }

    /// Build the replacer of an already Runtime-shaped configuration.
    pub fn for_shape(&self, config: &Map<String, Value>) -> Option<OutputMask> {
        (self.0)(config)
    }
}

/// CF-30. What a write path knows about the configuration of the step it is
/// about to project for. The three cases are kept apart on purpose: a
/// configuration that was not read must never be mistaken for one that
/// declares nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MaskConfig<'a> {
    /// This transaction holds no configuration text for the agent (it did not
    /// read the column, or the read yielded nothing). Nothing may be cached or
    /// assumed from it.
    Unread,
    /// The agent has no configuration at all (`config_seq == 0`): there is
    /// nothing that could declare a term, so nothing is masked.
    Unconfigured,
    /// The configuration text this transaction read, recorded at `config_seq`.
    Declared { config: &'a str, config_seq: u64 },
}

impl<'a> MaskConfig<'a> {
    /// Build the value from what an agent-state read carried.
    pub(crate) fn read(config: Option<&'a str>, config_seq: u64) -> Self {
        match config {
            Some(config) => Self::Declared { config, config_seq },
            None if config_seq == 0 => Self::Unconfigured,
            None => Self::Unread,
        }
    }
}

/// The replacer a replay is locked to, advanced exactly when a step opens.
///
/// A replay (archive restore, rewind, fork) folds the journal in order and
/// rebuilds the configuration as it goes. The fold tells this tracker when the
/// configuration changed and when a step started; from then until the next
/// `step.started` every fact of that agent is projected with the same mask.
/// `advance` is called **at** `step.started`, after the configuration the step
/// opens with has been folded, so rows committed before the step (a boundary
/// notice, a hook state row) use the previous step's mask or none.
#[derive(Default)]
pub(crate) struct StepMask {
    /// The mask of the step that is currently open, `None` until a step opened
    /// or when that step's configuration declares nothing.
    current: Option<OutputMask>,
    /// The Runtime-shaped configuration the replay has folded so far, and the
    /// journal sequence it was recorded at.
    config: Option<Map<String, Value>>,
    config_seq: i64,
    factory: Option<Arc<OutputMaskFactory>>,
}

impl StepMask {
    pub(crate) fn new(factory: Option<&Arc<OutputMaskFactory>>) -> Self {
        Self {
            current: None,
            config: None,
            config_seq: 0,
            factory: factory.cloned(),
        }
    }

    /// The sequence of the configuration the tracker holds. The fold compares
    /// it to the sequence it has folded to know whether a new configuration
    /// reached it, without reading or cloning the configuration itself.
    pub(crate) fn config_seq(&self) -> i64 {
        self.config_seq
    }

    /// The replay folded a new configuration. It applies to the step that opens
    /// next, never to the one already open (an open step is frozen).
    pub(crate) fn config_folded(&mut self, config: Option<Map<String, Value>>, config_seq: i64) {
        self.config = config;
        self.config_seq = config_seq;
    }

    /// A step opened: freeze the mask of the configuration as folded now.
    pub(crate) fn step_started(&mut self) -> Result<(), StoreError> {
        let Some(factory) = &self.factory else {
            self.current = None;
            return Ok(());
        };
        self.current = self
            .config
            .as_ref()
            .and_then(|config| factory.for_shape(config));
        Ok(())
    }

    /// A run ended (or the replay moved past a step): nothing is open.
    pub(crate) fn step_closed(&mut self) {
        self.current = None;
    }

    /// The mask facts of the currently open step are projected with.
    pub(crate) fn current(&self) -> Option<&OutputMask> {
        self.current.as_ref()
    }
}

/// The bounded memo of built masks, keyed by the complete identity of the
/// configuration they were built from.
///
/// The key is the whole `(product, session, agent, config_seq)` tuple: two
/// agents of one session, or one agent across a rewind that reuses a sequence,
/// never share an entry by accident, and a single hashed key is never enough
/// to tell them apart. A sequence alone is still not the configuration: after
/// a rollback, a rewind or a restore the same `config_seq` can name another
/// configuration, so every entry also records a digest of the exact text it
/// was built from and a lookup only hits when the digest matches. A different
/// text at the same coordinates is a miss, never a false hit.
///
/// A slot is reserved only for configuration text that was actually read. It
/// becomes a cached result only after a successful build. The memo is bounded
/// and retains no configuration text, only the replacer and a one-way digest.
pub(crate) struct MaskMemo {
    entries: std::collections::VecDeque<Entry>,
    capacity: usize,
}

struct Entry {
    product: String,
    session: String,
    agent: String,
    config_seq: u64,
    /// SHA-256 of the configuration text the mask was built from.
    digest: [u8; 32],
    slot: Arc<MaskSlot>,
}

#[derive(Default)]
struct MaskSlot {
    value: OnceLock<Option<OutputMask>>,
    // Only a cold slot takes this lock. OnceLock alone cannot initialize
    // fallibly on stable Rust; errors must leave the slot uninitialized.
    building: Mutex<()>,
}

impl MaskSlot {
    fn get_or_build(
        &self,
        build: impl FnOnce() -> Result<Option<OutputMask>, StoreError>,
    ) -> Result<Option<OutputMask>, StoreError> {
        if let Some(value) = self.value.get() {
            return Ok(value.clone());
        }
        let _building = self.building.lock().expect("mask slot poisoned");
        if let Some(value) = self.value.get() {
            return Ok(value.clone());
        }
        let value = build()?;
        let initialized = self.value.set(value.clone()).is_ok();
        debug_assert!(initialized, "only the builder can initialize the slot");
        Ok(value)
    }
}

/// The identity digest of a recorded configuration text.
fn digest_of(config: &str) -> [u8; 32] {
    use sha2::Digest;
    *sha2::Sha256::digest(config.as_bytes()).as_ref()
}

impl MaskMemo {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            entries: Default::default(),
            capacity: capacity.max(1),
        }
    }

    /// Test fixtures for already built entries, including archive replay.
    #[cfg(test)]
    pub(crate) fn get(
        &mut self,
        product: &str,
        session: &str,
        agent: &str,
        config_seq: u64,
        config: &str,
    ) -> Option<Option<OutputMask>> {
        let index = self.position(product, session, agent, config_seq)?;
        let entry = &self.entries[index];
        if entry.digest != digest_of(config) {
            return None;
        }
        let mask = entry.slot.value.get()?.clone();
        self.touch(index);
        Some(mask)
    }

    #[cfg(test)]
    pub(crate) fn put(
        &mut self,
        product: &str,
        session: &str,
        agent: &str,
        config_seq: u64,
        config: &str,
        mask: Option<OutputMask>,
    ) {
        if let Some(index) = self.position(product, session, agent, config_seq) {
            self.entries.remove(index);
        }
        let slot = self.slot_for(product, session, agent, config_seq, digest_of(config));
        assert!(slot.value.set(mask).is_ok());
    }

    fn position(&self, product: &str, session: &str, agent: &str, config_seq: u64) -> Option<usize> {
        self.entries.iter().rposition(|entry| {
            entry.product == product
                && entry.session == session
                && entry.agent == agent
                && entry.config_seq == config_seq
        })
    }

    fn touch(&mut self, index: usize) {
        // Most-recently-used last. A slot counts as one entry even while it builds.
        let entry = self.entries.remove(index).expect("memo index exists");
        self.entries.push_back(entry);
    }

    fn slot_for(
        &mut self,
        product: &str,
        session: &str,
        agent: &str,
        config_seq: u64,
        digest: [u8; 32],
    ) -> &Arc<MaskSlot> {
        if let Some(index) = self.position(product, session, agent, config_seq) {
            if self.entries[index].digest == digest {
                self.touch(index);
                return &self.entries.back().expect("touched slot").slot;
            }
            self.entries.remove(index);
        }
        while self.entries.len() >= self.capacity {
            self.entries.pop_front();
        }
        self.entries.push_back(Entry {
            product: product.to_owned(),
            session: session.to_owned(),
            agent: agent.to_owned(),
            config_seq,
            digest,
            slot: Arc::new(MaskSlot::default()),
        });
        &self.entries.back().expect("inserted slot").slot
    }

    fn discard(&mut self, slot: &Arc<MaskSlot>) {
        if let Some(index) = self.entries.iter().position(|entry| Arc::ptr_eq(&entry.slot, slot)) {
            self.entries.remove(index);
        }
    }

    /// Drop every entry of one session: a rewind, a fork or an archive restore
    /// renumbers or rewrites its history, so nothing cached for it is trusted.
    pub(crate) fn forget_session(&mut self, session: &str) {
        self.entries.retain(|entry| entry.session != session);
    }
}

/// What a provider holds: the deployment's factory and the bounded memo, shared
/// by every clone of the provider.
///
/// No factory means the deployment wired no mask builder: every card is
/// projected as recorded and nothing is ever opened.
#[derive(Clone, Default)]
pub(crate) struct MaskState {
    inner: Arc<OnceLock<Mutex<MaskInner>>>,
    #[cfg(test)]
    pub(crate) lookups: Arc<std::sync::atomic::AtomicUsize>,
}

struct MaskInner {
    factory: Arc<OutputMaskFactory>,
    memo: MaskMemo,
}

/// One subject and its frozen step configuration, for one projected commit.
/// The commit planner permits `step.started` only at the start of a batch,
/// so no other step can contribute model output to this scope.
pub(crate) struct CommitMask<'a> {
    state: &'a MaskState,
    product: &'a str,
    session: &'a str,
    agent: &'a str,
    config: MaskConfig<'a>,
    resolved: Option<Option<OutputMask>>,
}

impl CommitMask<'_> {
    pub(crate) fn for_fact(&mut self, kind: &str) -> Result<Option<OutputMask>, StoreError> {
        if !is_model_output_fact(kind) {
            return Ok(None);
        }
        if let Some(mask) = &self.resolved {
            return Ok(mask.clone());
        }
        if matches!(self.config, MaskConfig::Unread) && self.state.is_wired() {
            return Err(StoreError::InconsistentState);
        }
        let mask = self.state.mask_for(self.product, self.session, self.agent, self.config)?;
        self.resolved = Some(mask.clone());
        Ok(mask)
    }
}

/// How many configurations one provider keeps a built mask for. It bounds the
/// memory one node spends on masks (one entry per live `(product, session,
/// agent, config_seq)`); a hot set larger than this re-reads its oldest member.
pub(crate) const MASK_MEMO_CAPACITY: usize = 4096;

impl MaskState {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Wire the deployment's mask builder. Clones of the provider share it.
    pub(crate) fn install(&self, factory: OutputMaskFactory) {
        let mut replacement = Some(MaskInner {
            factory: Arc::new(factory),
            memo: MaskMemo::new(MASK_MEMO_CAPACITY),
        });
        let state = self.inner.get_or_init(|| Mutex::new(replacement.take().expect("new mask state")));
        if let Some(replacement) = replacement {
            let old = std::mem::replace(&mut *state.lock().expect("mask state poisoned"), replacement);
            drop(old);
        }
    }

    /// The mask of the step's configuration, built once and then remembered
    /// under its full identity and text digest.
    ///
    /// - no factory wired, or `Unconfigured`: nothing is masked (`None`);
    /// - `Unread`: nothing is built and nothing is cached (`None`) — the caller
    ///   must not project a model-output card on that answer, and decides so
    ///   through [`CommitMask::for_fact`];
    /// - a declared configuration: built once, then a hit only on the same
    ///   coordinates **and** the same text. A configuration that cannot be
    ///   resolved is an error: the projection is refused, never passed.
    pub(crate) fn mask_for(
        &self,
        product: &str,
        session: &str,
        agent: &str,
        config: MaskConfig<'_>,
    ) -> Result<Option<OutputMask>, StoreError> {
        let MaskConfig::Declared {
            config: text,
            config_seq,
        } = config
        else {
            // `Unconfigured` has nothing to declare; `Unread` must not guess.
            return Ok(None);
        };
        let Some(state) = self.inner.get() else {
            return Ok(None);
        };
        #[cfg(test)]
        self.lookups.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let digest = digest_of(text);
        let (factory, slot) = {
            let mut inner = state.lock().expect("mask state poisoned");
            let MaskInner { factory, memo } = &mut *inner;
            let slot = memo.slot_for(product, session, agent, config_seq, digest);
            if let Some(value) = slot.value.get() {
                return Ok(value.clone());
            }
            (factory.clone(), slot.clone())
        };
        // Complete only this slot; replacing a factory, forgetting a session
        // or evicting a key detaches it permanently from the memo.
        let result = slot.get_or_build(|| factory.for_config(text));
        if result.is_err() {
            state.lock().expect("mask state poisoned").memo.discard(&slot);
        }
        result
    }

    pub(crate) fn for_commit<'a>(
        &'a self,
        product: &'a str,
        session: &'a str,
        agent: &'a str,
        config: MaskConfig<'a>,
    ) -> CommitMask<'a> {
        CommitMask { state: self, product, session, agent, config, resolved: None }
    }

    #[cfg(test)]
    pub(crate) fn project_mask(
        &self,
        product: &str,
        session: &str,
        agent: &str,
        fact_kind: &str,
        config: MaskConfig<'_>,
    ) -> Result<Option<OutputMask>, StoreError> {
        self.for_commit(product, session, agent, config).for_fact(fact_kind)
    }

    /// Drop everything cached for one session, after its history was rewritten.
    pub(crate) fn forget_session(&self, session: &str) {
        if let Some(state) = self.inner.get() {
            state.lock().expect("mask state poisoned").memo.forget_session(session);
        }
    }

    /// The wired builder, for a replay that freezes a mask per step itself
    /// (`StepMask`): a replay never uses the memo, it reads the configuration
    /// from the journal as it folds.
    pub(crate) fn factory(&self) -> Option<Arc<OutputMaskFactory>> {
        self.inner.get().map(|state| state.lock().expect("mask state poisoned").factory.clone())
    }

    /// Whether a mask builder is wired at all: the fast answer a write path uses
    /// to skip every mask concern when the deployment declares none.
    pub(crate) fn is_wired(&self) -> bool {
        self.inner.get().is_some()
    }
}

/// CF-30. Whether a fact carries model output at all: only these can show a
/// declared term, and only they need the step's mask.
pub(crate) fn is_model_output_fact(kind: &str) -> bool {
    matches!(
        kind,
        "model.call"
            | "hook.applied"
            | "tool.dispatched"
            | "tool.ended"
            | "approval.started"
            | "approval.ended"
            | "wait.started"
            | "wait.ended"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{atomic::{AtomicUsize, Ordering}, mpsc},
        thread,
        time::Duration,
    };

    const BUDGET: Duration = Duration::from_secs(5);

    /// `OutputMask` has no identity: compare masks by what they do to a text.
    fn texts(mask: Option<OutputMask>, text: &str) -> Option<String> {
        mask.map(|mask| mask.text(text))
    }

    fn factory() -> Arc<OutputMaskFactory> {
        Arc::new(OutputMaskFactory::new(|config| {
            let term = config
                .get("model_output_redaction")?
                .as_array()?
                .first()?
                .as_str()?;
            let term = term.to_owned();
            Some(OutputMask::new(move |text| {
                text.replace(&term, "[redacted]")
            }))
        }))
    }

    fn config(term: &str) -> Map<String, Value> {
        serde_json::from_value(serde_json::json!({"model_output_redaction": [term]})).unwrap()
    }

    // @proves CF-30
    #[test]
    fn commit_masks_are_lazy_and_never_shared_across_frozen_configurations() {
        let state = MaskState::new();
        let base = factory();
        state.install(OutputMaskFactory::new(move |config| base.for_shape(config)));
        let lookups = || state.lookups.load(Ordering::Relaxed);
        let mut unread = state.for_commit("p", "s", "a", MaskConfig::Unread);
        let mut invalid = state.for_commit("p", "s", "a", MaskConfig::read(Some("not json"), 1));
        assert!(unread.for_fact("step.started").unwrap().is_none());
        assert!(invalid.for_fact("run.ended").unwrap().is_none());
        assert_eq!(lookups(), 0);
        assert!(matches!(unread.for_fact("model.call"), Err(StoreError::InconsistentState)));
        assert!(matches!(invalid.for_fact("model.call"), Err(StoreError::InconsistentState)));
        assert_eq!(lookups(), 1, "only a declared configuration consults the memo");

        let first = r#"{"model_output_redaction":["FIRST"]}"#;
        let second = r#"{"model_output_redaction":["SECOND"]}"#;
        let mut a = state.for_commit("p", "s", "a", MaskConfig::read(Some(first), 1));
        let mut b = state.for_commit("p", "s", "a", MaskConfig::read(Some(second), 1));
        assert_eq!(a.for_fact("model.call").unwrap().unwrap().text("FIRST SECOND"), "[redacted] SECOND");
        assert!(a.for_fact("step.ended").unwrap().is_none());
        state.forget_session("s");
        assert_eq!(b.for_fact("model.call").unwrap().unwrap().text("FIRST SECOND"), "FIRST [redacted]");
        assert_eq!(a.for_fact("tool.dispatched").unwrap().unwrap().text("FIRST SECOND"), "[redacted] SECOND");
        assert_eq!(lookups(), 3, "each commit keeps only its own frozen result");
    }

    // @proves CF-30
    #[test]
    fn a_building_session_does_not_hold_up_other_sessions() {
        let state = MaskState::new();
        let (entered, building) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let released = std::sync::Mutex::new(released);
        let base = factory();
        state.install(OutputMaskFactory::new(move |config| {
            if config["model_output_redaction"][0] == "SLOW" {
                entered.send(()).unwrap();
                released.lock().unwrap().recv().unwrap();
            }
            base.for_shape(config)
        }));
        let read = |session, text| state.project_mask("p", session, "a", "model.call",
            MaskConfig::Declared { config: text, config_seq: 1 }).unwrap().unwrap();
        let hot = r#"{"model_output_redaction":["HOT"]}"#;
        assert_eq!(read("hot", hot).text("HOT"), "[redacted]");
        thread::scope(|scope| {
            let slow = scope.spawn(|| read("slow", r#"{"model_output_redaction":["SLOW"]}"#));
            if let Err(error) = building.recv_timeout(BUDGET) {
                let _ = release.send(());
                panic!("slow factory did not enter: {error}");
            }
            let (done, observed) = mpsc::channel();
            scope.spawn(move || {
                done.send(read("hot", hot).text("HOT")).unwrap();
                done.send(read("new", r#"{"model_output_redaction":["NEW"]}"#).text("NEW")).unwrap();
            });
            let hit = observed.recv_timeout(BUDGET);
            let miss = hit.as_ref().ok().map(|_| observed.recv_timeout(BUDGET));
            release.send(()).unwrap();
            assert_eq!(slow.join().unwrap().text("SLOW"), "[redacted]");
            assert_eq!(hit.expect("a hot hit must finish while the other factory is blocked"), "[redacted]");
            assert_eq!(miss.unwrap().expect("another key must build independently"), "[redacted]");
        });
    }

    // @proves CF-30
    #[test]
    fn invalidation_does_not_allow_an_old_builder_to_refill_the_memo() {
        const OLD: &str = r#"{"model_output_redaction":["TERM"]}"#;
        const OTHER_TEXT: &str = r#"{ "model_output_redaction": ["TERM"] }"#;
        for invalidate in ["forget", "install", "digest", "evict"] {
            let state = MaskState::new();
            let (entered, building) = mpsc::channel();
            let (release, released) = mpsc::channel();
            let released = Mutex::new(released);
            let calls = Arc::new(AtomicUsize::new(0));
            let count = calls.clone();
            state.install(OutputMaskFactory::new(move |_| {
                let first = count.fetch_add(1, Ordering::Relaxed) == 0;
                if first {
                    entered.send(()).unwrap();
                    released.lock().unwrap().recv().unwrap();
                }
                Some(OutputMask::new(move |_| if first { "old" } else { "new" }.into()))
            }));
            if invalidate == "evict" {
                state.inner.get().unwrap().lock().unwrap().memo = MaskMemo::new(1);
            }
            let read = |session, config| {
                state.project_mask("p", session, "a", "model.call", MaskConfig::Declared {
                    config, config_seq: 1,
                }).unwrap().unwrap().text("TERM")
            };
            thread::scope(|scope| {
                let old = scope.spawn(|| read("s", OLD));
                if let Err(error) = building.recv_timeout(BUDGET) {
                    let _ = release.send(());
                    panic!("old factory did not enter: {error}");
                }
                let (done, observed) = mpsc::channel();
                let text = if invalidate == "digest" { OTHER_TEXT } else { OLD };
                let state = &state;
                scope.spawn(move || {
                    match invalidate {
                        "forget" => state.forget_session("s"),
                        "install" => state.install(OutputMaskFactory::new(|_| Some(OutputMask::new(|_| "new".into())))),
                        "evict" => { read("other", OLD); }
                        "digest" => {}
                        _ => unreachable!(),
                    }
                    done.send(read("s", text)).unwrap();
                });
                let new = observed.recv_timeout(BUDGET);
                release.send(()).unwrap();
                assert_eq!(old.join().unwrap(), "old");
                assert_eq!(new.expect("replacement must complete while the old factory is blocked"), "new", "{invalidate}");
                let expected_builds = match invalidate {
                    "install" => 1,
                    "evict" => 3,
                    _ => 2,
                };
                assert_eq!(calls.load(Ordering::Relaxed), expected_builds, "{invalidate}");
                assert_eq!(read("s", text), "new", "{invalidate}: the old build must not refill the memo");
                assert_eq!(calls.load(Ordering::Relaxed), expected_builds, "{invalidate}: the replacement must stay cached");
                if invalidate == "evict" {
                    assert_eq!(state.inner.get().unwrap().lock().unwrap().memo.entries.len(), 1);
                }
            });
        }
    }

    // @proves CF-30
    #[test]
    fn a_pending_key_has_one_slot_and_only_builds_once() {
        let mut memo = MaskMemo::new(1);
        let digest = digest_of("{}");
        let first = memo.slot_for("p", "s", "a", 1, digest).clone();
        let (entered, building) = mpsc::channel();
        let (release, released) = mpsc::channel();
        thread::scope(|scope| {
            let old = first.clone();
            let worker = scope.spawn(move || old.get_or_build(|| {
                entered.send(()).unwrap();
                released.recv().unwrap();
                Ok(None)
            }));
            if let Err(error) = building.recv_timeout(BUDGET) {
                let _ = release.send(());
                panic!("builder did not enter: {error}");
            }
            let second = memo.slot_for("p", "s", "a", 1, digest).clone();
            let same_slot = Arc::ptr_eq(&first, &second);
            let waiter = scope.spawn(move || second.get_or_build(|| panic!("the same key must reuse the in-flight build")));
            release.send(()).unwrap();
            assert!(same_slot);
            assert!(worker.join().unwrap().unwrap().is_none());
            assert!(waiter.join().unwrap().unwrap().is_none());
        });
    }

    // @proves CF-30
    #[test]
    fn a_rejected_declaration_never_publishes_a_slot_as_an_empty_mask() {
        let state = MaskState::new();
        state.install(OutputMaskFactory::new(|_| panic!("only a valid declaration reaches the factory")));
        for _ in 0..2 {
            let config = MaskConfig::Declared { config: "not json", config_seq: 1 };
            assert!(matches!(state.project_mask("p", "s", "a", "model.call", config),
                Err(StoreError::InconsistentState)));
            assert!(state.inner.get().unwrap().lock().unwrap().memo.entries.is_empty());
        }
    }

    // @proves CF-30
    #[test]
    fn a_step_is_masked_with_the_configuration_it_opened_with() {
        let mut step = StepMask::new(Some(&factory()));
        assert!(
            step.current().is_none(),
            "nothing is open before the first step"
        );
        step.config_folded(Some(config("FIRST")), 1);
        step.step_started().unwrap();
        let frozen = step
            .current()
            .expect("the step opened with a declared term")
            .text("x FIRST y");
        assert_eq!(frozen, "x [redacted] y");

        // A configuration that arrives while the step is open (a mid-run
        // change, an approval answered later) does not reach this step.
        step.config_folded(Some(config("SECOND")), 2);
        let still = step
            .current()
            .expect("the step is still open")
            .text("FIRST SECOND");
        assert_eq!(
            still, "[redacted] SECOND",
            "the open step keeps the configuration it started with"
        );

        // The next step opens with the new configuration.
        step.step_started().unwrap();
        let next = step.current().expect("the next step has its own term");
        assert_eq!(next.text("FIRST SECOND"), "FIRST [redacted]");
    }

    // @proves CF-30
    #[test]
    fn no_factory_or_no_declaration_masks_nothing() {
        let mut bare = StepMask::new(None);
        bare.config_folded(Some(config("TERM")), 1);
        bare.step_started().unwrap();
        assert!(bare.current().is_none());

        let mut declared = StepMask::new(Some(&factory()));
        declared.config_folded(Some(Map::new()), 1);
        declared.step_started().unwrap();
        assert!(
            declared.current().is_none(),
            "a configuration without terms masks nothing"
        );
    }

    // @proves CF-30
    #[test]
    fn a_closed_step_has_no_mask() {
        let mut step = StepMask::new(Some(&factory()));
        step.config_folded(Some(config("TERM")), 1);
        step.step_started().unwrap();
        assert!(step.current().is_some());
        step.step_closed();
        assert!(step.current().is_none());
    }

    // @proves CF-30
    #[test]
    fn the_memo_is_keyed_by_the_whole_identity_and_never_caches_a_miss() {
        let mut memo = MaskMemo::new(4);
        let build =
            |term: &'static str| Some(OutputMask::new(move |t| t.replace(term, "[redacted]")));
        // Same session, two agents, the same sequence: one agent's mask never
        // answers for the other.
        memo.put("p", "s", "a", 7, "{\"term\":\"A\"}", build("TERM_A"));
        memo.put("p", "s", "b", 7, "{\"term\":\"B\"}", build("TERM_B"));
        let a = memo
            .get("p", "s", "a", 7, "{\"term\":\"A\"}")
            .unwrap()
            .unwrap();
        let b = memo
            .get("p", "s", "b", 7, "{\"term\":\"B\"}")
            .unwrap()
            .unwrap();
        assert_eq!(a.text("TERM_A TERM_B"), "[redacted] TERM_B");
        assert_eq!(b.text("TERM_A TERM_B"), "TERM_A [redacted]");
        // The same coordinates under another product, or at another sequence,
        // are a different configuration: nothing is inherited.
        assert!(memo.get("other", "s", "a", 7, "{\"term\":\"A\"}").is_none());
        assert!(memo.get("p", "s", "a", 8, "{\"term\":\"A\"}").is_none());
        // A configuration that declares nothing is a real, cached answer.
        memo.put("p", "s", "c", 1, "{}", None);
        assert!(memo.get("p", "s", "c", 1, "{}").unwrap().is_none());
    }

    // @proves CF-30
    #[test]
    fn the_same_sequence_with_another_configuration_text_is_a_miss_never_a_false_hit() {
        // The rollback case: a transaction built a mask for seq 7 and was rolled
        // back, and the sequence was then reused for a different configuration.
        let mut memo = MaskMemo::new(4);
        memo.put(
            "p",
            "s",
            "a",
            7,
            "{\"term\":\"OLD\"}",
            Some(OutputMask::new(|t| t.replace("OLD", "[redacted]"))),
        );
        assert!(
            memo.get("p", "s", "a", 7, "{\"term\":\"NEW\"}").is_none(),
            "a reused sequence naming another text must not hit"
        );
        // And the same text at the same coordinates still does.
        assert!(memo.get("p", "s", "a", 7, "{\"term\":\"OLD\"}").is_some());
    }

    // @proves CF-30
    #[test]
    fn the_memo_is_bounded_and_forgets_a_rewritten_session() {
        let mut memo = MaskMemo::new(2);
        let mask = || Some(OutputMask::new(|t| t.to_owned()));
        memo.put("p", "s1", "a", 1, "x", mask());
        memo.put("p", "s1", "b", 1, "x", mask());
        assert!(
            memo.get("p", "s1", "a", 1, "x").is_some(),
            "touched: now most recent"
        );
        memo.put("p", "s2", "c", 1, "x", mask()); // evicts s1/b, not s1/a
        assert!(memo.get("p", "s1", "a", 1, "x").is_some());
        assert!(
            memo.get("p", "s1", "b", 1, "x").is_none(),
            "the least recently used entry was evicted"
        );
        assert!(memo.get("p", "s2", "c", 1, "x").is_some());
        // A rewrite of s2's history drops everything cached for it.
        memo.forget_session("s2");
        assert!(memo.get("p", "s2", "c", 1, "x").is_none());
        assert!(
            memo.get("p", "s1", "a", 1, "x").is_some(),
            "other sessions are untouched"
        );
    }

    // @proves CF-30
    #[test]
    fn the_memo_keeps_a_one_way_digest_and_the_factory_reads_the_recorded_declaration() {
        let mut memo = MaskMemo::new(2);
        let secret = "a-declared-term-that-must-not-be-kept";
        memo.put(
            "p",
            "s",
            "a",
            1,
            secret,
            Some(OutputMask::new(|t| t.to_owned())),
        );
        let entry = &memo.entries[0];
        // The entry identifies the text by a digest only: nothing of the text
        // itself is retained beside the built replacer.
        assert_eq!(entry.digest, digest_of(secret));
        assert_eq!(entry.digest.len(), 32);
        assert_ne!(entry.digest.as_slice(), secret.as_bytes());
        assert!(!format!("{:x?}", entry.digest).contains("declared"));

        let factory = factory();
        // A declaration without the format marker is resolved as it stands.
        let mask = factory
            .for_config(&Value::Object(config("TERM")).to_string())
            .expect("resolved")
            .expect("declares a term");
        assert_eq!(mask.text("TERM"), "[redacted]");
        // The Store records a next-generation declaration with `__input_format`
        // = PENDING; it is resolved exactly as a Run open resolves it (the
        // catalogue and policy it names are checked, the term list is carried).
        let mut pending: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "models": [{"id": "fixture", "name": "fixture-model", "provider": "openai-responses",
                        "base_url": "http://127.0.0.1:9/v1"}],
            "agent": {"name": "assistant", "label": "Fixture",
                      "model_policy": {"model_id": "fixture"}, "tools": ["Read"]},
            "permission": {"preset": "readonly"},
            "model_output_redaction": ["TERM"],
        }))
        .unwrap();
        pending.insert(
            crate::store::admission::CONFIG_INPUT_FORMAT.into(),
            Value::from(crate::store::admission::PENDING_INPUT_FORMAT),
        );
        let pending_mask = factory
            .for_config(&Value::Object(pending).to_string())
            .expect("resolved")
            .expect("declares a term");
        assert_eq!(pending_mask.text("TERM"), "[redacted]");
        // A text that is not a configuration is refused, never read as "nothing declared".
        assert!(matches!(
            factory.for_config("not json"),
            Err(StoreError::InconsistentState)
        ));
        // A marker this build cannot read is refused as well — never "nothing".
        let mut foreign = config("TERM");
        foreign.insert(
            crate::store::admission::CONFIG_INPUT_FORMAT.into(),
            Value::from(99),
        );
        assert!(matches!(
            factory.for_config(&Value::Object(foreign).to_string()),
            Err(StoreError::InconsistentState)
        ));
    }

    // @proves CF-30
    #[test]
    fn project_mask_is_the_one_decision_a_projection_makes() {
        let state = MaskState::new();
        // Nothing wired: every fact projects, masked with nothing.
        assert_eq!(
            texts(
                state
                    .project_mask("p", "s", "a", "model.call", MaskConfig::Unread)
                    .unwrap(),
                ""
            ),
            None
        );
        state.install(OutputMaskFactory::new(|config| {
            let term = config
                .get("model_output_redaction")?
                .as_array()?
                .first()?
                .as_str()?
                .to_owned();
            Some(OutputMask::new(move |text| {
                text.replace(&term, "[redacted]")
            }))
        }));
        // A fact with no model output never needs the configuration.
        assert_eq!(
            texts(
                state
                    .project_mask("p", "s", "a", "step.started", MaskConfig::Unread)
                    .unwrap(),
                ""
            ),
            None
        );
        assert_eq!(
            texts(
                state
                    .project_mask("p", "s", "a", "run.ended", MaskConfig::Unread)
                    .unwrap(),
                ""
            ),
            None
        );
        // A model-output fact whose configuration was not read is refused.
        for kind in [
            "model.call",
            "tool.dispatched",
            "approval.started",
            "hook.applied",
        ] {
            assert!(
                matches!(
                    state.project_mask("p", "s", "a", kind, MaskConfig::Unread),
                    Err(StoreError::InconsistentState)
                ),
                "{kind}"
            );
        }
        // An agent with no configuration projects unmasked.
        assert_eq!(
            texts(
                state
                    .project_mask("p", "s", "a", "model.call", MaskConfig::Unconfigured)
                    .unwrap(),
                ""
            ),
            None
        );
        // A declared configuration is masked.
        let declared = MaskConfig::Declared {
            config: "{\"model_output_redaction\":[\"TERM\"]}",
            config_seq: 3,
        };
        let mask = state
            .project_mask("p", "s", "a", "model.call", declared)
            .unwrap()
            .unwrap();
        assert_eq!(mask.text("TERM"), "[redacted]");
    }

    // @proves CF-30
    #[test]
    fn an_unread_configuration_is_not_a_configured_one() {
        // The three states a write path can be in, told apart by construction.
        assert_eq!(MaskConfig::read(None, 0), MaskConfig::Unconfigured);
        assert_eq!(MaskConfig::read(None, 5), MaskConfig::Unread);
        assert!(matches!(
            MaskConfig::read(Some("{}"), 5),
            MaskConfig::Declared { config_seq: 5, .. }
        ));
    }

    // @proves CF-30
    #[test]
    fn the_state_builds_once_then_hits_only_on_the_same_text_and_refuses_to_guess() {
        let state = MaskState::new();
        // Unwired: nothing is masked.
        assert_eq!(
            texts(
                state.mask_for("p", "s", "a", MaskConfig::Unread).unwrap(),
                ""
            ),
            None
        );
        state.install(OutputMaskFactory::new(|config| {
            let term = config
                .get("model_output_redaction")?
                .as_array()?
                .first()?
                .as_str()?
                .to_owned();
            Some(OutputMask::new(move |text| {
                text.replace(&term, "[redacted]")
            }))
        }));
        // Wired but the transaction did not read the configuration: no mask is
        // built and nothing is cached. (`project_mask` refuses a model-output
        // card on that answer.)
        assert_eq!(
            texts(
                state.mask_for("p", "s", "a", MaskConfig::Unread).unwrap(),
                ""
            ),
            None
        );
        // An agent without any configuration masks nothing.
        assert_eq!(
            texts(
                state
                    .mask_for("p", "s", "a", MaskConfig::Unconfigured)
                    .unwrap(),
                ""
            ),
            None
        );
        // A declared configuration is built, then answered from the memo.
        let declared = MaskConfig::Declared {
            config: "{\"model_output_redaction\":[\"TERM\"]}",
            config_seq: 7,
        };
        let built = state
            .mask_for("p", "s", "a", declared)
            .unwrap()
            .expect("declares a term");
        assert_eq!(built.text("x TERM"), "x [redacted]");
        let hit = state.mask_for("p", "s", "a", declared).unwrap().unwrap();
        assert_eq!(hit.text("x TERM"), "x [redacted]");
        // The same coordinates with another text do not hit the cached answer.
        let other = MaskConfig::Declared {
            config: "{\"model_output_redaction\":[\"OTHER\"]}",
            config_seq: 7,
        };
        assert_eq!(
            state
                .mask_for("p", "s", "a", other)
                .unwrap()
                .unwrap()
                .text("TERM OTHER"),
            "TERM [redacted]"
        );
        // A declared configuration that cannot be resolved refuses the projection.
        let broken = MaskConfig::Declared {
            config: "not json",
            config_seq: 9,
        };
        assert!(matches!(
            state.mask_for("p", "s", "a", broken),
            Err(StoreError::InconsistentState)
        ));
        // A rewritten session forgets what was cached for it.
        state.forget_session("s");
        assert!(
            state.mask_for("p", "s", "a", declared).unwrap().is_some(),
            "rebuilt, still correct"
        );
    }
}
