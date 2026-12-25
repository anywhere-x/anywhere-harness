//! W59: where a subscription stream's authorization reads come from, why a
//! ready pair sometimes does not share one write, and, in full, why a pairing
//! visit offered no second event. Process-local counters, read by the private
//! probe; they ride no Run record. The note functions exist in every build so a
//! call site stays one unconditional line; without the trace feature their
//! bodies are empty and no counter is compiled.

#[cfg(feature = "database-contract-tests")]
use std::sync::atomic::{AtomicU64, Ordering};

/// The caller that asked a stream to re-read the Store's current watermark.
/// Declared by the producer at the call site; a reader never infers it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CheckSource {
    /// The idle four-second authorization deadline (`auth_at`).
    Timer4s,
    /// The fifteen-second watermark poll (`watermark_at`), a lost-hint backstop.
    Timer15s,
    /// The reader itself asked for a Store check (a hint the bus could not confirm).
    CheckStore,
    /// `catch_up` refused the history page (change limit or frame size) and a
    /// fresh watermark must decide whether that is an explicit reset.
    ChangeLimit,
    /// A live record missed this connection's preview and the whole preview is
    /// replaced; the watermark is confirmed after that replacement read.
    SlowConsumer,
    /// `catch_up` ending: the watermark is read again after the estimate wait.
    CatchUpTail,
    /// A ready page of docs was delivered: the authorization read before that frame.
    FrameDocs,
    /// A ready live record was delivered: the authorization read before that frame.
    FrameLive,
}

/// Why a docs frame left `same_write` without taking a second event from the
/// page the reader already holds. `Paired` is the one outcome that did pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PairSkip {
    /// A second event from the buffered page shared the frame's one write.
    Paired,
    /// The first frame alone is over half the transport frame budget.
    FirstTooLarge,
    /// No record was eligible: the page is not a live page, was already
    /// consumed, belongs to another position, the lease is due for renewal,
    /// or the remaining records are not Put/Remove, are internal evidence, or
    /// were already delivered at or below this connection's live revision.
    NoEligibleRecord,
    /// The eligible record did not validate against the preview (it is the
    /// first to miss it). It keeps its own recovery path on the next poll.
    SlowConsumer,
    /// The record validated but produced no public frame.
    NoPublicFrame,
    /// The pair would exceed the whole transport frame budget.
    PairTooLarge,
}

/// Why a pairing visit offered no record that became the second event of a
/// write. Exists only in the trace build: it is named solely to count a
/// refusal, and without the feature neither the counting nor the work of
/// choosing a name is compiled. The first seven are the Redis reader's own refusals, made before it
/// could ask the stream whether a record was wanted; the last is the stream's
/// callback declining a record the reader did offer. On a Redis stream the
/// eight together account for every `NoEligibleRecord`, and that identity is
/// tested. The in-memory bus has no buffered page: its visits never reach the
/// reader's refusals, and its `NoEligibleRecord` is not covered by this table.
#[cfg(feature = "database-contract-tests")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PairRefusal {
    /// The lease was released, the reader is stopping, or the lease is due for
    /// renewal. Renewal is an I/O the pairing attempt must not perform.
    LeasePermitOrRenew,
    /// The reader holds no page at all: everything it read was consumed.
    NoPage,
    /// The reader holds a page, but for another position than this connection's.
    PageMismatch,
    /// The page's next record is a committed docs batch, not a live record.
    PageHeadDocsBatch,
    /// The page's next record is a process-directory change, not a live record.
    PageHeadProcessDirectory,
    /// The page's next record is a kind this reader does not name, which in
    /// practice is a plain `docs` revision cue. No test reaches this variant:
    /// the read script folds consecutive docs cues, so a cue cannot be put at
    /// the head of a held page from outside.
    PageHeadOther,
    /// The record's cursor or its live event did not decode. Errors stay in the
    /// page for the ordinary read to report.
    DecodeFailed,
    /// The reader offered a record and the stream's own callback declined it:
    /// not a Put or a Remove, internal tool evidence, or a revision this
    /// connection already delivered. Counted here, and not by the reader, so
    /// that together with the reader's refusals it accounts for every
    /// `NoEligibleRecord` on a Redis stream.
    CallbackDeclined,
}

#[cfg(feature = "database-contract-tests")]
const SOURCES: &[CheckSource] = &[
    CheckSource::Timer4s,
    CheckSource::Timer15s,
    CheckSource::CheckStore,
    CheckSource::ChangeLimit,
    CheckSource::SlowConsumer,
    CheckSource::CatchUpTail,
    CheckSource::FrameDocs,
    CheckSource::FrameLive,
];

#[cfg(feature = "database-contract-tests")]
const SKIPS: &[PairSkip] = &[
    PairSkip::Paired,
    PairSkip::FirstTooLarge,
    PairSkip::NoEligibleRecord,
    PairSkip::SlowConsumer,
    PairSkip::NoPublicFrame,
    PairSkip::PairTooLarge,
];

#[cfg(feature = "database-contract-tests")]
static CHECKS: [AtomicU64; SOURCES.len()] = [const { AtomicU64::new(0) }; SOURCES.len()];
#[cfg(feature = "database-contract-tests")]
static PAIRS: [AtomicU64; SKIPS.len()] = [const { AtomicU64::new(0) }; SKIPS.len()];

#[cfg(feature = "database-contract-tests")]
const REFUSALS: &[PairRefusal] = &[
    PairRefusal::LeasePermitOrRenew,
    PairRefusal::NoPage,
    PairRefusal::PageMismatch,
    PairRefusal::PageHeadDocsBatch,
    PairRefusal::PageHeadProcessDirectory,
    PairRefusal::PageHeadOther,
    PairRefusal::DecodeFailed,
    PairRefusal::CallbackDeclined,
];

#[cfg(feature = "database-contract-tests")]
static REFUSED: [AtomicU64; REFUSALS.len()] = [const { AtomicU64::new(0) }; REFUSALS.len()];

// A test's own stream must be told apart from other streams the same test
// process runs in parallel, so the process counters cannot be differenced.
// Inside `capture` every note lands on the current task alone.
#[cfg(all(test, feature = "database-contract-tests"))]
tokio::task_local! {
    static OWN: std::cell::RefCell<(Vec<u64>, Vec<u64>, Vec<u64>)>;
}

/// Run `future`, and return its output with every note the calling task's
/// own stream made meanwhile: the check counts per source, then the pairing
/// outcomes per reason, in the order `counters()` names them.
#[cfg(all(test, feature = "database-contract-tests"))]
pub(crate) async fn capture<T>(future: impl std::future::Future<Output = T>) -> (T, Vec<u64>, Vec<u64>) {
    OWN.scope(
        std::cell::RefCell::new((
            vec![0; SOURCES.len()],
            vec![0; SKIPS.len()],
            vec![0; REFUSALS.len()],
        )),
        async {
            let output = future.await;
            let (checks, pairs, _) = OWN.with(std::cell::RefCell::take);
            (output, checks, pairs)
        },
    )
    .await
}

/// The reader refusals the calling task's own stream has counted so far
/// inside its `capture` scope, in `REFUSALS` order. A snapshot, not a reset:
/// the stream's notes keep accumulating afterwards.
///
/// Only meaningful while the scope is still open, i.e. from a future that
/// `capture` is polling. Outside it there is no task's own stream, and this
/// returns zeros: a caller that reads after `capture` returns has asked the
/// wrong question, so call it from inside the future and return the value.
#[cfg(all(test, feature = "database-contract-tests"))]
pub(crate) fn refusals() -> Vec<u64> {
    OWN.try_with(|own| own.borrow().2.clone()).unwrap_or_else(|_| vec![0; REFUSALS.len()])
}

#[cfg(all(test, feature = "database-contract-tests"))]
fn own() -> bool {
    OWN.try_with(|_| true).unwrap_or(false)
}

#[cfg(all(test, feature = "database-contract-tests"))]
#[cfg(all(test, feature = "database-contract-tests"))]
enum Own {
    Check(usize),
    Pair(usize),
    Refusal(usize),
}

#[cfg(all(test, feature = "database-contract-tests"))]
fn note_own(own: Own) {
    let _ = OWN.try_with(|slot| {
        let mut slot = slot.borrow_mut();
        match own {
            Own::Check(index) => slot.0[index] += 1,
            Own::Pair(index) => slot.1[index] += 1,
            Own::Refusal(index) => slot.2[index] += 1,
        }
    });
}

#[cfg(feature = "database-contract-tests")]
impl CheckSource {
    fn name(self) -> &'static str {
        match self {
            Self::Timer4s => "timer_4s",
            Self::Timer15s => "timer_15s",
            Self::CheckStore => "check_store",
            Self::ChangeLimit => "change_limit",
            Self::SlowConsumer => "slow_consumer",
            Self::CatchUpTail => "catch_up_tail",
            Self::FrameDocs => "frame_docs",
            Self::FrameLive => "frame_live",
        }
    }

    fn index(self) -> usize {
        SOURCES.iter().position(|source| *source == self).expect("a declared source")
    }
}

#[cfg(feature = "database-contract-tests")]
impl PairSkip {
    fn name(self) -> &'static str {
        match self {
            Self::Paired => "paired",
            Self::FirstTooLarge => "first_too_large",
            Self::NoEligibleRecord => "no_eligible_record",
            Self::SlowConsumer => "slow_consumer",
            Self::NoPublicFrame => "no_public_frame",
            Self::PairTooLarge => "pair_too_large",
        }
    }

    fn index(self) -> usize {
        SKIPS.iter().position(|skip| *skip == self).expect("a declared skip reason")
    }
}

#[cfg(feature = "database-contract-tests")]
impl PairRefusal {
    fn name(self) -> &'static str {
        match self {
            Self::LeasePermitOrRenew => "lease_permit_or_renew",
            Self::NoPage => "no_page",
            Self::PageMismatch => "page_mismatch",
            Self::PageHeadDocsBatch => "page_head_docs_batch",
            Self::PageHeadProcessDirectory => "page_head_process_directory",
            Self::PageHeadOther => "page_head_other",
            Self::DecodeFailed => "decode_failed",
            Self::CallbackDeclined => "callback_declined",
        }
    }

    fn index(self) -> usize {
        REFUSALS.iter().position(|refusal| *refusal == self).expect("a declared refusal")
    }
}

/// Count one watermark read by the caller that asked for it. One relaxed
/// increment on a static.
#[cfg(feature = "database-contract-tests")]
pub(crate) fn note_check(source: CheckSource) {
    #[cfg(test)]
    if own() {
        return note_own(Own::Check(source.index()));
    }
    CHECKS[source.index()].fetch_add(1, Ordering::Relaxed);
}

/// Count how one frame's pairing attempt ended.
#[cfg(feature = "database-contract-tests")]
pub(crate) fn note_pair(skip: PairSkip) {
    #[cfg(test)]
    if own() {
        return note_own(Own::Pair(skip.index()));
    }
    PAIRS[skip.index()].fetch_add(1, Ordering::Relaxed);
}

/// Count one refusal by the Redis reader's pairing visit. One relaxed
/// increment on a static; it reads no clock and takes no lock.
/// Count one refusal by name, or do nothing at all. A macro and not a
/// function on purpose: naming a refusal can be real work (the Redis reader
/// compares the page head's kind to choose one), and a macro drops that work
/// whole when the trace feature is off, instead of leaving the comparison in
/// place to feed an empty call. Write the name inside the macro.
macro_rules! refused {
    ($($arg:tt)*) => {{
        #[cfg(feature = "database-contract-tests")]
        crate::bench_trace::observe::note_refusal($($arg)*);
    }};
}
pub(crate) use refused;

#[cfg(feature = "database-contract-tests")]
pub(crate) fn note_refusal(refusal: PairRefusal) {
    #[cfg(test)]
    if own() {
        return note_own(Own::Refusal(refusal.index()));
    }
    REFUSED[refusal.index()].fetch_add(1, Ordering::Relaxed);
}

/// The same two notes as the trace build's, for a build without the trace
/// feature. The arguments are `Copy`, so each call compiles to nothing at the
/// call site: no counter exists, no number is taken, nothing is stored.
#[cfg(not(feature = "database-contract-tests"))]
#[inline]
pub(crate) fn note_check(_source: CheckSource) {}

#[cfg(not(feature = "database-contract-tests"))]
#[inline]
pub(crate) fn note_pair(_skip: PairSkip) {}

/// Two objects, `checks` and `pairs`, each name to a monotonic count. The
/// counters are process-wide for the life of the engine, so a reader subtracts
/// two probe snapshots exactly as it does for `waits`; nothing is reset here.
#[cfg(feature = "database-contract-tests")]
pub(crate) fn counters() -> serde_json::Map<String, serde_json::Value> {
    let list = |names: &[&'static str], values: &[AtomicU64]| {
        names
            .iter()
            .zip(values)
            .map(|(name, value)| ((*name).to_owned(), serde_json::Value::from(value.load(Ordering::Relaxed))))
            .collect::<serde_json::Map<String, serde_json::Value>>()
    };
    let source_names: Vec<_> = SOURCES.iter().map(|source| source.name()).collect();
    let skip_names: Vec<_> = SKIPS.iter().map(|skip| skip.name()).collect();
    let refusal_names: Vec<_> = REFUSALS.iter().map(|refusal| refusal.name()).collect();
    let mut all = serde_json::Map::new();
    all.insert("checks".to_owned(), serde_json::Value::Object(list(&source_names, &CHECKS)));
    all.insert("pairs".to_owned(), serde_json::Value::Object(list(&skip_names, &PAIRS)));
    all.insert("refusals".to_owned(), serde_json::Value::Object(list(&refusal_names, &REFUSED)));
    all
}
