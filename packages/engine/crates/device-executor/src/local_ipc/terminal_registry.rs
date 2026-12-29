//! The parts of a terminal registry that are not platform facts.
//!
//! A POSIX terminal (`terminal.rs`) and a Windows one (`windows_terminal.rs`)
//! hand a caller the same answers, with the same texts, from the same
//! parameters and against the same bounds. What differs between them is only
//! the launch and the three calls that touch the client (`Client`). Everything
//! else — the request shapes, the ownership, the input de-duplication, the
//! resize-sequence ordering, the dimensions rule, the answers, and the
//! retirement of ended terminals — is the contract's own and is declared here
//! once, as [`Record`] and [`Registry`], so the two registries cannot drift
//! apart.
//!
//! This module holds no platform API: `std` collections, the shared
//! `Fault`/`files` vocabulary, and `terminal_stream`'s retention. Each host
//! states its `Control` (the client handle) and implements [`Client`] for it;
//! nothing else of a registry is repeated there.

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};

use super::{
    Fault, files,
    terminal_stream::{End, Observations, Output, Wake},
    valid_id,
};

/// Ended terminals whose output is still retained.
pub(super) const MAX_RETIRED_TERMINALS: usize = 8;
/// How long an ended terminal's output is retained.
pub(super) const RETENTION: Duration = Duration::from_secs(300);
/// The largest one `terminal.input`.
pub(super) const INPUT_BYTES: usize = 64 * 1024;
/// How many input identities are remembered for de-duplication.
pub(super) const INPUT_DEDUPE: usize = 4096;

pub(super) type Recheck<'a> = &'a dyn Fn() -> Result<(), Fault>;

/// Who a terminal belongs to, and the synchronous admission hook every
/// operation runs right before the one call that can touch the client.
///
/// `subject` is the caller's verified identity as a transport-authenticated
/// binding derived it. The private Local binding occupies a distinct
/// namespace from every such subject, including equally named principals:
/// its terminals are opened under `None`, and a `Some(subject)` never reaches
/// them — nor does `None` reach a transport's.
pub(super) struct Authority<'a> {
    pub(super) subject: Option<&'a str>,
    pub(super) recheck: Recheck<'a>,
}

pub(super) const LOCAL: Authority<'static> = Authority {
    subject: None,
    recheck: &|| Ok(()),
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StatusParams {
    pub(super) terminal_id: String,
    #[serde(default, deserialize_with = "files::present")]
    pub(super) original_runtime_instance_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InputParams {
    pub(super) terminal_id: String,
    pub(super) input_id: String,
    pub(super) data_b64: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResizeParams {
    pub(super) terminal_id: String,
    pub(super) resize_seq: String,
    pub(super) cols: u16,
    pub(super) rows: u16,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OutputParams {
    pub(super) terminal_id: String,
    pub(super) offset: u64,
    pub(super) follow: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TerminalParams {
    pub(super) terminal_id: String,
}

/// The input identities a terminal remembers, so a retried `terminal.input`
/// with the same `input_id` and the same bytes is answered as a duplicate and
/// one with different bytes is a conflict — the contract's own rule, kept
/// apart from the write that delivers the bytes.
pub(super) struct InputReceipt {
    pub(super) digest: [u8; 32],
    pub(super) completed: bool,
}

#[derive(Default)]
pub(super) struct InputReceipts {
    receipts: HashMap<String, InputReceipt>,
    order: VecDeque<String>,
}

/// What a remembered identity says about this call.
pub(super) enum Remembered {
    /// Not seen before: this is a new input to write.
    New,
    /// Seen, same bytes, and that write was delivered.
    Duplicate,
    /// Seen with different bytes: the identity was reused for other input.
    Conflict,
    /// Seen, same bytes, but that earlier write did not confirm delivery.
    Incomplete,
}

impl InputReceipts {
    pub(super) fn lookup(&self, input_id: &str, digest: [u8; 32]) -> Remembered {
        match self.receipts.get(input_id) {
            None => Remembered::New,
            Some(receipt) if receipt.digest != digest => Remembered::Conflict,
            Some(receipt) if !receipt.completed => Remembered::Incomplete,
            Some(_) => Remembered::Duplicate,
        }
    }

    /// Remember a just-written input, dropping the oldest beyond the bound.
    pub(super) fn remember(&mut self, input_id: &str, digest: [u8; 32], completed: bool) {
        self.order.push_back(input_id.to_owned());
        self.receipts
            .insert(input_id.to_owned(), InputReceipt { digest, completed });
        if self.order.len() > INPUT_DEDUPE && let Some(oldest) = self.order.pop_front() {
            self.receipts.remove(&oldest);
        }
    }

    pub(super) fn clear(&mut self) {
        self.receipts = HashMap::new();
        self.order = VecDeque::new();
    }

    /// The ledger's size and order, for the tests that pin the eviction rule.
    #[cfg(test)]
    pub(super) fn debug_len(&self) -> usize {
        self.receipts.len()
    }

    #[cfg(test)]
    pub(super) fn debug_order(&self) -> Vec<String> {
        self.order.iter().cloned().collect()
    }

    #[cfg(test)]
    pub(super) fn debug_contains(&self, id: &str) -> bool {
        self.receipts.contains_key(id)
    }

    #[cfg(test)]
    pub(super) fn debug_is_empty(&self) -> bool {
        self.receipts.is_empty() && self.order.is_empty()
    }
}

/// The decoded bytes of one `terminal.input`, already bounded. `None`-free:
/// a bad identity, an over-large payload or invalid base64 is the refusal
/// itself, so the registries never repeat the shape checks.
pub(super) fn input_bytes(p: &InputParams) -> Result<([u8; 32], Vec<u8>), Fault> {
    use sha2::{Digest, Sha256};
    if !valid_id(&p.input_id) {
        return Err(files::invalid("Invalid Local terminal input identity"));
    }
    if p.data_b64.len() > INPUT_BYTES.div_ceil(3) * 4 {
        return Err(resource_limit("Local terminal input exceeds its limit"));
    }
    let bytes = STANDARD
        .decode(&p.data_b64)
        .map_err(|_| files::invalid("Invalid standard base64 terminal input"))?;
    if bytes.len() > INPUT_BYTES {
        return Err(resource_limit("Local terminal input exceeds its limit"));
    }
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    Ok((digest, bytes))
}

/// `terminal.input`'s answer, once the write's outcome is known.
pub(super) fn input_reply(p: &InputParams, duplicate: bool) -> Value {
    json!({"terminal_id": p.terminal_id, "input_id": p.input_id, "accepted": true, "duplicate": duplicate})
}

/// `terminal.resize`'s answer: the sequence and size now in force, and whether
/// this call moved them.
pub(super) fn resize_reply(p: &ResizeParams, applied: bool, sequence: &str, cols: u16, rows: u16) -> Value {
    json!({"terminal_id": p.terminal_id, "resize_seq": sequence, "cols": cols, "rows": rows, "applied": applied})
}

/// `terminal.status`'s answer from the end fact and the recorded size.
pub(super) fn status_reply(id: &str, state: &str, cols: u16, rows: u16, exit_code: Option<i32>) -> Value {
    json!({"terminal_id": id, "state": state, "cols": cols, "rows": rows, "exit_code": exit_code})
}

/// The `terminal_runtime_ended` fact of DV-53 as the registry states it:
/// without the stable device id, which each transport adds exactly as it
/// does for `terminal.open`.
pub(super) fn runtime_ended(terminal: &str, original: &str) -> Value {
    json!({"terminal_id": terminal, "runtime_instance_id": original, "state": "lost", "reason": "runtime_ended"})
}

/// The dimension rule: 1 through 1000 in each direction.
pub(super) fn dimensions(cols: u16, rows: u16) -> Result<(), Fault> {
    if !(1..=1000).contains(&cols) || !(1..=1000).contains(&rows) {
        Err(files::invalid(
            "Local terminal dimensions are outside 1 through 1000",
        ))
    } else {
        Ok(())
    }
}

/// The resize-sequence rule: a decimal, no longer than 256 digits, with no
/// leading zero. `Ok` carries whether it is newer than `current`, which is how
/// an out-of-order resize is answered without touching the client.
pub(super) fn resize_sequence(seq: &str, current: &str) -> Result<bool, Fault> {
    if seq.is_empty()
        || seq.len() > 256
        || (seq.starts_with('0') && seq.len() != 1)
        || !seq.bytes().all(|value| value.is_ascii_digit())
    {
        return Err(files::invalid("Invalid Local terminal resize sequence"));
    }
    Ok((seq.len(), seq) > (current.len(), current))
}

/// Retire ended terminals past the retention window or the retained-terminal
/// bound, discarding each retired output. `records` is the registry's own map;
/// the record type is the registry's, so this takes the two facts it needs (the
/// id and when the output ended) through `ended`. An already attached reader
/// can still receive the gap and the end after the record is gone.
pub(super) fn prune_ended<T>(
    records: &mut std::collections::HashMap<String, T>,
    mut ended: impl FnMut(&T) -> Option<std::time::Instant>,
    discard: impl Fn(&T),
) {
    let mut retired: Vec<_> = records
        .iter()
        .filter_map(|(id, record)| ended(record).map(|ended| (ended, id.clone())))
        .collect();
    retired.sort_unstable();
    let excess = retired.len().saturating_sub(MAX_RETIRED_TERMINALS);
    for (index, (ended, id)) in retired.into_iter().enumerate() {
        if (index < excess || ended.elapsed() >= RETENTION)
            && let Some(record) = records.remove(&id)
        {
            discard(&record);
        }
    }
}

/// The bound every operation runs before it touches a client: a terminal
/// another caller opened is answered exactly as an unknown id.
pub(super) fn not_found() -> Fault {
    Fault::rejected("TERMINAL_NOT_FOUND", "Local terminal was not found")
}

pub(super) fn invalid_identity() -> Fault {
    files::invalid("Invalid Local terminal identity")
}

pub(super) fn state_invalid() -> Fault {
    Fault::rejected("TERMINAL_STATE_INVALID", "Local terminal has ended")
}

pub(super) fn resource_limit(detail: &'static str) -> Fault {
    Fault::rejected("RESOURCE_EXHAUSTED", detail)
}

pub(super) fn launch_failed() -> Fault {
    Fault::rejected("DEVICE_UNAVAILABLE", "Local terminal setup is unavailable")
}

/// A result the Device cannot know: part of the work may have happened. The
/// state is `failed`, the certainty `unknown` — never `rejected`, which the
/// contract allows only beside `not_executed` (EX-04).
pub(super) fn unconfirmed(detail: &'static str) -> Fault {
    Fault::failed("RESULT_UNKNOWN", detail, true)
}

/// A `terminal.input` whose delivery could not be confirmed: part of the
/// bytes may already be in the stream. That is a result the Device cannot
/// know, so it is a `failed` outcome with `unknown` certainty — never a
/// `rejected` one. The contract allows `rejected` only `not_executed`, and
/// `RESULT_UNKNOWN` must not appear beside `not_executed` (EX-04): a caller
/// that read "not executed" could safely resend the whole line, and would
/// duplicate the prefix that was delivered.
pub(super) fn unconfirmed_input() -> Fault {
    unconfirmed("Local terminal may have received part of the input")
}

/// The one call a registry makes on the client it owns, and how it reports
/// that the client is gone. Everything else about a running terminal — who
/// owns it, the input receipts, the resize sequence, the answers, the
/// retirement and the registry itself — is stated once below, so the POSIX
/// and the Windows registry cannot drift apart.
pub(super) trait Client {
    /// Offer all of `input` to the client. `Ok(true)`: every byte was
    /// accepted. `Ok(false)`: a prefix was, and the rest must not be resent on
    /// its own. `Err`: nothing was accepted, so the stream is unchanged.
    fn deliver(&self, input: &[u8]) -> Result<bool, Fault>;

    /// Set the client's size. `Err` means the resize is unconfirmed and
    /// changed nothing.
    fn set_size(&self, cols: u16, rows: u16) -> Result<(), Fault>;

    /// Whether the client can still take input or a resize. A terminal whose
    /// client is gone answers [`state_invalid`], never a stale size.
    fn running(&self) -> Result<(), Fault>;
}

/// One terminal, as both registries keep it: its owner, its client, the
/// output retained for it, and the two rules that outlive a single call (the
/// resize sequence and the input receipts). `control` is the only host value
/// — the handle whose three calls [`Client`] declares.
pub(super) struct Record<C> {
    /// Who opened this terminal: the caller's verified identity as a
    /// transport-authenticated binding derived it, or `None` for the private
    /// Local binding. Every later operation is answered only for the same
    /// owner; another caller is told the terminal was not found, never that
    /// it exists.
    pub(super) subject: Option<Box<str>>,
    /// The host's client handle.
    pub(super) control: C,
    /// The flag that asks the worker to stop the client.
    pub(super) stop: Arc<AtomicBool>,
    /// The output retained for a follower (DV-32).
    pub(super) output: Arc<Output>,
    /// The worker that owns the client's ending; joined by `close`.
    pub(super) worker: Option<JoinHandle<()>>,
    /// The size the client was last given.
    pub(super) cols: u16,
    pub(super) rows: u16,
    /// The newest `resize_seq` in force; `"0"` before the first resize.
    pub(super) resize_sequence: String,
    /// The input identities this terminal remembers.
    pub(super) input_receipts: InputReceipts,
}

impl<C: Client> Record<C> {
    /// `terminal.status`: the end fact when there is one, otherwise the size
    /// now in force.
    pub(super) fn status(&self, id: &str) -> Result<Value, Fault> {
        let end = self.output.ended().map(|(end, _)| end);
        Ok(status_reply(
            id,
            end.map_or("running", End::state),
            self.cols,
            self.rows,
            end.and_then(End::code),
        ))
    }

    /// `terminal.input`: the receipt ledger decides a retry without touching
    /// the client, and `recheck` runs after it and immediately before the one
    /// call that can write.
    fn input(&mut self, p: InputParams, (digest, bytes): ([u8; 32], Vec<u8>), recheck: Recheck<'_>) -> Result<Value, Fault> {
        recheck()?;
        let duplicate = match self.input_receipts.lookup(&p.input_id, digest) {
            Remembered::Duplicate => true,
            Remembered::Conflict => {
                return Err(Fault::rejected(
                    "REQUEST_CONFLICT",
                    "Local terminal input identity has different bytes",
                ));
            }
            Remembered::Incomplete => return Err(unconfirmed_input()),
            Remembered::New => {
                self.require_running()?;
                let completed = self.control.deliver(&bytes)?;
                self.input_receipts
                    .remember(&p.input_id, digest, completed);
                if !completed {
                    return Err(unconfirmed_input());
                }
                false
            }
        };
        Ok(input_reply(&p, duplicate))
    }

    /// `terminal.resize`: a stale sequence is answered without touching the
    /// client, and a new size is recorded only after the client took it.
    pub(super) fn resize(&mut self, p: ResizeParams, recheck: Recheck<'_>) -> Result<Value, Fault> {
        let applied = (p.resize_seq.len(), p.resize_seq.as_str()) > (self.resize_sequence.len(), self.resize_sequence.as_str());
        recheck()?;
        if applied {
            self.require_running()?;
            self.control.set_size(p.cols, p.rows)?;
            self.cols = p.cols;
            self.rows = p.rows;
            self.resize_sequence = p.resize_seq.clone();
        }
        Ok(resize_reply(
            &p,
            applied,
            &self.resize_sequence,
            self.cols,
            self.rows,
        ))
    }

    /// `terminal.close`: stop and reap the client and answer its end. A
    /// cleanup that cannot be confirmed is a `failed`/`unknown` result, never
    /// a claim that the terminal ended.
    pub(super) fn close(&mut self, id: &str) -> Result<Value, Fault> {
        self.output.discard();
        self.input_receipts.clear();
        let end = self.stop_and_join();
        if matches!(end, End::Unconfirmed) {
            return Err(unconfirmed("Local terminal process cleanup is unconfirmed"));
        }
        Ok(json!({"terminal_id": id, "state": end.state()}))
    }

    /// Ask the worker to stop and wait for it. The end it published is the
    /// answer; a worker that panicked is unconfirmed.
    pub(super) fn stop_and_join(&mut self) -> End {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take()
            && worker.join().is_err()
        {
            return End::Unconfirmed;
        }
        self.output.ended().map_or(End::Unconfirmed, |(end, _)| end)
    }

    /// Whether the client can still take input or a resize.
    pub(super) fn require_running(&self) -> Result<(), Fault> {
        self.control.running()
    }
}

impl<C> Drop for Record<C> {
    /// Dropping a record must not leave its worker running: the same stop the
    /// close path asks for, without a bound to wait on.
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

/// One registry: the terminals a session serves and the observations it
/// opened over them. The hosts differ in `C` and in how a terminal is
/// launched; every answer after that is here, so the two hosts cannot answer
/// the same request differently.
pub(super) struct Registry<C> {
    pub(super) records: HashMap<String, Record<C>>,
    pub(super) observations: Observations,
}

impl<C> Default for Registry<C> {
    fn default() -> Self {
        Self {
            records: HashMap::new(),
            observations: Observations::default(),
        }
    }
}

impl<C: Client> Registry<C> {
    pub(super) fn operate(
        &mut self,
        operation: &str,
        raw: &RawValue,
        runtime: &str,
    ) -> Result<Value, Fault> {
        self.operate_inner(operation, raw, runtime, LOCAL)
    }

    pub(super) fn operate_authorized(
        &mut self,
        operation: &str,
        raw: &RawValue,
        runtime: &str,
        subject: &str,
        recheck: Recheck<'_>,
    ) -> Result<Value, Fault> {
        self.operate_inner(
            operation,
            raw,
            runtime,
            Authority {
                subject: Some(subject),
                recheck,
            },
        )
    }

    fn operate_inner(
        &mut self,
        operation: &str,
        raw: &RawValue,
        runtime: &str,
        Authority { subject, recheck }: Authority<'_>,
    ) -> Result<Value, Fault> {
        self.prune();
        match operation {
            "terminal.status" => {
                let p: StatusParams = files::parse(raw)?;
                recheck()?;
                // An original Runtime instance that is not this one took its
                // handle with it when it ended, so there is no record to look
                // up: the fact is stated from the identities the request
                // itself carries (DV-53). It says nothing about this
                // instance's own terminals, whichever caller asks. The stable
                // device id is each transport's to add, as for `terminal.open`.
                if let Some(original) = p.original_runtime_instance_id.as_deref() {
                    if !valid_id(original) {
                        return Err(files::invalid("Invalid original Runtime identity"));
                    }
                    if original != runtime {
                        return Ok(runtime_ended(&p.terminal_id, original));
                    }
                }
                self.get(&p.terminal_id, subject)?.status(&p.terminal_id)
            }
            "terminal.input" => {
                let p: InputParams = files::parse(raw)?;
                let input = input_bytes(&p)?;
                self.get(&p.terminal_id, subject)?.input(p, input, recheck)
            }
            "terminal.resize" => {
                let p: ResizeParams = files::parse(raw)?;
                dimensions(p.cols, p.rows)?;
                resize_sequence(&p.resize_seq, "0")?;
                self.get(&p.terminal_id, subject)?.resize(p, recheck)
            }
            "terminal.output" => {
                let p: OutputParams = files::parse(raw)?;
                let output = Arc::clone(&self.get(&p.terminal_id, subject)?.output);
                recheck()?;
                if p.follow {
                    // The observation is owned by whoever owns the terminal.
                    self.observations
                        .open(&p.terminal_id, p.offset, output, subject)
                } else {
                    output.snapshot(&p.terminal_id, p.offset)
                }
            }
            "terminal.close" => {
                let p: TerminalParams = files::parse(raw)?;
                let record = self.get(&p.terminal_id, subject)?;
                recheck()?;
                record.close(&p.terminal_id)
            }
            _ => Err(files::unsupported(
                "Local terminal operation is unavailable",
            )),
        }
    }

    /// The record `id` names, when it is `subject`'s. Another caller's
    /// terminal is answered exactly as an unknown id: `TERMINAL_NOT_FOUND`,
    /// never a hint that the id exists.
    fn get(&mut self, id: &str, subject: Option<&str>) -> Result<&mut Record<C>, Fault> {
        if !valid_id(id) {
            return Err(invalid_identity());
        }
        self.records
            .get_mut(id)
            .filter(|record| record.subject.as_deref() == subject)
            .ok_or_else(not_found)
    }

    pub(super) fn close_observation(&mut self, id: &str) -> bool {
        self.observations.detach(id, LOCAL.subject)
    }

    pub(super) fn next(&mut self, id: &str, wake: Option<&Wake>) -> Result<Option<Value>, Fault> {
        self.observations.next(id, LOCAL.subject, wake)
    }

    /// One step of an observation `subject` owns. An observation another
    /// caller opened is not found from here.
    pub(super) fn next_authorized(
        &mut self,
        id: &str,
        subject: &str,
        wake: Option<&Wake>,
    ) -> Result<Option<Value>, Fault> {
        self.observations.next(id, Some(subject), wake)
    }

    /// Retire an observation `subject` owns, if there is one. `false` when
    /// there is not: nothing of another caller's is ever touched.
    pub(super) fn detach(&mut self, id: &str, subject: &str) -> bool {
        self.observations.detach(id, Some(subject))
    }

    /// Retire the ended terminals past their bounds. Every open calls it
    /// first, so a registry never grows past what the contract declares.
    pub(super) fn prune(&mut self) {
        prune_ended(
            &mut self.records,
            |record| record.output.ended().map(|(_, ended)| ended),
            |record| record.output.discard(),
        );
    }

    /// Stop every terminal and report whether each one's cleanup was
    /// confirmed. The observations are dropped with the registry.
    pub(super) fn finish(&mut self) -> bool {
        for record in self.records.values() {
            record.stop.store(true, Ordering::Release);
        }
        let mut verified = true;
        for record in self.records.values_mut() {
            verified &= !matches!(record.stop_and_join(), End::Unconfirmed);
        }
        self.observations = Observations::default();
        verified
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(id: &str, data: &[u8]) -> InputParams {
        InputParams {
            terminal_id: "t".into(),
            input_id: id.into(),
            data_b64: STANDARD.encode(data),
        }
    }

    #[test]
    fn dimensions_are_one_through_one_thousand() {
        assert!(dimensions(1, 1).is_ok());
        assert!(dimensions(1000, 1000).is_ok());
        assert!(dimensions(0, 24).is_err());
        assert!(dimensions(80, 1001).is_err());
    }

    #[test]
    fn a_resize_sequence_is_decimal_without_a_leading_zero_and_orders_by_length_then_value() {
        assert_eq!(resize_sequence("1", "0").ok(), Some(true));
        assert_eq!(resize_sequence("10", "9").ok(), Some(true), "longer wins");
        assert_eq!(resize_sequence("9", "10").ok(), Some(false), "shorter loses");
        assert_eq!(resize_sequence("5", "5").ok(), Some(false), "equal is not newer");
        for bad in ["", "01", "1a", &"9".repeat(257)] {
            assert!(resize_sequence(bad, "0").is_err(), "{bad:?}");
        }
        assert_eq!(resize_sequence("0", "0").ok(), Some(false), "a lone zero is a number");
    }

    #[test]
    fn input_dedupe_separates_new_duplicate_conflict_and_incomplete() {
        let Ok((digest, bytes)) = input_bytes(&input("i1", b"hello")) else {
            panic!("a well-formed input decodes");
        };
        assert_eq!(bytes, b"hello");
        let mut receipts = InputReceipts::default();
        assert!(matches!(receipts.lookup("i1", digest), Remembered::New));
        receipts.remember("i1", digest, true);
        assert!(matches!(receipts.lookup("i1", digest), Remembered::Duplicate));
        let Ok((other, _)) = input_bytes(&input("i1", b"other")) else {
            panic!("a well-formed input decodes");
        };
        assert!(matches!(receipts.lookup("i1", other), Remembered::Conflict));
        receipts.remember("i2", digest, false);
        assert!(matches!(receipts.lookup("i2", digest), Remembered::Incomplete));
        receipts.clear();
        assert!(matches!(receipts.lookup("i1", digest), Remembered::New));
    }

    /// The ledger forgets the OLDEST identity past the de-duplication window
    /// and nothing newer, in both maps alike. The receipts are the shared
    /// type both registries keep, so the eviction rule is stated once here
    /// and holds for the POSIX and the Windows registry alike; each also
    /// reads it from its own record.
    ///
    /// @proves DV-32
    #[test]
    fn the_ledger_forgets_the_oldest_identity_past_the_window() {
        let digest = [7u8; 32];
        let mut receipts = InputReceipts::default();
        assert!(receipts.debug_is_empty());
        for index in 0..=INPUT_DEDUPE {
            receipts.remember(&format!("id-{index}"), digest, true);
        }
        // One past the window: the first identity is gone, the rest remain.
        assert_eq!(receipts.debug_len(), INPUT_DEDUPE);
        assert_eq!(receipts.debug_order().len(), INPUT_DEDUPE);
        assert!(!receipts.debug_contains("id-0"), "the oldest identity is forgotten");
        assert!(receipts.debug_contains("id-1"));
        assert!(receipts.debug_contains(&format!("id-{INPUT_DEDUPE}")), "the newest is kept");
        assert_eq!(receipts.debug_order().first().map(String::as_str), Some("id-1"));
        // A forgotten identity is new again; a remembered one is a duplicate.
        assert!(matches!(receipts.lookup("id-0", digest), Remembered::New));
        assert!(matches!(receipts.lookup("id-1", digest), Remembered::Duplicate));
        receipts.clear();
        assert!(receipts.debug_is_empty());
        assert!(matches!(receipts.lookup("id-1", digest), Remembered::New));
    }

    #[test]
    fn input_bytes_refuse_bad_identity_and_oversized_payloads() {
        let mut bad = input("i1", b"x");
        bad.input_id = String::new();
        assert!(matches!(input_bytes(&bad), Err(_)));
        let mut huge = input("i2", b"x");
        huge.data_b64 = "A".repeat(INPUT_BYTES.div_ceil(3) * 4 + 4);
        assert!(matches!(input_bytes(&huge), Err(_)));
        let mut invalid = input("i3", b"x");
        invalid.data_b64 = "!!!!".into();
        assert!(matches!(input_bytes(&invalid), Err(_)));
    }

    #[test]
    fn the_original_instance_rule_separates_current_absent_and_foreign() {
        use crate::local_ipc::check_original_runtime;
        assert!(check_original_runtime(Some("r"), "r").is_ok());
        assert!(check_original_runtime(None, "r").is_ok());
        let Err(foreign) = check_original_runtime(Some("old"), "r") else {
            panic!("a foreign instance is a mismatch");
        };
        assert_eq!(foreign.code_and_detail().0, "RUNTIME_INSTANCE_MISMATCH");
        assert!(check_original_runtime(Some(""), "r").is_err());
    }

    /// The wire shape of an unconfirmed `terminal.input`, as the reply frame
    /// carries it. Part of the bytes may already be in the stream, so the
    /// Device cannot claim nothing happened: the state is `failed`, the
    /// certainty is `unknown`, and the code is `RESULT_UNKNOWN`.
    ///
    /// The contract allows `rejected` only with `not_executed` and forbids
    /// `RESULT_UNKNOWN` beside `not_executed` (EX-04). A `rejected` answer
    /// would read as "nothing was written, resend is safe" — and a resend
    /// would duplicate the prefix that was delivered. This pins the frame so
    /// the two hosts' one shared fault cannot drift back into a rejection.
    ///
    /// @proves EX-04
    #[test]
    fn an_unconfirmed_input_is_a_failed_outcome_with_unknown_certainty() {
        use super::super::{Certainty, Outcome};
        let fault = unconfirmed_input();
        assert_eq!(fault.code_and_detail().0, "RESULT_UNKNOWN");
        assert_eq!(fault.code_and_detail().1, "Local terminal may have received part of the input");
        // The Rust value, before it is serialized.
        assert!(
            matches!(
                Outcome::from(fault),
                Outcome::Failed { error: super::super::WireError { code: "RESULT_UNKNOWN", .. }, result_certainty: Certainty::Unknown }
            ),
            "an unconfirmed input is `Failed` with `Unknown` certainty, never a rejection"
        );
        // The frame a caller actually reads.
        let frame = serde_json::to_value(Outcome::from(unconfirmed_input())).unwrap();
        assert_eq!(frame["state"], "failed", "the wire state is `failed`, not `rejected`");
        assert_ne!(frame["state"], "rejected", "a rejection claims not-executed (EX-04)");
        assert_eq!(frame["error"]["code"], "RESULT_UNKNOWN");
        assert_eq!(frame["result_certainty"], "unknown", "the unknown result is preserved on the wire");
        assert_ne!(frame["result_certainty"], "not_executed", "RESULT_UNKNOWN must not appear beside not_executed (EX-04)");
    }

    /// The negative control for the test above: a refusal that IS known not to
    /// have executed keeps the `rejected` + `not_executed` shape. Without this,
    /// a `Fault` that serialized every outcome as `failed` would pass the
    /// unconfirmed-input test for the wrong reason.
    ///
    /// @proves EX-04
    #[test]
    fn a_refusal_known_not_to_have_executed_stays_rejected() {
        use super::super::{Outcome, WireError};
        let fault = resource_limit("Local terminal input exceeds its limit");
        assert!(matches!(
            Outcome::from(fault),
            Outcome::Rejected { error: WireError { code: "RESOURCE_EXHAUSTED", .. }, result_certainty: super::super::Certainty::NotExecuted }
        ));
        let frame = serde_json::to_value(Outcome::from(resource_limit("x"))).unwrap();
        assert_eq!(frame["state"], "rejected");
        assert_eq!(frame["result_certainty"], "not_executed");
    }
}