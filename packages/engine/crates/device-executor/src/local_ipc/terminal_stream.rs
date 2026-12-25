//! Terminal byte retention and one-event Local observation demands (DV-32).

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Instant,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use super::{Fault, files};

const RETAINED_BYTES: usize = 1024 * 1024;
const EVENT_BYTES: usize = 16 * 1024;
const MAX_OFFSET: u64 = 9_007_199_254_740_991;
/// The one wake handle of this crate. Declared once (in `observation_lane`);
/// re-exported here because a terminal observation and a process observation
/// must hand the same handle type back to their callers.
pub(super) use super::observation_lane::Wake;

#[derive(Clone, Copy)]
pub(super) enum End {
    Exited(Option<i32>),
    Closed(Option<i32>),
    Unconfirmed,
}

impl End {
    pub(super) fn state(self) -> &'static str {
        match self {
            Self::Exited(_) => "exited",
            Self::Closed(_) => "closed",
            Self::Unconfirmed => "failed",
        }
    }

    pub(super) fn code(self) -> Option<i32> {
        match self {
            Self::Exited(code) | Self::Closed(code) => code,
            Self::Unconfirmed => None,
        }
    }
}

#[derive(Default)]
pub(super) struct Output(Mutex<View>);

#[derive(Default)]
struct View {
    bytes: VecDeque<u8>,
    next_offset: u64,
    end: Option<(End, Instant)>,
    discarded: bool,
    waiters: HashMap<String, Wake>,
}

impl Output {
    pub(super) fn append(&self, bytes: &[u8]) -> bool {
        let waiters = {
            let mut view = self.0.lock().unwrap();
            let next_offset = view.next_offset + bytes.len() as u64;
            if next_offset > MAX_OFFSET {
                return false;
            }
            view.next_offset = next_offset;
            if !view.discarded {
                let bytes = &bytes[bytes.len().saturating_sub(RETAINED_BYTES)..];
                let excess = (view.bytes.len() + bytes.len()).saturating_sub(RETAINED_BYTES);
                view.bytes.drain(..excess);
                view.bytes.extend(bytes);
            }
            std::mem::take(&mut view.waiters)
        };
        wake_all(waiters);
        true
    }

    pub(super) fn finish(&self, end: End) {
        let waiters = {
            let mut view = self.0.lock().unwrap();
            view.end = Some((end, Instant::now()));
            std::mem::take(&mut view.waiters)
        };
        wake_all(waiters);
    }

    pub(super) fn ended(&self) -> Option<(End, Instant)> {
        self.0.lock().unwrap().end
    }

    pub(super) fn discard(&self) {
        let waiters = {
            let mut view = self.0.lock().unwrap();
            view.discarded = true;
            view.bytes = VecDeque::new();
            std::mem::take(&mut view.waiters)
        };
        wake_all(waiters);
    }

    fn range(&self, offset: u64) -> Result<(u64, u64), Fault> {
        let view = self.0.lock().unwrap();
        view.check_offset(offset)?;
        Ok((offset.max(view.base()), view.next_offset))
    }

    pub(super) fn snapshot(&self, id: &str, offset: u64) -> Result<Value, Fault> {
        let events = {
            let view = self.0.lock().unwrap();
            view.check_offset(offset)?;
            let mut cursor = Cursor { offset, seq: 0 };
            let mut events = Vec::with_capacity(3);
            while let Some(event) = cursor.take(&view, RETAINED_BYTES) {
                let ended = event.is_end();
                events.push((cursor.seq, event));
                if ended {
                    break;
                }
            }
            events
        };
        let events: Vec<_> = events
            .into_iter()
            .map(|(seq, event)| event.wire(id, seq))
            .collect();
        Ok(json!({"mode":"snapshot", "terminal_id":id, "events":events}))
    }
}

fn wake_all(waiters: HashMap<String, Wake>) {
    for wake in waiters.into_values() {
        wake();
    }
}

impl View {
    fn base(&self) -> u64 {
        self.next_offset - self.bytes.len() as u64
    }

    fn check_offset(&self, offset: u64) -> Result<(), Fault> {
        if offset > self.next_offset {
            return Err(files::invalid(
                "Local terminal output offset is outside the stream",
            ));
        }
        Ok(())
    }
}

struct Cursor {
    offset: u64,
    seq: u64,
}

impl Cursor {
    fn take(&mut self, view: &View, limit: usize) -> Option<Event> {
        let base = view.base();
        let start = self.offset;
        let event = if start < base {
            self.offset = base;
            Event::Gap(base)
        } else if start < view.next_offset {
            let end = (start + limit as u64).min(view.next_offset);
            let bytes = view
                .bytes
                .range((start - base) as usize..(end - base) as usize)
                .copied()
                .collect();
            self.offset = end;
            Event::Data { start, end, bytes }
        } else {
            Event::End(view.end?.0)
        };
        self.seq += 1;
        Some(event)
    }
}

enum Event {
    Gap(u64),
    Data {
        start: u64,
        end: u64,
        bytes: Vec<u8>,
    },
    End(End),
}

impl Event {
    fn is_end(&self) -> bool {
        matches!(self, Self::End(_))
    }

    fn wire(self, stream_id: &str, seq: u64) -> Value {
        let seq = seq.to_string();
        match self {
            Self::Gap(base) => {
                json!({"stream_id":stream_id, "seq":seq, "kind":"gap", "base_offset":base, "next_offset":base})
            }
            Self::Data { start, end, bytes } => {
                json!({"stream_id":stream_id, "seq":seq, "kind":"data", "base_offset":start, "next_offset":end, "data_b64":STANDARD.encode(bytes)})
            }
            Self::End(end) => {
                json!({"stream_id":stream_id, "seq":seq, "kind":"end", "state":end.state(), "exit_code":end.code()})
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Observations(HashMap<String, Subscription>);

struct Subscription {
    id: String,
    subject: Option<Box<str>>,
    cursor: Cursor,
    output: Arc<Output>,
}

impl Subscription {
    fn take_waiter(&self) -> Option<Wake> {
        self.output.0.lock().unwrap().waiters.remove(&self.id)
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.take_waiter();
    }
}

impl Observations {
    pub(super) fn open(
        &mut self,
        terminal: &str,
        offset: u64,
        output: Arc<Output>,
        subject: Option<&str>,
    ) -> Result<Value, Fault> {
        let (base_offset, next_offset) = output.range(offset)?;
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| unavailable())?;
        let id = format!("obs-{:032x}", u128::from_be_bytes(nonce));
        if self.0.contains_key(&id) {
            return Err(unavailable());
        }
        self.0.insert(
            id.clone(),
            Subscription {
                id: id.clone(),
                subject: subject.map(Box::from),
                cursor: Cursor { offset, seq: 0 },
                output,
            },
        );
        Ok(
            json!({"mode":"follow", "terminal_id":terminal, "stream_id":id, "base_offset":base_offset, "next_offset":next_offset}),
        )
    }

    pub(super) fn next(
        &mut self,
        id: &str,
        subject: Option<&str>,
        wake: Option<&Wake>,
    ) -> Result<Option<Value>, Fault> {
        let subscription = self
            .0
            .get_mut(id)
            .filter(|subscription| subscription.subject.as_deref() == subject)
            .ok_or_else(|| {
                Fault::rejected(
                    "TERMINAL_NOT_FOUND",
                    "Local terminal observation was not found",
                )
            })?;
        let event = {
            let mut view = subscription.output.0.lock().unwrap();
            let event = subscription.cursor.take(&view, EVENT_BYTES);
            // Arm under the byte/EOF lock so a publication cannot fall between
            // examining the cursor and registering for notification.
            if event.is_none()
                && let Some(wake) = wake
            {
                view.waiters.insert(id.to_owned(), Arc::clone(wake));
            } else {
                view.waiters.remove(id);
            }
            event
        };
        let seq = subscription.cursor.seq;
        if event.as_ref().is_some_and(Event::is_end) {
            self.0.remove(id);
        }
        Ok(event.map(|event| event.wire(id, seq)))
    }

    pub(super) fn detach(&mut self, id: &str, subject: Option<&str>) -> bool {
        let Some(subscription) = self.0.get(id) else {
            return false;
        };
        if subscription.subject.as_deref() != subject {
            return false;
        }
        if let Some(subscription) = self.0.remove(id)
            && let Some(wake) = subscription.take_waiter()
        {
            wake();
        }
        true
    }
}

fn unavailable() -> Fault {
    Fault::rejected(
        "DEVICE_UNAVAILABLE",
        "Local terminal observation allocation failed",
    )
}

#[cfg(test)]
mod tests {
    //! Byte retention of one terminal's output (DV-32), proven on the `Output`
    //! value the worker thread and every observation share. These pin the
    //! private Local binding's own numbers, which are not the retired Node
    //! runtime's: 1 MiB retained per terminal, declared as an explicit gap.

    use super::*;

    const KIB: usize = 1024;

    fn snapshot_events(output: &Output, offset: u64) -> Vec<Value> {
        output
            .snapshot("term-fixture", offset)
            .map_err(|fault| fault.error.code)
            .expect("offset is inside the stream")["events"]
            .as_array()
            .unwrap()
            .clone()
    }

    fn decoded(event: &Value) -> Vec<u8> {
        STANDARD
            .decode(event["data_b64"].as_str().unwrap())
            .unwrap()
    }

    #[test]
    fn output_keeps_the_last_retained_bytes_and_advances_the_absolute_cursor() {
        let output = Output::default();
        assert!(output.append(&vec![0x41; 3 * RETAINED_BYTES + 7]));
        // One chunk larger than the window keeps only its own tail, so the
        // cursor counts every byte the PTY wrote and the gap covers the rest.
        let events = snapshot_events(&output, 0);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["kind"], "gap");
        let base = (2 * RETAINED_BYTES + 7) as u64;
        assert_eq!(
            (
                events[0]["base_offset"].as_u64(),
                events[0]["next_offset"].as_u64()
            ),
            (Some(base), Some(base))
        );
        assert_eq!(events[1]["kind"], "data");
        assert_eq!(events[1]["base_offset"], base);
        assert_eq!(events[1]["next_offset"], 3 * RETAINED_BYTES + 7);
        assert_eq!(decoded(&events[1]).len(), RETAINED_BYTES);
        assert!(decoded(&events[1]).iter().all(|byte| *byte == 0x41));
        // A snapshot past the cursor is refused before anything is read.
        let refused = output
            .snapshot("term-fixture", 3 * RETAINED_BYTES as u64 + 8)
            .unwrap_err();
        assert_eq!(refused.error.code, "INVALID_ARGUMENT");
        assert!(refused.rejected);
    }

    #[test]
    fn output_rolls_the_window_forward_across_many_small_chunks() {
        let output = Output::default();
        let total = RETAINED_BYTES + 512 * KIB;
        // Distinct bytes per chunk so a wrong slice is visible, not just a wrong length.
        for index in 0..total / KIB {
            let chunk = vec![(index % 251) as u8; KIB];
            assert!(output.append(&chunk));
        }
        let base = (total - RETAINED_BYTES) as u64;
        let events = snapshot_events(&output, 0);
        assert_eq!(events[0]["kind"], "gap");
        assert_eq!(events[0]["next_offset"], base);
        let data = decoded(&events[1]);
        assert_eq!(data.len(), RETAINED_BYTES);
        // The first retained byte is the first byte of chunk `base / KIB`.
        let first_chunk = base as usize / KIB;
        assert_eq!(data[0], (first_chunk % 251) as u8);
        assert_eq!(data[KIB - 1], (first_chunk % 251) as u8);
        assert_eq!(data[KIB], ((first_chunk + 1) % 251) as u8);
        // A stale offset inside the discarded prefix resolves to the base.
        let resumed = snapshot_events(&output, base - 1);
        assert_eq!(resumed[0]["kind"], "gap");
        assert_eq!(resumed[0]["base_offset"], base);
        assert_eq!(resumed[1]["kind"], "data");
        assert_eq!(resumed[1]["base_offset"], base);
        // Reading exactly at the cursor yields nothing while still running.
        assert!(snapshot_events(&output, total as u64).is_empty());
    }

    #[test]
    fn output_refuses_to_advance_past_the_safe_integer_cursor() {
        let output = Output::default();
        assert!(output.append(&[0x41; 16]));
        // Move the cursor to the last representable byte without allocating it.
        {
            let mut view = output.0.lock().unwrap();
            view.next_offset = MAX_OFFSET - 1;
        }
        assert!(output.append(&[0x42; 1]));
        assert!(
            !output.append(&[0x43; 1]),
            "the cursor must not exceed 2^53-1"
        );
        // All 17 appended bytes are still retained and the cursor is exactly at the ceiling.
        let events = snapshot_events(&output, 0);
        assert_eq!(events[0]["kind"], "gap");
        assert_eq!(events[1]["kind"], "data");
        assert_eq!(events[1]["base_offset"], MAX_OFFSET - 17);
        assert_eq!(events[1]["next_offset"], MAX_OFFSET);
        assert_eq!(decoded(&events[1]).len(), 17);
    }

    #[test]
    fn discard_releases_retained_bytes_but_keeps_the_cursor_and_reports_a_gap() {
        let output = Output::default();
        assert!(output.append(&vec![0x41; 64 * KIB]));
        let cursor = 64 * KIB as u64;
        output.discard();
        let events = snapshot_events(&output, 0);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["kind"], "gap");
        assert_eq!(events[0]["base_offset"], cursor);
        assert_eq!(events[0]["next_offset"], cursor);
        // Once discarded, later PTY bytes still advance the cursor and are
        // not retained: the terminal has been closed or pruned.
        assert!(output.append(&[0x42; 8]));
        let after = snapshot_events(&output, cursor);
        assert_eq!(after.len(), 1);
        assert_eq!(after[0]["kind"], "gap");
        assert_eq!(after[0]["next_offset"], cursor + 8);
    }

    #[test]
    fn end_is_delivered_once_after_the_retained_bytes_and_only_when_ended() {
        let output = Output::default();
        assert!(output.append(&[0x41; 5]));
        assert_eq!(snapshot_events(&output, 0).len(), 1, "no end while running");
        assert!(output.ended().is_none());
        output.finish(End::Exited(Some(7)));
        let events = snapshot_events(&output, 0);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["kind"], "data");
        assert_eq!(decoded(&events[0]), b"AAAAA");
        assert_eq!(
            events[1],
            json!({"stream_id":"term-fixture","seq":"2","kind":"end","state":"exited","exit_code":7})
        );
        // From the cursor only the end remains; the snapshot stops there.
        let tail = snapshot_events(&output, 5);
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0]["kind"], "end");
        assert!(matches!(output.ended().unwrap().0, End::Exited(Some(7))));
    }

    #[test]
    fn every_end_variant_reports_its_own_state_and_exit_code() {
        for (end, state, code) in [
            (End::Exited(Some(0)), "exited", Some(0_i32)),
            (End::Exited(None), "exited", None),
            (End::Closed(Some(1)), "closed", Some(1)),
            (End::Unconfirmed, "failed", None),
        ] {
            let output = Output::default();
            output.finish(end);
            let last = snapshot_events(&output, 0).pop().unwrap();
            assert_eq!(last["kind"], "end");
            assert_eq!(last["state"], state);
            assert_eq!(last["exit_code"], json!(code));
            assert_eq!(output.ended().unwrap().0.state(), state);
            assert_eq!(output.ended().unwrap().0.code(), code);
        }
    }

    #[test]
    fn snapshots_are_bounded_to_the_retained_window_per_event() {
        let output = Output::default();
        assert!(output.append(&vec![0x41; RETAINED_BYTES + 1]));
        let events = snapshot_events(&output, 0);
        // gap + exactly one data event of at most RETAINED_BYTES + no more.
        let data: Vec<_> = events
            .iter()
            .filter(|event| event["kind"] == "data")
            .collect();
        assert_eq!(data.len(), 1);
        assert!(decoded(data[0]).len() <= RETAINED_BYTES);
        assert_eq!(
            data[0]["next_offset"].as_u64().unwrap(),
            RETAINED_BYTES as u64 + 1
        );
        // Sequences run 1..n across gap and data without a hole.
        assert_eq!(events[0]["seq"], "1");
        assert_eq!(events[1]["seq"], "2");
    }

    #[test]
    fn the_retained_window_is_exactly_one_mebibyte_as_declared() {
        // The declaration, independent of the implementation's constant: the
        // private Local binding retains 1 MiB of PTY output per terminal. A
        // change here is a contract change and must be made deliberately, not
        // discovered by a test that reads the same constant it asserts.
        const DECLARED_RETAINED_BYTES: usize = 1024 * 1024;
        assert_eq!(RETAINED_BYTES, DECLARED_RETAINED_BYTES);
        // Retain exactly that many bytes: one less is still inside, one more
        // evicts exactly one byte.
        let output = Output::default();
        let total = DECLARED_RETAINED_BYTES + 16;
        assert!(output.append(&vec![0x41; total]));
        let events = snapshot_events(&output, 0);
        assert_eq!(events[0]["kind"], "gap");
        assert_eq!(events[0]["next_offset"], 16);
        assert_eq!(events[1]["base_offset"], 16);
        assert_eq!(events[1]["next_offset"], total as u64);
        assert_eq!(decoded(&events[1]).len(), DECLARED_RETAINED_BYTES);
        // Exactly the window, read from offset 0: no gap, full bytes.
        let exact = Output::default();
        assert!(exact.append(&vec![0x42; DECLARED_RETAINED_BYTES]));
        let events = snapshot_events(&exact, 0);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["kind"], "data");
        assert_eq!(events[0]["base_offset"], 0);
        assert_eq!(events[0]["next_offset"], DECLARED_RETAINED_BYTES as u64);
        assert_eq!(decoded(&events[0]).len(), DECLARED_RETAINED_BYTES);
    }
}
