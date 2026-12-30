//! DV-28, DV-31 and DV-32 at the private, authenticated dispatch boundary.

use std::sync::atomic::AtomicUsize;

use serde_json::value::to_raw_value;

use super::*;
use super::terminal_registry::MAX_RETIRED_TERMINALS;

const OWNER: &str = "fixture-owner";
const OTHER: &str = "fixture-other";
const TERMINAL: &str = "term-fixture";

fn fixture() -> (Terminals, Arc<Output>) {
    let mut terminals = Terminals::default();
    let output = Arc::new(Output::default());
    terminals.records.insert(
        TERMINAL.into(),
        Record {
            subject: Some(OWNER.into()),
            control: Arc::new(Mutex::new(None)),
            stop: Arc::new(AtomicBool::new(false)),
            output: Arc::clone(&output),
            worker: None,
            cols: 80,
            rows: 24,
            resize_sequence: "0".into(),
            input_receipts: InputReceipts::default(),
        },
    );
    (terminals, output)
}

fn requests() -> [(&'static str, Value); 6] {
    [
        ("terminal.status", json!({"terminal_id":TERMINAL})),
        (
            "terminal.input",
            json!({"terminal_id":TERMINAL,"input_id":"input","data_b64":"eAo="}),
        ),
        (
            "terminal.resize",
            json!({"terminal_id":TERMINAL,"cols":81,"rows":25,"resize_seq":"1"}),
        ),
        (
            "terminal.output",
            json!({"terminal_id":TERMINAL,"offset":0,"follow":false}),
        ),
        (
            "terminal.output",
            json!({"terminal_id":TERMINAL,"offset":0,"follow":true}),
        ),
        ("terminal.close", json!({"terminal_id":TERMINAL})),
    ]
}

fn request(
    terminals: &mut Terminals,
    operation: &str,
    params: Value,
    subject: &str,
    recheck: Recheck<'_>,
) -> Result<Value, Fault> {
    terminals.operate_authorized(
        operation,
        &to_raw_value(&params).unwrap(),
        "fixture-runtime",
        subject,
        recheck,
    )
}

fn completed<T>(result: Result<T, Fault>) -> T {
    result.map_err(|fault| fault.error.code).unwrap()
}

fn rejected<T>(result: Result<T, Fault>, code: &str) {
    let fault = result.err().expect("operation should have been rejected");
    assert_eq!(fault.error.code, code);
    assert!(fault.rejected);
    assert!(matches!(
        fault.certainty,
        super::super::Certainty::NotExecuted
    ));
}

fn attach(terminals: &mut Terminals, offset: u64) -> String {
    let result = completed(request(
        terminals,
        "terminal.output",
        json!({"terminal_id":TERMINAL,"offset":offset,"follow":true}),
        OWNER,
        &|| Ok(()),
    ));
    assert_eq!(result["base_offset"], offset);
    result["stream_id"].as_str().unwrap().to_owned()
}

#[test]
fn terminal_handle_and_observation_id_do_not_authorize_another_owner() {
    let (mut terminals, output) = fixture();
    for (operation, params) in requests() {
        rejected(
            request(&mut terminals, operation, params, OTHER, &|| Ok(())),
            "TERMINAL_NOT_FOUND",
        );
    }
    let status = to_raw_value(&json!({"terminal_id":TERMINAL})).unwrap();
    rejected(
        terminals.operate(
            "terminal.status",
            &status,
            "fixture-runtime",
        ),
        "TERMINAL_NOT_FOUND",
    );
    let id = attach(&mut terminals, 0);
    let count = Arc::new(AtomicUsize::new(0));
    let called = Arc::clone(&count);
    let wake: Wake = Arc::new(move || {
        called.fetch_add(1, Ordering::Relaxed);
    });
    assert!(completed(terminals.next_authorized(&id, OWNER, Some(&wake))).is_none());
    rejected(
        terminals.next_authorized(&id, OTHER, None),
        "TERMINAL_NOT_FOUND",
    );
    rejected(terminals.next(&id, None), "TERMINAL_NOT_FOUND");
    assert!(!terminals.detach(&id, OTHER));
    assert_eq!(count.load(Ordering::Relaxed), 0);
    assert!(output.append(b"first"));
    assert_eq!(count.load(Ordering::Relaxed), 1);
    let event = completed(terminals.next_authorized(&id, OWNER, None)).unwrap();
    assert_eq!(event["next_offset"], 5);
    assert!(completed(terminals.next_authorized(&id, OWNER, Some(&wake))).is_none());
    assert!(terminals.detach(&id, OWNER));
    assert_eq!(count.load(Ordering::Relaxed), 2);
    rejected(
        terminals.next_authorized(&id, OWNER, None),
        "TERMINAL_NOT_FOUND",
    );
    assert!(output.ended().is_none());
}

#[test]
fn terminal_detach_leaves_output_and_other_observers_available_to_the_owner() {
    let (mut terminals, output) = fixture();
    let disconnected = attach(&mut terminals, 0);
    let still_connected = attach(&mut terminals, 0);
    assert!(output.append("界".as_bytes()));
    let first = completed(terminals.next_authorized(&disconnected, OWNER, None)).unwrap();
    let offset = first["next_offset"].as_u64().unwrap();
    assert_eq!(offset, 3);
    assert!(terminals.detach(&disconnected, OWNER));
    rejected(
        terminals.next_authorized(&disconnected, OWNER, None),
        "TERMINAL_NOT_FOUND",
    );
    assert!(output.append(b"second"));
    let resumed = attach(&mut terminals, offset);
    let event = completed(terminals.next_authorized(&resumed, OWNER, None)).unwrap();
    assert_eq!(
        event,
        json!({
            "stream_id":resumed,"seq":"1","kind":"data","base_offset":3,"next_offset":9,"data_b64":"c2Vjb25k"
        })
    );
    let whole = completed(terminals.next_authorized(&still_connected, OWNER, None)).unwrap();
    assert_eq!(whole["base_offset"], 0);
    assert_eq!(whole["next_offset"], 9);
    output.finish(End::Exited(Some(0)));
    let end = completed(terminals.next_authorized(&resumed, OWNER, None)).unwrap();
    assert_eq!(
        end,
        json!({"stream_id":resumed,"seq":"2","kind":"end","state":"exited","exit_code":0})
    );
}

#[test]
fn terminal_controls_and_observation_cancel_recheck_current_admission() {
    let (mut terminals, output) = fixture();
    let id = attach(&mut terminals, 0);
    let expired = || {
        Err(Fault::rejected(
            "ADMISSION_TIME_UNCERTAIN",
            "Fixture admission expired",
        ))
    };
    for (operation, params) in requests() {
        rejected(
            request(&mut terminals, operation, params, OWNER, &expired),
            "ADMISSION_TIME_UNCERTAIN",
        );
    }
    assert!(output.append(b"unchanged"));
    let event = completed(terminals.next_authorized(&id, OWNER, None)).unwrap();
    assert_eq!(event["base_offset"], 0);
    assert_eq!(event["next_offset"], 9);
    assert_eq!(event["data_b64"], "dW5jaGFuZ2Vk");
    let status = completed(request(
        &mut terminals,
        "terminal.status",
        json!({"terminal_id":TERMINAL}),
        OWNER,
        &|| Ok(()),
    ));
    assert_eq!(status["state"], "running");
    assert_eq!(status["cols"], 80);
    assert_eq!(status["rows"], 24);
}

/// A status that names an original Runtime instance which is not the one
/// serving the request is answered with the explicit `runtime_ended` fact
/// (DV-53), never with a mismatch refusal: the caller can then retire the old
/// terminal by a device fact instead of interpreting a refusal. The fact is
/// stated from the request's own identities, so it needs no record to exist;
/// the registry leaves the stable device id to its transport, as it does for
/// `terminal.open`.
// @scenario terminal-runtime-ended@fa8a3bca2b6609c1
#[test]
fn a_status_naming_another_original_runtime_is_answered_with_the_runtime_ended_fact() {
    let (mut terminals, output) = fixture();
    let status = |original: &str| {
        to_raw_value(&json!({"terminal_id":TERMINAL,"original_runtime_instance_id":original})).unwrap()
    };
    // A Runtime instance this registry does not know: nothing is looked up,
    // so even an id it never held is answered with the fact.
    let unknown = to_raw_value(&json!({"terminal_id":"term-never-opened","original_runtime_instance_id":"retired-runtime"})).unwrap();
    assert_eq!(
        completed(terminals.operate("terminal.status", &unknown, "fixture-runtime")),
        json!({"terminal_id":"term-never-opened","runtime_instance_id":"retired-runtime","state":"lost","reason":"runtime_ended"})
    );
    // The terminal this registry owns is untouched by the fact.
    assert!(terminals.records.contains_key(TERMINAL));
    assert!(output.ended().is_none());
    // The original instance being the serving one is an ordinary lookup, and
    // keeps the ownership bound: another caller is told nothing.
    assert_eq!(
        completed(terminals.operate_authorized("terminal.status", &status("fixture-runtime"), "fixture-runtime", OWNER, &|| Ok(())))["state"],
        "running"
    );
    rejected(
        terminals.operate_authorized("terminal.status", &status("fixture-runtime"), "fixture-runtime", OTHER, &|| Ok(())),
        "TERMINAL_NOT_FOUND",
    );
    // An admission that expired is refused before anything is answered.
    rejected(
        terminals.operate_authorized("terminal.status", &status("retired-runtime"), "fixture-runtime", OWNER, &|| {
            Err(Fault::rejected("ADMISSION_TIME_UNCERTAIN", "Fixture admission expired"))
        }),
        "ADMISSION_TIME_UNCERTAIN",
    );
    // A malformed original identity is an invalid argument, not a fact.
    for bad in ["", "run\0time"] {
        let malformed = to_raw_value(&json!({"terminal_id":TERMINAL,"original_runtime_instance_id":bad})).unwrap();
        assert_eq!(
            terminals.operate("terminal.status", &malformed, "fixture-runtime").err().map(|fault| fault.error.code),
            Some("INVALID_ARGUMENT"),
            "{bad:?}"
        );
    }
}

// The probe asks for exactly one policy, and it is the one the host can
// honor. A policy the Shell would refuse makes the probe fail on every host
// and the terminal is never declared, so this choice is what decides whether
// terminals exist at all on a host without a command sandbox (DV-09, DV-11).
#[test]
fn terminal_probe_asks_only_for_a_policy_the_host_can_honor() {
    let policy: Policy = serde_json::from_str(PROBE_POLICY)
        .expect("the probe policy must be a valid sandbox policy");
    let _ = policy;
    #[cfg(target_os = "macos")]
    // Darwin has the verified Seatbelt mechanism: the probe proves the
    // restricted terminal, unchanged from before Linux was considered.
    assert_eq!(PROBE_POLICY, r#"{"apply_sandbox":true,"outside_sandbox":false}"#);
    #[cfg(target_os = "linux")]
    // Linux has no verified command sandbox. The probe must not ask for one,
    // or `Shell::prepare` refuses before anything is spawned and no terminal
    // could ever be declared. A caller that does ask for the sandbox on this
    // host is refused by that same preparation.
    assert_eq!(PROBE_POLICY, r#"{"apply_sandbox":false,"outside_sandbox":false}"#);
}

// The input dedupe window is a bounded receipt ledger per terminal (DV-31).
// These run on a real pipe standing in for the PTY master so "duplicate" is
// proven by which bytes actually reached the descriptor, not only by the flag
// the Device reports.

/// A terminal whose control descriptor is the write end of a non-blocking
/// pipe. The read end is returned so a test can observe exactly which input
/// bytes were delivered. There is no worker thread.
fn writable_terminal() -> (Terminals, File) {
    let (reader, writer) = rustix::pipe::pipe().unwrap();
    job::nonblocking(&writer).unwrap();
    job::nonblocking(&reader).unwrap();
    let mut terminals = Terminals::default();
    terminals.records.insert(
        TERMINAL.into(),
        Record {
            subject: Some(OWNER.into()),
            control: Arc::new(Mutex::new(Some(Arc::new(writer.into())))),
            stop: Arc::new(AtomicBool::new(false)),
            output: Arc::new(Output::default()),
            worker: None,
            cols: 80,
            rows: 24,
            resize_sequence: "0".into(),
            input_receipts: InputReceipts::default(),
        },
    );
    (terminals, reader.into())
}

fn raw_input(terminals: &mut Terminals, id: &str, data_b64: &str) -> Result<Value, Fault> {
    terminals.operate_authorized(
        "terminal.input",
        &to_raw_value(&json!({"terminal_id":TERMINAL,"input_id":id,"data_b64":data_b64})).unwrap(),
        "fixture-runtime",
        OWNER,
        &|| Ok(()),
    )
}

fn feed(terminals: &mut Terminals, id: &str, bytes: &[u8]) -> Result<Value, Fault> {
    raw_input(terminals, id, &STANDARD.encode(bytes))
}

fn decoded(event: &Value) -> Vec<u8> {
    STANDARD
        .decode(event["data_b64"].as_str().unwrap())
        .unwrap()
}

fn drained(reader: &File) -> Vec<u8> {
    let mut reader = reader;
    let mut bytes = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        match reader.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => bytes.extend(&buffer[..count]),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => panic!("fixture pipe read failed: {error}"),
        }
    }
    bytes
}

#[test]
fn input_identity_evicts_the_oldest_receipt_once_the_window_is_full() {
    let (mut terminals, reader) = writable_terminal();
    let window = super::terminal_registry::INPUT_DEDUPE;
    assert_eq!(
        window, 4096,
        "the declared window is the one facts advertise"
    );
    let receipt = |value: &Value, input: &str, duplicate: bool| {
        assert_eq!(
            value,
            &json!({"terminal_id":TERMINAL,"input_id":input,"accepted":true,"duplicate":duplicate})
        );
    };
    // Fill the window exactly. Every one is new and every byte reaches the PTY.
    for index in 0..window {
        let id = format!("id-{index}");
        receipt(&completed(feed(&mut terminals, &id, b"x")), &id, false);
    }
    assert_eq!(drained(&reader).len(), window);
    // Inside the window the same id is a duplicate and nothing reaches the PTY.
    receipt(&completed(feed(&mut terminals, "id-0", b"x")), "id-0", true);
    receipt(
        &completed(feed(&mut terminals, "id-4095", b"x")),
        "id-4095",
        true,
    );
    assert!(drained(&reader).is_empty());
    // One more id overflows the window: the oldest receipt is gone, so the
    // same id with the same bytes is new input again and is delivered again.
    receipt(
        &completed(feed(&mut terminals, "overflow", b"y")),
        "overflow",
        false,
    );
    assert_eq!(drained(&reader), b"y");
    receipt(
        &completed(feed(&mut terminals, "id-0", b"x")),
        "id-0",
        false,
    );
    assert_eq!(drained(&reader), b"x");
    // The newest receipt is still inside the window.
    receipt(
        &completed(feed(&mut terminals, "overflow", b"y")),
        "overflow",
        true,
    );
    receipt(
        &completed(feed(&mut terminals, "id-4095", b"x")),
        "id-4095",
        true,
    );
    assert!(drained(&reader).is_empty());
    // The ledger holds exactly the window, never more, oldest first. The window
    // was full, so each of the two later admissions evicted the oldest receipt
    // in turn: `overflow` evicted `id-0`, then the re-admitted `id-0` evicted
    // `id-1`. The two replays after that were duplicates and moved nothing.
    let record = &terminals.records[TERMINAL];
    assert_eq!(record.input_receipts.debug_len(), window);
    assert_eq!(record.input_receipts.debug_order().len(), window);
    assert_eq!(record.input_receipts.debug_order().first().map(String::as_str), Some("id-2"));
    assert_eq!(record.input_receipts.debug_order().last().map(String::as_str), Some("id-0"));
    assert!(record.input_receipts.debug_contains("id-0"));
    assert!(record.input_receipts.debug_contains("overflow"));
    assert!(!record.input_receipts.debug_contains("id-1"));
}

#[test]
fn input_identity_with_different_bytes_is_a_conflict_not_a_duplicate() {
    let (mut terminals, reader) = writable_terminal();
    assert_eq!(
        completed(feed(&mut terminals, "same", b"first"))["duplicate"],
        false
    );
    assert_eq!(drained(&reader), b"first");
    rejected(feed(&mut terminals, "same", b"other"), "REQUEST_CONFLICT");
    // Nothing reached the PTY on the conflict, and the original receipt still dedupes.
    assert!(drained(&reader).is_empty());
    assert_eq!(
        completed(feed(&mut terminals, "same", b"first"))["duplicate"],
        true
    );
    assert!(drained(&reader).is_empty());
}

/// A retried input whose earlier write was only partly delivered is the one
/// answer this registry gives that is NOT a rejection: part of the bytes are
/// already in the stream, so the Device cannot claim nothing happened. The
/// frame is `failed` with `unknown` certainty — never `rejected`/`not_executed`,
/// which would tell the caller a resend is safe and duplicate the prefix.
///
/// The registry reads the shared fault and passes it to the caller unchanged,
/// so this is the registry's half of the EX-04 proof; the Windows registry
/// reads the same shared fault (`terminal_registry::unconfirmed_input`).
///
/// @proves EX-04 DV-32
#[test]
fn an_input_retried_after_an_unconfirmed_write_is_failed_with_unknown_certainty() {
    use super::super::{Certainty, Outcome};
    let (mut terminals, _reader) = writable_terminal();
    // A receipt left `Incomplete` is exactly what `input` records when the
    // PTY accepted a prefix and then stayed full (`write_input` → `Ok(false)`).
    let (digest, _bytes) = completed(terminal_registry::input_bytes(
        &terminal_registry::InputParams {
            terminal_id: TERMINAL.into(),
            input_id: "half".into(),
            data_b64: STANDARD.encode(b"hello"),
        },
    ));
    terminals.records.get_mut(TERMINAL).unwrap().input_receipts.remember("half", digest, false);
    // `Fault` carries no `Debug`, so the refusal is matched rather than unwrapped.
    let fault = match feed(&mut terminals, "half", b"hello") {
        Err(fault) => fault,
        Ok(_) => panic!("the retry must not be answered as delivered"),
    };
    assert_eq!(fault.error.code, "RESULT_UNKNOWN");
    assert!(!fault.rejected, "an unconfirmed input is never a rejection (EX-04)");
    assert!(matches!(fault.certainty, Certainty::Unknown));
    // The frame a caller reads on the private channel.
    let frame = serde_json::to_value(Outcome::from(fault)).unwrap();
    assert_eq!(frame["state"], "failed");
    assert_ne!(frame["state"], "rejected");
    assert_eq!(frame["error"]["code"], "RESULT_UNKNOWN");
    assert_eq!(frame["result_certainty"], "unknown");
    assert_ne!(frame["result_certainty"], "not_executed");
}

#[test]
fn input_identity_outside_the_declared_shape_is_refused_before_the_pty() {
    let (mut terminals, reader) = writable_terminal();
    // 256 characters is the ceiling; 257 is refused, counted in characters.
    assert_eq!(
        completed(feed(&mut terminals, &"i".repeat(256), b""))["duplicate"],
        false
    );
    rejected(
        feed(&mut terminals, &"x".repeat(257), b""),
        "INVALID_ARGUMENT",
    );
    rejected(feed(&mut terminals, "", b""), "INVALID_ARGUMENT");
    rejected(feed(&mut terminals, "with\0nul", b""), "INVALID_ARGUMENT");
    // 256 characters that are not 256 bytes: the bound is on characters.
    assert_eq!(
        completed(feed(&mut terminals, &"界".repeat(256), b""))["duplicate"],
        false
    );
    rejected(
        feed(&mut terminals, &"界".repeat(257), b""),
        "INVALID_ARGUMENT",
    );
    assert!(drained(&reader).is_empty(), "empty payloads write nothing");
    assert_eq!(
        terminals.records[TERMINAL].input_receipts.debug_len(),
        2,
        "only the two accepted ids are remembered"
    );
}

#[test]
fn input_payload_outside_the_declared_shape_is_refused_and_not_remembered() {
    let (mut terminals, reader) = writable_terminal();
    let at_limit = vec![0x41; super::terminal_registry::INPUT_BYTES];
    assert_eq!(
        completed(feed(&mut terminals, "at-limit", &at_limit))["duplicate"],
        false
    );
    assert_eq!(drained(&reader).len(), super::terminal_registry::INPUT_BYTES);
    rejected(
        feed(&mut terminals, "over", &vec![0x41; super::terminal_registry::INPUT_BYTES + 1]),
        "RESOURCE_EXHAUSTED",
    );
    // Standard base64 only: the URL-safe alphabet, missing and excess padding
    // and stray whitespace are all refused before any byte is written.
    for payload in ["-_8=", "YQ", "YQ===", "Y Q=="] {
        rejected(
            raw_input(&mut terminals, "shape", payload),
            "INVALID_ARGUMENT",
        );
    }
    assert!(drained(&reader).is_empty());
    let record = &terminals.records[TERMINAL];
    assert!(record.input_receipts.debug_contains("at-limit"));
    for forgotten in ["over", "shape"] {
        assert!(!record.input_receipts.debug_contains(forgotten));
    }
}

#[test]
fn an_ended_terminal_refuses_new_input_and_still_answers_known_receipts() {
    let (mut terminals, _reader) = writable_terminal();
    assert_eq!(
        completed(feed(&mut terminals, "a", b"x"))["duplicate"],
        false
    );
    // The worker retires the control descriptor first, then publishes the end
    // (`drive` drops the descriptor before `output.finish`). Reproduce both
    // steps: the fixture has no worker thread.
    let record = terminals.records.get_mut(TERMINAL).unwrap();
    drop(record.control.lock().unwrap().take());
    record.output.finish(End::Exited(Some(0)));
    // The exit leaves the receipt ledger in place until the record is pruned
    // or closed, so a known id is still answered from it (nothing is written),
    // while a new id is refused because the terminal is no longer running.
    assert_eq!(
        completed(feed(&mut terminals, "a", b"x"))["duplicate"],
        true
    );
    rejected(feed(&mut terminals, "a", b"y"), "REQUEST_CONFLICT");
    rejected(feed(&mut terminals, "b", b"x"), "TERMINAL_STATE_INVALID");
    // An explicit close is what drops the ledger together with the retained
    // bytes, and reports the end the worker already published.
    let closed = request(
        &mut terminals,
        "terminal.close",
        json!({"terminal_id":TERMINAL}),
        OWNER,
        &|| Ok(()),
    );
    assert_eq!(completed(closed)["state"], "exited");
    let record = &terminals.records[TERMINAL];
    assert!(record.input_receipts.debug_is_empty());
    assert!(record.output.ended().is_some());
}

#[test]
fn retired_terminals_are_pruned_to_the_declared_count_oldest_first() {
    // The aggregate memory bound is a consequence of two declared numbers: at
    // most 8 retired records, each retaining at most 1 MiB, so at most 8 MiB.
    // There is no separate byte budget to test; this proves the eviction
    // itself. The literal is the declaration, not the implementation's own
    // constant: a change must be a deliberate contract change. The 1 MiB half
    // is pinned by `terminal_stream::tests::the_retained_window_is_exactly_one_mebibyte_as_declared`.
    const DECLARED_RETIRED: usize = 8;
    assert_eq!(MAX_RETIRED_TERMINALS, DECLARED_RETIRED);

    let mut terminals = Terminals::default();
    let mut ids = Vec::new();
    // Two more than the declared count, each holding a distinct payload so a
    // wrong survivor is visible in the bytes, not only in the id.
    for index in 0..DECLARED_RETIRED + 2 {
        let id = format!("term-{index:02}");
        let output = Arc::new(Output::default());
        assert!(output.append(&vec![index as u8; 4096]));
        output.finish(End::Exited(Some(index as i32)));
        terminals.records.insert(
            id.clone(),
            Record {
                subject: Some(OWNER.into()),
                control: Arc::new(Mutex::new(None)),
                stop: Arc::new(AtomicBool::new(false)),
                output,
                worker: None,
                cols: 80,
                rows: 24,
                resize_sequence: "0".into(),
                input_receipts: InputReceipts::default(),
            },
        );
        ids.push(id);
    }
    assert_eq!(terminals.records.len(), DECLARED_RETIRED + 2);
    // Any operation prunes first; the status of the newest record is enough.
    let survivor = ids[DECLARED_RETIRED + 1].clone();
    let status = completed(request(
        &mut terminals,
        "terminal.status",
        json!({"terminal_id": survivor}),
        OWNER,
        &|| Ok(()),
    ));
    assert_eq!(status["state"], "exited");
    assert_eq!(terminals.records.len(), DECLARED_RETIRED);
    // Exactly the two oldest are gone; every younger one is intact.
    for gone in &ids[..2] {
        assert!(
            !terminals.records.contains_key(gone),
            "{gone} must be pruned"
        );
    }
    for kept in &ids[2..] {
        assert!(
            terminals.records.contains_key(kept),
            "{kept} must be retained"
        );
    }
    // A pruned record is not reachable through dispatch either.
    rejected(
        request(
            &mut terminals,
            "terminal.status",
            json!({"terminal_id": ids[0]}),
            OWNER,
            &|| Ok(()),
        ),
        "TERMINAL_NOT_FOUND",
    );
    // The newest record still replays its own retained bytes with its own cursor.
    let replay = completed(request(
        &mut terminals,
        "terminal.output",
        json!({"terminal_id": survivor, "offset": 0, "follow": false}),
        OWNER,
        &|| Ok(()),
    ));
    assert_eq!(replay["mode"], "snapshot");
    let events = replay["events"].as_array().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["kind"], "data");
    assert_eq!(events[0]["next_offset"], 4096);
    assert_eq!(
        decoded(&events[0]),
        vec![(DECLARED_RETIRED + 1) as u8; 4096]
    );
    assert_eq!(events[1]["kind"], "end");
    assert_eq!(events[1]["state"], "exited");
    assert_eq!(events[1]["exit_code"], (DECLARED_RETIRED + 1) as i32);
}

#[test]
fn a_pruned_record_releases_its_retained_bytes_to_an_attached_reader() {
    // Pruning does not just drop the map entry: the shared `Output` is told to
    // discard, so a reader that still holds the shared value receives a gap
    // (and then the end) instead of a replay of bytes that are no longer
    // retained. This is the observable half of "the memory is released".
    const OLDEST: &str = "term-aaa-oldest";
    let mut terminals = Terminals::default();
    let output = Arc::new(Output::default());
    assert!(output.append(&vec![0x7a; 8192]));
    output.finish(End::Exited(Some(3)));
    terminals.records.insert(
        OLDEST.into(),
        Record {
            subject: Some(OWNER.into()),
            control: Arc::new(Mutex::new(None)),
            stop: Arc::new(AtomicBool::new(false)),
            output: Arc::clone(&output),
            worker: None,
            cols: 80,
            rows: 24,
            resize_sequence: "0".into(),
            input_receipts: InputReceipts::default(),
        },
    );
    // Before pruning the whole 8 KiB is replayable.
    let before = completed(request(
        &mut terminals,
        "terminal.output",
        json!({"terminal_id":OLDEST, "offset": 0, "follow": false}),
        OWNER,
        &|| Ok(()),
    ));
    assert_eq!(before["events"][0]["next_offset"], 8192);
    assert_eq!(decoded(&before["events"][0]).len(), 8192);
    // Add the declared count of younger records. Retirement order is
    // (Instant, id); when instants tie the id decides, and `OLDEST` sorts
    // before every `term-extra-*`, so it is evicted first without any sleep.
    for index in 0..MAX_RETIRED_TERMINALS {
        let extra = Arc::new(Output::default());
        extra.finish(End::Exited(Some(0)));
        terminals.records.insert(
            format!("term-extra-{index:02}"),
            Record {
                subject: Some(OWNER.into()),
                control: Arc::new(Mutex::new(None)),
                stop: Arc::new(AtomicBool::new(false)),
                output: extra,
                worker: None,
                cols: 80,
                rows: 24,
                resize_sequence: "0".into(),
                input_receipts: InputReceipts::default(),
            },
        );
    }
    let _ = completed(request(
        &mut terminals,
        "terminal.status",
        json!({"terminal_id": "term-extra-00"}),
        OWNER,
        &|| Ok(()),
    ));
    assert!(!terminals.records.contains_key(OLDEST));
    assert_eq!(terminals.records.len(), MAX_RETIRED_TERMINALS);
    // The shared value is discarded: the same cursor, no bytes, just the end.
    let after = output
        .snapshot(OLDEST, 0)
        .map_err(|fault| fault.error.code)
        .unwrap();
    let events = after["events"].as_array().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["kind"], "gap");
    assert_eq!(events[0]["base_offset"], 8192);
    assert_eq!(events[0]["next_offset"], 8192);
    assert_eq!(events[1]["kind"], "end");
    assert_eq!(events[1]["state"], "exited");
    assert_eq!(events[1]["exit_code"], 3);
}
