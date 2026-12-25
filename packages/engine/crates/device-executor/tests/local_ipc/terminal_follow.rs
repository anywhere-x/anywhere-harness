//! DV-28 and DV-32: real v11 events on the private Local observation lane.

use std::time::{Duration, Instant};

use base64::{Engine, engine::general_purpose::STANDARD};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use serde_json::{Value, json};

use super::{Process, assert_outcome, receive, request};

fn send(process: &mut Process, id: &str, operation: &str, params: Value) {
    let frame = request(
        process.ready["runtime_instance_id"].as_str().unwrap(),
        id,
        operation,
        params,
    );
    process.send_raw(&serde_json::to_vec(&frame).unwrap());
}

fn recv(process: &mut Process, id: &str, operation: &str) -> Value {
    let mut descriptors = [PollFd::new(&process.output, PollFlags::IN)];
    assert_eq!(
        poll(
            &mut descriptors,
            Some(&Timespec {
                tv_sec: 30,
                tv_nsec: 0
            })
        )
        .unwrap(),
        1,
        "no reply for {operation} before the fixture deadline"
    );
    let result = receive(&mut process.output);
    assert_eq!(result["request_id"], id);
    assert_eq!(result["operation"], operation);
    assert!(result.get("device_id").is_none());
    assert_eq!(
        result["runtime_instance_id"],
        process.ready["runtime_instance_id"]
    );
    result
}

fn next(process: &mut Process, stream: &str, request_id: &str) -> Value {
    send(
        process,
        request_id,
        "observation.next",
        json!({"stream_id":stream}),
    );
    let reply = recv(process, request_id, "observation.next");
    assert_outcome(&reply, "completed", "known", None);
    let event = reply["result"]["event"].clone();
    assert_eq!(event["stream_id"], stream);
    event
}

fn follow(process: &mut Process, terminal: &str, offset: usize) -> String {
    let reply = process.exchange(
        "attach",
        "terminal.output",
        json!({"terminal_id":terminal,"offset":offset,"follow":true}),
    );
    assert_outcome(&reply, "completed", "known", None);
    let result = &reply["result"];
    assert_eq!(result["mode"], "follow");
    assert_eq!(result["terminal_id"], terminal);
    assert_eq!(result["base_offset"], offset);
    assert!(result["next_offset"].as_u64().unwrap() >= offset as u64);
    assert!(result.get("events").is_none());
    result["stream_id"].as_str().unwrap().to_owned()
}

#[test]
fn demand_is_correlated_and_cancels_only_its_observation() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    let mut process = Process::start();
    assert_eq!(process.ready["terminal_follow"], true);
    let opened = process.exchange("open", "terminal.open", json!({
        "root":root, "cwd":root, "cols":80, "rows":24,
        "command":"/bin/stty -echo; printf ready; IFS= read -r value; printf '%s' \"$value\"; exit 13",
        "policy":{"apply_sandbox":true,"outside_sandbox":false}
    }));
    assert_outcome(&opened, "completed", "known", None);
    let terminal = opened["result"]["terminal_id"].as_str().unwrap();
    let stream = follow(&mut process, terminal, 0);

    let mut bytes = Vec::new();
    let mut sequence = 0;
    while bytes.len() < b"ready".len() {
        let event = next(&mut process, &stream, "warmup");
        assert_eq!(event["kind"], "data");
        sequence += 1;
        assert_eq!(event["seq"], sequence.to_string());
        assert_eq!(event["base_offset"], bytes.len());
        bytes.extend(
            STANDARD
                .decode(event["data_b64"].as_str().unwrap())
                .unwrap(),
        );
        assert_eq!(event["next_offset"], bytes.len());
    }
    assert_eq!(bytes, b"ready");
    let sibling = follow(&mut process, terminal, bytes.len());

    send(
        &mut process,
        "parked",
        "observation.next",
        json!({"stream_id":stream}),
    );
    send(
        &mut process,
        "duplicate",
        "observation.next",
        json!({"stream_id":stream}),
    );
    let duplicate = recv(&mut process, "duplicate", "observation.next");
    assert_outcome(
        &duplicate,
        "rejected",
        "not_executed",
        Some("REQUEST_CONFLICT"),
    );
    let wrong_runtime = request(
        "another-runtime",
        "wrong-runtime",
        "observation.next",
        json!({"stream_id":stream}),
    );
    process.send_raw(&serde_json::to_vec(&wrong_runtime).unwrap());
    assert_outcome(
        &recv(&mut process, "wrong-runtime", "observation.next"),
        "rejected",
        "not_executed",
        Some("RUNTIME_INSTANCE_MISMATCH"),
    );
    let old = process.exchange("old-cancel", "stream.cancel", json!({"stream_id":stream}));
    assert_outcome(&old, "rejected", "not_executed", Some("DEVICE_UNSUPPORTED"));

    send(
        &mut process,
        "cancel",
        "observation.close",
        json!({"stream_id":stream}),
    );
    let cancelled = recv(&mut process, "cancel", "observation.close");
    assert_outcome(&cancelled, "completed", "known", None);
    assert_eq!(
        cancelled["result"],
        json!({"stream_id":stream,"observation":"cancelled","resource_effect":"none"})
    );
    let parked = recv(&mut process, "parked", "observation.next");
    assert_outcome(
        &parked,
        "rejected",
        "not_executed",
        Some("TERMINAL_NOT_FOUND"),
    );
    assert_eq!(
        process.exchange("status", "terminal.status", json!({"terminal_id":terminal}))["result"]["state"],
        "running"
    );

    let offset = bytes.len();
    let resumed = follow(&mut process, terminal, offset);
    assert_ne!(resumed, stream);
    let input = process.exchange("input", "terminal.input", json!({
        "terminal_id":terminal,"input_id":"fixture-input","data_b64":STANDARD.encode(b"reply\n"),
    }));
    assert_outcome(&input, "completed", "known", None);
    let sibling_event = next(&mut process, &sibling, "sibling-data");
    assert_eq!(sibling_event["kind"], "data");
    assert_eq!(sibling_event["base_offset"], offset);
    let mut sequence = 0;
    while bytes.len() < offset + b"reply".len() {
        let event = next(&mut process, &resumed, "data");
        sequence += 1;
        assert_eq!(event["kind"], "data");
        assert_eq!(event["seq"], sequence.to_string());
        assert_eq!(event["base_offset"], bytes.len());
        bytes.extend(
            STANDARD
                .decode(event["data_b64"].as_str().unwrap())
                .unwrap(),
        );
        assert_eq!(event["next_offset"], bytes.len());
    }
    assert_eq!(bytes, b"readyreply");
    let end = next(&mut process, &resumed, "end");
    assert_eq!(
        end,
        json!({"stream_id":resumed,"seq":(sequence+1).to_string(),"kind":"end","state":"exited","exit_code":13})
    );
    assert_eq!(
        process.exchange("retired", "observation.close", json!({"stream_id":resumed}))["result"]["observation"],
        "not_found"
    );
    process.finish(true);
}

#[test]
fn idle_demand_keeps_its_deadline_with_other_observations_open() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    let mut process = Process::start();
    let opened = process.exchange("open", "terminal.open", json!({
        "root":root, "cwd":root, "cols":80, "rows":24,
        "command":"/bin/stty -echo; IFS= read -r value; printf '%s' \"$value\"; IFS= read -r finish",
        "policy":{"apply_sandbox":true,"outside_sandbox":false}
    }));
    assert_outcome(&opened, "completed", "known", None);
    let terminal = opened["result"]["terminal_id"].as_str().unwrap();
    let mut streams = std::collections::HashSet::new();
    for _ in 0..20 {
        assert!(streams.insert(follow(&mut process, terminal, 0)));
    }

    let stream = streams.iter().next().unwrap();
    let issued = Instant::now();
    send(
        &mut process,
        "idle",
        "observation.next",
        json!({"stream_id":stream}),
    );
    let status = process.exchange(
        "during-idle",
        "terminal.status",
        json!({"terminal_id":terminal}),
    );
    assert_eq!(status["result"]["state"], "running");
    let idle = recv(&mut process, "idle", "observation.next");
    assert_outcome(&idle, "completed", "known", None);
    assert_eq!(idle["result"], json!({"event":null}));
    assert!(issued.elapsed() >= Duration::from_secs(14));

    let input = process.exchange("input", "terminal.input", json!({
        "terminal_id":terminal,"input_id":"fixture-idle-input","data_b64":STANDARD.encode(b"x\n"),
    }));
    assert_outcome(&input, "completed", "known", None);
    let data = next(&mut process, stream, "first-data");
    assert_eq!(
        data,
        json!({"stream_id":stream,"seq":"1","kind":"data","base_offset":0,"next_offset":1,"data_b64":"eA=="})
    );
    let cancelled = process.exchange("cancel", "observation.close", json!({"stream_id":stream}));
    assert_eq!(cancelled["result"]["observation"], "cancelled");
    let replacement = follow(&mut process, terminal, 1);
    assert!(streams.insert(replacement));
    let closed = process.exchange("close", "terminal.close", json!({"terminal_id":terminal}));
    assert_eq!(closed["result"]["state"], "closed");
    process.finish(true);
}

/// Read `follow` events until the stream has delivered `want` bytes in total,
/// checking every event against the byte contract as it arrives.
fn drain(process: &mut Process, stream: &str, bytes: &mut Vec<u8>, want: usize) {
    while bytes.len() < want {
        let event = next(process, stream, "data");
        assert_eq!(
            event["kind"], "data",
            "the terminal is still writing: {event}"
        );
        let chunk = STANDARD
            .decode(event["data_b64"].as_str().unwrap())
            .unwrap();
        assert_eq!(
            event["base_offset"].as_u64().unwrap(),
            bytes.len() as u64,
            "events abut"
        );
        bytes.extend(chunk);
        assert_eq!(event["next_offset"].as_u64().unwrap(), bytes.len() as u64);
    }
}

// A real PTY writes past the retained window. The snapshot read from offset 0
// must say exactly what it discarded before handing back what it kept, and the
// cursor must still count every byte the PTY produced. The literals are the
// declaration (1 MiB per terminal), not the implementation's own constant.
// @proves DV-32
#[test]
fn a_real_pty_past_the_retained_window_reports_the_discarded_prefix_and_keeps_the_cursor() {
    const RETAINED: usize = 1024 * 1024;
    const EXTRA: usize = 300 * 1024 + 7;
    // `printf end` writes three more bytes, which also occupy the window.
    const MARKER: &[u8] = b"end";
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    let mut process = Process::start();
    assert_eq!(process.ready["terminal_follow"], true);
    // `stty -echo -opost` so the only bytes are the ones the command writes.
    // The shell parks on a read after the flood so the terminal is still
    // running when the snapshot is taken.
    let total = RETAINED + EXTRA;
    let produced = total + MARKER.len();
    let base = produced - RETAINED;
    assert_eq!(base, EXTRA + MARKER.len());
    let opened = process.exchange("open", "terminal.open", json!({
        "root":root, "cwd":root, "cols":80, "rows":24,
        "command":format!(
            "/bin/stty -echo -opost; /usr/bin/head -c {total} /dev/zero | /usr/bin/tr '\\0' 'A'; printf end; IFS= read -r finish"
        ),
        "policy":{"apply_sandbox":true,"outside_sandbox":false}
    }));
    assert_outcome(&opened, "completed", "known", None);
    let terminal = opened["result"]["terminal_id"].as_str().unwrap().to_owned();

    // Follow from 0 so the flood is observed as it happens and the PTY buffer
    // never stays full. Every event must abut.
    let stream = follow(&mut process, &terminal, 0);
    let mut bytes = Vec::new();
    drain(&mut process, &stream, &mut bytes, produced);
    assert!(bytes[..total].iter().all(|byte| *byte == b'A'));
    assert_eq!(&bytes[total..], MARKER);

    // The snapshot from offset 0: a gap covering the discarded prefix, then
    // exactly the retained tail, with the cursor at the true end.
    let snapshot = process.exchange(
        "snapshot",
        "terminal.output",
        json!({
            "terminal_id":terminal, "offset":0, "follow":false
        }),
    );
    assert_outcome(&snapshot, "completed", "known", None);
    let result = &snapshot["result"];
    assert_eq!(result["mode"], "snapshot");
    let events = result["events"].as_array().unwrap();
    assert_eq!(events.len(), 2, "{events:?}");
    assert_eq!(events[0]["kind"], "gap");
    assert_eq!(events[0]["base_offset"], base);
    assert_eq!(events[0]["next_offset"], base);
    assert_eq!(events[1]["kind"], "data");
    assert_eq!(events[1]["base_offset"], base);
    assert_eq!(events[1]["next_offset"], produced);
    // The retained tail is the real last RETAINED bytes of the stream, not a
    // different slice: `A`s up to the marker, then the marker itself.
    let kept = STANDARD
        .decode(events[1]["data_b64"].as_str().unwrap())
        .unwrap();
    assert_eq!(kept.len(), RETAINED);
    assert_eq!(&kept[kept.len() - MARKER.len()..], MARKER);
    assert!(
        kept[..kept.len() - MARKER.len()]
            .iter()
            .all(|byte| *byte == b'A')
    );

    // A stale offset inside the discarded prefix resolves to the same base and
    // yields the identical retained bytes, not a different slice.
    let stale = process.exchange(
        "stale",
        "terminal.output",
        json!({
            "terminal_id":terminal, "offset":1, "follow":false
        }),
    );
    let stale = &stale["result"]["events"];
    assert_eq!(stale[0]["kind"], "gap");
    assert_eq!(stale[0]["next_offset"], base);
    assert_eq!(stale[1]["base_offset"], base);
    assert_eq!(stale[1]["next_offset"], produced);
    assert_eq!(stale[1]["data_b64"], events[1]["data_b64"]);

    // Reading exactly at the cursor returns nothing while still running.
    let at_end = process.exchange(
        "at-end",
        "terminal.output",
        json!({
            "terminal_id":terminal, "offset": produced, "follow":false
        }),
    );
    assert_eq!(at_end["result"]["events"], json!([]));

    // Past the cursor is refused, never silently clamped.
    let beyond = process.exchange(
        "beyond",
        "terminal.output",
        json!({
            "terminal_id":terminal, "offset": produced + 1, "follow":false
        }),
    );
    assert_outcome(
        &beyond,
        "rejected",
        "not_executed",
        Some("INVALID_ARGUMENT"),
    );

    // Release the parked shell and read the natural end through the stream.
    let input = process.exchange(
        "release",
        "terminal.input",
        json!({
            "terminal_id":terminal,"input_id":"release","data_b64":STANDARD.encode(b"go\n"),
        }),
    );
    assert_outcome(&input, "completed", "known", None);
    let end = next(&mut process, &stream, "end");
    assert_eq!(end["kind"], "end");
    assert_eq!(end["state"], "exited");
    assert_eq!(end["exit_code"], 0);
    let closed = process.exchange("close", "terminal.close", json!({"terminal_id":terminal}));
    assert_eq!(closed["result"]["state"], "exited");
    process.finish(true);
}

// The dedupe window on a real terminal: once more ids than the window have
// been accepted, the oldest id is new input again. Proven by what the shell
// actually reads, not only by the `duplicate` flag.
//
// A new PTY is in canonical mode with echo and ONLCR, so each newline is
// echoed as CRLF until `stty -echo -opost` returns. How many lines win that
// race is scheduler load, not the window. `ready` is printed only after
// stty, and no input is admitted before it is observed.
// @proves DV-31
#[test]
fn a_real_terminal_forgets_input_ids_older_than_the_declared_window() {
    const WINDOW: usize = 4096;
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    let mut process = Process::start();
    assert_eq!(process.ready["terminal_follow"], true);
    // Every accepted input is one line. `head -n K` ends after exactly K lines
    // so the shell finishes without waiting for EOF, and `wc -l` prints how
    // many lines actually reached the PTY. K is the number the test expects;
    // if fewer lines arrive the shell parks and the test times out on `end`.
    let expected_lines = WINDOW + 2;
    let opened = process.exchange("open", "terminal.open", json!({
        "root":root, "cwd":root, "cols":80, "rows":24,
        "command":format!(
            "/bin/stty -echo -opost; printf '%s\\n' ready; /usr/bin/head -n {expected_lines} | /usr/bin/wc -l; printf done; exit 9"
        ),
        "policy":{"apply_sandbox":true,"outside_sandbox":false}
    }));
    assert_outcome(&opened, "completed", "known", None);
    let terminal = opened["result"]["terminal_id"].as_str().unwrap().to_owned();
    let stream = follow(&mut process, &terminal, 0);

    let mut text = Vec::new();
    loop {
        let event = next(&mut process, &stream, "sync");
        match event["kind"].as_str().unwrap() {
            "data" => {
                text.extend(
                    STANDARD
                        .decode(event["data_b64"].as_str().unwrap())
                        .unwrap(),
                );
                if text.windows(6).any(|window| window == b"ready\n") {
                    break;
                }
                if text.contains(&b'\n') {
                    panic!(
                        "shell spoke before ready: {}",
                        String::from_utf8_lossy(&text)
                    );
                }
            }
            "end" => panic!(
                "terminal ended before ready: {}",
                String::from_utf8_lossy(&text)
            ),
            other => panic!("unexpected event kind {other}"),
        }
    }

    let feed = |process: &mut Process, id: &str| {
        let reply = process.exchange(
            id,
            "terminal.input",
            json!({
                "terminal_id":terminal,"input_id":id,"data_b64":"Cg==",
            }),
        );
        assert_outcome(&reply, "completed", "known", None);
        assert_eq!(reply["result"]["input_id"], id);
        reply["result"]["duplicate"].clone()
    };
    // Fill the window exactly: all new.
    for index in 0..WINDOW {
        assert_eq!(feed(&mut process, &format!("id-{index}")), false);
    }
    // Inside the window: duplicates.
    assert_eq!(feed(&mut process, "id-0"), true);
    assert_eq!(feed(&mut process, &format!("id-{}", WINDOW - 1)), true);
    // Each new admission evicts exactly the oldest receipt:
    //   full:            id-0 .. id-4095
    //   + overflow       evicts id-0
    //   + id-0 (again)   evicts id-1
    // `id-2` is then the oldest receipt still inside the window: a duplicate.
    assert_eq!(feed(&mut process, "overflow"), false);
    assert_eq!(feed(&mut process, "id-0"), false);
    assert_eq!(feed(&mut process, "id-2"), true);
    // An id outside the declared shape is refused before the PTY.
    let refused = process.exchange(
        "too-long",
        "terminal.input",
        json!({
            "terminal_id":terminal,"input_id":"x".repeat(257),"data_b64":"Cg==",
        }),
    );
    assert_outcome(
        &refused,
        "rejected",
        "not_executed",
        Some("INVALID_ARGUMENT"),
    );
    // A known id with different bytes is a conflict, not a second delivery.
    let conflict = process.exchange(
        "conflict",
        "terminal.input",
        json!({
            "terminal_id":terminal,"input_id":"overflow","data_b64":"eQ==",
        }),
    );
    assert_outcome(
        &conflict,
        "rejected",
        "not_executed",
        Some("REQUEST_CONFLICT"),
    );

    // Read to the natural end: `ready`, the count from `wc`, `done`, then `end`.
    let end = loop {
        let event = next(&mut process, &stream, "tail");
        match event["kind"].as_str().unwrap() {
            "data" => text.extend(
                STANDARD
                    .decode(event["data_b64"].as_str().unwrap())
                    .unwrap(),
            ),
            "end" => break event,
            other => panic!("unexpected event kind {other}"),
        }
    };
    let text = String::from_utf8(text).unwrap();
    // `stty -opost` leaves `ready` and `wc` on bare LFs. Any CRLF means echo
    // or output processing was still on for a counted line.
    assert_eq!(
        text.matches("\r\n").count(),
        0,
        "input was echoed after stty: {text:?}"
    );
    // `wc -l` right-aligns its count; only the number and `done` are facts.
    let spoken: Vec<&str> = text.split_whitespace().collect();
    assert_eq!(
        spoken.first().copied(),
        Some("ready"),
        "shell read {text:?}"
    );
    let count: usize = spoken[1].parse().expect(&text);
    assert_eq!(&spoken[2..], &["done"], "shell read {text:?}");
    // WINDOW lines + `overflow` + the re-admitted `id-0` reached the PTY; the
    // duplicates, the refused id and the conflicting replay did not.
    assert_eq!(count, expected_lines, "shell read {text:?}");
    assert_eq!(end["state"], "exited");
    assert_eq!(end["exit_code"], 9);
    let closed = process.exchange("close", "terminal.close", json!({"terminal_id":terminal}));
    assert_eq!(closed["result"]["state"], "exited");
    process.finish(true);
}
