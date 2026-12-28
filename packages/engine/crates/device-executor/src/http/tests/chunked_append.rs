// @proves DV-52
//
// Chunked append on the public HTTP binding (DV-52). Each mode of an append is
// a request of its own, served through a dispatcher of its own, so the one
// thing this binding has to get right that the private channel does not is
// that every request of one append sees the same table. The request shapes
// themselves are gated by `wire::valid_params` before any handler runs.

use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// One `file.write` request with the given params, otherwise admitted.
fn write_request(admitted: &Value, params: Value) -> Value {
    let mut request = admitted.clone();
    request["operation"] = json!("file.write");
    request["params"] = params;
    request["request_id"] = json!(format!("chunked-{}", uuid()));
    request
}

/// A distinct request id per call: two requests sharing one id would be one
/// request retried, which is not what a sequence of modes is.
fn uuid() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    SEQUENCE.fetch_add(1, Ordering::Relaxed).to_string()
}

/// The whole chunked-append sequence over HTTPS: `begin`, two `append`s and a
/// `commit`, each its own authenticated request, publish the concatenation;
/// the binding declares `file_append`; and no request is admitted with a key
/// the contract's shape for its mode does not list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_serves_one_chunked_append_across_separate_requests() {
    let fixture = Fixture::new();
    let state = fixture.state();
    let network = Service::start(Arc::clone(&state)).await;

    // The binding declares the mode it serves (DV-52), so a caller reads the
    // fact instead of probing with a `begin`. The same capabilities reply
    // carries the admission sample the later requests need; a second request
    // under the same request id would be a replay of this one.
    let request = capabilities(TOKEN);
    let (status, reply) = network.post(&request);
    let admitted = apply_admission_sample(request, status, reply.clone(), 240_000);
    assert_eq!(reply["result"]["file_append"], true);
    assert_eq!(reply["result"]["file_create_new"], true);

    let chunks: [&[u8]; 2] = [b"over http, ", b"in two chunks".as_slice()];
    let whole: Vec<u8> = chunks.concat();
    let base = |mode: &str| json!({"root": fixture.base, "path": "dir/http.bin", "mode": mode});

    let begin = write_request(&admitted, base("begin"));
    let begun = completed(&network, &begin);
    assert_eq!(begun.as_object().unwrap().len(), 1, "{begun}");
    let append_id = begun["append_id"].as_str().unwrap().to_owned();
    assert!(!fixture.base.join("dir/http.bin").exists());

    let mut accumulated = 0u64;
    for (index, chunk) in chunks.iter().enumerate() {
        let mut params = base("append");
        params["append_id"] = json!(append_id);
        params["data_b64"] = json!(STANDARD.encode(chunk));
        let receipt = completed(&network, &write_request(&admitted, params));
        assert_eq!(receipt["append_id"], append_id);
        accumulated += chunk.len() as u64;
        assert_eq!(receipt["size"], accumulated, "chunk {index}");
    }
    assert!(!fixture.base.join("dir/http.bin").exists(), "nothing is published before commit");

    let mut params = base("commit");
    params["append_id"] = json!(append_id);
    params["size"] = json!(whole.len());
    params["content_hash"] = json!(digest(&whole));
    let published = completed(&network, &write_request(&admitted, params));
    let mut keys: Vec<_> = published.as_object().unwrap().keys().cloned().collect();
    keys.sort_unstable();
    assert_eq!(keys, ["content_hash", "modified_at", "ok", "size"]);
    assert_eq!(published["ok"], true);
    assert_eq!(published["size"], whole.len());
    assert_eq!(published["content_hash"], digest(&whole));
    assert_eq!(fs::read(fixture.base.join("dir/http.bin")).unwrap(), whole);

    // The finished id is refused on the next request, as on the private channel.
    let mut again = base("append");
    again["append_id"] = json!(append_id);
    again["data_b64"] = json!(STANDARD.encode(b"x"));
    let (status, reply) = network.post(&write_request(&admitted, again));
    assert_eq!(status, 200);
    rejects(&reply, "INVALID_ARGUMENT");
    assert_eq!(fs::read(fixture.base.join("dir/http.bin")).unwrap(), whole);
    // The sequence left no temporary file behind in the target's directory.
    assert_eq!(
        fs::read_dir(fixture.base.join("dir")).unwrap().count(),
        1,
        "only the published file remains"
    );
    network.finish().await;
}

/// The wire gate admits exactly the keys each mode's contract shape lists, and
/// nothing else, for all three primitives that carry a `mode`. A request with a
/// key from another mode, a key of no mode at all, a misplaced target key, or
/// a value of the wrong shape is refused before any handler or filesystem I/O.
#[test]
fn http_gate_admits_exactly_the_keys_of_each_modes_contract_shape() {
    let schema = Schema::load().unwrap();
    let root = if cfg!(windows) { "C:/device-root" } else { "/tmp/device-root" };
    let id = "a".repeat(32);
    let hash = "0".repeat(64);
    let admit = |operation: &str, params: Value| {
        let protocol_version = PROTOCOL_VERSION;
        let mut body: Value = serde_json::from_str(&format!(
            r#"{{"protocol_version":{protocol_version},"device_id":"fixture","runtime_instance_id":"fixture-runtime",
                "request_id":"fixture-call","operation":"PLACEHOLDER",
                "admission_clock_id":"c","admission_sample_id":"s","admission_deadline_at":"2026-01-01T00:00:00Z",
                "authorization":{{"stage":"device_dispatch","transport":"http",
                    "auth_context":{{"kind":"direct_device","authorization_context_id":"ctx"}},
                    "device_auth":{{"scheme":"bearer","credential":"fixture"}}}}}}"#,
        ))
        .unwrap();
        body["operation"] = json!(operation);
        body["params"] = params;
        schema.parse(body.to_string().as_bytes()).is_ok()
    };
    let path = json!({"root": root, "path": "dir/file.bin"});
    let name = json!({"root": root, "name": "assets/x/v1"});

    // Every shape the contract lists is admitted.
    let admitted = [
        ("file.write", json!({"root": root, "path": "dir/file.bin", "data_b64": "eA=="})),
        ("file.write", json!({"root": root, "path": "dir/file.bin", "data_b64": "eA==", "create_new": true})),
        ("file.write", { let mut p = path.clone(); p["mode"] = json!("begin"); p }),
        ("file.write", { let mut p = path.clone(); p["mode"] = json!("append"); p["append_id"] = json!(id); p["data_b64"] = json!("eA=="); p }),
        ("file.write", { let mut p = path.clone(); p["mode"] = json!("commit"); p["append_id"] = json!(id); p["size"] = json!(1); p["content_hash"] = json!(hash); p }),
        ("file.write", { let mut p = path.clone(); p["mode"] = json!("abort"); p["append_id"] = json!(id); p }),
        ("asset.unpack", { let mut p = name.clone(); p["data_b64"] = json!("RElSVg=="); p }),
        ("asset.unpack", { let mut p = name.clone(); p["mode"] = json!("begin"); p }),
        ("asset.unpack", { let mut p = name.clone(); p["mode"] = json!("append"); p["append_id"] = json!(id); p["data_b64"] = json!("RElSVg=="); p }),
        ("asset.unpack", { let mut p = name.clone(); p["mode"] = json!("commit"); p["append_id"] = json!(id); p["size"] = json!(1); p["content_hash"] = json!(hash); p }),
        ("asset.unpack", { let mut p = name.clone(); p["mode"] = json!("abort"); p["append_id"] = json!(id); p }),
        ("asset.pack", path.clone()),
        ("asset.pack", { let mut p = path.clone(); p["mode"] = json!("begin"); p }),
        ("asset.pack", { let mut p = path.clone(); p["mode"] = json!("read"); p["append_id"] = json!(id); p["offset"] = json!(0); p }),
        ("asset.pack", { let mut p = path.clone(); p["mode"] = json!("read"); p["append_id"] = json!(id); p["offset"] = json!(0); p["length"] = json!(16); p }),
        // The snapshot's release is the primitive's own mode (DV-52), so its
        // contract shape is admitted like any other.
        ("asset.pack", { let mut p = path.clone(); p["mode"] = json!("abort"); p["append_id"] = json!(id); p }),
    ];
    for (operation, params) in &admitted {
        assert!(admit(operation, params.clone()), "{operation} refused a contract shape: {params}");
    }

    // Each refusal: a key the mode's shape does not take, a key of no shape at
    // all, a key of another mode, a misplaced target key, or a bad value.
    let with = |mut base: Value, key: &str, value: Value| {
        base[key] = value;
        base
    };
    let refusals: [(&str, Value, &str); 22] = [
        ("file.write", with(path.clone(), "mode", json!("begin!")), "a mode the primitive does not have"),
        ("file.write", with(with(path.clone(), "mode", json!("begin")), "append_id", json!(id)), "begin carrying an append_id"),
        ("file.write", with(with(path.clone(), "mode", json!("begin")), "data_b64", json!("eA==")), "begin carrying data"),
        ("file.write", with(with(path.clone(), "mode", json!("append")), "append_id", json!("")), "append with an empty id"),
        ("file.write", with(with(path.clone(), "mode", json!("append")), "append_id", json!(id)), "append carrying no data"),
        ("file.write", with(with(path.clone(), "mode", json!("append")), "data_b64", json!("eA==")), "append carrying no id"),
        ("file.write", with(with(with(path.clone(), "mode", json!("append")), "append_id", json!(id)), "data_b64", json!("not base64!")), "append with data that is not base64"),
        ("file.write", with(with(with(path.clone(), "mode", json!("commit")), "append_id", json!(id)), "size", json!(-1)), "commit with a negative size"),
        ("file.write", with(with(with(path.clone(), "mode", json!("commit")), "append_id", json!(id)), "content_hash", json!("A".repeat(64))), "commit with an upper-case digest"),
        ("file.write", with(with(with(with(path.clone(), "mode", json!("commit")), "append_id", json!(id)), "size", json!(1)), "content_hash", json!(hash)), "commit is otherwise whole: admitted below, so the gate tests it"),
        ("asset.unpack", with(with(name.clone(), "mode", json!("read")), "append_id", json!(id)), "unpack has no read"),
        ("asset.unpack", with(with(name.clone(), "mode", json!("append")), "data_b64", json!("RElSVg==")), "unpack append without an id"),
        ("asset.unpack", with(with(name.clone(), "mode", json!("commit")), "name", json!("")), "an empty name"),
        ("asset.unpack", with(with(name.clone(), "mode", json!("begin")), "path", json!("x")), "unpack carrying a path key"),
        ("asset.pack", with(with(path.clone(), "mode", json!("append")), "append_id", json!(id)), "pack has no append"),
        ("asset.pack", with(with(path.clone(), "mode", json!("commit")), "append_id", json!(id)), "pack has no commit"),
        ("asset.pack", with(with(path.clone(), "mode", json!("abort")), "data_b64", json!("eA==")), "pack abort carrying data and no id"),
        ("asset.pack", with(with(path.clone(), "mode", json!("read")), "append_id", json!(id)), "read without an offset"),
        ("asset.pack", with(with(with(path.clone(), "mode", json!("read")), "offset", json!(0)), "append_id", json!(id)), "read with a zero offset and an id: admitted below"),
        ("asset.pack", with(with(with(path.clone(), "mode", json!("read")), "append_id", json!(id)), "offset", json!(-1)), "read with a negative offset"),
        ("asset.pack", with(with(with(with(path.clone(), "mode", json!("read")), "append_id", json!(id)), "offset", json!(0)), "length", json!(1.5)), "read with a fractional length"),
        ("asset.pack", with(with(path.clone(), "mode", json!("begin")), "data_b64", json!("eA==")), "pack begin carrying data"),
    ];
    // The pack abort takes exactly root, path, mode and append_id: a key of
    // another mode beside them, or the id spelled wrongly, is refused.
    for (params, what) in [
        (with(with(path.clone(), "mode", json!("abort")), "append_id", json!(id)), "the whole shape: admitted"),
        (with(with(with(path.clone(), "mode", json!("abort")), "append_id", json!(id)), "offset", json!(0)), "abort carrying an offset"),
        (with(with(with(path.clone(), "mode", json!("abort")), "append_id", json!(id)), "data_b64", json!("eA==")), "abort carrying data"),
        (with(with(with(path.clone(), "mode", json!("abort")), "append_id", json!(id)), "size", json!(1)), "abort carrying a size"),
        (with(with(path.clone(), "mode", json!("abort")), "append_id", json!("")), "abort with an empty id"),
    ] {
        if what.starts_with("the whole shape") {
            assert!(admit("asset.pack", params.clone()), "{what}: {params}");
        } else {
            assert!(!admit("asset.pack", params.clone()), "asset.pack admitted {what}: {params}");
        }
    }
    // Two entries above are stated only to be told apart from their neighbours
    // and are in fact admitted; they are checked as such and left out here.
    for (index, (operation, params, what)) in refusals.iter().enumerate() {
        if matches!(index, 9 | 18) {
            assert!(admit(operation, params.clone()), "{what}");
            continue;
        }
        assert!(!admit(operation, params.clone()), "{operation} admitted {what}: {params}");
    }
    // A key of no mode at all is refused on every primitive, mode or not.
    for operation in ["file.write", "asset.unpack", "asset.pack"] {
        let base = if operation == "asset.unpack" { name.clone() } else { path.clone() };
        let mut params = base.clone();
        params["format"] = json!("mcp-directory-v1");
        assert!(!admit(operation, params), "{operation} admitted a retired key");
        let mut params = base;
        params["mode"] = json!("begin");
        params["format"] = json!("mcp-directory-v1");
        assert!(!admit(operation, params), "{operation} admitted a retired key beside a mode");
    }
}

/// `file_append` is one capability fact that a caller reads as "a chunked
/// transfer can run on this binding" (DV-52). A transfer needs `file.write`
/// append, `asset.pack` begin/read/abort and `asset.unpack`
/// begin/append/commit/abort, each authorized by its own primitive's grant, so
/// the fact is true only for a binding that grants all three. A binding that
/// grants only some of them used to state true, and a caller that trusted it
/// reached `PERMISSION_DENIED` halfway through the transfer.
///
/// @proves DV-52
#[test]
fn file_append_is_stated_only_for_a_binding_that_grants_every_chunked_primitive() {
    use super::super::state::Binding;
    use std::collections::HashSet;

    let reverse = |granted: &[&str]| Binding::Reverse {
        operations: granted.iter().map(|op| op.to_string()).collect::<HashSet<String>>(),
    };
    let all = ["file.write", "asset.pack", "asset.unpack"];
    // The public listener's scope is the whole contract, so it states true.
    assert!(Binding::Http.serves_chunked_append());
    // All three: true.
    assert!(reverse(&all).serves_chunked_append());
    assert!(reverse(&["capabilities", "file.stat", "file.write", "asset.pack", "asset.unpack"]).serves_chunked_append());
    // Only some of them: false, whichever is missing and whatever else is granted.
    for missing in 0..all.len() {
        let partial: Vec<&str> = all
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != missing)
            .map(|(_, op)| *op)
            .collect();
        assert!(
            !reverse(&partial).serves_chunked_append(),
            "a binding granting only {partial:?} stated the chunked-append mode"
        );
    }
    // Each one alone, and none: false.
    for alone in all {
        assert!(!reverse(&[alone]).serves_chunked_append(), "a binding granting only {alone} stated the mode");
    }
    assert!(!reverse(&[]).serves_chunked_append());
    assert!(!reverse(&["capabilities", "file.stat", "file.read", "exec"]).serves_chunked_append());
}
