// @proves DV-52
//!
//! Chunked append (DV-52) as the Device serves it over the private Local
//! channel: one segmented state machine shared by `file.write` and
//! `asset.unpack`, selected by `mode`, publishing by one rename only after
//! the whole has been checked against what the caller declared.
//!
//! Every request below goes through the real device binary, so the state
//! table the four modes share is the one the shipped binding owns, not a
//! test double.

use std::{
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{Process, assert_outcome};

/// The name every in-progress append's temporary file carries. It is fixed and
/// recognisable so a later `begin` can tell the Device's own residue from a
/// caller's file; the Device must never remove anything without it.
const TEMP_PREFIX: &str = ".append-";
/// The residue deadline: a leftover older than this is cleaned by the next
/// `begin` in the same directory.
const RESIDUE_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

/// Every regular file below `root` with its bytes and mode, by path relative
/// to `root`, sorted: what "the two publications are the same" is checked
/// against. Relative, because two copies of one tree sit under different
/// names; the mode too, because a copy that lost an execute bit is not the
/// same tree.
fn tree(root: &Path) -> Vec<(PathBuf, Vec<u8>, u32)> {
    let mut files = Vec::new();
    let mut directories = vec![root.to_path_buf()];
    while let Some(next) = directories.pop() {
        for entry in fs::read_dir(&next).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            #[cfg(unix)]
            let mode = {
                use std::os::unix::fs::MetadataExt;
                entry.metadata().unwrap().mode() & 0o777
            };
            #[cfg(not(unix))]
            let mode = 0;
            if entry.file_type().unwrap().is_dir() {
                directories.push(path);
            } else {
                let bytes = fs::read(&path).unwrap();
                files.push((path.strip_prefix(root).unwrap().to_path_buf(), bytes, mode));
            }
        }
    }
    files.sort();
    files
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Every entry name directly inside `directory`, sorted.
fn names(directory: &Path) -> Vec<OsString> {
    let mut entries: Vec<_> = fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    entries.sort();
    entries
}

/// Whether `name` is the shape the Device gives its own temporary files:
/// the fixed prefix then exactly 32 lower-case hex digits. This is the test's
/// copy of the rule the Device implements; a neighbour that merely starts
/// with the prefix is not a temporary file and must never be counted.
fn is_temp_name(name: &str) -> bool {
    name.strip_prefix(TEMP_PREFIX).is_some_and(|suffix| {
        suffix.len() == 32
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

fn temp_files(directory: &Path) -> Vec<OsString> {
    names(directory)
        .into_iter()
        .filter(|name| name.to_str().is_some_and(is_temp_name))
        .collect()
}

/// The temporary files in `directory`, as paths.
fn append_temps(directory: &Path) -> Vec<PathBuf> {
    temp_files(directory)
        .into_iter()
        .map(|name| directory.join(name))
        .collect()
}

/// A refusal: the operation is known not to have executed.
fn refused(reply: &Value, code: &str) {
    assert_outcome(reply, "rejected", "not_executed", Some(code));
}

/// A commit whose length or digest disagrees: `FILE_CONFLICT`, a rejection.
fn file_conflict(reply: &Value) {
    refused(reply, "FILE_CONFLICT");
}

/// Set a file's modification time to `at` without waiting for it to arrive.
/// `std` only: the behaviour under test is time passing, so the test sets the
/// clock's evidence directly instead of sleeping.
fn touch(path: &Path, at: SystemTime) {
    let file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.set_times(fs::FileTimes::new().set_modified(at)).unwrap();
    assert_eq!(
        fs::metadata(path).unwrap().modified().unwrap(),
        at,
        "the host did not keep the mtime the test set"
    );
}

fn canonical(path: &Path) -> PathBuf {
    let canonical = fs::canonicalize(path).unwrap();
    // The Device reports normal DOS paths, not extended Win32 spellings.
    #[cfg(windows)]
    let canonical = PathBuf::from(canonical.to_str().unwrap().strip_prefix(r"\\?\").unwrap());
    canonical
}

fn chunked(bytes: &[u8], chunk: usize) -> Vec<Vec<u8>> {
    assert!(chunk > 0);
    bytes.chunks(chunk).map(<[u8]>::to_vec).collect()
}

/// One `directory-v1` member: kind 0 is a directory, 1 a regular file.
fn member(label: &str, content: &[u8], kind: u8, executable: u16) -> Vec<u8> {
    let mut bytes = vec![kind];
    bytes.extend_from_slice(&executable.to_le_bytes());
    bytes.extend_from_slice(&u32::try_from(label.len()).unwrap().to_le_bytes());
    bytes.extend_from_slice(label.as_bytes());
    bytes.extend_from_slice(&u64::try_from(content.len()).unwrap().to_le_bytes());
    bytes.extend_from_slice(content);
    bytes
}

/// A package with a nested executable, a plain file, a long attachment and an
/// empty directory: everything a copy must preserve (DV-14).
fn package() -> Vec<u8> {
    let mut bytes = b"DIRV\x01".to_vec();
    bytes.extend(member("MANIFEST.json", br#"{"name":"example"}"#, 1, 0));
    // Only the execute bits may be carried; the device publishes 0o600 | bits.
    bytes.extend(member("bin/run.sh", b"#!/bin/sh\nexit 0\n", 1, 0o111));
    bytes.extend(member("notes/long.txt", &vec![b'n'; 70_000], 1, 0));
    bytes.extend(member("notes/empty-dir", b"", 0, 0));
    bytes
}

/// The four modes of `file.write` over one data root, spelled exactly as the
/// contract lists their keys. The device is passed per call, so a test can
/// also reach it directly with a shape the driver deliberately cannot spell.
struct Writer<'a> {
    root: &'a Path,
}

impl Writer<'_> {
    /// The three keys every `file.write` mode shares.
    fn common(&self, path: &str, mode: &str) -> Value {
        json!({"root": self.root, "path": path, "mode": mode})
    }

    fn begin(&self, device: &mut Process, id: &str, path: &str) -> Value {
        let reply = device.exchange(id, "file.write", self.common(path, "begin"));
        assert_outcome(&reply, "completed", "known", None);
        let result = &reply["result"];
        let mut keys: Vec<_> = result.as_object().unwrap().keys().collect();
        keys.sort_unstable();
        // `append_begin_result` is exactly `{append_id}` and nothing else.
        assert_eq!(keys, ["append_id"], "{result}");
        result.clone()
    }

    fn append(&self, device: &mut Process, id: &str, path: &str, append_id: &str, bytes: &[u8]) -> Value {
        let mut params = self.common(path, "append");
        params["append_id"] = json!(append_id);
        params["data_b64"] = json!(STANDARD.encode(bytes));
        let reply = device.exchange(id, "file.write", params);
        assert_outcome(&reply, "completed", "known", None);
        let result = &reply["result"];
        let mut keys: Vec<_> = result.as_object().unwrap().keys().collect();
        keys.sort_unstable();
        // `append_chunk_result` is exactly `{append_id, size}`.
        assert_eq!(keys, ["append_id", "size"], "{result}");
        assert_eq!(result["append_id"], append_id);
        result.clone()
    }

    fn commit(&self, device: &mut Process, id: &str, path: &str, append_id: &str, size: u64, content_hash: &str) -> Value {
        let mut params = self.common(path, "commit");
        params["append_id"] = json!(append_id);
        params["size"] = json!(size);
        params["content_hash"] = json!(content_hash);
        device.exchange(id, "file.write", params)
    }

    fn abort(&self, device: &mut Process, id: &str, path: &str, append_id: &str) -> Value {
        let mut params = self.common(path, "abort");
        params["append_id"] = json!(append_id);
        device.exchange(id, "file.write", params)
    }

    fn begin_ok(&self, device: &mut Process, id: &str, path: &str) -> String {
        self.begin(device, id, path)["append_id"].as_str().unwrap().to_owned()
    }

    /// Commit with the declaration of `bytes` as the whole, and expect it to publish.
    fn commit_ok(&self, device: &mut Process, id: &str, path: &str, append_id: &str, bytes: &[u8]) -> Value {
        let reply = self.commit(device, id, path, append_id, bytes.len() as u64, &digest(bytes));
        assert_outcome(&reply, "completed", "known", None);
        reply["result"].clone()
    }

    fn abort_ok(&self, device: &mut Process, id: &str, path: &str, append_id: &str) {
        let reply = self.abort(device, id, path, append_id);
        assert_outcome(&reply, "completed", "known", None);
        // `append_abort_result` is exactly `{aborted: true}`.
        assert_eq!(reply["result"], json!({"aborted": true}));
    }
}

// Step 1 of DV-52: `begin -> append x3 -> commit` publishes the concatenation
// of the three chunks, the commit receipt carries the size and digest of that
// whole in exactly the shape a whole-file `write` returns, and the published
// file is byte-for-byte what one ordinary write of the same content produces.
//
// @scenario copy-file-transfer-bounds@7d9f8cacebefedaa
#[test]
fn three_chunks_publish_their_concatenation_like_one_whole_write() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let mut device = Process::start();
    let writer = Writer { root: &root };
    let chunks: Vec<Vec<u8>> =
        [b"first ".as_slice(), &[0u8; 8192][..], "末尾🙂".as_bytes()].map(<[u8]>::to_vec).to_vec();
    let whole: Vec<u8> = chunks.concat();

    let append_id = writer.begin_ok(&mut device, "begin", "out/target.bin");
    assert!(
        append_id.len() == 32
            && append_id.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "the append id is 32 lower-case hex digits: {append_id}"
    );
    let mut accumulated = 0u64;
    for (index, chunk) in chunks.iter().enumerate() {
        accumulated += chunk.len() as u64;
        let receipt = writer.append(&mut device, &format!("append-{index}"), "out/target.bin", &append_id, chunk);
        // `size` is the accumulated byte count after this chunk, not the chunk's own.
        assert_eq!(receipt["size"], accumulated, "chunk {index}");
    }
    assert!(
        !root.join("out/target.bin").exists(),
        "nothing is published before commit"
    );
    // While the append is in progress exactly one recognisable temporary file
    // sits in the target's directory, private to the device account.
    let directory = root.join("out");
    let temps = append_temps(&directory);
    assert_eq!(temps.len(), 1, "{:?}", names(&directory));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&temps[0]).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "the temporary file is private to the device account");
    }
    let published = writer.commit_ok(&mut device, "commit", "out/target.bin", &append_id, &whole);
    let mut keys: Vec<_> = published.as_object().unwrap().keys().cloned().collect();
    keys.sort_unstable();
    // `write_result` exactly: the receipt shape of a whole-file write.
    assert_eq!(keys, ["content_hash", "modified_at", "ok", "size"]);
    assert_eq!(published["ok"], true);
    assert_eq!(published["size"], whole.len());
    assert_eq!(published["content_hash"], digest(&whole));
    assert!(published["modified_at"].as_str().is_some_and(|t| t.ends_with('Z')));
    assert_eq!(fs::read(root.join("out/target.bin")).unwrap(), whole);
    // The temporary file was renamed onto the target: none is left behind.
    assert_eq!(append_temps(&directory), Vec::<PathBuf>::new(), "{:?}", names(&directory));

    // The same content through the ordinary path. The receipt is the same
    // shape with the same size and digest, and the two files are identical.
    let ordinary = device.exchange(
        "whole",
        "file.write",
        json!({"root": root, "path": "out/whole.bin", "data_b64": STANDARD.encode(&whole)}),
    );
    assert_outcome(&ordinary, "completed", "known", None);
    let mut ordinary_keys: Vec<_> = ordinary["result"].as_object().unwrap().keys().cloned().collect();
    ordinary_keys.sort_unstable();
    assert_eq!(ordinary_keys, keys);
    assert_eq!(ordinary["result"]["size"], published["size"]);
    assert_eq!(ordinary["result"]["content_hash"], published["content_hash"]);
    assert_eq!(fs::read(root.join("out/whole.bin")).unwrap(), whole);
    assert_eq!(
        fs::read(root.join("out/target.bin")).unwrap(),
        fs::read(root.join("out/whole.bin")).unwrap()
    );
    device.finish(true);
}

// Step 2 of DV-52 (DV-36): an empty file is `begin` and a zero-chunk `commit`
// that checks the zero length and the empty-content digest.
//
// @scenario copy-file-transfer-bounds@7d9f8cacebefedaa
#[test]
fn an_empty_file_commits_with_zero_size_and_the_empty_digest() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let mut device = Process::start();
    let writer = Writer { root: &root };
    let append_id = writer.begin_ok(&mut device, "begin", "empty.bin");
    assert_eq!(fs::metadata(&append_temps(&root)[0]).unwrap().len(), 0);
    let published = writer.commit_ok(&mut device, "commit", "empty.bin", &append_id, b"");
    assert_eq!(published["size"], 0);
    assert_eq!(
        published["content_hash"],
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(fs::read(root.join("empty.bin")).unwrap(), b"");
    assert_eq!(temp_files(&root), Vec::<OsString>::new());

    // The declared digest of anything but the empty content is refused, and a
    // declared size of anything but zero is too.
    let second = writer.begin_ok(&mut device, "begin-2", "other.bin");
    file_conflict(&writer.commit(&mut device, "commit-hash", "other.bin", &second, 0, &digest(b"x")));
    file_conflict(&writer.commit(&mut device, "commit-size", "other.bin", &second, 1, &digest(b"")));
    assert!(!root.join("other.bin").exists());
    writer.abort_ok(&mut device, "abort", "other.bin", &second);
    assert_eq!(temp_files(&root), Vec::<OsString>::new());
    device.finish(true);
}

// Step 3 of DV-52: an unknown `append_id`, and one whose append already
// finished, are refused with `INVALID_ARGUMENT` and change nothing.
//
// @scenario copy-file-transfer-bounds@7d9f8cacebefedaa
#[test]
fn unknown_and_finished_append_ids_are_refused_as_invalid_arguments() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let mut device = Process::start();
    let writer = Writer { root: &root };
    let unknown = "0".repeat(32);

    // An id the device never issued, for the two modes that continue an append.
    // `Writer::append` asserts completion, so a request that must be refused
    // is spelled here directly.
    let mut phantom = writer.common("a.bin", "append");
    phantom["append_id"] = json!(unknown);
    phantom["data_b64"] = json!(STANDARD.encode(b"x"));
    refused(&device.exchange("append-unknown", "file.write", phantom), "INVALID_ARGUMENT");
    let phantom = writer.commit(&mut device, "commit-unknown", "a.bin", &unknown, 1, &digest(b"x"));
    refused(&phantom, "INVALID_ARGUMENT");
    assert!(!root.join("a.bin").exists());
    assert_eq!(temp_files(&root), Vec::<OsString>::new(), "a refused request left a temporary file");

    // An id whose append was committed is finished: appending to it again, or
    // committing it again, is refused, and the published file keeps what the
    // one commit published.
    let committed = writer.begin_ok(&mut device, "begin-committed", "b.bin");
    writer.append(&mut device, "append-1", "b.bin", &committed, b"kept");
    writer.commit_ok(&mut device, "commit", "b.bin", &committed, b"kept");
    let mut again = writer.common("b.bin", "append");
    again["append_id"] = json!(committed);
    again["data_b64"] = json!(STANDARD.encode(b"more"));
    refused(&device.exchange("append-again", "file.write", again), "INVALID_ARGUMENT");
    refused(&writer.commit(&mut device, "recommit", "b.bin", &committed, 4, &digest(b"kept")), "INVALID_ARGUMENT");
    assert_eq!(fs::read(root.join("b.bin")).unwrap(), b"kept");
    assert_eq!(temp_files(&root), Vec::<OsString>::new());

    // An id whose append was aborted is finished in the same way.
    let aborted = writer.begin_ok(&mut device, "begin-aborted", "c.bin");
    writer.append(&mut device, "append-2", "c.bin", &aborted, b"never published");
    writer.abort_ok(&mut device, "abort", "c.bin", &aborted);
    let mut after_abort = writer.common("c.bin", "append");
    after_abort["append_id"] = json!(aborted);
    after_abort["data_b64"] = json!(STANDARD.encode(b"x"));
    refused(&device.exchange("append-after-abort", "file.write", after_abort), "INVALID_ARGUMENT");
    refused(&writer.commit(&mut device, "commit-after-abort", "c.bin", &aborted, 14, &digest(b"never published")), "INVALID_ARGUMENT");
    assert!(!root.join("c.bin").exists());
    assert_eq!(temp_files(&root), Vec::<OsString>::new(), "no temporary file survives");
    device.finish(true);
}

// Step 4 of DV-52: a commit whose size or digest disagrees is `FILE_CONFLICT`
// and publishes nothing, whether the target did not exist or held older
// content. The append stays in progress, so the caller can still abort it or
// commit it again with the right declaration.
//
// @scenario copy-file-transfer-bounds@7d9f8cacebefedaa
#[test]
fn a_disagreeing_commit_is_a_file_conflict_and_publishes_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let mut device = Process::start();
    let writer = Writer { root: &root };

    // The target does not exist yet.
    let fresh = writer.begin_ok(&mut device, "begin-fresh", "fresh.bin");
    writer.append(&mut device, "append-fresh", "fresh.bin", &fresh, b"payload");
    file_conflict(&writer.commit(&mut device, "size-fresh", "fresh.bin", &fresh, 6, &digest(b"payload")));
    assert!(!root.join("fresh.bin").exists(), "a refused commit created the target");
    // The temporary file is kept, so the caller can abort it afterwards.
    assert_eq!(append_temps(&root).len(), 1, "{:?}", names(&root));
    file_conflict(&writer.commit(&mut device, "hash-fresh", "fresh.bin", &fresh, 7, &digest(b"other")));
    // Both wrong at once is the same refusal.
    file_conflict(&writer.commit(&mut device, "both-fresh", "fresh.bin", &fresh, 0, &digest(b"")));
    // An upper-case digest is not the one shape a digest has on the wire, so
    // it is an argument fault rather than a disagreement.
    refused(
        &writer.commit(&mut device, "upper-fresh", "fresh.bin", &fresh, 7, &digest(b"payload").to_uppercase()),
        "INVALID_ARGUMENT",
    );
    assert!(!root.join("fresh.bin").exists());
    // A refused commit leaves the append in progress: the caller's abort still
    // finds it and still answers `aborted`.
    writer.abort_ok(&mut device, "abort-fresh", "fresh.bin", &fresh);
    assert_eq!(temp_files(&root), Vec::<OsString>::new());

    // The target holds older content, which a refused commit preserves.
    let old = device.exchange(
        "old",
        "file.write",
        json!({"root": root, "path": "existing.bin", "data_b64": STANDARD.encode(b"old content")}),
    );
    assert_outcome(&old, "completed", "known", None);
    let existing = writer.begin_ok(&mut device, "begin-existing", "existing.bin");
    writer.append(&mut device, "append-existing", "existing.bin", &existing, b"new content");
    file_conflict(&writer.commit(&mut device, "size-existing", "existing.bin", &existing, 4, &digest(b"new content")));
    assert_eq!(fs::read(root.join("existing.bin")).unwrap(), b"old content");
    file_conflict(&writer.commit(&mut device, "hash-existing", "existing.bin", &existing, 11, &digest(b"new contenc")));
    assert_eq!(fs::read(root.join("existing.bin")).unwrap(), b"old content");
    // A refused commit does not end the append: the right declaration still
    // publishes afterwards, from the same temporary file.
    let published = writer.commit_ok(&mut device, "commit-existing", "existing.bin", &existing, b"new content");
    assert_eq!(published["size"], 11);
    assert_eq!(published["content_hash"], digest(b"new content"));
    assert_eq!(fs::read(root.join("existing.bin")).unwrap(), b"new content");
    assert_eq!(temp_files(&root), Vec::<OsString>::new());
    device.finish(true);
}

// Step 5 of DV-52: one chunk over `MAX_FILE_WRITE_BYTES` is `RESOURCE_EXHAUSTED`,
// a rejection that leaves the accumulated length where it was.
//
// @scenario copy-file-transfer-bounds@7d9f8cacebefedaa
#[test]
fn a_chunk_over_the_cap_is_resource_exhausted_and_changes_nothing() {
    use anywhere_device_executor::local_ipc::MAX_FILE_WRITE_BYTES;

    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let mut device = Process::start();
    let writer = Writer { root: &root };
    let append_id = writer.begin_ok(&mut device, "begin", "large.bin");
    writer.append(&mut device, "append-small", "large.bin", &append_id, b"head");
    // Exactly the cap is admitted: the cap is per chunk, not per file, so a
    // file larger than one chunk is exactly what chunked append is for.
    let at_cap = writer.append(&mut device, "append-cap", "large.bin", &append_id, &vec![b'a'; MAX_FILE_WRITE_BYTES]);
    assert_eq!(at_cap["size"], 4 + MAX_FILE_WRITE_BYTES as u64);
    let before = append_temps(&root)[0].metadata().unwrap().len();
    assert_eq!(before, 4 + MAX_FILE_WRITE_BYTES as u64);
    // One byte more is refused, and the temporary file is not touched.
    let over = vec![b'b'; MAX_FILE_WRITE_BYTES + 1];
    let mut params = writer.common("large.bin", "append");
    params["append_id"] = json!(append_id);
    params["data_b64"] = json!(STANDARD.encode(&over));
    refused(&device.exchange("append-over", "file.write", params), "RESOURCE_EXHAUSTED");
    assert_eq!(append_temps(&root)[0].metadata().unwrap().len(), before);
    // The append is still in progress: the next legal chunk carries on from
    // where the accumulated length was.
    let next = writer.append(&mut device, "append-tail", "large.bin", &append_id, b"tail");
    assert_eq!(next["size"], before + 4);
    // Not base64 at all is an argument fault, not a resource one, and it too
    // leaves the temporary file alone.
    let mut malformed = writer.common("large.bin", "append");
    malformed["append_id"] = json!(append_id);
    malformed["data_b64"] = json!("not base64!");
    refused(&device.exchange("append-malformed", "file.write", malformed), "INVALID_ARGUMENT");
    assert_eq!(append_temps(&root)[0].metadata().unwrap().len(), before + 4);
    writer.abort_ok(&mut device, "abort", "large.bin", &append_id);
    assert!(!root.join("large.bin").exists());
    assert_eq!(temp_files(&root), Vec::<OsString>::new());
    device.finish(true);
}

// Step 6 of DV-52: `abort` deletes the temporary file and creates nothing;
// aborting an already-aborted id still answers `aborted: true`, because abort
// is the idempotent cleanup.
//
// @scenario copy-file-transfer-bounds@7d9f8cacebefedaa
#[test]
fn abort_removes_the_temporary_file_and_is_idempotent() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let mut device = Process::start();
    let writer = Writer { root: &root };
    let append_id = writer.begin_ok(&mut device, "begin", "gone.bin");
    writer.append(&mut device, "append", "gone.bin", &append_id, b"never published");
    assert_eq!(append_temps(&root).len(), 1);
    writer.abort_ok(&mut device, "abort", "gone.bin", &append_id);
    assert!(!root.join("gone.bin").exists(), "abort published the target");
    assert_eq!(temp_files(&root), Vec::<OsString>::new(), "the temporary file was deleted");
    writer.abort_ok(&mut device, "abort-again", "gone.bin", &append_id);
    writer.abort_ok(&mut device, "abort-thrice", "gone.bin", &append_id);
    assert!(!root.join("gone.bin").exists());

    // Two appends in progress at once are two independent ids; aborting one
    // leaves the other's temporary file and its accumulated bytes intact.
    let one = writer.begin_ok(&mut device, "begin-1", "one.bin");
    let two = writer.begin_ok(&mut device, "begin-2", "two.bin");
    assert_ne!(one, two, "two begins never share an id");
    writer.append(&mut device, "append-1", "one.bin", &one, b"one");
    writer.append(&mut device, "append-2", "two.bin", &two, b"two");
    writer.abort_ok(&mut device, "abort-1", "one.bin", &one);
    assert_eq!(append_temps(&root).len(), 1);
    let published = writer.commit_ok(&mut device, "commit-2", "two.bin", &two, b"two");
    assert_eq!(published["size"], 3);
    assert!(!root.join("one.bin").exists());
    assert_eq!(fs::read(root.join("two.bin")).unwrap(), b"two");
    assert_eq!(temp_files(&root), Vec::<OsString>::new());
    device.finish(true);
}

// Step 7 of DV-52: `begin` cleans the Device's own residue in the same
// directory — a prefixed file whose mtime is past 24 hours — and nothing
// else: a prefixed file younger than that, an unprefixed neighbour, and
// residue in another directory are all left alone.
//
// The behaviour under test is time passing, so the test sets each file's mtime
// to the evidence it wants rather than waiting for it to pass.
//
// @scenario copy-file-transfer-bounds@7d9f8cacebefedaa
#[test]
fn begin_cleans_only_its_own_residue_older_than_a_day() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let target_directory = root.join("dir");
    fs::create_dir(&target_directory).unwrap();
    let now = SystemTime::now();
    let stale_age = RESIDUE_AFTER + Duration::from_secs(60 * 60);
    let fresh_age = Duration::from_secs(60 * 60);
    let stale = target_directory.join(format!("{TEMP_PREFIX}{}", "a".repeat(32)));
    let fresh = target_directory.join(format!("{TEMP_PREFIX}{}", "b".repeat(32)));
    // Residue in another directory is not this `begin`'s to clean.
    fs::create_dir(root.join("elsewhere")).unwrap();
    let far = root.join("elsewhere").join(format!("{TEMP_PREFIX}{}", "c".repeat(32)));
    for (path, age) in [(&stale, stale_age), (&fresh, fresh_age), (&far, stale_age)] {
        fs::write(path, b"residue").unwrap();
        touch(path, now - age);
    }
    // Neighbours the rule must protect, each as old as the stale residue: no
    // prefix at all (one of them carrying the same 32-hex suffix as the stale
    // file, so a suffix match alone would remove it), and near-misses of the
    // prefix or of the shape.
    let neighbours = [
        ("target.bin".to_owned(), "the caller's own target name"),
        ("a".repeat(32), "the bare suffix"),
        (format!(".appendix-{}", "a".repeat(32)), "a longer prefix"),
        (format!("x{TEMP_PREFIX}{}", "a".repeat(32)), "an embedded prefix"),
        (format!("{TEMP_PREFIX}short"), "the prefix but not the shape"),
        (format!("{TEMP_PREFIX}{}", "a".repeat(31)), "one hex digit short"),
        (format!("{TEMP_PREFIX}{}", "e".repeat(33)), "one hex digit long"),
        // Upper-case hex is not this device's name either, but on a
        // case-insensitive filesystem it is the SAME name as its lower-case
        // twin, so it cannot sit beside it in one directory to be told apart.
        (format!("{TEMP_PREFIX}{}", "g".repeat(32)), "the prefix but not hex"),
    ];
    for (name, _) in &neighbours {
        let path = target_directory.join(name);
        fs::write(&path, b"neighbour").unwrap();
        touch(&path, now - stale_age);
    }
    // A stale directory carrying the prefix is not a temporary file and is
    // never removed: the residue rule deletes regular files of the Device's own.
    let stale_directory = target_directory.join(format!("{TEMP_PREFIX}{}", "d".repeat(32)));
    fs::create_dir(&stale_directory).unwrap();
    fs::write(stale_directory.join("kept"), b"kept").unwrap();
    // Windows opens a directory only with FILE_FLAG_BACKUP_SEMANTICS.
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.custom_flags(0x0200_0000);
    }
    let _ = options
        .open(&stale_directory)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(now - stale_age));

    let mut device = Process::start();
    let writer = Writer { root: &root };
    let append_id = writer.begin_ok(&mut device, "begin", "dir/target.bin");
    assert!(!stale.exists(), "the Device's own residue past a day was not cleaned");
    assert!(fresh.exists(), "a prefixed file younger than a day was removed");
    assert!(far.exists(), "residue in another directory was removed by this begin");
    for (name, what) in &neighbours {
        assert!(target_directory.join(name).exists(), "{what} ({name}) was removed");
    }
    assert!(stale_directory.join("kept").exists(), "a stale prefixed directory was removed");
    // The only prefixed entries left in the target's directory are the fresh
    // residue, the stale directory and this append's own new temporary file.
    assert_eq!(
        temp_files(&target_directory).len(),
        3,
        "{:?}",
        names(&target_directory)
    );
    writer.abort_ok(&mut device, "abort", "dir/target.bin", &append_id);
    // `target.bin` is one of the neighbours the test wrote itself, still
    // holding what it held: a `begin` and an `abort` around it published
    // nothing over it.
    assert_eq!(fs::read(root.join("dir/target.bin")).unwrap(), b"neighbour");
    assert_eq!(temp_files(&target_directory).len(), 2);
    device.finish(true);
}

// Step 7b of DV-52: an append that is still in progress is not residue,
// however long it has been open. The residue rule is "older than a day is
// residue" only for a file no entry names; a live append's temporary file is
// spared, so an append open for more than a day still appends and publishes
// instead of writing into an unlinked inode and failing at commit.
//
// The age is set on the file's mtime directly, as Step 7 does.
//
// @scenario copy-file-transfer-bounds@7d9f8cacebefedaa
// @proves DV-52
#[test]
fn an_append_in_progress_is_not_residue_however_old_its_file_is() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let target_directory = root.join("dir");
    fs::create_dir(&target_directory).unwrap();
    let now = SystemTime::now();
    let stale_age = RESIDUE_AFTER + Duration::from_secs(60 * 60);
    let mut device = Process::start();
    let writer = Writer { root: &root };

    // An append opens, takes one chunk, and then its file grows a day old.
    let live = writer.begin_ok(&mut device, "begin-live", "dir/live.bin");
    writer.append(&mut device, "append-live-1", "dir/live.bin", &live, b"first ");
    let live_temp = append_temps(&target_directory)[0].clone();
    touch(&live_temp, now - stale_age);
    // Real residue sits beside it, of the same age: it must still go.
    let residue = target_directory.join(format!("{TEMP_PREFIX}{}", "f".repeat(32)));
    fs::write(&residue, b"residue").unwrap();
    touch(&residue, now - stale_age);

    // A second append in the SAME directory runs the residue scan there.
    let second = writer.begin_ok(&mut device, "begin-second", "dir/second.bin");
    assert!(!residue.exists(), "true residue past a day was not cleaned");
    assert!(live_temp.exists(), "the live append's file was removed as residue");
    assert_eq!(append_temps(&target_directory).len(), 2, "{:?}", names(&target_directory));

    // The long-lived append is intact: its next chunk lands in its own file,
    // the accumulated length carries on from where it was, and its commit
    // publishes exactly what was appended.
    let receipt = writer.append(&mut device, "append-live-2", "dir/live.bin", &live, b"second");
    assert_eq!(receipt["size"], 12, "{receipt}");
    assert_eq!(fs::read(&live_temp).unwrap(), b"first second");
    let published = writer.commit_ok(&mut device, "commit-live", "dir/live.bin", &live, b"first second");
    assert_eq!(published["size"], 12);
    assert_eq!(fs::read(root.join("dir/live.bin")).unwrap(), b"first second");
    // The other append is untouched and finishes on its own.
    let published = writer.commit_ok(&mut device, "commit-second", "dir/second.bin", &second, b"");
    assert_eq!(published["size"], 0);
    assert_eq!(temp_files(&target_directory), Vec::<PathBuf>::new(), "{:?}", names(&target_directory));
    device.finish(true);
}

// Step 7c of DV-52: the table of entries in progress is bounded. Each entry
// holds an open file, so a Runtime that is never told to abort must not
// accumulate them without end: a `begin` past the cap is `RESOURCE_EXHAUSTED`,
// a rejection that leaves no temporary file behind, and the entries already in
// progress are untouched. An `abort` frees a place, and the next `begin`
// takes it.
//
// @proves DV-52
#[test]
fn the_append_table_is_bounded_and_a_full_table_refuses_without_residue() {
    use anywhere_device_executor::local_ipc::{MAX_APPEND_ENTRIES, MAX_FILE_WRITE_BYTES};

    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let mut device = Process::start();
    let writer = Writer { root: &root };
    let mut ids = Vec::new();
    for index in 0..MAX_APPEND_ENTRIES {
        ids.push(writer.begin_ok(&mut device, &format!("begin-{index}"), &format!("dir/file-{index}.bin")));
    }
    assert_eq!(append_temps(&root.join("dir")).len(), MAX_APPEND_ENTRIES);
    // One more is refused, and the refusal created nothing.
    let over = writer.common("dir/file-over.bin", "begin");
    refused(&device.exchange("begin-over", "file.write", over), "RESOURCE_EXHAUSTED");
    assert_eq!(append_temps(&root.join("dir")).len(), MAX_APPEND_ENTRIES, "a refused begin left a temporary file");
    assert!(!root.join("dir/file-over.bin").exists());
    // The same bound holds for a snapshot, which takes an entry of the same table.
    let source = source(&root);
    let packer = Packer { root: &root, path: source.to_str().unwrap() };
    let pack_over = device.exchange("pack-over", "asset.pack", json!({"root": root, "path": source, "mode": "begin"}));
    refused(&pack_over, "RESOURCE_EXHAUSTED");
    assert_eq!(append_temps(&root).len(), 0, "{:?}", names(&root));
    // Every entry already in progress is intact: the first one still appends
    // and publishes, and the last one is still addressable.
    writer.append(&mut device, "append-first", "dir/file-0.bin", &ids[0], b"still open");
    let published = writer.commit_ok(&mut device, "commit-first", "dir/file-0.bin", &ids[0], b"still open");
    assert_eq!(published["size"], 10);
    // A commit published an entry, so one place is free again.
    let refilled = writer.begin_ok(&mut device, "begin-refilled", "dir/file-refilled.bin");
    let over_again = writer.common("dir/file-over.bin", "begin");
    refused(&device.exchange("begin-over-again", "file.write", over_again), "RESOURCE_EXHAUSTED");
    // An abort frees a place too, and the snapshot takes it.
    let last = MAX_APPEND_ENTRIES - 1;
    writer.abort_ok(&mut device, "abort-last", &format!("dir/file-{last}.bin"), &ids[last]);
    let pack = packer.begin(&mut device, "pack-refilled");
    assert_outcome(&pack, "completed", "known", None);
    let pack_id = pack["result"]["append_id"].as_str().unwrap().to_owned();
    assert_eq!(append_temps(&root).len(), 1, "the snapshot's temporary file");
    assert_eq!(packer.abort(&mut device, "pack-release", &pack_id)["result"], json!({"aborted": true}));
    writer.abort_ok(&mut device, "abort-refilled", "dir/file-refilled.bin", &refilled);
    // Clean up the rest so the Device exits tidy.
    for (index, id) in ids.iter().enumerate().skip(1).take(last - 1) {
        writer.abort_ok(&mut device, &format!("cleanup-{index}"), &format!("dir/file-{index}.bin"), id);
    }
    assert_eq!(temp_files(&root.join("dir")), Vec::<OsString>::new(), "{:?}", names(&root.join("dir")));
    assert_eq!(append_temps(&root), Vec::<PathBuf>::new());
    device.finish(true);
}

// Step 8 of DV-52: the later modes of one append must name the same `root`
// and `path` as the `begin` did. Another one is `INVALID_ARGUMENT`, and the
// append it tried to reach is untouched.
//
// @scenario copy-file-transfer-bounds@7d9f8cacebefedaa
#[test]
fn a_mode_naming_another_root_or_path_than_its_begin_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let other_root = root.join("other-root");
    fs::create_dir(&other_root).unwrap();
    let mut device = Process::start();
    let writer = Writer { root: &root };
    let append_id = writer.begin_ok(&mut device, "begin", "dir/real.bin");
    writer.append(&mut device, "append-1", "dir/real.bin", &append_id, b"real");
    let with = |root: &Path, path: &str, mode: &str, extra: Value| {
        let mut params = json!({"root": root, "path": path, "mode": mode, "append_id": append_id});
        params.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        params
    };
    let chunk = json!({"data_b64": STANDARD.encode(b"x")});
    let declaration = json!({"size": 4, "content_hash": digest(b"real")});
    let mismatched: [(&str, Value); 6] = [
        ("append-path", with(&root, "dir/other.bin", "append", chunk.clone())),
        ("append-root", with(&other_root, "dir/real.bin", "append", chunk.clone())),
        ("commit-path", with(&root, "dir/other.bin", "commit", declaration.clone())),
        ("commit-root", with(&other_root, "dir/real.bin", "commit", declaration.clone())),
        ("abort-path", with(&root, "dir/other.bin", "abort", json!({}))),
        ("abort-root", with(&other_root, "dir/real.bin", "abort", json!({}))),
    ];
    for (id, params) in &mismatched {
        let reply = device.exchange(id, "file.write", params.clone());
        refused(&reply, "INVALID_ARGUMENT");
    }
    // The append is intact: the mismatched requests changed nothing, and the
    // right declaration still publishes exactly what was appended.
    assert_eq!(append_temps(&root.join("dir")).len(), 1);
    assert!(!root.join("dir/other.bin").exists());
    assert_eq!(names(&other_root).len(), 0, "a mismatched root was written to");
    let published = writer.commit_ok(&mut device, "commit", "dir/real.bin", &append_id, b"real");
    assert_eq!(published["size"], 4);
    assert_eq!(fs::read(root.join("dir/real.bin")).unwrap(), b"real");
    // Another spelling of the same path is the same path: the target is
    // resolved before it is compared.
    let spelled = writer.begin_ok(&mut device, "begin-2", "dir/../dir/spelled.bin");
    let published = writer.commit_ok(&mut device, "commit-2", "dir/spelled.bin", &spelled, b"");
    assert_eq!(published["size"], 0);
    assert!(root.join("dir/spelled.bin").exists());
    assert_eq!(temp_files(&root.join("dir")), Vec::<OsString>::new());
    device.finish(true);
}

/// The four modes of `asset.unpack` over one data root and one name.
struct Unpacker<'a> {
    root: &'a Path,
    name: &'static str,
}

impl Unpacker<'_> {
    /// The three keys every `asset.unpack` mode shares.
    fn common(&self, mode: &str) -> Value {
        json!({"root": self.root, "name": self.name, "mode": mode})
    }

    fn begin(&self, device: &mut Process, id: &str) -> String {
        let reply = device.exchange(id, "asset.unpack", self.common("begin"));
        assert_outcome(&reply, "completed", "known", None);
        let result = &reply["result"];
        let mut keys: Vec<_> = result.as_object().unwrap().keys().collect();
        keys.sort_unstable();
        // `append_begin_result` is exactly `{append_id}`.
        assert_eq!(keys, ["append_id"], "{result}");
        result["append_id"].as_str().unwrap().to_owned()
    }

    fn append(&self, device: &mut Process, id: &str, append_id: &str, bytes: &[u8]) -> Value {
        let mut params = self.common("append");
        params["append_id"] = json!(append_id);
        params["data_b64"] = json!(STANDARD.encode(bytes));
        let reply = device.exchange(id, "asset.unpack", params);
        assert_outcome(&reply, "completed", "known", None);
        let mut keys: Vec<_> = reply["result"].as_object().unwrap().keys().collect();
        keys.sort_unstable();
        // `append_chunk_result` is exactly `{append_id, size}`.
        assert_eq!(keys, ["append_id", "size"], "{}", reply["result"]);
        reply["result"].clone()
    }

    fn commit(&self, device: &mut Process, id: &str, append_id: &str, size: usize, content_hash: &str) -> Value {
        let mut params = self.common("commit");
        params["append_id"] = json!(append_id);
        params["size"] = json!(size);
        params["content_hash"] = json!(content_hash);
        device.exchange(id, "asset.unpack", params)
    }

    fn abort(&self, device: &mut Process, id: &str, append_id: &str) -> Value {
        let mut params = self.common("abort");
        params["append_id"] = json!(append_id);
        device.exchange(id, "asset.unpack", params)
    }
}

// Step 9 of DV-52 (DV-14): `asset.unpack` by chunked append. The package
// arrives in chunks, `commit` checks the whole and only then unpacks into a
// private staging directory and publishes by one rename. The published tree
// is what one whole unpack produces — execute bits and empty directories
// included — and a commit whose digest disagrees publishes nothing.
//
// @scenario asset-chunked-landing@ae075cd7a2be20f3
#[test]
fn a_package_arriving_in_chunks_publishes_what_one_whole_unpack_publishes() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let bytes = package();
    let mut device = Process::start();
    let parent = root.join("assets/skills/example");

    // The reference: the same package through the ordinary path.
    let whole = device.exchange(
        "whole",
        "asset.unpack",
        json!({"root": root, "name": "assets/skills/example/v1", "data_b64": STANDARD.encode(&bytes)}),
    );
    assert_outcome(&whole, "completed", "known", None);
    let mut keys: Vec<_> = whole["result"].as_object().unwrap().keys().cloned().collect();
    keys.sort_unstable();
    assert_eq!(keys, ["content_hash", "path"]);
    assert_eq!(whole["result"]["content_hash"], digest(&bytes));
    let reference = PathBuf::from(whole["result"]["path"].as_str().unwrap());
    let expected = tree(&reference);
    assert_eq!(expected.len(), 3);

    // The same package in three uneven chunks.
    let chunks = chunked(&bytes, (bytes.len() + 2) / 3);
    assert_eq!(chunks.len(), 3);
    let unpacker = Unpacker { root: &root, name: "assets/skills/example/v2" };
    let append_id = unpacker.begin(&mut device, "begin");
    // The temporary file lives in the parent of `name`, so publication is one
    // rename on the same filesystem.
    assert_eq!(append_temps(&parent).len(), 1, "{:?}", names(&parent));
    let mut accumulated = 0u64;
    for (index, chunk) in chunks.iter().enumerate() {
        accumulated += chunk.len() as u64;
        let receipt = unpacker.append(&mut device, &format!("append-{index}"), &append_id, chunk);
        assert_eq!(receipt["size"], accumulated, "chunk {index}");
        assert_eq!(receipt["append_id"], append_id);
    }
    assert!(
        !root.join("assets/skills/example/v2").exists(),
        "nothing is published before commit"
    );
    // A digest that disagrees with the whole is refused before any unpacking.
    let mut wrong = digest(&bytes);
    wrong.replace_range(0..1, if wrong.starts_with('0') { "1" } else { "0" });
    file_conflict(&unpacker.commit(&mut device, "commit-wrong-hash", &append_id, bytes.len(), &wrong));
    assert!(!root.join("assets/skills/example/v2").exists());
    file_conflict(&unpacker.commit(&mut device, "commit-wrong-size", &append_id, bytes.len() - 1, &digest(&bytes)));
    assert!(!root.join("assets/skills/example/v2").exists());
    // A refused commit unpacked nothing: no staging directory was created and
    // the published neighbour is untouched. The append's own temporary file
    // is still in progress, so it is still there.
    assert!(
        names(&parent).iter().all(|name| !name.to_str().unwrap().starts_with(".staging-")),
        "{:?}",
        names(&parent)
    );
    let published_neighbours: Vec<OsString> = names(&parent)
        .into_iter()
        .filter(|name| !name.to_str().unwrap().starts_with(TEMP_PREFIX))
        .collect();
    assert_eq!(published_neighbours, ["v1"].map(OsString::from));
    assert_eq!(temp_files(&parent).len(), 1);
    assert_eq!(tree(&reference), expected);

    // The right declaration publishes, with the receipt shape the ordinary
    // unpack returns.
    let committed = unpacker.commit(&mut device, "commit", &append_id, bytes.len(), &digest(&bytes));
    assert_outcome(&committed, "completed", "known", None);
    let result = &committed["result"];
    let mut keys: Vec<_> = result.as_object().unwrap().keys().cloned().collect();
    keys.sort_unstable();
    assert_eq!(keys, ["content_hash", "path"]);
    assert_eq!(result["content_hash"], digest(&bytes));
    let landed = PathBuf::from(result["path"].as_str().unwrap());
    assert_eq!(landed, root.join("assets/skills/example/v2"));
    assert_eq!(tree(&landed), expected, "the chunked copy differs from the whole one");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(fs::metadata(landed.join("bin/run.sh")).unwrap().permissions().mode() & 0o777, 0o711);
        assert_eq!(fs::metadata(landed.join("notes/long.txt")).unwrap().permissions().mode() & 0o777, 0o600);
        assert!(landed.join("notes/empty-dir").is_dir(), "the empty directory survived");
        // The namespace above the copy is private to this account, exactly as
        // the ordinary unpack makes it: a chunked `begin` must not have created
        // it with the account's default access instead.
        let mut ancestor = landed.parent().unwrap().to_path_buf();
        while ancestor.starts_with(&root) && ancestor != root {
            assert_eq!(
                fs::metadata(&ancestor).unwrap().permissions().mode() & 0o077,
                0,
                "{} is not private",
                ancestor.strip_prefix(&root).unwrap().display()
            );
            ancestor = ancestor.parent().unwrap().to_path_buf();
        }
    }
    // No staging directory and no temporary file survive a successful commit.
    assert_eq!(temp_files(&parent), Vec::<OsString>::new(), "{:?}", names(&parent));
    assert_eq!(names(&parent), ["v1", "v2"].map(OsString::from));

    // An aborted package publishes nothing and leaves no residue.
    let third = unpacker.begin(&mut device, "begin-aborted");
    unpacker.append(&mut device, "append-aborted", &third, &chunks[0]);
    let aborted = unpacker.abort(&mut device, "abort", &third);
    assert_eq!(aborted["result"], json!({"aborted": true}));
    assert_eq!(names(&parent), ["v1", "v2"].map(OsString::from));
    assert_eq!(tree(&landed), expected, "an abort touched the published copy");
    assert_eq!(temp_files(&parent), Vec::<OsString>::new());
    device.finish(true);
}

// The two primitives share one state machine, but an append belongs to the
// primitive and the target it began with: an id is not a handle to anything
// the caller did not open.
//
// @proves DV-52
#[test]
fn an_append_id_belongs_to_one_primitive_and_one_target() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let mut device = Process::start();
    let writer = Writer { root: &root };
    let unpacker = Unpacker { root: &root, name: "assets/thing" };
    let write_id = writer.begin_ok(&mut device, "begin-write", "file.bin");
    let asset_id = unpacker.begin(&mut device, "begin-asset");
    assert_ne!(write_id, asset_id);

    // A `file.write` append is not an `asset.unpack` one, and the other way
    // round, for every mode that names the id.
    let mut as_asset = unpacker.common("append");
    as_asset["append_id"] = json!(write_id);
    as_asset["data_b64"] = json!(STANDARD.encode(b"x"));
    refused(&device.exchange("as-asset", "asset.unpack", as_asset), "INVALID_ARGUMENT");
    let mut as_write = writer.common("file.bin", "append");
    as_write["append_id"] = json!(asset_id);
    as_write["data_b64"] = json!(STANDARD.encode(b"x"));
    refused(&device.exchange("as-write", "file.write", as_write), "INVALID_ARGUMENT");
    let mut wrong_abort = unpacker.common("abort");
    wrong_abort["append_id"] = json!(write_id);
    refused(&device.exchange("abort-as-asset", "asset.unpack", wrong_abort), "INVALID_ARGUMENT");
    let mut wrong_abort = writer.common("file.bin", "abort");
    wrong_abort["append_id"] = json!(asset_id);
    refused(&device.exchange("abort-as-write", "file.write", wrong_abort), "INVALID_ARGUMENT");
    // Neither append was disturbed: both temporary files are still there.
    assert_eq!(append_temps(&root).len(), 1, "{:?}", names(&root));
    assert_eq!(append_temps(&root.join("assets")).len(), 1, "{:?}", names(&root.join("assets")));

    // Each still finishes through its own primitive. The asset append's
    // temporary file sits in the parent of its name, `assets/`, and is still
    // there because that append is still in progress.
    let published = writer.commit_ok(&mut device, "commit-write", "file.bin", &write_id, b"");
    assert_eq!(published["size"], 0);
    assert_eq!(append_temps(&root), Vec::<OsString>::new(), "{:?}", names(&root));
    assert_eq!(append_temps(&root.join("assets")).len(), 1);
    let bytes = package();
    for (index, chunk) in chunked(&bytes, 1000).into_iter().enumerate() {
        unpacker.append(&mut device, &format!("asset-append-{index}"), &asset_id, &chunk);
    }
    let committed = unpacker.commit(&mut device, "asset-commit", &asset_id, bytes.len(), &digest(&bytes));
    assert_outcome(&committed, "completed", "known", None);
    assert_eq!(append_temps(&root.join("assets")), Vec::<OsString>::new());
    assert!(root.join("assets/thing/bin/run.sh").is_file());
    device.finish(true);
}

/// The four requests of a segmented `asset.pack`: `begin` packs once into a
/// snapshot, `read` returns one range of it.
struct Packer<'a> {
    root: &'a Path,
    path: &'a str,
}

impl Packer<'_> {
    fn begin(&self, device: &mut Process, id: &str) -> Value {
        device.exchange(
            id,
            "asset.pack",
            json!({"root": self.root, "path": self.path, "mode": "begin"}),
        )
    }

    /// One range read. `length` is omitted when `None`, as the contract allows.
    fn read(&self, device: &mut Process, id: &str, append_id: &str, offset: u64, length: Option<u64>) -> Value {
        let mut params = json!({"root": self.root, "path": self.path, "mode": "read",
            "append_id": append_id, "offset": offset});
        if let Some(length) = length {
            params["length"] = json!(length);
        }
        device.exchange(id, "asset.pack", params)
    }

    /// The snapshot's release: `asset.pack`'s own `abort`, naming the id
    /// and the same `root` and `path` its `begin` took.
    fn abort(&self, device: &mut Process, id: &str, append_id: &str) -> Value {
        device.exchange(
            id,
            "asset.pack",
            json!({"root": self.root, "path": self.path, "mode": "abort", "append_id": append_id}),
        )
    }
}

/// A source tree with everything a pack preserves: a nested executable, a
/// plain file, an empty directory and a large attachment.
fn source(root: &Path) -> PathBuf {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    let source = root.join("source");
    fs::create_dir_all(source.join("bin")).unwrap();
    fs::create_dir_all(source.join("notes/empty")).unwrap();
    fs::write(source.join("MANIFEST.json"), br#"{"name":"example"}"#).unwrap();
    fs::write(source.join("bin/run.sh"), b"#!/bin/sh\nexit 0\n").unwrap();
    fs::write(source.join("notes/long.txt"), vec![b'n'; 300_000]).unwrap();
    #[cfg(unix)]
    fs::set_permissions(source.join("bin/run.sh"), fs::Permissions::from_mode(0o755)).unwrap();
    source
}

// Step 11 of DV-52: `asset.pack begin` packs the directory once into a private
// snapshot and hands back its id, length and digest. Ranges read off it
// concatenate to exactly what one whole `asset.pack` returns, and each read's
// `offset`, `next_offset` and `eof` follow the same range rules as `file.read`.
//
// @proves DV-52
#[test]
fn a_package_read_in_ranges_off_its_snapshot_is_the_whole_pack() {
    use anywhere_device_executor::local_ipc::MAX_FILE_BYTES;

    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let source = source(&root);
    let mut device = Process::start();

    // The reference: the whole encoded archive.
    let whole = device.exchange(
        "whole",
        "asset.pack",
        json!({"root": root, "path": source}),
    );
    assert_outcome(&whole, "completed", "known", None);
    let encoded = STANDARD.decode(whole["result"]["data_b64"].as_str().unwrap()).unwrap();
    assert_eq!(whole["result"]["byte_length"], encoded.len());
    assert_eq!(whole["result"]["content_hash"], digest(&encoded));
    assert!(encoded.len() > 200_000, "the fixture is large enough to need several ranges");

    // `begin` packs once: the receipt is the snapshot's id, length and digest.
    let packer = Packer { root: &root, path: source.to_str().unwrap() };
    let begun = packer.begin(&mut device, "begin");
    assert_outcome(&begun, "completed", "known", None);
    let begun = &begun["result"];
    let mut keys: Vec<_> = begun.as_object().unwrap().keys().cloned().collect();
    keys.sort_unstable();
    // `append_pack_begin_result` is exactly `{append_id, byte_length, content_hash}`.
    assert_eq!(keys, ["append_id", "byte_length", "content_hash"]);
    assert_eq!(begun["byte_length"], encoded.len());
    assert_eq!(begun["content_hash"], digest(&encoded));
    let append_id = begun["append_id"].as_str().unwrap().to_owned();
    // The snapshot is one private temporary file in the source's own directory.
    let snapshots = append_temps(&root);
    assert_eq!(snapshots.len(), 1, "{:?}", names(&root));
    assert_eq!(fs::metadata(&snapshots[0]).unwrap().len(), encoded.len() as u64);

    // The whole snapshot read back in fixed ranges: the concatenation is the
    // whole archive, byte for byte.
    let mut rebuilt = Vec::new();
    let mut offset = 0u64;
    let mut reads = 0;
    loop {
        let reply = packer.read(&mut device, &format!("read-{reads}"), &append_id, offset, Some(70_000));
        assert_outcome(&reply, "completed", "known", None);
        let result = &reply["result"];
        let mut keys: Vec<_> = result.as_object().unwrap().keys().cloned().collect();
        keys.sort_unstable();
        // `file_read_result`, inline: exactly these keys, and no content_hash.
        assert_eq!(keys, ["byte_length", "data_b64", "delivery", "eof", "next_offset", "offset", "size"]);
        assert_eq!(result["delivery"], "inline");
        let bytes = STANDARD.decode(result["data_b64"].as_str().unwrap()).unwrap();
        assert_eq!(result["offset"], offset);
        assert_eq!(result["byte_length"], bytes.len());
        assert_eq!(result["size"], encoded.len());
        let next = offset + bytes.len() as u64;
        assert_eq!(result["next_offset"], next);
        assert_eq!(result["eof"], next >= encoded.len() as u64);
        rebuilt.extend_from_slice(&bytes);
        reads += 1;
        if result["eof"] == true {
            break;
        }
        offset = next;
    }
    assert!(reads >= 3, "the archive was read in {reads} ranges");
    assert_eq!(rebuilt, encoded);
    assert_eq!(digest(&rebuilt), begun["content_hash"]);

    // Reading has no side effect: the same range reads the same bytes again,
    // in any order, and the source tree is untouched.
    let again = packer.read(&mut device, "read-again", &append_id, 1, Some(3));
    assert_eq!(
        STANDARD.decode(again["result"]["data_b64"].as_str().unwrap()).unwrap(),
        &encoded[1..4]
    );
    let last = packer.read(&mut device, "read-last", &append_id, encoded.len() as u64 - 1, Some(100));
    assert_eq!(last["result"]["byte_length"], 1);
    assert_eq!(last["result"]["eof"], true);
    assert_eq!(tree(&source).len(), 3);

    // The range rules of `file.read`, which this read shares.
    // A length past the end is clipped to the snapshot.
    let clipped = packer.read(&mut device, "read-clip", &append_id, encoded.len() as u64 - 10, Some(10_000));
    assert_eq!(clipped["result"]["byte_length"], 10);
    assert_eq!(clipped["result"]["eof"], true);
    // An omitted length reads to the end of the snapshot, capped at the read cap.
    let (cap, expect_all) = if encoded.len() <= MAX_FILE_BYTES {
        (encoded.len() as u64, true)
    } else {
        (MAX_FILE_BYTES as u64, false)
    };
    let to_end = packer.read(&mut device, "read-rest", &append_id, 0, None);
    assert_outcome(&to_end, "completed", "known", None);
    assert_eq!(to_end["result"]["byte_length"], cap);
    assert_eq!(to_end["result"]["eof"], expect_all);
    // Zero length is a legal range: nothing is returned and nothing advances.
    let zero = packer.read(&mut device, "read-zero", &append_id, 5, Some(0));
    assert_eq!(zero["result"]["byte_length"], 0);
    assert_eq!(zero["result"]["next_offset"], 5);
    assert_eq!(zero["result"]["eof"], false);
    // An offset at or past the end returns no bytes and reports the end.
    for offset in [encoded.len() as u64, encoded.len() as u64 + 100] {
        let past = packer.read(&mut device, "read-past", &append_id, offset, Some(16));
        assert_eq!(past["result"]["byte_length"], 0, "offset {offset}");
        assert_eq!(past["result"]["next_offset"], offset);
        assert_eq!(past["result"]["eof"], true);
    }
    // Bad ranges are refused before the snapshot is touched, as `file.read` refuses them.
    for (id, params) in [
        ("read-negative-offset", json!({"offset": -1})),
        ("read-negative-length", json!({"offset": 0, "length": -1})),
        ("read-fractional", json!({"offset": 1.5})),
        ("read-null-length", json!({"offset": 0, "length": null})),
    ] {
        let mut request = json!({"root": root, "path": source, "mode": "read", "append_id": append_id});
        request.as_object_mut().unwrap().extend(params.as_object().unwrap().clone());
        refused(&device.exchange(id, "asset.pack", request), "INVALID_ARGUMENT");
    }
    // An unknown snapshot, and a read naming another path than its begin,
    // are refused.
    refused(
        &packer.read(&mut device, "read-unknown", &"0".repeat(32), 0, None),
        "INVALID_ARGUMENT",
    );
    let other = device.exchange(
        "read-other-path",
        "asset.pack",
        json!({"root": root, "path": "elsewhere", "mode": "read", "append_id": append_id, "offset": 0}),
    );
    refused(&other, "INVALID_ARGUMENT");
    // A mode the primitive does not have is refused too.
    let no_such = device.exchange(
        "read-no-such-mode",
        "asset.pack",
        json!({"root": root, "path": source, "mode": "commit", "append_id": append_id, "size": 1, "content_hash": digest(b"")}),
    );
    refused(&no_such, "INVALID_ARGUMENT");
    device.finish(true);
}

// Step 12 of DV-52: a snapshot is released by an `asset.pack abort` naming
// the id, so the engine frees the source end of a transfer through the source
// device's own primitive and a source that serves `asset.pack` alone needs no
// grant of `asset.unpack`. Afterwards the snapshot's id reads as unknown. An
// abort of another primitive naming that id is refused and releases nothing:
// an entry is ended only by the request that addresses it.
//
// @proves DV-52
#[test]
fn a_pack_abort_releases_the_snapshot_and_no_other_primitive_can() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical(directory.path());
    let source = source(&root);
    let mut device = Process::start();
    let packer = Packer { root: &root, path: source.to_str().unwrap() };
    let begun = packer.begin(&mut device, "begin");
    assert_outcome(&begun, "completed", "known", None);
    let append_id = begun["result"]["append_id"].as_str().unwrap().to_owned();
    assert_eq!(append_temps(&root).len(), 1);
    let first = packer.read(&mut device, "read-1", &append_id, 0, Some(16));
    assert_outcome(&first, "completed", "known", None);

    // Another primitive's abort cannot reach the snapshot, whichever name it
    // offers: the entry is another primitive's in-flight work.
    refused(
        &device.exchange(
            "release-as-unpack",
            "asset.unpack",
            json!({"root": root, "name": "assets/anywhere", "mode": "abort", "append_id": append_id}),
        ),
        "INVALID_ARGUMENT",
    );
    let as_write = json!({"root": root, "path": "file.bin", "mode": "abort", "append_id": append_id});
    refused(&device.exchange("release-as-write", "file.write", as_write), "INVALID_ARGUMENT");
    assert_eq!(append_temps(&root).len(), 1, "a refused release removed the snapshot");
    // The snapshot is intact and still readable: the refused releases touched
    // neither its file nor its entry.
    assert_outcome(&packer.read(&mut device, "read-after-refused", &append_id, 0, Some(16)), "completed", "known", None);

    // The release: `asset.pack`'s own abort, with the snapshot's id.
    let released = packer.abort(&mut device, "release", &append_id);
    assert_outcome(&released, "completed", "known", None);
    // `append_abort_result` is exactly `{aborted: true}`.
    assert_eq!(released["result"], json!({"aborted": true}));
    assert_eq!(append_temps(&root), Vec::<PathBuf>::new(), "the snapshot file was not removed");
    // The id is gone with it: a read is refused as naming an unknown id, and
    // nothing was published by the abort.
    refused(
        &packer.read(&mut device, "read-after", &append_id, 0, Some(16)),
        "INVALID_ARGUMENT",
    );
    assert!(!root.join("assets").exists(), "an abort published something");
    assert_eq!(tree(&source).len(), 3, "the source tree is untouched");
    // Releasing again is the idempotent cleanup, not a fault.
    let again = packer.abort(&mut device, "release-again", &append_id);
    assert_eq!(again["result"], json!({"aborted": true}));
    // An abort that names another root or path than the begin did is refused,
    // as every mode is, and the snapshot it fails to reach stays.
    let second = packer.begin(&mut device, "begin-2");
    assert_outcome(&second, "completed", "known", None);
    let second = second["result"]["append_id"].as_str().unwrap().to_owned();
    let elsewhere = json!({"root": root, "path": "elsewhere", "mode": "abort", "append_id": second});
    refused(&device.exchange("release-other-path", "asset.pack", elsewhere), "INVALID_ARGUMENT");
    assert_eq!(append_temps(&root).len(), 1, "a misaddressed abort released a live snapshot");
    let released = packer.abort(&mut device, "release-2", &second);
    assert_eq!(released["result"], json!({"aborted": true}));
    assert_eq!(append_temps(&root), Vec::<PathBuf>::new());
    device.finish(true);
}
