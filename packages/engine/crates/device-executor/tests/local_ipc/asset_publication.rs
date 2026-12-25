use std::{
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    sync::Barrier,
    thread,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{Process, assert_outcome};

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[path = "asset_publication/posix.rs"]
mod posix;

fn canonical_work_root(path: &Path) -> PathBuf {
    let canonical = fs::canonicalize(path).unwrap();
    // The Device reports normal DOS paths, not extended Win32 spellings.
    #[cfg(windows)]
    let canonical = PathBuf::from(canonical.to_str().unwrap().strip_prefix(r"\\?\").unwrap());
    canonical
}

// The caller declares the complete relative path a copy is published to. The
// device only checks that it is a safe relative path (DV-14); the two shapes
// below are the engine's business layout, not the device's.
const SKILL: &str = "assets/skills/example";
const SKILL_V1: &str = "assets/skills/example/v1";
// The archive header of `directory-v1` (DV-14).
const MAGIC: &[u8] = b"DIRV\x01";

fn skill_root(root: &Path) -> PathBuf {
    root.join(SKILL)
}

/// One regular-file member of a `directory-v1` archive.
fn entry(label: &str, content: &[u8]) -> Vec<u8> {
    let mut bytes = vec![1];
    bytes.extend_from_slice(&0_u16.to_le_bytes());
    bytes.extend_from_slice(&u32::try_from(label.len()).unwrap().to_le_bytes());
    bytes.extend_from_slice(label.as_bytes());
    bytes.extend_from_slice(&u64::try_from(content.len()).unwrap().to_le_bytes());
    bytes.extend_from_slice(content);
    bytes
}

/// One directory member of a `directory-v1` archive. Every descendant
/// directory has its own entry, including an empty one.
fn dir_entry(label: &str) -> Vec<u8> {
    member(label, &[0; 0], 0, 0)
}

/// One archive member: `kind` is 0 for a directory and 1 for a regular file,
/// `executable` the Unix execute bits it carries.
fn member(label: &str, content: &[u8], kind: u8, executable: u16) -> Vec<u8> {
    let mut bytes = vec![kind];
    bytes.extend_from_slice(&executable.to_le_bytes());
    bytes.extend_from_slice(&u32::try_from(label.len()).unwrap().to_le_bytes());
    bytes.extend_from_slice(label.as_bytes());
    bytes.extend_from_slice(&u64::try_from(content.len()).unwrap().to_le_bytes());
    bytes.extend_from_slice(content);
    bytes
}

/// A `directory-v1` archive holding the given regular files. Each file's
/// ancestor directories are implied by its path, as a pack of the same tree
/// would spell them out explicitly.
fn archive(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut bytes = MAGIC.to_vec();
    for (label, content) in entries {
        bytes.extend(entry(label, content));
    }
    bytes
}

/// An executable regular-file member: the execute bits a program carries.
fn program(label: &str, content: &[u8], executable: u16) -> Vec<u8> {
    let mut bytes = entry(label, content);
    bytes[1..3].copy_from_slice(&executable.to_le_bytes());
    bytes
}

/// A directory member that claims a nonzero content length.
fn directory_with_size(label: &str, size: u64) -> Vec<u8> {
    let mut bytes = dir_entry(label);
    let start = 1 + 2 + 4 + label.len();
    bytes[start..start + 8].copy_from_slice(&size.to_le_bytes());
    bytes
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// The manifest the engine puts into a package as an ordinary member. The
/// device does not generate, reserve or read it (DV-14).
fn manifest(name: &str, attachment: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "name": name,
        "entries": ["SKILL.md", format!("notes/{attachment}")],
    }))
    .unwrap()
}

/// A skill package whose body, attachment name and manifest name are given.
fn skill_package(name: &str, body: &[u8], attachment: &str, content: &[u8]) -> Vec<u8> {
    archive(&[
        ("MANIFEST.json", &manifest(name, attachment)),
        ("SKILL.md", body),
        (&format!("notes/{attachment}"), content),
    ])
}

fn names(directory: &Path) -> Vec<OsString> {
    let mut entries: Vec<_> = fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    entries.sort();
    entries
}

fn read_copy(path: &Path, body: &[u8], attachment: &[u8]) -> Vec<u8> {
    read_copy_with_note(path, SKILL_V1, body, "example.txt", attachment)
}

/// Reads one published copy back and hands its manifest bytes, so a later
/// read can prove the copy was not rewritten.
fn read_copy_with_note(
    path: &Path,
    name: &str,
    body: &[u8],
    note: &str,
    attachment: &[u8],
) -> Vec<u8> {
    assert_eq!(
        names(path),
        ["MANIFEST.json", "SKILL.md", "notes"].map(OsString::from),
    );
    assert_eq!(names(&path.join("notes")), [OsString::from(note)]);
    assert_eq!(fs::read(path.join("SKILL.md")).unwrap(), body);
    let note_path = format!("notes/{note}");
    assert_eq!(fs::read(path.join(&note_path)).unwrap(), attachment);
    let manifest = fs::read(path.join("MANIFEST.json")).unwrap();
    let decoded: Value = serde_json::from_slice(&manifest).unwrap();
    assert_eq!(decoded["name"], name);
    assert_eq!(decoded["entries"], json!(["SKILL.md", note_path]));
    manifest
}

// @scenario asset-atomic-publication@6931a13754117011
// @scenario asset-invalid-archive-preserves-copies@e4ba690a5ddf5beb
#[test]
fn invalid_asset_archives_preserve_existing_copies_and_allow_later_publication() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical_work_root(directory.path());
    let namespace = skill_root(&root);
    let mut device = Process::start();
    let unpack = |device: &mut Process, id: &str, name: &str, data: &[u8]| {
        device.exchange(
            id,
            "asset.unpack",
            json!({"root": root, "name": name, "data_b64": STANDARD.encode(data)}),
        )
    };
    let original = skill_package(SKILL_V1, b"original", "example.txt", b"first");
    let landed = unpack(&mut device, "original", SKILL_V1, &original);
    assert_outcome(&landed, "completed", "known", None);
    assert_eq!(Path::new(landed["result"]["path"].as_str().unwrap()), namespace.join("v1"));
    assert_eq!(landed["result"]["content_hash"], digest(&original));
    let old_path = Path::new(landed["result"]["path"].as_str().unwrap());
    let original_manifest = read_copy(old_path, b"original", b"first");
    assert_eq!(names(&namespace), [OsString::from("v1")]);

    let mut truncated = original.clone();
    truncated.pop().unwrap();
    for (id, malformed) in [
        ("truncated", truncated.clone()),
        ("outside", archive(&[("../escape", b"outside")])),
        ("absolute", archive(&[("/escape", b"outside")])),
        (
            "duplicate",
            archive(&[("SKILL.md", b"one"), ("SKILL.md", b"two")]),
        ),
        (
            "file-then-tree",
            archive(&[("notes", b"file"), ("notes/example.txt", b"child")]),
        ),
        (
            "tree-then-file",
            archive(&[("notes/example.txt", b"child"), ("notes", b"file")]),
        ),
        (
            "duplicate-directory",
            archive(&[("notes", b""), ("notes", b"")]),
        ),
    ] {
        let refused = unpack(&mut device, id, SKILL_V1, &malformed);
        assert_outcome(
            &refused,
            "rejected",
            "not_executed",
            Some("INVALID_ARGUMENT"),
        );
        assert_eq!(names(&namespace), [OsString::from("v1")], "{id}");
        assert_eq!(
            read_copy(old_path, b"original", b"first"),
            original_manifest,
            "{id}"
        );
    }
    // An archive whose magic is not `directory-v1` is not a package at all:
    // the retired `mcp-directory-v1` header is refused like any other bytes.
    let mut retired = original.clone();
    retired[..5].copy_from_slice(b"MCPD\x01");
    let refused = unpack(&mut device, "retired-magic", SKILL_V1, &retired);
    assert_outcome(&refused, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    assert_eq!(read_copy(old_path, b"original", b"first"), original_manifest);
    // A member whose kind is neither directory nor regular file, a regular
    // file carrying bits other than the execute bits, and a directory that
    // claims content: none of them is a `directory-v1` member.
    for (id, member) in [
        ("unknown-kind", {
            let mut member = entry("link", b"target");
            member[0] = 2;
            member
        }),
        ("execute-bits-overflow", program("SKILL.md", b"body", 0o644)),
        ("directory-with-content", directory_with_size("notes", 1)),
    ] {
        let refused = unpack(&mut device, id, SKILL_V1, &[MAGIC, &member].concat());
        assert_outcome(&refused, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
        assert_eq!(names(&namespace), [OsString::from("v1")], "{id}");
        assert_eq!(read_copy(old_path, b"original", b"first"), original_manifest, "{id}");
    }
    // A member placed below a regular file is a file/directory conflict.
    let below_file = [entry("notes", b"file"), entry("notes/child", b"child")].concat();
    let refused = unpack(&mut device, "below-file", SKILL_V1, &[MAGIC, &below_file].concat());
    assert_outcome(&refused, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    assert_eq!(names(&namespace), [OsString::from("v1")]);

    // A refused request never created the path it named.
    let refused_target = unpack(&mut device, "refused-target", "assets/skills/example/v2", &truncated);
    assert_outcome(&refused_target, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    assert_eq!(names(&namespace), [OsString::from("v1")]);

    // The same path again is the same copy: it is handed back unchanged, not
    // republished and not rewritten.
    let again = unpack(&mut device, "same-again", SKILL_V1, &original);
    assert_outcome(&again, "completed", "known", None);
    assert_eq!(again["result"]["path"], landed["result"]["path"]);
    assert_eq!(read_copy(old_path, b"original", b"first"), original_manifest);
    assert_eq!(names(&namespace), [OsString::from("v1")]);

    // A new path publishes its own complete copy; the old one stays.
    let updated = skill_package("assets/skills/example/v2", b"updated", "example.txt", b"second");
    let landed_again = unpack(&mut device, "new-version", "assets/skills/example/v2", &updated);
    assert_outcome(&landed_again, "completed", "known", None);
    let new_path = Path::new(landed_again["result"]["path"].as_str().unwrap());
    assert_eq!(new_path, namespace.join("v2"));
    assert_ne!(old_path, new_path);
    assert_eq!(landed_again["result"]["content_hash"], digest(&updated));
    read_copy_with_note(new_path, "assets/skills/example/v2", b"updated", "example.txt", b"second");
    assert_eq!(
        read_copy(old_path, b"original", b"first"),
        original_manifest
    );
    assert_eq!(names(&namespace), ["v1", "v2"].map(OsString::from));
    // A malformed package for a path that is already published is refused
    // and the published copy is not touched.
    let refused_again = unpack(&mut device, "refused-after", SKILL_V1, &truncated);
    assert_outcome(&refused_again, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    assert_eq!(names(&namespace), ["v1", "v2"].map(OsString::from));
    assert_eq!(read_copy(old_path, b"original", b"first"), original_manifest);
    device.finish(true);
}

// @scenario asset-concurrent-independent-copies@0e4960f6c4abf615
#[test]
fn independent_devices_publish_complete_copies_of_the_same_asset_concurrently() {
    let directory = tempfile::tempdir().unwrap();
    let root = canonical_work_root(directory.path());
    let namespace = skill_root(&root);
    let mut left = Process::start();
    let mut right = Process::start();
    assert_ne!(left.child.id(), right.child.id());
    assert_ne!(
        left.ready["runtime_instance_id"],
        right.ready["runtime_instance_id"]
    );

    let params = |version: &'static str, (body, note, attachment): (&[u8], &str, &[u8])| {
        let bytes = skill_package(&format!("assets/skills/example/{version}"), body, note, attachment);
        json!({
            "root": root, "name": format!("assets/skills/example/{version}"),
            "data_b64": STANDARD.encode(&bytes),
        })
    };
    // The data root already holds a complete copy of version `v1`.
    let original = (b"original".as_slice(), "kept.txt", b"first".as_slice());
    let reply = left.exchange("original", "asset.unpack", params("v1", original));
    assert_outcome(&reply, "completed", "known", None);
    let original_path = PathBuf::from(reply["result"]["path"].as_str().unwrap());
    assert_eq!(original_path, namespace.join("v1"));
    let original_manifest =
        read_copy_with_note(&original_path, "assets/skills/example/v1", original.0, original.1, original.2);
    let mut copies = vec![("v1", original_path, original, original_manifest)];

    let shared_note = vec![b's'; 256 * 1024];
    let left_note = vec![b'l'; 256 * 1024];
    let right_note = vec![b'r'; 256 * 1024];
    let same = (b"same".as_slice(), "shared.txt", shared_note.as_slice());
    let different = [
        (b"left".as_slice(), "left.txt", left_note.as_slice()),
        (b"right".as_slice(), "right.txt", right_note.as_slice()),
    ];

    // Round one: both processes publish byte-identical packages onto the
    // same path `v2`. Round two: `v3` and `v4`, each its own content.
    let rounds: [((&str, _, _), (&str, _, _)); 2] = [
        (("v2", same, "shared.txt"), ("v2", same, "shared.txt")),
        (("v3", different[0], "left.txt"), ("v4", different[1], "right.txt")),
    ];
    for (round_number, round) in rounds.into_iter().enumerate() {
        let start = Barrier::new(2);
        let publishers = [
            (&mut left, round.0, "left"),
            (&mut right, round.1, "right"),
        ]
        .map(|(device, (version, content, _), side)| {
            let name = format!("assets/skills/example/{version}");
            (
                device,
                version,
                name,
                content,
                format!("round-{round_number}-{side}"),
                params(version, content),
            )
        });
        let published = thread::scope(|scope| {
            let start = &start;
            let namespace = &namespace;
            publishers
                .map(|(device, version, name, content, request_id, params)| {
                    scope.spawn(move || {
                        start.wait();
                        let reply = device.exchange(&request_id, "asset.unpack", params);
                        assert_outcome(&reply, "completed", "known", None);
                        let path = PathBuf::from(reply["result"]["path"].as_str().unwrap());
                        assert_eq!(path, namespace.join(version));
                        let manifest =
                            read_copy_with_note(&path, &name, content.0, content.1, content.2);
                        (version, path, content, manifest)
                    })
                })
                .map(|job| job.join().unwrap())
        });
        copies.extend(published);

        // Every copy read back is what its own request submitted, and the
        // earlier ones are byte-for-byte unchanged. (Both racers of round one
        // are `v2`; each already asserted its path is `namespace/v2`, so they
        // were handed one and the same directory.)
        let mut expected = Vec::new();
        for (version, path, (body, note, attachment), manifest) in &copies {
            let name = format!("assets/skills/example/{version}");
            assert_eq!(&read_copy_with_note(path, &name, body, note, attachment), manifest);
            expected.push(OsString::from(version));
        }
        expected.sort();
        expected.dedup();
        assert_eq!(names(&namespace), expected);
        // No staging directory was left behind by a completed request.
        for name in names(&namespace) {
            assert!(!name.to_str().unwrap().starts_with(".staging-"), "{name:?}");
        }
    }
    // Exactly one directory per version: the two concurrent `v2` requests
    // produced one copy, and `v3` and `v4` are their own.
    assert_eq!(
        names(&namespace),
        ["v1", "v2", "v3", "v4"].map(OsString::from)
    );
    left.finish(true);
    right.finish(true);
}
