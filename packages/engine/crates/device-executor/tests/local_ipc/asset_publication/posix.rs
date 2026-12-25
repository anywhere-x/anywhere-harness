use super::*;

/// Every regular file below `directory` with its bytes, sorted by path: what
/// "the directory was not modified" is checked against.
fn listing(directory: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    let mut pending = vec![directory.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in fs::read_dir(&next).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                pending.push(entry.path());
            } else {
                files.push((entry.path(), fs::read(entry.path()).unwrap()));
            }
        }
    }
    files.sort();
    files
}

// @scenario device-generic-directory-primitive@38d47ae436085397
// @proves DV-14
//
// Steps 1 and 2 of the story: a copy lands on any safe relative path the
// caller declares, with or without an asset prefix; a `format` member or an
// unsafe `name` is refused and publishes nothing. The same package is what
// `pack` produces, so the device has exactly one archive format.
#[test]
fn any_declared_relative_path_lands_and_the_device_knows_no_format_or_layout() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let source = root.join("source");
    let output = root.join("output");
    fs::create_dir_all(source.join("nested/empty")).unwrap();
    fs::write(source.join("nested/entry"), b"synthetic program").unwrap();
    fs::set_permissions(source.join("nested/entry"), fs::Permissions::from_mode(0o755)).unwrap();
    fs::write(source.join("MANIFEST.json"), b"caller's own manifest").unwrap();
    let mut device = Process::start();

    // `pack` knows one format. It keeps empty directories, file bytes and
    // execute bits, and a member called MANIFEST.json is an ordinary file.
    let pack = json!({"root": root, "path": source});
    let packed = device.exchange("pack", "asset.pack", pack.clone());
    assert_outcome(&packed, "completed", "known", None);
    let packed = &packed["result"];
    let mut pack_keys: Vec<_> = packed.as_object().unwrap().keys().cloned().collect();
    pack_keys.sort();
    assert_eq!(pack_keys, ["byte_length", "content_hash", "data_b64", "delivery"]);
    let bytes = STANDARD.decode(packed["data_b64"].as_str().unwrap()).unwrap();
    assert!(bytes.starts_with(MAGIC), "the archive is directory-v1");
    assert_eq!(packed["byte_length"], bytes.len());
    assert_eq!(packed["content_hash"], digest(&bytes));
    // The encoded tree in the device's own order: members sorted by path at
    // each level, every directory spelled out (the empty one has no other
    // evidence), file bytes and execute bits kept.
    let mut expected = MAGIC.to_vec();
    expected.extend(entry("MANIFEST.json", b"caller's own manifest"));
    expected.extend(dir_entry("nested"));
    expected.extend(dir_entry("nested/empty"));
    expected.extend(program("nested/entry", b"synthetic program", 0o111));
    assert_eq!(bytes, expected);

    // Step 1: a path with no asset prefix at all, and the engine's skill
    // layout. Both land, each with the package's byte digest, and the content
    // is the submitted tree: the empty directory and the execute bit kept.
    for (id, name, published) in [
        ("plain", "plain/dir/v1", output.join("plain/dir/v1")),
        ("skill", SKILL_V1, output.join(SKILL_V1)),
        ("single", "bare", output.join("bare")),
        ("deep", "a/b/c/d/e/f/g/h", output.join("a/b/c/d/e/f/g/h")),
    ] {
        let landed = device.exchange(id, "asset.unpack", json!({
            "root": output, "name": name, "data_b64": packed["data_b64"],
        }));
        assert_outcome(&landed, "completed", "known", None);
        let result = &landed["result"];
        let mut unpack_keys: Vec<_> = result.as_object().unwrap().keys().cloned().collect();
        unpack_keys.sort();
        assert_eq!(unpack_keys, ["content_hash", "path"]);
        assert_eq!(Path::new(result["path"].as_str().unwrap()), published);
        assert_eq!(result["content_hash"], packed["content_hash"]);
        assert!(names(&published.join("nested/empty")).is_empty());
        assert_eq!(fs::read(published.join("nested/entry")).unwrap(), b"synthetic program");
        assert_eq!(
            fs::metadata(published.join("nested/entry")).unwrap().permissions().mode() & 0o777,
            0o711
        );
        assert_eq!(
            fs::metadata(published.join("MANIFEST.json")).unwrap().permissions().mode() & 0o111,
            0
        );
        assert_eq!(
            fs::metadata(&published).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
    // The device added nothing of its own beside the declared paths.
    assert_eq!(names(&output), ["a", "assets", "bare", "plain"].map(OsString::from));

    // The archive root is implicit, so an archive with no member is an empty
    // directory: that is what a caller submits to publish an empty tree.
    let empty = device.exchange("empty", "asset.unpack", json!({
        "root": output, "name": "plain/empty/v1", "data_b64": STANDARD.encode(archive(&[])),
    }));
    assert_outcome(&empty, "completed", "known", None);
    assert_eq!(Path::new(empty["result"]["path"].as_str().unwrap()), output.join("plain/empty/v1"));
    assert!(names(&output.join("plain/empty/v1")).is_empty());

    // Step 2: a `format` member is not part of either primitive any more,
    // and an unsafe `name` is refused. Each leaves the tree as it was.
    let before = listing(&output);
    let empty_package = STANDARD.encode(archive(&[]));
    for (id, operation, params) in [
        ("pack-format", "asset.pack", json!({"root": root, "path": source, "format": "mcp-directory-v1"})),
        ("pack-format-skill", "asset.pack", json!({"root": root, "path": source, "format": "skill-v1"})),
        ("unpack-format", "asset.unpack", json!({
            "root": output, "name": "plain/dir/v2", "data_b64": packed["data_b64"],
            "format": "mcp-directory-v1",
        })),
        ("empty-name", "asset.unpack", json!({"root": output, "name": "", "data_b64": empty_package})),
        ("escape", "asset.unpack", json!({"root": output, "name": "../" , "data_b64": empty_package})),
        ("escape-inner", "asset.unpack", json!({"root": output, "name": "plain/../dir/v2", "data_b64": empty_package})),
        ("escape-deep", "asset.unpack", json!({"root": output, "name": "a/../../outside/v1", "data_b64": empty_package})),
        ("dot", "asset.unpack", json!({"root": output, "name": "./plain/dir/v2", "data_b64": empty_package})),
        ("empty-segment", "asset.unpack", json!({"root": output, "name": "plain//dir/v2", "data_b64": empty_package})),
        ("trailing-separator", "asset.unpack", json!({"root": output, "name": "plain/dir/v2/", "data_b64": empty_package})),
        ("backslash", "asset.unpack", json!({"root": output, "name": "plain\\dir\\v2", "data_b64": empty_package})),
        ("colon", "asset.unpack", json!({"root": output, "name": "plain/dir:v2", "data_b64": empty_package})),
        ("nul", "asset.unpack", json!({"root": output, "name": "plain/dir/\0v2", "data_b64": empty_package})),
    ] {
        let refused = device.exchange(id, operation, params);
        assert_outcome(&refused, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    }
    assert_eq!(listing(&output), before);
    assert_eq!(names(&output.join("plain/dir")), [OsString::from("v1")]);

    // A source directory that is a symbolic link is refused by `pack`: the
    // link is followed by nothing, so the archive never claims a tree the
    // caller did not name.
    symlink(&source, root.join("alias")).unwrap();
    assert_outcome(
        &device.exchange("pack-alias", "asset.pack", json!({"root": root, "path": root.join("alias")})),
        "rejected", "not_executed", Some("INVALID_ARGUMENT"),
    );
    symlink(source.join("nested/entry"), source.join("link")).unwrap();
    assert_outcome(
        &device.exchange("pack-link", "asset.pack", pack),
        "rejected", "not_executed", Some("INVALID_ARGUMENT"),
    );
    device.finish(true);
}

#[test]
fn an_occupied_destination_is_never_reused_modified_or_renamed_over() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let output = root.join("output");
    let mut device = Process::start();
    let package = STANDARD.encode(archive(&[("program", b"synthetic program")]));
    let landed = device.exchange("unpack", "asset.unpack", json!({
        "root": output, "name": "assets/mcp/fixture/v2", "data_b64": package,
    }));
    assert_outcome(&landed, "completed", "known", None);
    let published = output.join("assets/mcp/fixture/v2");
    assert_eq!(Path::new(landed["result"]["path"].as_str().unwrap()), published);
    assert_eq!(landed["result"]["content_hash"], digest(&STANDARD.decode(&package).unwrap()));
    let before = listing(&published);

    // A malformed package for an already published path is refused, and the
    // existing directory is left exactly as it was.
    let mut truncated = STANDARD.decode(&package).unwrap();
    truncated.pop();
    assert_outcome(
        &device.exchange("truncated", "asset.unpack", json!({
            "root": output, "name": "assets/mcp/fixture/v2",
            "data_b64": STANDARD.encode(truncated),
        })),
        "rejected", "not_executed", Some("INVALID_ARGUMENT"),
    );
    assert_eq!(listing(&published), before);
    assert_eq!(names(&output.join("assets/mcp/fixture")), [OsString::from("v2")]);

    // Publishing the same path again reuses the directory that already
    // exists: same path, nothing rewritten, no second copy, no staging left.
    let again = device.exchange("again", "asset.unpack", json!({
        "root": output, "name": "assets/mcp/fixture/v2", "data_b64": package,
    }));
    assert_outcome(&again, "completed", "known", None);
    assert_eq!(again["result"]["path"], landed["result"]["path"]);
    assert_eq!(again["result"]["content_hash"], landed["result"]["content_hash"]);
    assert_eq!(listing(&published), before);
    assert_eq!(names(&output.join("assets/mcp/fixture")), [OsString::from("v2")]);

    // A reused destination is never modified: a different package submitted
    // for the same path is not written over the directory that is there.
    // (Same path means same content is the producer's obligation, DV-14; the
    // device does not compare content and does not fall back.)
    let changed = STANDARD.encode(archive(&[("program", b"another program")]));
    let reused = device.exchange("reuse", "asset.unpack", json!({
        "root": output, "name": "assets/mcp/fixture/v2", "data_b64": changed,
    }));
    assert_outcome(&reused, "completed", "known", None);
    assert_eq!(reused["result"]["path"], landed["result"]["path"]);
    // The receipt still reports the hash of the bytes submitted this time.
    assert_eq!(reused["result"]["content_hash"], digest(&STANDARD.decode(&changed).unwrap()));
    assert_eq!(listing(&published), before);
    assert_eq!(names(&output.join("assets/mcp/fixture")), [OsString::from("v2")]);

    // A destination that exists but is not a complete copy this account
    // published is never reused and never renamed over. A regular file or a
    // symbolic link in the way is "not a directory"; a directory open to
    // other accounts is not this device's copy. The occupant is untouched
    // and no staging directory is left behind.
    let stray_file = output.join("assets/mcp/stray-file");
    fs::create_dir_all(&stray_file).unwrap();
    fs::write(stray_file.join("v5"), b"occupant").unwrap();
    let refused = device.exchange("occupied-file", "asset.unpack", json!({
        "root": output, "name": "assets/mcp/stray-file/v5", "data_b64": package,
    }));
    assert_outcome(&refused, "failed", "not_executed", Some("NOT_A_DIRECTORY"));
    assert_eq!(fs::read(stray_file.join("v5")).unwrap(), b"occupant");
    assert_eq!(names(&stray_file), [OsString::from("v5")]);

    let stray_link = output.join("assets/mcp/stray-link");
    fs::create_dir_all(&stray_link).unwrap();
    symlink(&published, stray_link.join("v5")).unwrap();
    let refused = device.exchange("occupied-link", "asset.unpack", json!({
        "root": output, "name": "assets/mcp/stray-link/v5", "data_b64": package,
    }));
    assert_outcome(&refused, "failed", "not_executed", Some("NOT_A_DIRECTORY"));
    assert!(fs::symlink_metadata(stray_link.join("v5")).unwrap().file_type().is_symlink());
    assert_eq!(listing(&published), before);

    let stray_open = output.join("assets/mcp/stray-open");
    fs::create_dir_all(stray_open.join("v5")).unwrap();
    fs::set_permissions(stray_open.join("v5"), fs::Permissions::from_mode(0o755)).unwrap();
    fs::write(stray_open.join("v5/occupant"), b"kept").unwrap();
    let refused = device.exchange("occupied-open", "asset.unpack", json!({
        "root": output, "name": "assets/mcp/stray-open/v5", "data_b64": package,
    }));
    assert_outcome(&refused, "failed", "not_executed", Some("PERMISSION_DENIED"));
    assert_eq!(names(&stray_open.join("v5")), [OsString::from("occupant")]);
    assert_eq!(fs::read(stray_open.join("v5/occupant")).unwrap(), b"kept");
    for parent in [&stray_file, &stray_link, &stray_open] {
        assert_eq!(names(parent).len(), 1, "no staging left in {}", parent.display());
    }
    device.finish(true);
}

// @scenario asset-write-interruption-preserves-copies@3d845f05a6e4587a
#[test]
fn interrupted_asset_writes_preserve_the_old_copy_and_allow_a_retry() {
    use std::{
        io::Read,
        os::unix::process::ExitStatusExt,
        process::{Command, Stdio},
        time::{Duration, Instant},
    };

    use crate::{device_binary, request};

    fn limited_device(signal_action: &str) -> Process {
        let device = device_binary();
        let mut command = Command::new("/bin/sh");
        // Limit only the disposable Device process. The kernel returns a write
        // error when it ignores SIGXFSZ and terminates it with the default action.
        command
            .args([
                "-c",
                "ulimit -c 0 && ulimit -f 64 && trap \"$1\" XFSZ && shift && exec \"$@\"",
                "asset-write-fixture",
                signal_action,
                device.to_str().expect("Unicode Device path"),
                "local-ipc",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        Process::from_command(command)
    }

    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let namespace = skill_root(&root);
    let note = vec![b'n'; 256 * 1024];
    let update = skill_package("assets/skills/example/v2", b"updated", "example.txt", &note);
    let params = |bytes: &[u8]| {
        json!({"root":root,"name":"assets/skills/example/v2","data_b64":STANDARD.encode(bytes)})
    };
    let mut device = Process::start();
    let original = skill_package(SKILL_V1, b"original", "example.txt", b"original note");
    let first = device.exchange("first", "asset.unpack", json!({
        "root":root,"name":SKILL_V1,"data_b64":STANDARD.encode(original),
    }));
    assert_outcome(&first, "completed", "known", None);
    let old_path = PathBuf::from(first["result"]["path"].as_str().unwrap());
    assert_eq!(old_path, namespace.join("v1"));
    let old_name = old_path.file_name().unwrap().to_owned();
    let old_manifest = read_copy(&old_path, b"original", b"original note");
    device.finish(true);

    // Members are written in path order, so the manifest comes first and the
    // large note last: the limit is reached while the note is being written.
    let mut can_report = limited_device("");
    let failed = can_report.exchange("write-error", "asset.unpack", params(&update));
    assert_outcome(
        &failed,
        "failed",
        "not_executed",
        Some("DEVICE_UNAVAILABLE"),
    );
    assert_eq!(names(&namespace), [old_name.clone()]);
    assert_eq!(
        read_copy(&old_path, b"original", b"original note"),
        old_manifest
    );
    can_report.finish(true);

    let mut dies_mid_write = limited_device("-");
    let message = request(
        dies_mid_write.ready["runtime_instance_id"]
            .as_str()
            .unwrap(),
        "interrupted-write",
        "asset.unpack",
        params(&update),
    );
    let deadline = Instant::now() + Duration::from_secs(40);
    dies_mid_write.send_raw(&serde_json::to_vec(&message).unwrap());
    let interrupted = loop {
        if let Some(status) = dies_mid_write.child.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "Device did not terminate on a write beyond its limit"
        );
        thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(
        interrupted.signal(),
        Some(rustix::process::Signal::XFSZ.as_raw())
    );
    assert_eq!(dies_mid_write.output.read(&mut [0_u8]).unwrap(), 0);
    // The write can return EFBIG and start cleaning up while the kernel
    // delivers SIGXFSZ. Only the final publication paths are deterministic.
    let interrupted_entries = names(&namespace);
    assert!(interrupted_entries.contains(&old_name));
    assert!(interrupted_entries.len() <= 2);
    for name in interrupted_entries.iter().filter(|name| *name != &old_name) {
        assert!(name.to_str().unwrap().starts_with(".staging-"));
        assert!(namespace.join(name).is_dir());
    }
    assert_eq!(
        read_copy(&old_path, b"original", b"original note"),
        old_manifest
    );

    // The retry publishes onto the path the package declared.
    let mut recovered = Process::start();
    let retry = recovered.exchange("retry", "asset.unpack", params(&update));
    assert_outcome(&retry, "completed", "known", None);
    let new_path = Path::new(retry["result"]["path"].as_str().unwrap());
    assert_eq!(new_path, namespace.join("v2"));
    assert_ne!(new_path, old_path);
    read_copy_with_note(new_path, "assets/skills/example/v2", b"updated", "example.txt", &note);
    assert_eq!(
        read_copy(&old_path, b"original", b"original note"),
        old_manifest
    );
    let mut expected = interrupted_entries;
    expected.push(OsString::from("v2"));
    expected.sort();
    assert_eq!(names(&namespace), expected);
    recovered.finish(true);
}
