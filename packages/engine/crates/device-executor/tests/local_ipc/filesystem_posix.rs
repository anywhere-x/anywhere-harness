use super::*;

// @scenario device-protected-edit@1b41637b709ecc4e
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn root_resolves_paths_under_the_actual_os_account() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let temp = tempfile::tempdir().unwrap();
    let parent = fs::canonicalize(temp.path()).unwrap();
    let base = parent.join("base");
    let sibling = parent.join("sibling");
    fs::create_dir(&base).unwrap();
    fs::create_dir(&sibling).unwrap();
    let target = sibling.join("fixture.bin");
    fs::write(&target, [0x00, 0x01, 0xff]).unwrap();
    symlink(&sibling, base.join("alias")).unwrap();
    let mut device = Process::start();
    let mut other_device = Process::start();
    for path in [
        target.to_str().unwrap(),
        "../sibling/fixture.bin",
        "alias/fixture.bin",
    ] {
        let read = device.exchange(
            "read",
            "file.read",
            json!({"root":base, "path":path, "offset":0}),
        );
        assert_outcome(&read, "completed", "known", None);
        assert_eq!(read["result"]["data_b64"], "AAH/");
        let stat = device.exchange("stat", "file.stat", json!({"root":base,"path":path}));
        assert_eq!(stat["result"]["resolved_path"], json!(target));
    }
    let invalid_root = device.exchange(
        "root",
        "file.stat",
        json!({"root":"relative","path":target}),
    );
    assert_outcome(
        &invalid_root,
        "rejected",
        "not_executed",
        Some("INVALID_ARGUMENT"),
    );

    let first = device.exchange(
        "overwrite-first",
        "file.write",
        write_params(&base, "../sibling/fixture.bin", "gABh"),
    );
    assert_outcome(&first, "completed", "known", None);
    assert_eq!(fs::read(&target).unwrap(), [0x80, 0x00, b'a']);
    let second = other_device.exchange(
        "overwrite-second",
        "file.write",
        write_params(&base, target.to_str().unwrap(), "YgD+"),
    );
    assert_outcome(&second, "completed", "known", None);
    let read = device.exchange(
        "read-after",
        "file.read",
        json!({"root":base,"path":"alias/fixture.bin","offset":0}),
    );
    assert_eq!(read["result"]["data_b64"], "YgD+");
    assert_eq!(fs::read(&target).unwrap(), [b'b', 0x00, 0xfe]);

    // The privileged account can bypass mode checks. The requested macOS
    // evidence uses an ordinary account and exercises both rejection paths.
    if rustix::process::geteuid().as_raw() != 0 {
        fs::set_permissions(&target, fs::Permissions::from_mode(0o000)).unwrap();
        let read = device.exchange(
            "os-read-denied",
            "file.read",
            json!({"root":base,"path":target,"offset":0}),
        );
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).unwrap();
        assert_outcome(&read, "failed", "not_executed", Some("PERMISSION_DENIED"));
        fs::set_permissions(&sibling, fs::Permissions::from_mode(0o500)).unwrap();
        let write = device.exchange(
            "os-write-denied",
            "file.write",
            write_params(&base, "../sibling/forbidden.bin", "eA=="),
        );
        fs::set_permissions(&sibling, fs::Permissions::from_mode(0o700)).unwrap();
        assert_outcome(&write, "failed", "not_executed", Some("PERMISSION_DENIED"));
        assert!(!sibling.join("forbidden.bin").exists());
    }
    device.finish(true);
    other_device.finish(true);
}

#[cfg(unix)]
#[test]
fn ordinary_overwrite_resolves_leaf_links_and_exclusive_create_preserves_them() {
    use std::os::unix::fs::symlink;

    let fixture = tempfile::tempdir().unwrap();
    let parent = fs::canonicalize(fixture.path()).unwrap();
    let root = parent.join("base");
    fs::create_dir(&root).unwrap();
    let target = parent.join("target.bin");
    fs::write(&target, b"original").unwrap();
    let live = root.join("live");
    let dangling = root.join("dangling");
    symlink("../target.bin", &live).unwrap();
    symlink("../missing.bin", &dangling).unwrap();
    let mut device = Process::start();
    let overwritten = device.exchange(
        "write-link",
        "file.write",
        write_params(&root, "live", "eA=="),
    );
    assert_outcome(&overwritten, "completed", "known", None);
    assert_eq!(fs::read(&target).unwrap(), b"x");
    assert_eq!(fs::read_link(&live).unwrap(), Path::new("../target.bin"));
    for (path, original) in [("live", "../target.bin"), ("dangling", "../missing.bin")] {
        let mut params = write_params(&root, path, "eQ==");
        params["create_new"] = json!(true);
        let reply = device.exchange(path, "file.write", params);
        assert_outcome(&reply, "failed", "not_executed", Some("FILE_CONFLICT"));
        assert_eq!(fs::read_link(root.join(path)).unwrap(), Path::new(original));
    }
    assert_eq!(fs::read(&target).unwrap(), b"x");
    assert!(!parent.join("missing.bin").exists());

    let missing = parent.join("missing.bin");
    let stat = |path| json!({"root":root,"path":path});
    let before = device.exchange("stat-dangling", "file.stat", stat("dangling"));
    assert_eq!(
        before["result"],
        json!({"exists":false,"resolved_path":missing})
    );
    let published = device.exchange(
        "write-dangling",
        "file.write",
        write_params(&root, "dangling", "eg=="),
    );
    assert_outcome(&published, "completed", "known", None);
    assert_eq!(fs::read(&missing).unwrap(), b"z");
    let after = device.exchange("stat-referent", "file.stat", stat("dangling"));
    assert_eq!(after["result"]["resolved_path"], json!(missing));
    assert_eq!(after["result"]["exists"], true);
    assert_eq!(
        fs::read_link(&dangling).unwrap(),
        Path::new("../missing.bin")
    );

    symlink("../absent-parent", root.join("indirect")).unwrap();
    let through_parent = parent.join("absent-parent/nested/file");
    let before = device.exchange("stat-indirect", "file.stat", stat("indirect/nested/file"));
    assert_eq!(
        before["result"],
        json!({"exists":false,"resolved_path":through_parent})
    );
    let write = device.exchange(
        "write-indirect",
        "file.write",
        write_params(&root, "indirect/nested/file", "eA=="),
    );
    assert_outcome(&write, "completed", "known", None);
    assert_eq!(fs::read(through_parent).unwrap(), b"x");

    symlink("loop-b", root.join("loop-a")).unwrap();
    symlink("loop-a", root.join("loop-b")).unwrap();
    let loop_stat = device.exchange("stat-loop", "file.stat", stat("loop-a"));
    assert_outcome(
        &loop_stat,
        "failed",
        "not_executed",
        Some("INVALID_ARGUMENT"),
    );
    let loop_write = device.exchange(
        "write-loop",
        "file.write",
        write_params(&root, "loop-a", "eA=="),
    );
    assert_outcome(
        &loop_write,
        "failed",
        "not_executed",
        Some("INVALID_ARGUMENT"),
    );
    device.finish(true);
}

#[cfg(unix)]
#[test]
fn ordinary_paths_follow_the_real_link_parent_and_do_not_skip_a_missing_ancestor() {
    use std::os::unix::fs::symlink;

    let fixture = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(fixture.path()).unwrap();
    fs::create_dir_all(root.join("actual/child")).unwrap();
    fs::write(root.join("present"), b"base").unwrap();
    fs::write(root.join("actual/present"), b"target").unwrap();
    symlink("actual/child", root.join("alias")).unwrap();
    let mut device = Process::start();
    let stat = |path| json!({"root":root, "path":path});
    let actual = device.exchange("real-parent", "file.stat", stat("alias/../present"));
    assert_eq!(
        actual["result"]["resolved_path"],
        json!(root.join("actual/present"))
    );
    let read = device.exchange(
        "real-read",
        "file.read",
        json!({"root":root,"path":"alias/../present","offset":0}),
    );
    assert_eq!(read["result"]["data_b64"], "dGFyZ2V0");

    let missing = "missing/../present";
    for (operation, params) in [
        ("file.stat", stat(missing)),
        ("file.read", json!({"root":root,"path":missing,"offset":0})),
        ("file.write", write_params(&root, missing, "eA==")),
    ] {
        let response = device.exchange("missing-ancestor", operation, params);
        assert_outcome(&response, "failed", "not_executed", Some("PATH_NOT_FOUND"));
    }
    let mut exclusive = write_params(&root, "missing/../new", "eA==");
    exclusive["create_new"] = json!(true);
    let response = device.exchange("missing-create-parent", "file.write", exclusive);
    assert_outcome(&response, "failed", "not_executed", Some("PATH_NOT_FOUND"));
    assert!(!root.join("new").exists());
    assert_eq!(fs::read(root.join("present")).unwrap(), b"base");
    assert!(!root.join("missing").exists());

    symlink("directory-target/", root.join("directory-link")).unwrap();
    for (id, path, create_new) in [
        ("overwrite-trailing-slash", "unnamed/", false),
        ("create-trailing-slash", "unnamed/", true),
        ("overwrite-directory-link", "directory-link", false),
    ] {
        let mut params = write_params(&root, path, "eA==");
        params["create_new"] = json!(create_new);
        let response = device.exchange(id, "file.write", params);
        assert_outcome(&response, "failed", "not_executed", Some("NOT_A_FILE"));
    }
    assert!(!root.join("unnamed").exists());
    assert!(!root.join("directory-target").exists());
    assert_eq!(
        fs::read_link(root.join("directory-link")).unwrap(),
        Path::new("directory-target/")
    );
    device.finish(true);
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn mkdir_reports_permission_denial_before_any_directory_is_created() {
    use std::os::unix::fs::PermissionsExt;

    if rustix::process::geteuid().as_raw() == 0 {
        return;
    }
    let fixture = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(fixture.path()).unwrap();
    let readonly = root.join("readonly");
    fs::create_dir(&readonly).unwrap();
    fs::set_permissions(&readonly, fs::Permissions::from_mode(0o500)).unwrap();
    let mut device = Process::start();
    let reply = device.file_mutation(
        "mkdir-denied",
        "mkdir",
        json!({"root":root,"path":"readonly/child"}),
    );
    fs::set_permissions(&readonly, fs::Permissions::from_mode(0o700)).unwrap();
    assert_outcome(&reply, "failed", "not_executed", Some("PERMISSION_DENIED"));
    assert!(!readonly.join("child").exists());

    #[cfg(target_os = "macos")]
    {
        // Darwin reaches the nonexistent parent first. It rejects the name
        // length after that directory exists, so the request changed the tree.
        let too_long = format!("partial/{}", "x".repeat(256));
        let partial = device.file_mutation(
            "mkdir-partial",
            "mkdir",
            json!({"root":root, "path":too_long}),
        );
        assert_outcome(&partial, "failed", "unknown", Some("RESULT_UNKNOWN"));
        assert!(root.join("partial").is_dir());
        assert_eq!(fs::read_dir(root.join("partial")).unwrap().count(), 0);
    }
    device.finish(true);
}

// @scenario device-protected-edit@1b41637b709ecc4e
#[cfg(unix)]
#[test]
fn concurrent_devices_publish_complete_overwrites_and_one_exclusive_creation() {
    use std::sync::Barrier;
    use std::thread;

    let fixture = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(fixture.path()).unwrap();
    for (name, create_new) in [("ordinary", false), ("exclusive", true)] {
        let destination = root.join(name);
        if !create_new {
            fs::write(&destination, b"old").unwrap();
        }
        let gate = Barrier::new(2);
        let outcomes = thread::scope(|scope| {
            let children = [0x00, 0xff].map(|byte| {
                let mut device = Process::start();
                let root = &root;
                let gate = &gate;
                scope.spawn(move || {
                    let payload = vec![byte; 1024 * 1024];
                    let mut params = write_params(root, name, &STANDARD.encode(&payload));
                    params["create_new"] = json!(create_new);
                    gate.wait();
                    let reply = device.exchange(name, "file.write", params);
                    device.finish(true);
                    (payload, reply)
                })
            });
            children.map(|child| child.join().unwrap())
        });
        let bytes = fs::read(&destination).unwrap();
        let mut successful = 0;
        for (payload, reply) in &outcomes {
            if reply["state"] == "completed" {
                assert_outcome(reply, "completed", "known", None);
                assert_eq!(reply["result"]["size"], payload.len());
                if create_new {
                    assert!(bytes == *payload);
                }
                successful += 1;
            } else {
                assert!(create_new);
                assert_outcome(reply, "failed", "not_executed", Some("FILE_CONFLICT"));
            }
        }
        assert_eq!(successful, if create_new { 1 } else { 2 });
        assert!(outcomes.iter().any(|(payload, _)| bytes == *payload));
    }
    assert_eq!(fs::read_dir(&root).unwrap().count(), 2);
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn a_move_with_a_missing_parent_is_known_not_executed() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let source = root.join("source");
    fs::write(&source, b"fixture").unwrap();
    let mut proc = Process::start();
    for overwrite in [false, true] {
        let result = proc.file_mutation(
            "missing-parent",
            "move",
            json!({
                "root": root, "from": "source", "to": "missing/child", "overwrite": overwrite,
            }),
        );
        assert_outcome(&result, "failed", "not_executed", Some("PATH_NOT_FOUND"));
        assert!(source.is_file());
        assert!(!root.join("missing").exists());
    }
    proc.finish(true);
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn moves_files_and_directories_and_preserves_an_occupied_destination() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    fs::write(root.join("from"), b"source").unwrap();
    fs::write(root.join("to"), b"original").unwrap();
    let mut proc = Process::start();
    let move_file = |overwrite| json!({"root": root, "from": "from", "to": root.join("to"), "overwrite": overwrite});
    let occupied = proc.file_mutation("occupied", "move", move_file(false));
    assert_outcome(&occupied, "failed", "not_executed", Some("PATH_EXISTS"));
    assert_eq!(fs::read(root.join("to")).unwrap(), b"original");
    assert_eq!(fs::read(root.join("from")).unwrap(), b"source");
    let replaced = proc.file_mutation("replace", "move", move_file(true));
    assert_outcome(&replaced, "completed", "known", None);
    assert_eq!(replaced["result"], json!({"ok": true}));
    assert_eq!(fs::read(root.join("to")).unwrap(), b"source");
    assert!(!root.join("from").exists());
    let missing = proc.file_mutation("missing", "move", move_file(false));
    assert_outcome(&missing, "failed", "not_executed", Some("PATH_NOT_FOUND"));

    let nested = root.join("dir-from");
    fs::create_dir(&nested).unwrap();
    fs::write(nested.join("fixture"), b"fixture").unwrap();
    fs::create_dir(root.join("dir-occupied")).unwrap();
    let move_dir = |to| json!({"root": root, "from": "dir-from", "to": to, "overwrite": false});
    let occupied_dir = proc.file_mutation("occupied-dir", "move", move_dir("dir-occupied"));
    assert_outcome(&occupied_dir, "failed", "not_executed", Some("PATH_EXISTS"));
    assert!(
        root.join("dir-occupied")
            .read_dir()
            .unwrap()
            .next()
            .is_none()
    );
    let moved_dir = proc.file_mutation("move-dir", "move", move_dir("dir-to"));
    assert_outcome(&moved_dir, "completed", "known", None);
    assert_eq!(moved_dir["result"], json!({"ok": true}));
    assert!(!nested.exists());
    assert_eq!(fs::read(root.join("dir-to/fixture")).unwrap(), b"fixture");
    proc.finish(true);
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn concurrent_devices_cannot_both_move_into_the_same_unoccupied_name() {
    use std::{sync::Barrier, thread};
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    for name in ["first", "second"] {
        fs::write(root.join(name), name).unwrap();
    }
    let gate = Barrier::new(2);
    let mut replies = thread::scope(|scope| {
        let tasks = ["first", "second"].map(|name| {
            let mut proc = Process::start();
            let gate = &gate;
            let root = &root;
            scope.spawn(move || {
                gate.wait();
                let reply = proc.file_mutation(
                    name,
                    "move",
                    json!({
                        "root": root, "from": name, "to": "shared", "overwrite": false,
                    }),
                );
                proc.finish(true);
                (name, reply)
            })
        });
        tasks.map(|task| task.join().unwrap())
    });
    replies.sort_by_key(|(_, reply)| reply["state"] == "failed");
    let [(winner, completed), (loser, conflict)] = replies;
    assert_outcome(&completed, "completed", "known", None);
    assert_outcome(&conflict, "failed", "not_executed", Some("PATH_EXISTS"));
    assert_eq!(fs::read(root.join("shared")).unwrap(), winner.as_bytes());
    assert_eq!(fs::read(root.join(loser)).unwrap(), loser.as_bytes());
    assert!(!root.join(winner).exists());
}

#[cfg(unix)]
#[test]
fn directory_listing_and_deletion_treat_child_symlinks_as_entries() {
    use std::os::unix::fs::symlink;
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let directory = root.join("directory");
    let target = root.join("target");
    fs::create_dir(&directory).unwrap();
    fs::create_dir(&target).unwrap();
    fs::write(target.join("fixture"), b"outside").unwrap();
    symlink(&target, directory.join("link")).unwrap();
    symlink(root.join("missing"), directory.join("dangling")).unwrap();
    let mut proc = Process::start();
    let listed = proc.exchange(
        "list",
        "file.list",
        json!({"root": root, "path": directory}),
    );
    let entries = listed["result"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries.iter().all(|entry| entry["type"] == "symlink"));

    let unlinked = proc.file_mutation(
        "unlink",
        "delete",
        json!({"root": root, "path": "directory/link/"}),
    );
    assert_outcome(&unlinked, "completed", "known", None);
    assert_eq!(unlinked["result"], json!({"deleted": true}));
    assert!(fs::symlink_metadata(directory.join("link")).is_err());
    symlink(&target, directory.join("link")).unwrap();
    let removed = proc.file_mutation(
        "remove",
        "delete",
        json!({"root": root, "path": directory}),
    );
    assert_outcome(&removed, "completed", "known", None);
    assert_eq!(removed["result"], json!({"deleted": true}));
    assert_eq!(fs::read(target.join("fixture")).unwrap(), b"outside");
    proc.finish(true);
}
