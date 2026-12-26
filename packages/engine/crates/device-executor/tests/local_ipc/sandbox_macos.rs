use std::{fs, io, process::Command};

use serde_json::json;

use super::{Process, assert_outcome, write_params};

#[test]
fn ordinary_overwrite_preserves_effective_macos_acl_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(fixture.path()).unwrap();
    let file = root.join("protected");
    fs::write(&file, b"original").unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o640)).unwrap();
    assert!(
        Command::new("/bin/chmod")
            .args(["+a", "everyone deny read"])
            .arg(&file)
            .status()
            .unwrap()
            .success()
    );
    let mut device = Process::start();
    assert_eq!(
        fs::read(&file).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    let reply = device.exchange(
        "overwrite",
        "file.write",
        write_params(&root, "protected", "eA=="),
    );
    assert_outcome(&reply, "completed", "known", None);
    assert_eq!(
        fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o640
    );
    assert_eq!(
        fs::read(&file).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert!(
        Command::new("/bin/chmod")
            .arg("-N")
            .arg(&file)
            .status()
            .unwrap()
            .success()
    );
    assert_eq!(fs::read(&file).unwrap(), b"x");
    assert!(
        Command::new("/bin/chmod")
            .args(["+a", "everyone deny write"])
            .arg(&file)
            .status()
            .unwrap()
            .success()
    );
    let denied = device.exchange(
        "write-denied",
        "file.write",
        write_params(&root, "protected", "eQ=="),
    );
    assert_outcome(&denied, "failed", "not_executed", Some("PERMISSION_DENIED"));
    assert_eq!(fs::read(&file).unwrap(), b"x");
    device.finish(true);
}

// @scenario sandbox-execution@ea463bc21594ef77
// @scenario sandbox-file-primitive-boundary@33f1d84e37bc69f6
// @scenario sandbox-writable-scope@2100ed423a4144e2
#[test]
fn explicit_shell_sandbox_preserves_raw_file_access_to_the_same_directory() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let cwd = root.join("work");
    let other = root.join(".ssh");
    let fixture = other.join("fixture.txt");
    fs::create_dir(&cwd).unwrap();
    fs::create_dir(&other).unwrap();
    fs::write(&fixture, b"synthetic fixture").unwrap();
    let mut device = Process::start();
    assert_eq!(device.ready["sandbox"], "seatbelt");

    let allowed = device.exchange("read-without-deny", "exec", json!({
        "root":cwd, "cwd":cwd, "command":"cat ../.ssh/fixture.txt",
        "policy":{"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{"writable":["."]}},
        "timeout_ms":5000,"max_output_bytes":128,"background_on_budget":false,
    }));
    assert_outcome(&allowed, "completed", "known", None);
    assert_eq!(allowed["result"]["exit_code"], 0);
    assert_eq!(allowed["result"]["output"], "synthetic fixture");

    let shell = device.exchange("only-the-shell", "exec", json!({
        "root":cwd, "cwd":cwd,
        "command":"printf yes > allowed && ! cat ../.ssh/fixture.txt 2>/dev/null && ! (printf no > ../.ssh/fixture.txt) 2>/dev/null && ! (mkdir ../.ssh/new-dir) 2>/dev/null",
        "policy":{"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{"writable":["."],"read_denied":[fixture]}},
        "timeout_ms":5000,"max_output_bytes":128,"background_on_budget":false,
    }));
    assert_outcome(&shell, "completed", "known", None);
    assert_eq!(shell["result"]["outcome"], "completed");
    assert_eq!(shell["result"]["exit_code"], 0);
    assert_eq!(fs::read(cwd.join("allowed")).unwrap(), b"yes");
    assert_eq!(fs::read(&fixture).unwrap(), b"synthetic fixture");
    assert!(!other.join("new-dir").exists());

    let read = device.exchange("raw-read", "file.read", json!({"root":cwd,"path":fixture,"offset":0}));
    assert_outcome(&read, "completed", "known", None);
    assert_eq!(read["result"]["data_b64"], "c3ludGhldGljIGZpeHR1cmU=");

    for (operation, params) in [
        ("file.list", json!({"root":cwd,"path":other})),
        (
            "file.mkdir",
            json!({"root":cwd,"path":"../.ssh/new-dir"}),
        ),
        (
            "file.move",
            json!({"root":cwd,"from":fixture,"to":"../.ssh/new-dir/moved","overwrite":false}),
        ),
        (
            "file.delete",
            json!({"root":cwd,"path":"../.ssh/new-dir/moved"}),
        ),
    ] {
        let reply = if operation == "file.list" {
            device.exchange(operation, operation, params)
        } else {
            device.file_mutation(operation, operation.strip_prefix("file.").unwrap(), params)
        };
        assert_outcome(&reply, "completed", "known", None);
    }
    assert!(!fixture.exists());
    assert!(!other.join("new-dir/moved").exists());
    assert!(other.join("new-dir").is_dir());
    device.finish(true);
}
