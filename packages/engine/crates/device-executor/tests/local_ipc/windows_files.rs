use super::{Process, assert_outcome};
use std::fs;
use serde_json::json;

#[test]
fn windows_scans_move_and_archive_use_the_shared_device_contract() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    fs::create_dir_all(root.join("source/nested")).unwrap();
    fs::create_dir_all(root.join("source/empty")).unwrap();
    fs::write(root.join("source/nested/example.txt"), "first\nneedle Unicode\n").unwrap();
    let mut device = Process::start();
    let result = device.exchange("search", "search", json!({"root":root,"path":"source","pattern":"needle","include":"*.txt","max_matches":20}));
    assert_outcome(&result, "completed", "known", None);
    assert_eq!(result["result"]["matches"][0]["path"], "nested/example.txt");
    assert_eq!(result["result"]["matches"][0]["line_number"], 2);
    let result = device.exchange("glob", "glob", json!({"root":root,"path":"source","pattern":"**/*.txt"}));
    assert_outcome(&result, "completed", "known", None);
    assert_eq!(result["result"]["paths"], json!(["nested/example.txt"]));

    let packed = device.exchange("pack", "asset.pack", json!({"root":root,"path":"source"}));
    assert_outcome(&packed, "completed", "known", None);
    let unpack = json!({"root":root,"name":"copies/first","data_b64":packed["result"]["data_b64"]});
    let result = device.exchange("unpack", "asset.unpack", unpack.clone());
    assert_outcome(&result, "completed", "known", None);
    assert_eq!(fs::read(root.join("copies/first/nested/example.txt")).unwrap(), b"first\nneedle Unicode\n");
    assert!(root.join("copies/first/empty").is_dir());
    // Same-name publication reuses the complete private directory without mutation.
    fs::write(root.join("copies/first/nested/example.txt"), b"retained").unwrap();
    let result = device.exchange("reuse", "asset.unpack", unpack);
    assert_outcome(&result, "completed", "known", None);
    assert_eq!(fs::read(root.join("copies/first/nested/example.txt")).unwrap(), b"retained");
    assert_eq!(fs::read_dir(root.join("copies")).unwrap().count(), 1);

    fs::write(root.join("occupied"), b"old").unwrap();
    let result = device.file_mutation("conflict", "move", json!({"root":root,"from":"source/nested/example.txt","to":"occupied","overwrite":false}));
    assert_outcome(&result, "failed", "not_executed", Some("PATH_EXISTS"));
    assert_eq!(fs::read(root.join("occupied")).unwrap(), b"old");
    let result = device.file_mutation("move", "move", json!({"root":root,"from":"source/nested/example.txt","to":"occupied","overwrite":true}));
    assert_outcome(&result, "completed", "known", None);
    assert_eq!(fs::read(root.join("occupied")).unwrap(), b"first\nneedle Unicode\n");
    assert!(!root.join("source/nested/example.txt").exists());
    device.finish(true);
}

#[test]
fn windows_scans_and_archives_refuse_directory_junctions() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    fs::create_dir(root.join("source")).unwrap();
    fs::create_dir(root.join("outside")).unwrap();
    fs::write(root.join("outside/hidden.txt"), b"needle").unwrap();
    let system = std::path::PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join("System32");
    let junction = std::process::Command::new(system.join("cmd.exe"))
        .current_dir(root)
        .args(["/d", "/c", "mklink", "/J", r"source\link", "outside"])
        .output()
        .unwrap();
    assert!(junction.status.success(), "{junction:?}");
    let mut device = Process::start();
    let glob = device.exchange("glob", "glob", json!({"root":root,"path":"source","pattern":"**/*.txt"}));
    assert_outcome(&glob, "completed", "known", None);
    assert_eq!(glob["result"]["paths"], json!([]));
    let packed = device.exchange("pack", "asset.pack", json!({"root":root,"path":"source"}));
    assert_outcome(&packed, "rejected", "not_executed", Some("INVALID_ARGUMENT"));

    let listed = device.exchange("list", "file.list", json!({"root": root, "path": "source"}));
    assert_outcome(&listed, "completed", "known", None);
    assert_eq!(listed["result"]["entries"][0]["name"], "link");
    assert_eq!(listed["result"]["entries"][0]["type"], "symlink");
    let deleted = device.file_mutation("delete", "delete", json!({"root": root, "path": "source/link"}));
    assert_outcome(&deleted, "completed", "known", None);
    assert_eq!(deleted["result"]["deleted"], true);
    assert!(fs::symlink_metadata(root.join("source/link")).is_err());
    assert_eq!(fs::read(root.join("outside/hidden.txt")).unwrap(), b"needle");
    device.finish(true);
}
