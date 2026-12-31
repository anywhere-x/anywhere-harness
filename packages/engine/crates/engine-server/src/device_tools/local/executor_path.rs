//! The host names the Local Device executable; the Engine checks that one path.
//!
//! The Engine never infers where its Device is from its own location. It runs
//! the path the host wrote as `server.local_runtime.device_executable`, and
//! before it runs anything it checks three things about that path, here and
//! nowhere else: it is absolute, it names an existing regular file, and it is
//! not a symbolic link.
//!
//! What is deliberately *not* checked: the file name. A file name is not an
//! identity. Whether the process is the Device this Engine pairs with is
//! decided by the versions on its Ready frame (`reach_ready`), not by what the
//! file is called or where it sits.
//!
//! Each refusal is a distinct variant, so a report can say which of the three
//! conditions failed. A symbolic link gets its own reason even when it points
//! at a perfectly good executable: what was refused is the link, not its
//! target.
//!
//! These checks happen when the Device is about to start, never while the
//! configuration is loaded (RS-02): loading reads the string only.

use std::{fs, path::Path};

#[cfg(unix)]
use std::os::unix::fs::symlink;

use super::{DeviceExecutableRefusal, host_device_executable};

#[cfg(unix)]
fn executable_file(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    fs::write(path, b"#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

#[cfg(not(unix))]
fn executable_file(path: &Path) {
    fs::write(path, b"fixture").unwrap();
}

#[test]
fn accepts_a_regular_file_under_any_name() {
    let temp = tempfile::tempdir().unwrap();
    // The name is not a condition: `anything.bin` is accepted exactly as
    // `anywhere-device` is, and so is a name with no extension at all.
    for name in ["anywhere-device", "anything.bin", "a device with spaces", "no-extension"] {
        let path = temp.path().join(name);
        executable_file(&path);
        assert_eq!(
            host_device_executable(&path),
            Ok(path.clone()),
            "{name} is a regular file and must be accepted"
        );
    }
    // A name that is not executable is still a regular file: whether it can
    // be run is found out by launching it, which is not this check's question.
    let plain = temp.path().join("plain.txt");
    fs::write(&plain, b"not executable").unwrap();
    assert_eq!(host_device_executable(&plain), Ok(plain));
}

#[test]
fn refuses_a_relative_path_before_looking_at_the_file() {
    let temp = tempfile::tempdir().unwrap();
    // The file exists and is a regular file; only the path's shape is wrong,
    // so the refusal cannot be confused with "missing".
    fs::write(temp.path().join("anywhere-device"), b"fixture").unwrap();
    for relative in [
        Path::new("anywhere-device"),
        Path::new("./anywhere-device"),
        Path::new("bin/anywhere-device"),
    ] {
        assert_eq!(
            host_device_executable(relative),
            Err(DeviceExecutableRefusal::NotAbsolute),
            "{relative:?} must be refused as relative"
        );
    }
}

#[test]
fn refuses_a_path_that_names_nothing() {
    let temp = tempfile::tempdir().unwrap();
    for absent in [
        temp.path().join("anywhere-device"),
        temp.path().join("not-built").join("anywhere-device"),
    ] {
        assert_eq!(
            host_device_executable(&absent),
            Err(DeviceExecutableRefusal::Missing),
            "{} must be refused as missing",
            absent.display()
        );
    }
}

#[test]
fn refuses_a_directory() {
    let temp = tempfile::tempdir().unwrap();
    // A directory that even carries the expected name is still a directory.
    let directory = temp.path().join("anywhere-device");
    fs::create_dir(&directory).unwrap();
    executable_file(&directory.join("anywhere-device"));
    assert_eq!(
        host_device_executable(&directory),
        Err(DeviceExecutableRefusal::NotARegularFile),
        "a directory must be refused as not a regular file, not as missing"
    );
    assert_eq!(
        host_device_executable(temp.path()),
        Err(DeviceExecutableRefusal::NotARegularFile)
    );
}

// RT-03's edge row refuses a symbolic link on every host, and `host_device_executable`
// decides it on Windows too. A POSIX host needs no privilege to create one, so the proof
// is unconditional here; Windows needs one, see its twin below.
#[cfg(unix)]
#[test]
fn refuses_a_symbolic_link_even_when_its_target_is_a_good_executable() {
    let temp = tempfile::tempdir().unwrap();
    let real = temp.path().join("real-device");
    executable_file(&real);
    // A good target, so the refusal is about the link and nothing else.
    assert_eq!(host_device_executable(&real), Ok(real.clone()));
    let link = temp.path().join("anywhere-device");
    symlink(&real, &link).unwrap();
    // The link resolves and its target is a regular file: following it would
    // accept. The check must not follow it.
    assert!(fs::metadata(&link).unwrap().is_file());
    assert_eq!(
        host_device_executable(&link),
        Err(DeviceExecutableRefusal::SymbolicLink),
        "a symbolic link must carry its own reason"
    );
    // A link whose target does not exist is still a link, not "missing": the
    // host named a link, and that is what the report should say.
    let dangling = temp.path().join("dangling-device");
    symlink(temp.path().join("not-built"), &dangling).unwrap();
    assert_eq!(
        host_device_executable(&dangling),
        Err(DeviceExecutableRefusal::SymbolicLink)
    );
    // A link to a directory is a link too.
    let to_directory = temp.path().join("directory-device");
    symlink(temp.path(), &to_directory).unwrap();
    assert_eq!(
        host_device_executable(&to_directory),
        Err(DeviceExecutableRefusal::SymbolicLink)
    );
}

// Windows twin of the proof above. Creating a symbolic link there needs Developer Mode
// or the symlink privilege (SeCreateSymbolicLinkPrivilege); when the host has neither,
// the OS refuses the fixture itself, which says nothing about the check. The test then
// passes vacuously and says so here, so a privileged host (CI) asserts the same refusal
// as the POSIX test instead of the refusal going unproved on every Windows machine.
#[cfg(windows)]
#[test]
fn refuses_a_symbolic_link_even_when_its_target_is_a_good_executable() {
    use std::os::windows::fs::{symlink_dir, symlink_file};

    let temp = tempfile::tempdir().unwrap();
    let real = temp.path().join("real-device");
    executable_file(&real);
    let link = temp.path().join("anywhere-device");
    // ERROR_PRIVILEGE_NOT_HELD (1314), or the access denial some hosts answer instead:
    // this host lacks the privilege, so the link cannot be created to be refused.
    if let Err(error) = symlink_file(&real, &link) {
        if error.raw_os_error() == Some(1314) || error.kind() == std::io::ErrorKind::PermissionDenied {
            eprintln!("host lacks the symlink privilege ({error}); the symbolic-link refusal is not proved here");
            return;
        }
        panic!("creating the file symbolic link: {error}");
    }
    // A good target, so the refusal is about the link and nothing else.
    assert_eq!(host_device_executable(&real), Ok(real.clone()));
    // The link resolves and its target is a regular file: following it would
    // accept. The check must not follow it.
    assert!(fs::metadata(&link).unwrap().is_file());
    assert_eq!(
        host_device_executable(&link),
        Err(DeviceExecutableRefusal::SymbolicLink),
        "a symbolic link must carry its own reason"
    );
    // A link whose target does not exist is still a link, not "missing": the
    // host named a link, and that is what the report should say.
    let dangling = temp.path().join("dangling-device");
    symlink_file(temp.path().join("not-built"), &dangling).unwrap();
    assert_eq!(
        host_device_executable(&dangling),
        Err(DeviceExecutableRefusal::SymbolicLink)
    );
    // A link to a directory is a link too.
    let to_directory = temp.path().join("directory-device");
    symlink_dir(temp.path(), &to_directory).unwrap();
    assert_eq!(
        host_device_executable(&to_directory),
        Err(DeviceExecutableRefusal::SymbolicLink)
    );
}

#[test]
fn the_report_names_the_path_the_host_gave_and_the_condition_that_failed() {
    let temp = tempfile::tempdir().unwrap();
    // A path that exists nowhere: the report must reproduce it exactly as the
    // host wrote it, not a resolved or normalized spelling of it.
    let given = temp.path().join("named by the host").join("anything.bin");
    assert!(!given.exists());
    assert_eq!(
        host_device_executable(&given),
        Err(DeviceExecutableRefusal::Missing),
         "the refusal carries the condition, so the report can be built from it"
    );

    let quoted = given.display().to_string();
    let report = |refusal: DeviceExecutableRefusal| refusal.report(&given);
    let missing = report(DeviceExecutableRefusal::Missing);
    assert!(
        missing.contains("server.local_runtime.device_executable") && missing.contains(&quoted),
        "the report must name the key and the path the host gave: {missing}"
    );
    // Each condition reads differently, so a host can tell them apart.
    let reasons = [
        report(DeviceExecutableRefusal::NotAbsolute),
        report(DeviceExecutableRefusal::Missing),
        report(DeviceExecutableRefusal::NotARegularFile),
        report(DeviceExecutableRefusal::SymbolicLink),
    ];
    for pair in reasons.windows(2) {
        assert_ne!(pair[0], pair[1], "two conditions must not share one report");
    }
    for (reason, expected) in reasons.iter().zip([
        "not an absolute path",
        "does not exist",
        "is not a regular file",
        "is a symbolic link, not a regular file",
    ]) {
        assert!(
            reason.contains("server.local_runtime.device_executable")
                && reason.contains(&quoted)
                && reason.contains(expected),
            "{reason:?} must name the key, the path and {expected:?}"
        );
    }
    // Every refusal that looked at the file says the same thing about it: it
    // is not a regular file. Which kind of not-a-regular-file it was is what
    // the reasons above tell apart.
    for reason in [&reasons[2], &reasons[3]] {
        assert!(reason.contains("not a regular file"), "{reason:?}");
    }
    // The report never offers anything found elsewhere in the Engine's place.
    for reason in &reasons {
        assert!(
            !reason.contains("sibling") && !reason.to_lowercase().contains("beside"),
            "{reason:?}"
        );
    }
}
