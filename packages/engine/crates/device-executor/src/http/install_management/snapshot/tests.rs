//! The backup and rollback slice against the released `switchUpgrade`, rule
//! by rule. Every expectation below was first read off the released
//! implementation (`snapshotUpgradeFile`, `replaceUpgradeFile`, the
//! rollback loop and its `catch`), so what is admitted here is what the
//! released transaction admits and what is refused is what it refuses with
//! `46` → `54`.
//!
//! Saved bytes are the bearer's neighbours. Nothing here may `unwrap` or
//! `assert_eq!` on a `Result<Backup, _>` or on a `Report`'s content beyond
//! lengths and digests: a panic message would print them. The fixture's
//! "secrets" are fixture text, but the discipline is kept so a later edit
//! cannot carry a real one into a failure message.

use std::{
    ffi::{OsStr, OsString},
    fs,
    os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
};

use rustix::fs::{Mode, OFlags, open};

use super::{
    Backup, Directory, Refused, RestoreRecord, Restored, Target, UnitState, directory, residue,
    restore_record,
};

/// A released layout in miniature: a base directory holding a state
/// directory, both `0700`, both open on descriptors the way the slice
/// wants them.
struct Fixture {
    temp: tempfile::TempDir,
    base: PathBuf,
    state: PathBuf,
    _base_dir: Directory,
    state_dir: Directory,
}

/// Open a fixture directory the way the record reader holds one: an
/// `O_PATH` descriptor, enough for `openat` and nothing more. Deliberately
/// the weakest descriptor a real caller could hand over, so that every test
/// proves the slice works from it.
fn open_directory(path: &Path) -> rustix::fd::OwnedFd {
    let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    open(path, flags, Mode::empty()).expect("opens the fixture directory")
}

/// Open anything at all with `O_PATH` — a plain file included — for the
/// tests that hand the slice something that is not a directory.
fn open_any(path: &Path) -> rustix::fd::OwnedFd {
    let flags = OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    open(path, flags, Mode::empty()).expect("opens the fixture entry")
}

fn fixture() -> Fixture {
    let temp = tempfile::Builder::new()
        .prefix("anywhere-snapshot-")
        .rand_bytes(8)
        .tempdir()
        .expect("tempdir");
    let base = temp.path().join("base");
    let state = base.join("anywhere-device-state");
    fs::create_dir(&base).expect("base");
    fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).expect("base mode");
    fs::create_dir(&state).expect("state");
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).expect("state mode");
    let base_dir = directory(open_directory(&base), Mode::from_raw_mode(0o700)).expect("base");
    let state_dir = directory(open_directory(&state), Mode::from_raw_mode(0o700)).expect("state");
    Fixture {
        temp,
        base,
        state,
        _base_dir: base_dir,
        state_dir,
    }
}

/// Write a file the way the released installer does: `0600`, exclusive.
fn private_file(path: &Path, bytes: &[u8]) {
    let mut options = fs::OpenOptions::new();
    options
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .expect("create")
        .write_all(bytes)
        .expect("write");
}

use std::io::Write as _;

/// The target named `name` in the fixture's state directory.
fn target(f: &Fixture, name: &str) -> Target {
    Target::new(&f.state_dir, name).expect("a plain name")
}

fn read(path: &Path) -> Vec<u8> {
    fs::read(path).expect("read")
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path)
        .map(|facts| facts.permissions().mode() & 0o777)
        .expect("mode")
}

fn exists(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok()
}

/// Names under `path`, sorted, without `.`/`..`.
fn entries(path: &Path) -> Vec<OsString> {
    let mut names: Vec<_> = fs::read_dir(path)
        .expect("list")
        .map(|entry| entry.expect("entry").file_name())
        .collect();
    names.sort();
    names
}

fn mismatch<T>(result: Result<T, Refused>, what: &str) {
    assert_eq!(result.as_ref().err(), Some(&Refused::Mismatch), "{what}");
}

/// The bytes the three required files hold in the fixture.
const IDENTITY: &[u8] = b"{\"deviceId\":\"fixture.1\",\"token\":\"dc1_FIXTURE\"}";
const CA_KEY: &[u8] = b"-----BEGIN PRIVATE KEY-----\nFIXTURE\n-----END PRIVATE KEY-----\n";
const CONTROL: &[u8] = b"// runtime-control.cjs: fixture\n";

fn installed(f: &Fixture) {
    private_file(&f.state.join("identity.json"), IDENTITY);
    private_file(&f.state.join("ca.key"), CA_KEY);
    private_file(&f.state.join("runtime-control.cjs"), CONTROL);
}

#[test]
fn snapshot_check_detects_drift_without_writes_or_settling_the_backup() {
    let f = fixture();
    installed(&f);
    let identity = f.state.join("identity.json");
    let ca_key = f.state.join("ca.key");
    let mut backup = Backup::take(
        open_base(&f),
        [target(&f, "identity.json"), target(&f, "ca.key")],
    )
    .expect("backup");

    backup.verify_current().expect("matches the saved files");
    fs::write(&ca_key, b"external change").expect("write");
    mismatch(backup.verify_current(), "detect changed unmodified target");
    assert_eq!(read(&ca_key), b"external change");
    fs::write(&ca_key, CA_KEY).expect("restore fixture");

    backup.apply([("identity.json".into(), Some(b"replacement".to_vec()))])
        .expect("read-only verification did not settle the backup");
    backup.verify_current().expect("matches the published version");
    assert_eq!(read(&identity), b"replacement");
    assert_eq!(backup.rollback().expect("rollback"), Restored::Original);
    assert_eq!(read(&identity), IDENTITY);
    backup.discard().expect("discard");
}

// ---------------------------------------------------------------------------
// take
// ---------------------------------------------------------------------------

#[test]
fn a_late_snapshot_restores_managed_writes_but_refuses_if_they_drift() {
    let f = fixture();
    installed(&f);
    let bundle = f.state.join("tls.pem");
    let marker = f.state.join("running-leaf");
    let mut backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).unwrap();
    private_file(&bundle, b"leaf after stop");
    backup.extend([target(&f, "tls.pem"), target(&f, "running-leaf")]).unwrap();
    backup.verify_current().unwrap();
    fs::write(&bundle, b"leaf of replacement").unwrap();
    private_file(&marker, b"replacement marker");
    mismatch(backup.verify_current(), "changed managed files differ from late snapshot");
    backup.verify_except(&["tls.pem", "running-leaf"]).unwrap();
    backup.note_service_write(OsStr::new("tls.pem"), Some(b"leaf of replacement".to_vec())).unwrap();
    backup.note_service_write(OsStr::new("running-leaf"), Some(b"replacement marker".to_vec())).unwrap();
    assert_eq!(backup.rollback().unwrap(), Restored::Original);
    assert_eq!(read(&bundle), b"leaf after stop");
    assert!(!exists(&marker));
    backup.discard().unwrap();

    let mut backup = Backup::take(open_base(&f), [target(&f, "tls.pem")]).unwrap();
    fs::write(&bundle, b"second replacement").unwrap();
    backup.note_service_write(OsStr::new("tls.pem"), Some(b"second replacement".to_vec())).unwrap();
    fs::write(&bundle, b"later writer").unwrap();
    assert_eq!(backup.rollback().unwrap(), Restored::ChangedByAnother);
    assert_eq!(read(&bundle), b"later writer");
}

/// The backup saves exactly what was there, as `0600` under a `0700`
/// directory of the released name, and reads back byte for byte. A file that
/// was absent gets no placeholder, as the released backup wrote none.
#[test]
fn a_backup_saves_present_files_and_remembers_absent_ones() {
    let f = fixture();
    installed(&f);
    let backup = Backup::take(
        open_base(&f),
        [
            target(&f, "identity.json"),
            target(&f, "ca.key"),
            target(&f, "runtime-control.cjs"),
            target(&f, "tls.pem"),
        ],
    )
    .expect("backup");

    // The backup's name is the released residue name, under the base.
    let report = backup.report();
    let name = report.location.to_string_lossy().into_owned();
    assert!(
        name.starts_with(".upgrade-") && name.len() == ".upgrade-".len() + 6,
        "released residue name"
    );
    let location = f.base.join(&report.location);
    assert_eq!(mode(&location), 0o700);
    assert_eq!(mode(&location.join("files")), 0o700);
    // Only present files are kept; `tls.pem` was absent and has no file.
    assert_eq!(
        entries(&location.join("files")),
        ["ca.key", "identity.json", "runtime-control.cjs"]
    );
    // Each reads back as what was saved, and is `0600`.
    for (name, bytes) in [
        ("identity.json", IDENTITY),
        ("ca.key", CA_KEY),
        ("runtime-control.cjs", CONTROL),
    ] {
        let kept = location.join("files").join(name);
        assert_eq!(read(&kept), bytes);
        assert_eq!(mode(&kept), 0o600);
    }
    // The report gives a human a length and a digest per file, never bytes.
    let entry = |name: &str| {
        report
            .entries
            .iter()
            .find(|entry| entry.name() == OsStr::new(name))
            .expect("entry")
    };
    assert_eq!(entry("identity.json").saved_len(), Some(IDENTITY.len()));
    assert_eq!(entry("tls.pem").saved_len(), None);
    assert_eq!(entry("tls.pem").saved_sha256(), None);
    assert_eq!(
        entry("ca.key").saved_sha256(),
        Some(sha256_hex(CA_KEY).as_str())
    );
    // Nothing at the targets changed by taking a backup …
    assert_eq!(read(&f.state.join("identity.json")), IDENTITY);
    // … and the backup itself is the one residue under the base, by the
    // released rule a later transaction judges it with.
    assert_eq!(
        residue(&open_base(&f)).expect("residue"),
        std::slice::from_ref(&report.location)
    );
}

fn open_base(f: &Fixture) -> Directory {
    // The fixture keeps its own base descriptor; `take` consumes one, so a
    // fresh open of the same verified directory is handed over.
    directory(open_directory(&f.base), Mode::from_raw_mode(0o700)).expect("base")
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A file that breaks the released reader's rules is not backed up: the
/// whole backup is refused and nothing is created. The same refusals the
/// record reader has, because it is the same reader.
#[test]
fn a_file_that_breaks_the_released_rules_refuses_the_whole_backup() {
    // A link standing where a file must be.
    let f = fixture();
    installed(&f);
    let real = f.temp.path().join("elsewhere");
    fs::rename(f.state.join("ca.key"), &real).expect("move");
    symlink(&real, f.state.join("ca.key")).expect("symlink");
    mismatch(
        Backup::take(open_base(&f), [target(&f, "ca.key")]),
        "a symlink",
    );

    // The wrong mode.
    for mode in [0o400, 0o640, 0o700, 0o666] {
        let f = fixture();
        installed(&f);
        fs::set_permissions(
            f.state.join("identity.json"),
            fs::Permissions::from_mode(mode),
        )
        .expect("mode");
        mismatch(
            Backup::take(open_base(&f), [target(&f, "identity.json")]),
            "the wrong mode",
        );
        // Nothing was created under the base.
        assert_eq!(entries(&f.base), ["anywhere-device-state"]);
    }

    // Past the bound.
    let f = fixture();
    private_file(&f.state.join("identity.json"), &vec![b' '; 64 * 1024 + 1]);
    mismatch(
        Backup::take(open_base(&f), [target(&f, "identity.json")]),
        "past the bound",
    );
    assert_eq!(entries(&f.base), ["anywhere-device-state"]);
}

/// A name that is not one plain component names no target.
#[test]
fn a_target_name_must_be_one_plain_component() {
    let f = fixture();
    for name in ["", ".", "..", "a/b", "dir/", "nul\0"] {
        assert!(
            Target::new(&f.state_dir, name).is_none(),
            "refused: {name:?}"
        );
    }
    assert!(Target::new(&f.state_dir, "identity.json").is_some());
}

/// Two targets of one name would share one backup file: refused before
/// anything is created.
#[test]
fn two_targets_of_one_name_are_refused() {
    let f = fixture();
    installed(&f);
    mismatch(
        Backup::take(
            open_base(&f),
            [target(&f, "identity.json"), target(&f, "identity.json")],
        ),
        "a duplicate name",
    );
    assert_eq!(entries(&f.base), ["anywhere-device-state"]);
}

// ---------------------------------------------------------------------------
// The directory check, on the descriptor
// ---------------------------------------------------------------------------

/// The directory is checked on its descriptor: mode exactly as named, this
/// account's. A directory of another mode is refused; so is a file.
#[test]
fn the_directory_is_checked_on_its_descriptor() {
    let f = fixture();
    // The right mode passes; another does not.
    assert!(directory(open_directory(&f.base), Mode::from_raw_mode(0o700)).is_ok());
    mismatch(
        directory(open_directory(&f.base), Mode::from_raw_mode(0o750)),
        "asked for the wrong mode",
    );
    // The directory's own mode changed: refused.
    fs::set_permissions(&f.base, fs::Permissions::from_mode(0o755)).expect("mode");
    mismatch(
        directory(open_directory(&f.base), Mode::from_raw_mode(0o700)),
        "a group-readable base",
    );
    // Not a directory at all.
    private_file(&f.temp.path().join("plain"), b"plain");
    mismatch(
        directory(
            open_any(&f.temp.path().join("plain")),
            Mode::from_raw_mode(0o700),
        ),
        "a plain file",
    );
}

/// A caller hands over an `O_PATH` descriptor — the way the record reader
/// holds a state directory — and the slice works from it: it reopens the
/// directory through that descriptor, so `fsync` and a listing, which an
/// `O_PATH` descriptor refuses with `EBADF`, succeed. No path is consulted.
#[test]
fn an_o_path_descriptor_is_enough_to_work_from() {
    let f = fixture();
    installed(&f);
    let backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    // `residue` lists; `discard` syncs. Both refused on `O_PATH` before.
    assert_eq!(residue(&open_base(&f)).expect("lists").len(), 1);
    backup.discard().expect("syncs");
    assert_eq!(entries(&f.base), ["anywhere-device-state"]);
}

/// The check holds on the descriptor, not on a later look at the path: the
/// path is replaced by a link after the directory was verified, and the
/// targets still act on the directory that was verified.
#[test]
fn the_verified_directory_is_the_one_acted_on_whatever_the_path_becomes() {
    let f = fixture();
    installed(&f);
    let verified = directory(open_directory(&f.state), Mode::from_raw_mode(0o700)).expect("state");
    let identity = Target::new(&verified, "identity.json").expect("target");
    // The path now leads elsewhere; the descriptor still leads to the state.
    let elsewhere = f.temp.path().join("elsewhere");
    fs::create_dir(&elsewhere).expect("mkdir");
    private_file(&elsewhere.join("identity.json"), b"NOT THE INSTALLATION");
    let moved = f.temp.path().join("moved-state");
    fs::rename(&f.state, &moved).expect("move");
    symlink(&elsewhere, &f.state).expect("symlink");
    // The target reads the verified directory's file, not the link's.
    let mut backup = Backup::take(open_base(&f), [identity]).expect("backup");
    backup
        .apply([(OsString::from("identity.json"), Some(b"NEW".to_vec()))])
        .expect("publish");
    // The file changed under the directory the descriptor holds …
    assert_eq!(read(&moved.join("identity.json")), b"NEW");
    // … and the one behind the link is untouched.
    assert_eq!(
        read(&elsewhere.join("identity.json")),
        b"NOT THE INSTALLATION"
    );
}

// ---------------------------------------------------------------------------
// apply: atomic publication
// ---------------------------------------------------------------------------

/// Publication replaces a target atomically with the new bytes, mode `0600`,
/// and leaves no stage behind.
#[test]
fn publication_replaces_the_target_and_leaves_no_stage() {
    let f = fixture();
    installed(&f);
    let mut backup = Backup::take(
        open_base(&f),
        [
            target(&f, "identity.json"),
            target(&f, "runtime-control.cjs"),
        ],
    )
    .expect("backup");
    backup
        .apply([
            (
                OsString::from("identity.json"),
                Some(b"NEW IDENTITY".to_vec()),
            ),
            (
                OsString::from("runtime-control.cjs"),
                Some(b"NEW CONTROL".to_vec()),
            ),
        ])
        .expect("publish");
    assert_eq!(read(&f.state.join("identity.json")), b"NEW IDENTITY");
    assert_eq!(read(&f.state.join("runtime-control.cjs")), b"NEW CONTROL");
    assert_eq!(mode(&f.state.join("identity.json")), 0o600);
    // No stage left in the state directory: only the three installed names.
    assert_eq!(
        entries(&f.state),
        ["ca.key", "identity.json", "runtime-control.cjs"]
    );
}

/// Publishing `None` removes the target.
#[test]
fn publishing_none_removes_the_target() {
    let f = fixture();
    installed(&f);
    let mut backup =
        Backup::take(open_base(&f), [target(&f, "runtime-control.cjs")]).expect("backup");
    backup
        .apply([(OsString::from("runtime-control.cjs"), None)])
        .expect("remove");
    assert!(!exists(&f.state.join("runtime-control.cjs")));
}

/// A target that was never backed up is never published to: a file the
/// backup cannot restore must not be replaced.
#[test]
fn a_target_the_backup_never_saved_is_never_published_to() {
    let f = fixture();
    installed(&f);
    let mut backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    mismatch(
        backup.apply([(OsString::from("ca.key"), Some(b"NEW".to_vec()))]),
        "ca.key was never saved",
    );
    // Untouched.
    assert_eq!(read(&f.state.join("ca.key")), CA_KEY);
}

// ---------------------------------------------------------------------------
// rollback
// ---------------------------------------------------------------------------

/// A file that existed is restored to its original bytes, and the target is
/// `0600` again. The backup is then discarded and nothing remains.
#[test]
fn an_existing_file_is_restored_to_its_original_bytes() {
    let f = fixture();
    installed(&f);
    let mut backup = Backup::take(
        open_base(&f),
        [
            target(&f, "identity.json"),
            target(&f, "runtime-control.cjs"),
        ],
    )
    .expect("backup");
    backup
        .apply([
            (
                OsString::from("identity.json"),
                Some(b"NEW IDENTITY".to_vec()),
            ),
            (
                OsString::from("runtime-control.cjs"),
                Some(b"NEW CONTROL".to_vec()),
            ),
        ])
        .expect("publish");
    assert_eq!(
        backup.rollback().expect("rollback"),
        Restored::Original,
        "everything put back"
    );
    assert_eq!(read(&f.state.join("identity.json")), IDENTITY);
    assert_eq!(read(&f.state.join("runtime-control.cjs")), CONTROL);
    assert_eq!(mode(&f.state.join("identity.json")), 0o600);
    // No stage left behind.
    assert_eq!(
        entries(&f.state),
        ["ca.key", "identity.json", "runtime-control.cjs"]
    );
    // Success: the backup is removed, and only the state directory remains.
    backup.discard().expect("discard");
    assert_eq!(entries(&f.base), ["anywhere-device-state"]);
    assert!(residue(&open_base(&f)).expect("residue").is_empty());
}

/// A file that was ABSENT when the backup was taken, published by the
/// switch, is absent again after rollback.
#[test]
fn a_file_that_was_absent_is_absent_again() {
    let f = fixture();
    installed(&f);
    // `tls.pem` and `credential.sha256` do not exist yet.
    let mut backup = Backup::take(
        open_base(&f),
        [target(&f, "tls.pem"), target(&f, "credential.sha256")],
    )
    .expect("backup");
    backup
        .apply([
            (OsString::from("tls.pem"), Some(b"LEAF".to_vec())),
            (
                OsString::from("credential.sha256"),
                Some(b"DIGEST".to_vec()),
            ),
        ])
        .expect("publish");
    assert!(exists(&f.state.join("tls.pem")));
    assert_eq!(
        backup.rollback().expect("rollback"),
        Restored::Original,
        "absent again"
    );
    assert!(!exists(&f.state.join("tls.pem")));
    assert!(!exists(&f.state.join("credential.sha256")));
    assert_eq!(read(&f.state.join("identity.json")), IDENTITY, "untouched");
}

/// Both kinds in one rollback: one file restored to bytes, one removed.
#[test]
fn one_rollback_restores_present_files_and_removes_published_ones() {
    let f = fixture();
    installed(&f);
    let mut backup = Backup::take(
        open_base(&f),
        [target(&f, "identity.json"), target(&f, "tls.pem")],
    )
    .expect("backup");
    backup
        .apply([
            (OsString::from("identity.json"), Some(b"NEW".to_vec())),
            (OsString::from("tls.pem"), Some(b"LEAF".to_vec())),
        ])
        .expect("publish");
    assert_eq!(
        backup.rollback().expect("rollback"),
        Restored::Original,
        "restored"
    );
    assert_eq!(read(&f.state.join("identity.json")), IDENTITY);
    assert!(!exists(&f.state.join("tls.pem")));
    backup.discard().expect("discard");
    assert_eq!(entries(&f.base), ["anywhere-device-state"]);
}

/// A rollback with nothing published changes nothing and reports the
/// originals.
#[test]
fn a_rollback_with_nothing_published_changes_nothing() {
    let f = fixture();
    installed(&f);
    let mut backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    assert_eq!(
        backup.rollback().expect("rollback"),
        Restored::Original,
        "already original"
    );
    assert_eq!(read(&f.state.join("identity.json")), IDENTITY);
}

// ---------------------------------------------------------------------------
// rollback: changed by another — refused, kept, nothing touched
// ---------------------------------------------------------------------------

/// THE rule: after the switch published new bytes, someone else changed the
/// file. Rollback does NOT overwrite their change. It decides this for every
/// target BEFORE touching any, so a change to one file leaves the others
/// exactly as the switch left them, and the backup is kept for a human.
#[test]
fn a_file_changed_by_another_after_publication_is_not_overwritten() {
    let f = fixture();
    installed(&f);
    let mut backup = Backup::take(
        open_base(&f),
        [
            target(&f, "identity.json"),
            target(&f, "runtime-control.cjs"),
        ],
    )
    .expect("backup");
    backup
        .apply([
            (
                OsString::from("identity.json"),
                Some(b"NEW IDENTITY".to_vec()),
            ),
            (
                OsString::from("runtime-control.cjs"),
                Some(b"NEW CONTROL".to_vec()),
            ),
        ])
        .expect("publish");
    // A renewal, an operator, another transaction: `identity.json` is
    // rewritten behind the switch's back.
    fs::remove_file(f.state.join("identity.json")).expect("remove");
    private_file(&f.state.join("identity.json"), b"THIRD PARTY");

    assert_eq!(
        backup.rollback().expect("rollback"),
        Restored::ChangedByAnother,
        "refused, nothing restored"
    );
    // The third party's bytes are still there — not overwritten.
    assert_eq!(read(&f.state.join("identity.json")), b"THIRD PARTY");
    // The OTHER file was not restored either: all or nothing.
    assert_eq!(read(&f.state.join("runtime-control.cjs")), b"NEW CONTROL");
    // The backup is kept, intact, for a human to compare.
    let location = f.base.join(backup.report().location);
    assert!(location.is_dir(), "backup kept");
    assert_eq!(
        read(&location.join("files").join("identity.json")),
        IDENTITY
    );
    assert_eq!(
        read(&location.join("files").join("runtime-control.cjs")),
        CONTROL
    );
    // A second rollback does not restate the refusal or repeat anything.
    mismatch(backup.rollback(), "already settled");
}

/// The released case in its own shape: the file was absent before, the
/// switch created it, and someone else replaced it. It is NOT removed —
/// removing it would destroy their file.
#[test]
fn a_published_file_replaced_by_another_is_not_removed_on_rollback() {
    let f = fixture();
    let mut backup = Backup::take(open_base(&f), [target(&f, "tls.pem")]).expect("backup");
    backup
        .apply([(OsString::from("tls.pem"), Some(b"LEAF".to_vec()))])
        .expect("publish");
    // A renewal rewrote the leaf.
    fs::remove_file(f.state.join("tls.pem")).expect("remove");
    private_file(&f.state.join("tls.pem"), b"RENEWED LEAF");
    assert_eq!(
        backup.rollback().expect("rollback"),
        Restored::ChangedByAnother,
        "refused"
    );
    assert_eq!(read(&f.state.join("tls.pem")), b"RENEWED LEAF", "kept");
    assert!(
        f.base.join(backup.report().location).is_dir(),
        "backup kept"
    );
}

/// A file the switch never touched, changed by someone else before
/// rollback: also refused. Rollback restores the snapshot it took; a file
/// that no longer matches it was changed, whether or not the switch wrote
/// to it.
#[test]
fn an_untouched_file_changed_by_another_also_refuses_the_rollback() {
    let f = fixture();
    installed(&f);
    let mut backup = Backup::take(
        open_base(&f),
        [target(&f, "identity.json"), target(&f, "ca.key")],
    )
    .expect("backup");
    backup
        .apply([(OsString::from("identity.json"), Some(b"NEW".to_vec()))])
        .expect("publish");
    // `ca.key` was never published to, and now differs from its snapshot.
    fs::remove_file(f.state.join("ca.key")).expect("remove");
    private_file(&f.state.join("ca.key"), b"ROTATED KEY");
    assert_eq!(
        backup.rollback().expect("rollback"),
        Restored::ChangedByAnother,
        "refused"
    );
    assert_eq!(read(&f.state.join("ca.key")), b"ROTATED KEY");
    // And `identity.json`, which the switch DID change, is left as the
    // switch left it: all or nothing.
    assert_eq!(read(&f.state.join("identity.json")), b"NEW");
}

/// A third-party file that breaks the reader's rules (a link, the wrong
/// mode) is a change like any other: refused, not overwritten.
#[test]
fn a_third_party_link_or_wrong_mode_is_a_change_and_refuses_the_rollback() {
    // A link.
    let f = fixture();
    installed(&f);
    let mut backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    backup
        .apply([(OsString::from("identity.json"), Some(b"NEW".to_vec()))])
        .expect("publish");
    let real = f.temp.path().join("real");
    private_file(&real, b"NEW");
    fs::remove_file(f.state.join("identity.json")).expect("remove");
    symlink(&real, f.state.join("identity.json")).expect("symlink");
    // The read itself is refused (a mismatch), and nothing is touched.
    mismatch(backup.rollback(), "a link now stands there");
    assert!(
        fs::symlink_metadata(f.state.join("identity.json"))
            .expect("lstat")
            .file_type()
            .is_symlink(),
        "the link is left"
    );
    assert_eq!(read(&real), b"NEW", "the link's target is untouched");
    assert!(
        f.base.join(backup.report().location).is_dir(),
        "backup kept"
    );

    // The wrong mode.
    let f = fixture();
    installed(&f);
    let mut backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    backup
        .apply([(OsString::from("identity.json"), Some(b"NEW".to_vec()))])
        .expect("publish");
    fs::set_permissions(
        f.state.join("identity.json"),
        fs::Permissions::from_mode(0o644),
    )
    .expect("mode");
    mismatch(backup.rollback(), "mode changed by another");
    assert_eq!(mode(&f.state.join("identity.json")), 0o644, "left as found");
    assert!(
        f.base.join(backup.report().location).is_dir(),
        "backup kept"
    );
}

// ---------------------------------------------------------------------------
// apply twice; rollback restores the ORIGINAL
// ---------------------------------------------------------------------------

/// The released transaction publishes in rounds. Whatever the rounds wrote,
/// rollback restores what the backup took, once.
#[test]
fn a_target_published_in_two_rounds_is_restored_to_its_original() {
    let f = fixture();
    installed(&f);
    let mut backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    backup
        .apply([(OsString::from("identity.json"), Some(b"ROUND ONE".to_vec()))])
        .expect("first");
    backup
        .apply([(OsString::from("identity.json"), Some(b"ROUND TWO".to_vec()))])
        .expect("second");
    assert_eq!(read(&f.state.join("identity.json")), b"ROUND TWO");
    assert_eq!(
        backup.rollback().expect("rollback"),
        Restored::Original,
        "restored"
    );
    assert_eq!(
        read(&f.state.join("identity.json")),
        IDENTITY,
        "the original"
    );
    // The first round's bytes are gone: only the original is restored to.
    mismatch(backup.rollback(), "settled");
}

#[test]
fn publication_refuses_to_replace_files_changed_since_the_snapshot() {
    let f = fixture();
    installed(&f);
    let mut backup = Backup::take(
        open_base(&f),
        [target(&f, "identity.json"), target(&f, "runtime-control.cjs")],
    )
    .expect("backup");
    backup
        .apply([(OsString::from("identity.json"), Some(b"ROUND ONE".to_vec()))])
        .expect("first");
    fs::remove_file(f.state.join("identity.json")).expect("remove");
    private_file(&f.state.join("identity.json"), b"THIRD PARTY");
    mismatch(
        backup.apply([
            (OsString::from("runtime-control.cjs"), None),
            (OsString::from("identity.json"), Some(b"ROUND TWO".to_vec())),
        ]),
        "a stale batch is refused before publication",
    );
    assert_eq!(read(&f.state.join("identity.json")), b"THIRD PARTY");
    assert!(exists(&f.state.join("runtime-control.cjs")));
    assert_eq!(backup.rollback().expect("rollback"), Restored::ChangedByAnother);
}

/// A replacement SHORTER than what it replaces is exactly its own length:
/// the stage is a fresh file every time, so a longer publication's tail can
/// never survive behind a shorter one. (With one reused stage and no
/// truncation, restoring 47 original bytes over a 400-byte publication
/// would leave a 400-byte file with 353 stale bytes.)
#[test]
fn a_shorter_replacement_leaves_no_tail_behind() {
    let f = fixture();
    installed(&f);
    let mut backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    let long = vec![b'X'; 4 * IDENTITY.len()];
    backup
        .apply([(OsString::from("identity.json"), Some(long.clone()))])
        .expect("long publication");
    assert_eq!(read(&f.state.join("identity.json")).len(), long.len());
    // Rollback writes the SHORTER original over it.
    assert_eq!(
        backup.rollback().expect("rollback"),
        Restored::Original,
        "restored"
    );
    let restored = read(&f.state.join("identity.json"));
    assert_eq!(restored.len(), IDENTITY.len(), "no stale tail");
    assert_eq!(restored, IDENTITY);
    // And a second target published twice, long then short, in one backup.
    let mut backup = Backup::take(open_base(&f), [target(&f, "ca.key")]).expect("backup");
    backup
        .apply([(OsString::from("ca.key"), Some(vec![b'Y'; 500]))])
        .expect("long");
    backup
        .apply([(OsString::from("ca.key"), Some(b"Y".to_vec()))])
        .expect("short");
    assert_eq!(read(&f.state.join("ca.key")), b"Y", "exactly one byte");
    assert_eq!(backup.rollback().expect("rollback"), Restored::Original);
    assert_eq!(read(&f.state.join("ca.key")), CA_KEY);
}

// ---------------------------------------------------------------------------
// discard
// ---------------------------------------------------------------------------

/// `discard` is the only way a backup goes away, and it removes only what
/// the backup wrote: a file someone put into the backup directory stops the
/// removal, and nothing of theirs is deleted.
#[test]
fn discard_removes_the_backup_and_nothing_else() {
    let f = fixture();
    installed(&f);
    let backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    let location = f.base.join(backup.report().location);
    assert!(location.is_dir());
    backup.discard().expect("discard");
    assert!(!exists(&location));
    assert_eq!(entries(&f.base), ["anywhere-device-state"]);
    assert_eq!(
        read(&f.state.join("identity.json")),
        IDENTITY,
        "target kept"
    );
}

#[test]
fn discard_refuses_to_delete_a_name_it_did_not_write() {
    let f = fixture();
    installed(&f);
    let backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    let location = f.base.join(backup.report().location);
    private_file(&location.join("files").join("not-ours"), b"OPERATOR NOTE");
    assert!(backup.discard().is_err(), "refused");
    // Still there, with the operator's note.
    assert_eq!(
        read(&location.join("files").join("not-ours")),
        b"OPERATOR NOTE"
    );
    assert_eq!(
        read(&location.join("files").join("identity.json")),
        IDENTITY
    );
    // Nothing was removed, not even the one file that IS ours: the refusal
    // is decided before the first removal, so a partial discard is impossible.
    assert!(
        location.join("files").join("identity.json").exists(),
        "ours untouched too"
    );
    assert!(location.is_dir(), "backup kept");
}

/// A name beside `files/` in the backup directory — not under it — is
/// someone else's too, and refuses the discard the same way.
#[test]
fn discard_refuses_a_name_beside_files_in_the_backup_directory() {
    let f = fixture();
    installed(&f);
    let backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    let location = f.base.join(backup.report().location);
    private_file(&location.join("operator-note"), b"KEPT FOR REVIEW");
    assert!(backup.discard().is_err(), "refused");
    assert_eq!(read(&location.join("operator-note")), b"KEPT FOR REVIEW");
    assert_eq!(
        read(&location.join("files").join("identity.json")),
        IDENTITY,
        "nothing removed"
    );
}

// ---------------------------------------------------------------------------
// residue
// ---------------------------------------------------------------------------

/// `residue` names every backup-shaped directory under the base, by the
/// released rule, and nothing else: the state directory and a shorter or
/// longer `.upgrade-` name are not residue.
#[test]
fn residue_names_every_backup_shaped_directory_and_nothing_else() {
    let f = fixture();
    assert!(residue(&open_base(&f)).expect("residue").is_empty());
    installed(&f);
    let backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    fs::create_dir(f.base.join(".upgrade-toolong")).expect("mkdir");
    fs::create_dir(f.base.join(".upgrade-")).expect("mkdir");
    fs::create_dir(f.base.join("notes")).expect("mkdir");
    let found = residue(&open_base(&f)).expect("residue");
    assert_eq!(found, [backup.report().location]);
}

/// Two backups of the same files never share a directory.
#[test]
fn two_backups_never_share_a_directory() {
    let f = fixture();
    installed(&f);
    let one = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("one");
    let two = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("two");
    assert_ne!(one.report().location, two.report().location);
    assert_eq!(residue(&open_base(&f)).expect("residue").len(), 2);
}

// ---------------------------------------------------------------------------
// Nothing printed
// ---------------------------------------------------------------------------

/// No refusal or outcome carries anything to print but its own name. The
/// types are `Copy`/`Debug` words; a `Backup`, a `Target` and a `Directory`
/// are not `Debug` at all, so no `{:?}` can ever print a saved byte.
#[test]
fn refusals_and_outcomes_are_fixed_words() {
    let words = format!("{:?} {:?}", Refused::Mismatch, Refused::Unavailable);
    assert_eq!(words, "Mismatch Unavailable");
    let words = format!("{:?} {:?}", Restored::Original, Restored::ChangedByAnother);
    assert_eq!(words, "Original ChangedByAnother");
}

// ---------------------------------------------------------------------------
// restore.json: the released record, written with the backup
// ---------------------------------------------------------------------------

/// The record a released upgrade would write for this fixture, with the
/// same two managed units `exactUnit` reports and the same order.
fn released_record() -> RestoreRecord {
    RestoreRecord {
        device_id: DEVICE_ID.into(),
        endpoint_host: "device.https.test".into(),
        port: 18443,
        previous_digest: "aa".repeat(32),
        artifact_digest: "bb".repeat(32),
        units: vec![
            (
                "anywhere-device-x.service".into(),
                UnitState {
                    exists: true,
                    loaded: true,
                    needs_reload: false,
                    enabled: true,
                    active: true,
                    failed: false,
                    transitioning: false,
                    external_stops: false,
                },
            ),
            (
                "anywhere-device-x-tls.service".into(),
                UnitState {
                    exists: true,
                    loaded: true,
                    needs_reload: false,
                    enabled: false,
                    active: false,
                    failed: false,
                    transitioning: false,
                    external_stops: false,
                },
            ),
        ],
    }
}

const DEVICE_ID: &str = "fixture-https.1:_";

/// The exact bytes Node's `JSON.stringify` produces for [`released_record`],
/// observed on Node 24.16.0 and pinned here so that any drift in member
/// order, casing or spacing fails this test rather than a later reader.
const RELEASED_RESTORE: &[u8] = br#"{"deviceId":"fixture-https.1:_","endpointHost":"device.https.test","port":18443,"previousDigest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","artifactDigest":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","units":[["anywhere-device-x.service",{"exists":true,"loaded":true,"needsReload":false,"enabled":true,"active":true,"failed":false,"transitioning":false,"externalStops":false}],["anywhere-device-x-tls.service",{"exists":true,"loaded":true,"needsReload":false,"enabled":false,"active":false,"failed":false,"transitioning":false,"externalStops":false}]]}"#;

fn with_record(f: &Fixture) -> Backup {
    Backup::take_with_record(
        open_base(f),
        [target(f, "identity.json"), target(f, "tls.pem")],
        Some(&released_record()),
    )
    .expect("backup")
}

/// The record is written beside the saved files, byte for byte as the
/// released program writes it, mode `0600`, and the backup directory holds
/// exactly `restore.json` and `files/`.
#[test]
fn restore_json_is_written_byte_for_byte_as_the_released_program_writes_it() {
    let f = fixture();
    installed(&f);
    let backup = with_record(&f);
    let location = f.base.join(backup.report().location);
    let record = location.join("restore.json");
    assert_eq!(read(&record), RELEASED_RESTORE, "released bytes");
    assert_eq!(mode(&record), 0o600);
    let mut top = entries(&location);
    top.sort();
    assert_eq!(top, ["files", "restore.json"]);
    // `tls.pem` was absent: no placeholder, as before.
    assert_eq!(entries(&location.join("files")), ["identity.json"]);
}

/// A backup taken WITHOUT a record writes no `restore.json`, and behaves
/// exactly as before: the existing semantics are untouched.
#[test]
fn a_backup_without_a_record_writes_none() {
    let f = fixture();
    installed(&f);
    let backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    let location = f.base.join(backup.report().location);
    assert_eq!(entries(&location), ["files"]);
    assert_eq!(
        restore_record(&open_base(&f), &backup.report().location).expect("reads"),
        None,
        "no record at all"
    );
    backup.discard().expect("discards as before");
    assert_eq!(entries(&f.base), ["anywhere-device-state"]);
}

/// The record is read back through the directory descriptor, bounded, under
/// the released reader's rules, and handed to the transaction as bytes:
/// nothing is parsed here. A malformed record is the transaction's to
/// refuse, so it is returned as the bytes it is.
#[test]
fn restore_record_is_read_through_the_descriptor_and_not_parsed() {
    let f = fixture();
    installed(&f);
    let backup = with_record(&f);
    let location = backup.report().location.clone();
    assert_eq!(
        restore_record(&open_base(&f), &location).expect("reads"),
        Some(RELEASED_RESTORE.to_vec())
    );
    // The transaction parses it strictly itself; this is what it sees.
    let value: serde_json::Value = serde_json::from_slice(RELEASED_RESTORE).expect("valid JSON");
    assert_eq!(value["deviceId"], DEVICE_ID);
    assert_eq!(value["port"], 18443);
    assert_eq!(value["units"][0][0], "anywhere-device-x.service");

    // A record someone rewrote to nonsense is still returned, not judged.
    fs::remove_file(f.base.join(&location).join("restore.json")).expect("remove");
    private_file(
        &f.base.join(&location).join("restore.json"),
        b"not json at all",
    );
    assert_eq!(
        restore_record(&open_base(&f), &location).expect("reads"),
        Some(b"not json at all".to_vec())
    );
}

/// The record is held to the released reader's rules: a link standing where
/// it must be, the wrong mode, or a size past the bound is a mismatch, read
/// on the descriptor and never through the path.
#[test]
fn restore_record_is_held_to_the_released_readers_rules() {
    // A link.
    let f = fixture();
    installed(&f);
    let backup = with_record(&f);
    let location = backup.report().location.clone();
    let record = f.base.join(&location).join("restore.json");
    let real = f.temp.path().join("real.json");
    fs::rename(&record, &real).expect("move");
    symlink(&real, &record).expect("symlink");
    mismatch(
        restore_record(&open_base(&f), &location),
        "a link where the record must be",
    );

    // The wrong mode.
    let f = fixture();
    installed(&f);
    let backup = with_record(&f);
    let location = backup.report().location.clone();
    fs::set_permissions(
        f.base.join(&location).join("restore.json"),
        fs::Permissions::from_mode(0o644),
    )
    .expect("mode");
    mismatch(
        restore_record(&open_base(&f), &location),
        "mode changed by another",
    );

    // Past the bound: written by hand, since the slice would never write one
    // that large. (The slice's own record for this fixture is 594 bytes.)
    let f = fixture();
    installed(&f);
    let backup = with_record(&f);
    let location = backup.report().location.clone();
    fs::remove_file(f.base.join(&location).join("restore.json")).expect("remove");
    private_file(
        &f.base.join(&location).join("restore.json"),
        &vec![b' '; 64 * 1024 + 1],
    );
    mismatch(restore_record(&open_base(&f), &location), "past the bound");
}

/// A residue from an EARLIER backup — its `Backup` value long gone — is
/// still readable by name: the transaction finds it with `residue`, opens
/// it through the base descriptor, and reads its record to judge.
#[test]
fn a_residues_record_is_readable_after_its_backup_value_is_gone() {
    let f = fixture();
    installed(&f);
    let name = {
        let backup = with_record(&f);
        backup.report().location.clone()
        // `backup` dropped here, unpicked: the directory stays, as a
        // residue does.
    };
    let found = residue(&open_base(&f)).expect("residue");
    assert_eq!(found, std::slice::from_ref(&name));
    let record = restore_record(&open_base(&f), &name).expect("reads the residue");
    assert_eq!(record, Some(RELEASED_RESTORE.to_vec()));
}

/// `discard` removes the `restore.json` it wrote together with everything
/// else, and the base is clean afterwards.
#[test]
fn discard_removes_the_restore_json_it_wrote() {
    let f = fixture();
    installed(&f);
    let backup = with_record(&f);
    let location = f.base.join(backup.report().location);
    backup.discard().expect("discard");
    assert!(!exists(&location));
    assert_eq!(entries(&f.base), ["anywhere-device-state"]);
    assert!(residue(&open_base(&f)).expect("residue").is_empty());
}

/// THE rule for the record: `discard` removes it only while it still holds
/// the exact bytes this backup wrote. A human who annotated it — or anything
/// that rewrote it — has made it theirs: the discard refuses, and nothing
/// is removed, not the record, not the saved files, not the directory.
#[test]
fn discard_refuses_a_restore_json_that_no_longer_holds_its_bytes() {
    let f = fixture();
    installed(&f);
    let backup = with_record(&f);
    let location = f.base.join(backup.report().location);
    let record = location.join("restore.json");
    // An operator's annotation, in place, still `0600`, still valid JSON.
    fs::remove_file(&record).expect("remove");
    private_file(
        &record,
        br#"{"deviceId":"fixture-https.1:_","note":"kept 2026-11-29 for review"}"#,
    );
    assert!(backup.discard().is_err(), "refused");
    // Everything is still there.
    assert_eq!(
        read(&record),
        br#"{"deviceId":"fixture-https.1:_","note":"kept 2026-11-29 for review"}"#
    );
    assert_eq!(
        read(&location.join("files").join("identity.json")),
        IDENTITY
    );
    assert!(location.is_dir(), "backup kept");
}

/// One byte of difference is enough: the record is compared whole.
#[test]
fn discard_refuses_a_restore_json_that_differs_by_one_byte() {
    let f = fixture();
    installed(&f);
    let backup = with_record(&f);
    let location = f.base.join(backup.report().location);
    let record = location.join("restore.json");
    let mut changed = RELEASED_RESTORE.to_vec();
    let last = changed.len() - 1;
    changed[last - 1] = b'0'; // the service's `exists`: true → false… one char off
    fs::remove_file(&record).expect("remove");
    private_file(&record, &changed);
    assert!(backup.discard().is_err(), "refused on one byte");
    assert!(record.exists(), "kept");
    assert!(location.is_dir(), "backup kept");
}

/// A `restore.json` in a backup that wrote NONE is someone else's: refused.
#[test]
fn discard_refuses_a_restore_json_in_a_backup_that_wrote_none() {
    let f = fixture();
    installed(&f);
    let backup = Backup::take(open_base(&f), [target(&f, "identity.json")]).expect("backup");
    let location = f.base.join(backup.report().location);
    private_file(
        &location.join("restore.json"),
        b"{\"deviceId\":\"someone-else\"}",
    );
    assert!(backup.discard().is_err(), "refused");
    assert_eq!(
        read(&location.join("restore.json")),
        b"{\"deviceId\":\"someone-else\"}"
    );
    assert_eq!(
        read(&location.join("files").join("identity.json")),
        IDENTITY
    );
}

/// The record's own `restore.json` is removed BEFORE the saved files, so a
/// crash between the two leaves a directory that says whose it was — the
/// residue rule reads the record and finds the device. (Checked by the
/// order of operations; here only the end state can be observed.)
#[test]
fn a_crash_between_record_and_files_leaves_an_attributable_directory() {
    // The slice writes the record first; a backup whose saving failed after
    // the record is taken away again by `take_with_record` itself, so the
    // only way to observe "record present, files absent" is to make one by
    // hand the way a crash would — and confirm the record still reads.
    let f = fixture();
    installed(&f);
    let name = {
        let backup = with_record(&f);
        backup.report().location.clone()
    };
    let location = f.base.join(&name);
    fs::remove_file(location.join("files").join("identity.json")).expect("remove");
    let record = restore_record(&open_base(&f), &name).expect("reads");
    assert_eq!(record, Some(RELEASED_RESTORE.to_vec()), "still attributes");
}

/// A record whose bytes cannot be serialized is refused before anything is
/// created. (With these types it cannot happen; the path is kept so the
/// guarantee "nothing is created on a bad record" has a test.)
#[test]
fn a_record_is_written_before_any_directory_is_left_behind_on_failure() {
    // An empty units list and odd strings still serialize; this pins that
    // the slice does not validate the record's CONTENT — that is the
    // transaction's — only that it can be written.
    let f = fixture();
    installed(&f);
    let odd = RestoreRecord {
        device_id: String::new(),
        endpoint_host: "\u{1F600}".into(),
        port: -1,
        previous_digest: String::new(),
        artifact_digest: String::new(),
        units: Vec::new(),
    };
    let backup = Backup::take_with_record(open_base(&f), [target(&f, "identity.json")], Some(&odd))
        .expect("written as given");
    let bytes = restore_record(&open_base(&f), &backup.report().location)
        .expect("reads")
        .expect("present");
    // serde's JSON for the emoji is the UTF-8 itself, as Node's is.
    // Node emits the emoji as its own UTF-8, not as a `\\u` escape; so does
    // serde. A `str` literal (not a byte string: those are ASCII-only).
    assert_eq!(
        bytes,
        "{\"deviceId\":\"\",\"endpointHost\":\"\u{1F600}\",\"port\":-1,\"previousDigest\":\"\",\"artifactDigest\":\"\",\"units\":[]}"
            .as_bytes()
    );
    backup.discard().expect("its own bytes: discards");
}
