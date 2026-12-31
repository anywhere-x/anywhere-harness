//! On-host tests for the handle-bound file access primitives. Compiled only
//! for Windows, and meaningful only when run on a real Windows host with an
//! NTFS volume as the temp directory.
//!
//! Each test names the invariant it checks. They follow the Node Device's file
//! publication contract (DV-16, DV-30, DV-34):
//!
//! * **The access metadata read is the destination's.** It comes through a
//!   handle bound to the object that was at the path, and stays that object's
//!   after the path is replaced.
//! * **Only a regular file is a destination.** A folder or a reparse point at
//!   the name is refused before anything is read from it.
//! * **A copy is confirmed, not assumed.** `apply_to` returns `Ok` only when
//!   reading the staged file back gives the same owner, group, access list and
//!   protection bit.
//! * **A failed rename settles nothing.** The test asserts the failure carries
//!   the kernel's error and no verdict; it deliberately does not assert
//!   anything about the destination's state after a failed rename, because
//!   that is the inference the contract forbids.
//!
//! These tests can only assert what is observable through this crate and
//! `std`. That the access list carried across is the right one *for another
//! account* — a deny entry, a protected list, an owner other than the current
//! user — needs a tool that reads security descriptors (`Get-Acl`) and a
//! second account. It is listed as real-host work in
//! `semantic/issues/Q-0068.md` (「文件覆写 FFI」).
//! A host whose temp directory is not NTFS (FAT, exFAT, a network share) may
//! fail these for reasons that are the file system's, not the code's.

#![cfg(windows)]
#![deny(unsafe_code)]

use anywhere_device_job_windows::file_access::{Access, Destination, ParentDirectory, rename_over};

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::windows::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

/// `DELETE` plus the ordinary write rights: what a staged file must be opened
/// with for `rename_over` to be able to rename it. Kept as a literal here so
/// the test does not depend on the crate re-exporting a Win32 constant.
const STAGED_ACCESS: u32 = 0x120116 | 0x10000 | 0x40000 | 0x80000;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let base = std::env::temp_dir();
        for _ in 0..128 {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = base.join(format!("anywhere-file-access-test-{}-{id}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Self(std::fs::canonicalize(path).unwrap()),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("fixture: {e}"),
            }
        }
        panic!("no fixture")
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    fn private_file(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let path = self.path(name);
        fs::write(&path, bytes).unwrap();
        icacls(&path, &["/inheritance:r", "/grant:r", &format!("*{}:(F)", Self::account())]);
        path
    }

    /// The running account's SID, as SDDL: the one trustee an owner-only
    /// list names.
    fn account() -> &'static str {
        static SID: std::sync::OnceLock<String> = std::sync::OnceLock::new();
        SID.get_or_init(|| {
            let output = std::process::Command::new("whoami")
                .args(["/user", "/fo", "csv", "/nh"])
                .output().expect("read current account SID");
            assert!(output.status.success(), "whoami failed: {output:?}");
            String::from_utf8_lossy(&output.stdout).split(',')
                .map(|field| field.trim().trim_matches('"'))
                .find(|field| field.starts_with("S-1-"))
                .expect("whoami must return an account SID").to_owned()
        })
    }

    /// Create a file the way a publisher stages one: new, writable, and
    /// holding `DELETE` so its handle can be renamed.
    fn staged(&self, name: &str, bytes: &[u8]) -> File {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .access_mode(STAGED_ACCESS)
            .open(self.path(name))
            .expect("staged file");
        file.write_all(bytes).expect("write staged");
        file
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Rewrites or widens a file's access list with the host's own tool. Every
/// trustee is named by SID (`*S-1-…`), so a well-known group such as
/// `BUILTIN\Users` needs neither a second account nor a name lookup.
fn icacls(path: &Path, arguments: &[&str]) {
    let output = std::process::Command::new("icacls")
        .arg(path)
        .args(arguments)
        .output()
        .expect("set the fixture ACL");
    assert!(output.status.success(), "icacls failed: {output:?}");
}

#[test]
fn open_reports_a_missing_destination_as_none_without_creating_it() {
    let fixture = Fixture::new();
    let file = fixture.path("missing");

    assert!(Destination::open(&file).unwrap().is_none());
    assert_eq!(fs::symlink_metadata(&file).unwrap_err().kind(), io::ErrorKind::NotFound);
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 0);
}

#[test]
fn access_is_bound_to_the_object_a_handle_opened_not_to_the_path() {
    let fixture = Fixture::new();
    // NTFS can clear inherited ACE markers when the displaced file loses its
    // parent entry. Give the original an explicit ACL to isolate handle identity.
    let file = fixture.private_file("file", b"first");

    let destination = Destination::open(&file).unwrap().expect("destination exists");
    let before = destination.access().unwrap();
    let identity = destination.identity().unwrap();

    // Replace the path with another object, the way a concurrent publisher
    // would, by renaming a fresh file over the name.
    let replacement = fixture.staged("replacement", b"second");
    let parent = ParentDirectory::open(&fixture.0).unwrap();
    rename_over(&replacement, &parent, "file").expect("rename replaces");

    // The handle still refers to the first object: same identity, same access.
    assert_eq!(destination.identity().unwrap(), identity);
    assert_eq!(destination.access().unwrap(), before);
    // And the path now names a different object.
    assert_ne!(
        Destination::open(&file).unwrap().unwrap().identity().unwrap(),
        identity
    );
    assert_eq!(fs::read(&file).unwrap(), b"second");
}

#[test]
fn access_of_the_same_file_read_twice_is_equal() {
    let fixture = Fixture::new();
    let file = fixture.path("file");
    fs::write(&file, b"content").unwrap();

    let first = Destination::open(&file).unwrap().unwrap().access().unwrap();
    let second = Destination::open(&file).unwrap().unwrap().access().unwrap();
    // Two independent handles to one object give one access snapshot: the
    // comparison `apply_to` relies on is not perturbed by reading.
    assert_eq!(first, second);
}

#[test]
fn apply_to_installs_the_destination_access_on_the_staged_file_and_confirms_it() {
    let fixture = Fixture::new();
    let destination_path = fixture.path("destination");
    fs::write(&destination_path, b"destination").unwrap();
    let access = Destination::open(&destination_path).unwrap().unwrap().access().unwrap();

    let staged = fixture.staged("staged", b"staged");

    access.apply_to(&staged).unwrap();

    // Confirmed by reading it back: the staged file's access is now the
    // destination's, owner, group, list and protection bit alike.
    assert_eq!(Access::of(&staged).unwrap(), access);
    // And still so when read through a second, independent handle.
    assert_eq!(Access::of(&File::open(fixture.path("staged")).unwrap()).unwrap(), access);
}

#[test]
fn apply_to_refuses_a_staged_file_it_cannot_write_and_leaves_the_destination_alone() {
    let fixture = Fixture::new();
    let destination_path = fixture.path("destination");
    fs::write(&destination_path, b"destination").unwrap();
    let access = Destination::open(&destination_path).unwrap().unwrap().access().unwrap();

    // Use a different ACL so copying the access requires an actual write.
    // The read-only handle can inspect that ACL but cannot change it.
    let staged = fixture.private_file("staged", b"staged");
    let read_only = File::open(staged).unwrap();
    let before = Access::of(&read_only).unwrap();
    assert_ne!(before, access);
    let failure = access.apply_to(&read_only).unwrap_err();

    assert_eq!(failure.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(Access::of(&read_only).unwrap(), before);
    assert_eq!(fs::read(&destination_path).unwrap(), b"destination");
}

#[test]
fn rename_over_replaces_the_destination_with_the_staged_object() {
    let fixture = Fixture::new();
    let destination = fixture.path("file");
    fs::write(&destination, b"old content long enough to notice").unwrap();

    let staged = fixture.staged("staged", b"new");
    let staged_identity = Destination::open(&fixture.path("staged")).unwrap().unwrap().identity().unwrap();
    let parent = ParentDirectory::open(&fixture.0).unwrap();

    rename_over(&staged, &parent, "file").unwrap();

    assert_eq!(fs::read(&destination).unwrap(), b"new");
    // The name now resolves to the staged object.
    assert_eq!(Destination::open(&destination).unwrap().unwrap().identity().unwrap(), staged_identity);
    // The staged name is gone: only the destination remains.
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}

#[test]
fn rename_over_publishes_an_empty_file_and_leaves_nothing_behind() {
    let fixture = Fixture::new();
    let destination = fixture.path("file");
    fs::write(&destination, b"old").unwrap();

    let staged = fixture.staged("staged", b"");
    let parent = ParentDirectory::open(&fixture.0).unwrap();

    rename_over(&staged, &parent, "file").unwrap();

    assert_eq!(fs::metadata(&destination).unwrap().len(), 0);
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}

#[test]
fn rename_over_creates_the_entry_when_the_destination_name_is_free() {
    let fixture = Fixture::new();
    let destination = fixture.path("file");
    let staged = fixture.staged("staged", b"new");
    let parent = ParentDirectory::open(&fixture.0).unwrap();

    rename_over(&staged, &parent, "file").unwrap();

    assert_eq!(fs::read(&destination).unwrap(), b"new");
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}

#[test]
fn rename_over_names_the_entry_relative_to_the_directory_handle() {
    // A sub-folder and a file of the same name beside it: renaming into the
    // sub-folder's handle must land inside it, not beside it.
    let fixture = Fixture::new();
    fs::create_dir(fixture.path("inner")).unwrap();
    let staged = fixture.staged("staged", b"inside");
    let inner = ParentDirectory::open(&fixture.path("inner")).unwrap();

    rename_over(&staged, &inner, "placed").unwrap();

    assert_eq!(fs::read(fixture.path("inner/placed")).unwrap(), b"inside");
    assert_eq!(fs::symlink_metadata(fixture.path("placed")).unwrap_err().kind(), io::ErrorKind::NotFound);
}

#[test]
fn parent_directory_cannot_be_replaced_while_a_publish_handle_is_open() {
    let fixture = Fixture::new();
    fs::create_dir(fixture.path("inner")).unwrap();
    let staged = fixture.staged("staged", b"inside");
    let inner = ParentDirectory::open(&fixture.path("inner")).unwrap();
    assert!(fs::rename(fixture.path("inner"), fixture.path("moved")).is_err());

    rename_over(&staged, &inner, "placed").unwrap();

    assert_eq!(fs::read(fixture.path("inner/placed")).unwrap(), b"inside");
    assert!(!fixture.path("moved").exists());
}

#[test]
fn rename_over_refuses_a_name_that_is_not_a_single_file_name() {
    let fixture = Fixture::new();
    let staged = fixture.staged("staged", b"x");
    let parent = ParentDirectory::open(&fixture.0).unwrap();
    // Hold a second handle to the same staged object: the first file is
    // consumed by each failing attempt only in the sense of being borrowed.
    for name in ["", ".", "..", "a/b", "a\\b", "sub/../x", "nul\0byte"] {
        let failure = rename_over(&staged, &parent, name).unwrap_err();
        assert_eq!(failure.source().kind(), io::ErrorKind::InvalidInput, "{name:?}");
    }
    // Nothing was renamed: the staged file is still where it was and nothing
    // else exists.
    assert_eq!(fs::read(fixture.path("staged")).unwrap(), b"x");
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}

#[test]
fn rename_over_fails_when_the_handle_lacks_delete_access() {
    let fixture = Fixture::new();
    let destination = fixture.path("file");
    fs::write(&destination, b"old").unwrap();
    // An ordinary `File::create` handle holds `GENERIC_WRITE` and no `DELETE`.
    let staged = File::create(fixture.path("staged")).unwrap();
    let parent = ParentDirectory::open(&fixture.0).unwrap();

    let failure = rename_over(&staged, &parent, "file").unwrap_err();

    // The kernel's refusal, carried as-is: a Win32 error code, not one of
    // this module's own `InvalidInput` refusals. Which code it is depends on
    // the file system; the contract is that it is the kernel's and not ours.
    assert!(failure.source().raw_os_error().is_some(), "{failure}");
    assert_ne!(failure.source().kind(), io::ErrorKind::InvalidInput, "{failure}");
}

#[test]
fn rename_failure_exposes_the_kernel_error_and_nothing_else() {
    // The type is the contract: a failed rename carries an `io::Error` and
    // offers no method that answers "was it published". This test exists so
    // that adding such a method is a deliberate change to this file.
    let fixture = Fixture::new();
    let staged = fixture.staged("staged", b"x");
    let parent = ParentDirectory::open(&fixture.0).unwrap();
    let failure = rename_over(&staged, &parent, "").unwrap_err();

    let source: &io::Error = failure.source();
    let _: &dyn std::error::Error = &failure;
    assert_eq!(source.kind(), io::ErrorKind::InvalidInput);
}

#[test]
fn a_staged_file_with_the_destination_access_publishes_with_that_access() {
    // The whole sequence the module exists for, end to end: read the
    // destination's access through its handle, install it on the staged file
    // and confirm, re-read the destination and compare, then rename.
    let fixture = Fixture::new();
    let destination_path = fixture.path("file");
    fs::write(&destination_path, b"old").unwrap();
    let destination = Destination::open(&destination_path).unwrap().unwrap();
    let access = destination.access().unwrap();

    let staged = fixture.staged("staged", b"new");
    access.apply_to(&staged).unwrap();

    // Re-read immediately before the rename; refuse on any difference.
    assert_eq!(destination.access().unwrap(), access);
    let parent = ParentDirectory::open(&fixture.0).unwrap();
    rename_over(&staged, &parent, "file").unwrap();

    // The published object carries the destination's access, not the staged
    // file's original one.
    let published = Destination::open(&destination_path).unwrap().unwrap();
    assert_eq!(published.access().unwrap(), access);
    assert_eq!(fs::read(&destination_path).unwrap(), b"new");
}

#[test]
fn open_refuses_a_directory_rather_than_read_its_access() {
    let fixture = Fixture::new();
    fs::create_dir(fixture.path("folder")).unwrap();

    let failure = Destination::open(&fixture.path("folder")).unwrap_err();
    assert_eq!(failure.kind(), io::ErrorKind::InvalidInput);
    // The folder is untouched: nothing was opened for writing, nothing made.
    assert_eq!(fs::read_dir(fixture.path("folder")).unwrap().count(), 0);
}

#[test]
fn parent_directory_opens_a_folder_and_refuses_a_file() {
    let fixture = Fixture::new();
    fs::create_dir(fixture.path("folder")).unwrap();
    fs::write(fixture.path("file"), b"x").unwrap();

    assert!(ParentDirectory::open(&fixture.path("folder")).is_ok());
    // A file is not a folder, and the constructor says so before any rename
    // could name it as a root.
    assert_eq!(
        ParentDirectory::open(&fixture.path("file")).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        ParentDirectory::open(&fixture.path("missing")).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
}

#[test]
fn open_refuses_a_reparse_point_when_the_host_can_create_one() {
    // Creating a symbolic link needs a privilege an ordinary user may not
    // hold. When it cannot be created the test says so and returns; it does
    // not pass as if it had checked something.
    let fixture = Fixture::new();
    fs::write(fixture.path("target"), b"x").unwrap();
    let link = fixture.path("link");
    if std::os::windows::fs::symlink_file(fixture.path("target"), &link).is_err() {
        eprintln!("skipped: this host cannot create a symbolic link");
        return;
    }

    let failure = Destination::open(&link).unwrap_err();
    assert_eq!(failure.kind(), io::ErrorKind::InvalidInput);
    // The link and its target are both untouched.
    assert!(fs::symlink_metadata(&link).unwrap().file_type().is_symlink());
    assert_eq!(fs::read(fixture.path("target")).unwrap(), b"x");
}

#[test]
fn open_refuses_a_path_containing_a_nul() {
    let failure = Destination::open(Path::new("c:\\tmp\\a\0b")).unwrap_err();
    assert_eq!(failure.kind(), io::ErrorKind::InvalidInput);
}

#[test]
fn debug_output_does_not_name_accounts() {
    let fixture = Fixture::new();
    let file = fixture.path("file");
    fs::write(&file, b"x").unwrap();
    let access = Destination::open(&file).unwrap().unwrap().access().unwrap();

    let text = format!("{access:?}");
    assert!(text.starts_with("Access {"), "{text}");
    assert!(text.contains("protected:"), "{text}");
    // No SID, account or domain name can appear: only a byte count and a bool.
    assert_eq!(text.matches(':').count(), 2, "{text}");
}

// ---------------------------------------------------------------------------
// Private-file verification (DV-44)
// ---------------------------------------------------------------------------
//
// What these can observe through this crate and `std` on a real NTFS host:
// the running account's own freshly created file verifies private; the
// verification is bound to the object a handle opened, not to the path; a
// directory and a reparse point are refused as not private; and a file whose
// list admits another account is refused. Widening the list needs a tool
// (`icacls`) and — to be meaningful — a second account; when the tool cannot
// widen it, the test says so and returns rather than passing as if it had.

use anywhere_device_job_windows::file_access::{Privacy, verify_private};

/// Open a file the way the Device opens private material: read-only, without
/// following a final reparse point (`FILE_FLAG_OPEN_REPARSE_POINT` is
/// `0x00200000`), for `READ_CONTROL` too.
fn open_private(path: &Path) -> File {
    OpenOptions::new()
        .read(true)
        .access_mode(0x80000000 | 0x20000)
        .custom_flags(0x00200000)
        .open(path)
        .expect("open for reading")
}

#[test]
fn a_file_the_running_account_created_is_private() {
    let fixture = Fixture::new();
    let path = fixture.private_file("private", b"material");

    assert_eq!(verify_private(&open_private(&path)).unwrap(), Privacy::Private);
}

#[test]
fn verification_is_bound_to_the_object_a_handle_opened() {
    let fixture = Fixture::new();
    let path = fixture.private_file("file", b"first");
    let opened = open_private(&path);
    let before = verify_private(&opened).unwrap();

    // Replace the path with another object of the same account. The handle
    // still refers to the first object, so its verdict does not change; a
    // fresh open of the same path verifies the new object on its own.
    fs::rename(&path, fixture.path("moved")).unwrap();
    fixture.private_file("file", b"second");
    assert_eq!(verify_private(&opened).unwrap(), before);
    assert_eq!(verify_private(&open_private(&path)).unwrap(), Privacy::Private);
}

#[test]
fn a_missing_file_cannot_be_verified_and_nothing_is_created() {
    let fixture = Fixture::new();
    let path = fixture.path("missing");

    assert_eq!(
        OpenOptions::new().read(true).access_mode(0x80000000 | 0x20000).custom_flags(0x00200000).open(&path).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert_eq!(fs::symlink_metadata(&path).unwrap_err().kind(), io::ErrorKind::NotFound);
}

#[test]
fn a_directory_is_not_a_private_file() {
    // `verify_private` takes a file handle and reads its descriptor; a
    // directory's descriptor is not a file's. The caller is expected to
    // refuse a directory before the bytes are read, which is what the
    // Device's own `is_file` check does; here the directory is refused by
    // the open flags a private read uses, since they do not carry
    // `FILE_FLAG_BACKUP_SEMANTICS`.
    let fixture = Fixture::new();
    let opened = OpenOptions::new()
        .read(true)
        .access_mode(0x80000000 | 0x20000)
        .custom_flags(0x00200000)
        .open(&fixture.0);
    assert!(opened.is_err(), "a directory must not open as a private file");
}

#[test]
fn a_reparse_point_is_refused_when_the_host_can_create_one() {
    let fixture = Fixture::new();
    fs::write(fixture.path("target"), b"x").unwrap();
    let link = fixture.path("link");
    if std::os::windows::fs::symlink_file(fixture.path("target"), &link).is_err() {
        eprintln!("skipped: this host cannot create a symbolic link");
        return;
    }
    // The open does not follow the link, so the object verified is the link
    // itself; a reparse point is never a private file. The open is not
    // unwrapped: whether this host lets a link be opened this way or refuses
    // it, the link's target must stay untouched.
    let opened = OpenOptions::new()
        .read(true)
        .access_mode(0x80000000 | 0x20000)
        .custom_flags(0x00200000)
        .open(&link);
    assert_eq!(fs::read(fixture.path("target")).unwrap(), b"x");
    if let Ok(opened) = opened {
        assert!(opened.metadata().unwrap().file_type().is_symlink());
        // A reparse point is not a regular file; the Device refuses it on
        // that fact before any descriptor is read, and so does this test.
        assert_eq!(verify_private(&opened).unwrap(), Privacy::Shared);
    }
}

#[test]
fn a_file_that_admits_another_account_is_not_private() {
    let fixture = Fixture::new();
    let path = fixture.private_file("shared", b"material");
    assert_eq!(verify_private(&open_private(&path)).unwrap(), Privacy::Private);

    // Widen the list with the host's own tool. `Everyone` is a well-known SID
    // every account can name, so no second account is needed to make the
    // file readable by someone other than the owner.
    let widened = std::process::Command::new("icacls")
        .arg(&path)
        .args(["/grant", "*S-1-1-0:(R)"])
        .output().expect("widen the fixture ACL");
    assert!(widened.status.success(), "icacls failed: {widened:?}");

    assert_eq!(verify_private(&open_private(&path)).unwrap(), Privacy::Shared);
    assert_eq!(
        verify_private(&open_private(&path)).unwrap().ensure_private().unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
}

/// The link count is one of the facts POSIX holds a private file to
/// (`nlink == 1`), and it is read on the same handle: a second hard link is
/// a second name for the bytes, and the verification of one name does not
/// cover what the other name's entry may be swapped to be.
#[test]
fn a_private_file_with_one_name_verifies_and_a_second_hard_link_is_refused() {
    let fixture = Fixture::new();
    let path = fixture.private_file("linked", b"material");
    assert_eq!(verify_private(&open_private(&path)).unwrap(), Privacy::Private);

    let second = fixture.path("second-name");
    if let Err(error) = fs::hard_link(&path, &second) {
        eprintln!("skipped: this host's temp directory cannot make a hard link: {error}");
        return;
    }
    assert_eq!(verify_private(&open_private(&path)).unwrap(), Privacy::Shared, "the first name's handle reads the count");
    assert_eq!(verify_private(&open_private(&second)).unwrap(), Privacy::Shared, "and so does the second's");
    assert_eq!(
        verify_private(&open_private(&path)).unwrap().ensure_private().unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );

    // Back to one name: the count is read per call, on the handle, so the
    // very same object verifies again.
    fs::remove_file(&second).unwrap();
    assert_eq!(verify_private(&open_private(&path)).unwrap(), Privacy::Private);
}

// ---------------------------------------------------------------------------
// Public-file verification: writable by the owner alone (DV-44)
// ---------------------------------------------------------------------------
//
// What these can observe through this crate and `std` on a real NTFS host,
// each case an owner-only file with one grant added by the host's own tool:
// a list that also gives `SYSTEM` and administrators full control, or
// `OWNER RIGHTS`, is still the owner's alone; any write right granted to
// `BUILTIN\Users` — a group the owner may well belong to, named by its
// well-known SID — makes the file writable by others; read and execute rights
// alone do not, which is what makes a world-readable certificate legitimate;
// and an entry that applies to children only grants nothing on the file.

use anywhere_device_job_windows::file_access::writable_by_others;

/// Add one grant for `BUILTIN\Users` (S-1-5-32-545) to an owner-only file.
fn granted_to_users(path: &Path, right: &str) {
    icacls(path, &["/grant", &format!("*S-1-5-32-545:{right}")]);
}

#[test]
fn a_file_only_its_owner_may_write_is_not_writable_by_others() {
    let fixture = Fixture::new();
    let path = fixture.private_file("owner.pem", b"certificate");
    assert!(!writable_by_others(&open_private(&path)).unwrap(), "the owner alone");

    // The machine's own accounts are not another user. This is also the list
    // an ordinary inherited ACL under a profile folder comes to, so refusing
    // it would refuse nearly every properly installed certificate.
    icacls(&path, &["/grant", "*S-1-5-18:(F)"]);
    icacls(&path, &["/grant", "*S-1-5-32-544:(F)"]);
    assert!(
        !writable_by_others(&open_private(&path)).unwrap(),
        "SYSTEM and administrators are not another account"
    );
}

#[test]
fn an_owner_rights_entry_is_the_owner_s() {
    // `OWNER RIGHTS` (S-1-3-4) resolves to whoever owns the object, so a list
    // granting full control to it alone grants nothing to another account.
    let fixture = Fixture::new();
    let path = fixture.path("owner-rights.pem");
    fs::write(&path, b"certificate").unwrap();
    icacls(&path, &["/inheritance:r", "/grant:r", "*S-1-3-4:(F)"]);
    assert!(!writable_by_others(&open_private(&path)).unwrap());
}

#[test]
fn a_file_another_account_may_write_is_writable_by_others() {
    let fixture = Fixture::new();
    // Every way `icacls` can say "write": generic write (stored as the
    // generic bit, so this is the case that needs the file's generic
    // mapping), modify, full, the specific data and attribute rights, and
    // the three rights that dispose of the object itself.
    let rights = [
        "(W)", "(M)", "(F)", "(GW)", "(GA)", "(WD)", "(AD)", "(WA)", "(WEA)", "(DE)", "(WDAC)",
        "(WO)",
    ];
    for (index, right) in rights.iter().enumerate() {
        let path = fixture.private_file(&format!("write-{index}.pem"), b"certificate");
        granted_to_users(&path, right);
        assert!(
            writable_by_others(&open_private(&path)).unwrap(),
            "BUILTIN\\Users:{right} may write"
        );
    }
}

#[test]
fn a_file_another_account_may_only_read_is_not_writable_by_others() {
    let fixture = Fixture::new();
    // Reading and executing are not writing.
    let rights = ["(R)", "(RX)", "(GR)", "(GE)", "(RC)", "(RD)", "(RA)", "(REA)", "(X)", "(S)"];
    for (index, right) in rights.iter().enumerate() {
        let path = fixture.private_file(&format!("read-{index}.pem"), b"certificate");
        granted_to_users(&path, right);
        assert!(
            !writable_by_others(&open_private(&path)).unwrap(),
            "BUILTIN\\Users:{right} may not write"
        );
    }
    // And `Everyone`, the trustee a world-readable file is granted to.
    let path = fixture.private_file("world.pem", b"certificate");
    icacls(&path, &["/grant", "*S-1-1-0:(R)"]);
    assert!(!writable_by_others(&open_private(&path)).unwrap(), "Everyone:(R) is a readable certificate, not a writable one");
}

#[test]
fn an_entry_that_applies_to_children_only_grants_nothing_on_the_file() {
    let fixture = Fixture::new();
    let path = fixture.private_file("inherit-only.pem", b"certificate");
    icacls(&path, &["/grant", "*S-1-5-32-545:(OI)(CI)(IO)(M)"]);
    assert!(!writable_by_others(&open_private(&path)).unwrap());
}
#[test]
fn a_private_directory_can_be_published_through_its_handle() {
    use anywhere_device_job_windows::filesystem::{self, OpenKind};
    let fixture = Fixture::new();
    let parent = filesystem::open(None, &fixture.0, OpenKind::Directory).unwrap();
    let staged = filesystem::open(Some(&parent), Path::new("staged"), OpenKind::CreateDirectory).unwrap();
    let opened = filesystem::open(Some(&parent), Path::new("staged"), OpenKind::Delete).unwrap();
    assert_eq!(anywhere_device_job_windows::Identity::of(&staged).unwrap(), anywhere_device_job_windows::Identity::of(&opened).unwrap());
    let child = filesystem::open(Some(&staged), Path::new("nested"), OpenKind::CreateDirectory).unwrap();
    let file = filesystem::open(Some(&child), Path::new("content"), OpenKind::CreateFile).unwrap();
    drop(file);
    drop(child);
    filesystem::publish(&opened, &parent, std::ffi::OsStr::new("published")).unwrap();
    assert!(fixture.path("published").is_dir());
}
