//! The crate's own publication and range-read primitives, checked in-process
//! rather than through a Device. Moved here from `tests/work_files.rs` so the
//! plain `stat`/`write`/`create_new` entries stay `pub(crate)` and test-only:
//! the shipped file Device reads and publishes through `local_ipc::files`,
//! which wraps the same `publish_write`/`publish_new`/`read_open_range`
//! internals with its own receipts.
use crate::{EntryKind, FileStat, create_new, read_range, stat, write};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Barrier;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root = fs::canonicalize(std::env::temp_dir()).unwrap();
        for _ in 0..128 {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = root.join(format!("anywhere-device-test-{}-{id}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => panic!("failed to create test fixture: {err}"),
            }
        }
        panic!("could not allocate a test fixture");
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn stat_keeps_file_directory_and_missing_metadata_behavior() {
    let fixture = Fixture::new();
    let file = fixture.path("file");
    fs::write(&file, b"hello").unwrap();

    assert_eq!(
        stat(&file).unwrap(),
        FileStat {
            kind: EntryKind::File,
            size_bytes: Some(5)
        }
    );
    assert_eq!(
        stat(&fixture.0).unwrap(),
        FileStat {
            kind: EntryKind::Directory,
            size_bytes: None
        }
    );
    assert_eq!(
        stat(&fixture.path("missing")).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
}

#[test]
fn range_read_returns_at_most_the_requested_bytes() {
    let fixture = Fixture::new();
    let file = fixture.path("file");
    fs::write(&file, b"a\0\xffb\nc").unwrap();

    assert_eq!(read_range(&file, 1, 2).unwrap(), b"\0\xff");
    assert_eq!(read_range(&file, 4, 10).unwrap(), b"\nc");
    assert!(read_range(&file, 1, 0).unwrap().is_empty());
    assert!(read_range(&file, 6, 2).unwrap().is_empty());
    assert!(read_range(&file, 100, 2).unwrap().is_empty());
    assert_eq!(
        read_range(&fixture.path("missing"), 0, 2)
            .unwrap_err()
            .kind(),
        io::ErrorKind::NotFound
    );
    assert!(read_range(&fixture.0, 0, 2).is_err());
    assert_eq!(
        read_range(Path::new("relative-file"), 0, 2)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn write_publishes_a_new_file_and_creates_missing_parents() {
    let fixture = Fixture::new();
    let file = fixture.path("missing/subdir/file");

    write(&file, b"new\0\xff").unwrap();

    assert_eq!(fs::read(&file).unwrap(), b"new\0\xff");
    assert_eq!(fs::read_dir(file.parent().unwrap()).unwrap().count(), 1);
}

#[cfg(unix)]
#[test]
fn new_work_files_do_not_get_group_or_other_access() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = Fixture::new();
    let written = fixture.path("written");
    let created = fixture.path("created");
    write(&written, b"write").unwrap();
    create_new(&created, b"create").unwrap();

    for file in [written, created] {
        assert_eq!(fs::metadata(&file).unwrap().permissions().mode() & 0o077, 0);
    }
}

#[cfg(windows)]
#[test]
fn windows_new_write_inherits_parent_access_like_an_ordinary_file() {
    use anywhere_device_job_windows::file_access::Destination;

    let fixture = Fixture::new();
    let ordinary = fixture.path("ordinary");
    let published = fixture.path("published");
    let deny = std::process::Command::new("icacls")
        .arg(&fixture.0)
        .args(["/deny", "*S-1-5-32-546:(OI)(CI)(R)"])
        .output()
        .unwrap();
    assert!(deny.status.success(), "could not prepare the inherited deny: {deny:?}");
    fs::write(&ordinary, b"ordinary").unwrap();
    write(&published, b"published").unwrap();

    let access = |file: &Path| Destination::open(file).unwrap().unwrap().access().unwrap();
    assert!(access(&ordinary) == access(&published), "published access must reflect the parent ACL");
}

#[cfg(windows)]
#[test]
fn windows_overwrite_replaces_a_file_first_published_by_device() {
    let fixture = Fixture::new();
    let file = fixture.path("file");
    write(&file, b"first").unwrap();
    write(&file, b"second").unwrap();
    assert_eq!(fs::read(&file).unwrap(), b"second");
}

#[cfg(windows)]
#[test]
fn windows_overwrite_replaces_the_file_and_preserves_its_access_control() {
    use anywhere_device_job_windows::file_access::Destination;

    let fixture = Fixture::new();
    let file = fixture.path("file");
    fs::write(&file, b"original").unwrap();
    let before = Destination::open(&file).unwrap().unwrap().access().unwrap();

    write(&file, b"replacement").unwrap();

    let after = Destination::open(&file).unwrap().unwrap().access().unwrap();
    assert_eq!(fs::read(&file).unwrap(), b"replacement");
    assert_eq!(after, before);
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}

#[cfg(windows)]
#[test]
fn windows_overwrite_rechecks_the_current_destination_before_publication() {
    use anywhere_device_job_windows::file_access::Destination;

    let fixture = Fixture::new();
    let file = fixture.path("file");
    let old = fixture.path("old");
    let replacement = fixture.path("replacement");
    fs::write(&file, b"original").unwrap();
    fs::write(&replacement, b"concurrent").unwrap();
    let granted = std::process::Command::new("icacls")
        .arg(&replacement)
        .args(["/grant", "*S-1-1-0:(R)"])
        .output().unwrap();
    assert!(granted.status.success(), "could not prepare the competing ACL: {granted:?}");
    let replacement_access = Destination::open(&replacement).unwrap().unwrap().access().unwrap();
    let original_access = Destination::open(&file).unwrap().unwrap().access().unwrap();
    assert_ne!(replacement_access, original_access);

    let result = crate::publish_write(&file, b"published", |_| {
        fs::rename(&file, &old)?;
        fs::rename(&replacement, &file)?;
        Ok(())
    });
    if let Err(error) = result {
        panic!("publication failed: {}", error.source);
    }

    assert_eq!(fs::read(&file).unwrap(), b"published");
    assert_eq!(Destination::open(&file).unwrap().unwrap().access().unwrap(), replacement_access);
    assert_eq!(fs::read(&old).unwrap(), b"original");
}

#[cfg(windows)]
#[test]
fn windows_write_adopts_a_concurrently_created_destination_acl() {
    use anywhere_device_job_windows::file_access::Destination;

    let fixture = Fixture::new();
    let file = fixture.path("file");
    let replacement = fixture.path("replacement");
    fs::write(&replacement, b"concurrent").unwrap();
    let granted = std::process::Command::new("icacls")
        .arg(&replacement)
        .args(["/grant", "*S-1-1-0:(R)"])
        .output().unwrap();
    assert!(granted.status.success(), "could not prepare the competing ACL: {granted:?}");
    let replacement_access = Destination::open(&replacement).unwrap().unwrap().access().unwrap();

    let result = crate::publish_write(&file, b"published", |_| {
        fs::rename(&replacement, &file)?;
        Ok(())
    });
    if let Err(error) = result {
        panic!("publication failed: {}", error.source);
    }

    assert_eq!(fs::read(&file).unwrap(), b"published");
    assert_eq!(Destination::open(&file).unwrap().unwrap().access().unwrap(), replacement_access);
}

#[cfg(unix)]
#[test]
fn overwrite_publishes_all_bytes_and_keeps_the_previous_open_file_intact() {
    use std::io::Read;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let fixture = Fixture::new();
    let file = fixture.path("file");
    fs::write(&file, b"longer old content").unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o640)).unwrap();
    let mut previous = fs::File::open(&file).unwrap();
    let previous_metadata = previous.metadata().unwrap();

    write(&file, b"new").unwrap();

    assert_eq!(fs::read(&file).unwrap(), b"new");
    let mut old = Vec::new();
    previous.read_to_end(&mut old).unwrap();
    assert_eq!(old, b"longer old content");
    let metadata = fs::metadata(&file).unwrap();
    assert_eq!(metadata.permissions().mode() & 0o777, 0o640);
    assert_eq!(metadata.uid(), previous_metadata.uid());
    assert_eq!(metadata.gid(), previous_metadata.gid());

    write(&file, b"").unwrap();
    assert!(fs::read(&file).unwrap().is_empty());
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}

#[cfg(unix)]
#[test]
fn regular_publication_follows_a_link_and_exclusive_publication_claims_the_entry() {
    use std::os::unix::fs::symlink;

    let fixture = Fixture::new();
    let target = fixture.path("target");
    let link = fixture.path("link");
    fs::write(&target, b"referent").unwrap();
    symlink(&target, &link).unwrap();

    assert_eq!(stat(&link).unwrap(), stat(&target).unwrap());
    assert_eq!(read_range(&link, 0, 3).unwrap(), b"ref");
    write(&link, b"replacement").unwrap();
    assert_eq!(fs::read_link(&link).unwrap(), target);
    assert_eq!(fs::read(&target).unwrap(), b"replacement");

    fs::remove_file(&target).unwrap();
    assert_eq!(stat(&link).unwrap_err().kind(), io::ErrorKind::NotFound);
    assert_eq!(
        create_new(&link, b"replacement").unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(fs::read_link(&link).unwrap(), target);
    assert!(!target.exists());
    write(&link, b"recreated").unwrap();
    assert_eq!(fs::read_link(&link).unwrap(), target);
    assert_eq!(fs::read(target).unwrap(), b"recreated");
}

#[test]
fn create_new_never_replaces_an_existing_file_and_cleans_up() {
    let fixture = Fixture::new();
    let file = fixture.path("file");

    create_new(&file, b"original").unwrap();
    assert_eq!(
        create_new(&file, b"replacement").unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(fs::read(&file).unwrap(), b"original");
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}

#[test]
fn concurrent_create_new_publishes_one_complete_payload() {
    let fixture = Fixture::new();
    let file = fixture.path("file");
    let writers = 8;
    let gate = Barrier::new(writers.into());

    let results = thread::scope(|scope| {
        let tasks = (0..writers)
            .map(|id| {
                let (file, gate) = (&file, &gate);
                scope.spawn(move || {
                    let payload = vec![id; 8192];
                    gate.wait();
                    (id, create_new(file, &payload))
                })
            })
            .collect::<Vec<_>>();
        tasks
            .into_iter()
            .map(|task| task.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut winners = Vec::new();
    for (id, result) in results {
        match result {
            Ok(()) => winners.push(id),
            Err(err) => assert_eq!(err.kind(), io::ErrorKind::AlreadyExists),
        }
    }
    assert_eq!(winners.len(), 1);
    assert_eq!(fs::read(&file).unwrap(), vec![winners[0]; 8192]);
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}
