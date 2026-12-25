//! The Rust Device PACKAGE on disk, verified the way a unit's
//! `ExecStartPre` verifies it — for any caller that is about to run, switch
//! to or rely on a package, and wants to know BEFORE it acts that the
//! package is the one it names.
//!
//! The rule is the product's `packagePreflightScript`
//! (`ssh-device-rust-unit.ts`), which the units run before the Device
//! starts. It is restated here, check for check, so that a management
//! action can make the same decision without starting anything:
//!
//! | What | Rule |
//! |---|---|
//! | `<base>/` | directory, not a link, owned by this account, not group- or other-writable |
//! | `<base>/<archive>/` | directory, not a link, owned by this account, mode `700` or `2700` |
//! | `.anywhere-artifact-sha256` | ordinary file, owned, `0600`, 65 bytes, exactly `<archive>\n` |
//! | `.anywhere-device-sha256` | ordinary file, owned, `0600`, 65 bytes, exactly `<device>\n` |
//! | `bin/` | directory, owned, not group- or other-writable |
//! | `bin/anywhere-device` | ordinary file, not a link, executable, owned, not g/o-writable, SHA-256 = `<device>` |
//!
//! Two digests, two facts: `archive` names the package DIRECTORY and is
//! what the unit's `# AnywhereDeviceArtifact=` marker carries; `device` is the
//! SHA-256 of the executable itself, what the unit's `ExecStartPre` pins.
//! A caller supplies both explicitly and this module holds the bytes on
//! disk to them. Nothing is inferred from a unit's text.
//!
//! Every check is made on a descriptor — the directory is opened once,
//! never through a link, and every file is opened relative to THAT
//! descriptor — so a path swapped after the open changes nothing about
//! what is verified. Nothing is written, nothing is executed, and no
//! refusal names a path or quotes a byte: the caller learns THAT the
//! package is not what it said, never what was found instead.
//!
//! No dependency on systemd, on a transaction or on any layout: the caller
//! names the package directory's parent (`base`) and the archive digest,
//! and gets back one answer. The manual (non-systemd) upgrade and the
//! systemd switch share this one implementation.

use std::{ffi::OsStr, io::Read, path::Path};

use rustix::fs::{FileType, Mode, OFlags, fstat, openat};
use sha2::{Digest, Sha256};

use super::super::credentials::released_private_file_at;
use super::super::wire::{digest, hex};

/// 53: the status both the released start path and the ordinary SSH start
/// script report for a Rust package that could not be verified.
pub(crate) const REJECTED: u8 = 53;

/// The two marker files a published package carries beside its `bin/`,
/// each `<64 hex>\n`: 65 bytes, owner-private.
const ARCHIVE_MARKER: &str = ".anywhere-artifact-sha256";
const DEVICE_MARKER: &str = ".anywhere-device-sha256";
/// The executable, and the directory it lives in.
const BIN_DIRECTORY: &str = "bin";
const EXECUTABLE: &str = "anywhere-device";
/// The bound the released rule holds a marker to: 64 hex digits and a newline.
const MARKER_BYTES: u64 = 65;
/// The bound on the executable's bytes when it is hashed: a Device is
/// large, but not unboundedly so.
const MAX_EXECUTABLE_BYTES: u64 = 256 * 1024 * 1024;

/// What a caller already established about a package, every field a fact
/// from the trusted renderer — never parsed from a unit's text.
///
/// Not `Debug`: it names a package.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Package<'a> {
    /// The package directory's parent: the account's (or the storage's)
    /// package tree, `<base>/<archive>/bin/anywhere-device`.
    pub(crate) base: &'a Path,
    /// The SHA-256 the archive declares for itself; it names the directory.
    pub(crate) archive_sha256: &'a str,
    /// The SHA-256 of `bin/anywhere-device` itself.
    pub(crate) device_sha256: &'a str,
}

/// Every way a package is refused, as fixed words the caller maps to its
/// own statuses. No variant carries data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// A digest is not 64 lower-case hex digits: the caller's own input is
    /// not a digest at all.
    Arguments,
    /// The package on disk is not what the caller said: a directory or file
    /// missing, a link, the wrong owner or mode, a marker with other bytes,
    /// an executable with another hash. The released 53.
    Mismatch,
    /// The host could not answer: an unreadable file, a descriptor that
    /// could not be asked.
    Unavailable,
}

impl Refused {
    /// The released status a caller already maps: every refusal is the
    /// package check's own 53.
    pub(crate) fn status(self) -> u8 {
        match self {
            Self::Arguments | Self::Mismatch | Self::Unavailable => REJECTED,
        }
    }
}

/// The same directory and executable that passed verification. Callers
/// that use the executable keep this value alive through spawn.
pub(super) struct Verified {
    pub(super) directory: rustix::fd::OwnedFd,
    pub(super) executable: std::fs::File,
}

/// Hold the package at `<base>/<archive>/` to `package`, every rule above,
/// on descriptors. Nothing is written or run.
pub(crate) fn verify(package: &Package<'_>) -> Result<(), Refused> {
    open_verified(package).map(drop)
}

pub(super) fn open_verified(package: &Package<'_>) -> Result<Verified, Refused> {
    if !(digest(package.archive_sha256) && digest(package.device_sha256)) {
        return Err(Refused::Arguments);
    }
    let root = open_directory(rustix::fs::CWD, package.base.as_os_str(), false)?;
    let directory = open_directory(&root, OsStr::new(package.archive_sha256), true)?;
    marker(&directory, ARCHIVE_MARKER, package.archive_sha256)?;
    marker(&directory, DEVICE_MARKER, package.device_sha256)?;
    let bin = open_directory(&directory, OsStr::new(BIN_DIRECTORY), false)?;
    let executable = executable(&bin, package.device_sha256)?;
    Ok(Verified { directory, executable })
}

/// Open `name` under `parent` as a directory of this account's, never
/// through a link, and verify it on the descriptor kept. `strict` is the
/// package directory's rule (mode exactly `700` or `2700`, the mode an
/// unpack may leave); without it the rule is `base`'s and `bin/`'s:
/// writable by no one but its owner.
fn open_directory(
    parent: impl rustix::fd::AsFd,
    name: &OsStr,
    strict: bool,
) -> Result<rustix::fd::OwnedFd, Refused> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let directory = openat(parent, name, flags, Mode::empty()).map_err(|_| Refused::Mismatch)?;
    let facts = fstat(&directory).map_err(|_| Refused::Unavailable)?;
    let mode = facts.st_mode & 0o7777;
    let owned = FileType::from_raw_mode(facts.st_mode) == FileType::Directory
        && facts.st_uid == rustix::process::geteuid().as_raw();
    let mode_ok = if strict {
        matches!(mode, 0o700 | 0o2700)
    } else {
        mode & 0o022 == 0
    };
    if !(owned && mode_ok) {
        return Err(Refused::Mismatch);
    }
    Ok(directory)
}

/// The marker `name` holds exactly `<value>\n`: an ordinary owner-private
/// file of 65 bytes, read on its descriptor.
fn marker(directory: impl rustix::fd::AsFd, name: &str, value: &str) -> Result<(), Refused> {
    let bytes = released_private_file_at(directory, Path::new(name), MARKER_BYTES)
        .map_err(|_| Refused::Mismatch)?;
    if bytes.as_slice() != format!("{value}\n").as_bytes() {
        return Err(Refused::Mismatch);
    }
    Ok(())
}

/// `bin/anywhere-device`: an ordinary file, not a link, executable, owned
/// by this account, writable by no one else, hashing to `device`.
fn executable(bin: impl rustix::fd::AsFd, device: &str) -> Result<std::fs::File, Refused> {
    let file = std::fs::File::from(openat(
        bin,
        EXECUTABLE,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    ).map_err(|_| Refused::Mismatch)?);
    let facts = fstat(&file).map_err(|_| Refused::Unavailable)?;
    let mode = facts.st_mode & 0o7777;
    if FileType::from_raw_mode(facts.st_mode) != FileType::RegularFile
        || facts.st_uid != rustix::process::geteuid().as_raw()
        || mode & 0o022 != 0
        || mode & 0o100 == 0
        || facts.st_size < 0
        || facts.st_size as u64 > MAX_EXECUTABLE_BYTES
    {
        return Err(Refused::Mismatch);
    }
    let mut reader = (&file).take(MAX_EXECUTABLE_BYTES + 1);
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let count = reader.read(&mut buffer).map_err(|_| Refused::Unavailable)?;
        if count == 0 {
            break;
        }
        total += count as u64;
        if total > MAX_EXECUTABLE_BYTES {
            return Err(Refused::Mismatch);
        }
        hasher.update(&buffer[..count]);
    }
    if hex(&hasher.finalize()) != device {
        return Err(Refused::Mismatch);
    }
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::{PermissionsExt, symlink},
        path::PathBuf,
    };

    const ARCHIVE: &str = "abababababababababababababababababababababababababababababababab";

    /// A package exactly as the product's `prepareRustPackage` publishes
    /// it. The executable is an arbitrary body; its REAL hash is what the
    /// package's device marker names, as the publisher would.
    struct Fixture {
        temp: tempfile::TempDir,
        base: PathBuf,
        device: String,
    }

    fn fixture() -> Fixture {
        let temp = tempfile::Builder::new()
            .prefix("device-package-")
            .tempdir()
            .expect("tempdir");
        let base = temp.path().join("store");
        let directory = base.join(ARCHIVE);
        fs::create_dir_all(directory.join(BIN_DIRECTORY)).expect("package tree");
        // Every mode is set explicitly: the publisher's, not the umask's.
        // Under a `002` umask (the fixture host's non-interactive shell)
        // `create_dir_all` would leave `bin/` group-writable, which the
        // package rule refuses — correctly. The fixture must publish what
        // the publisher publishes.
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).expect("base mode");
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).expect("package mode");
        fs::set_permissions(
            directory.join(BIN_DIRECTORY),
            fs::Permissions::from_mode(0o755),
        )
        .expect("bin mode");
        let body = b"#!/bin/sh\necho not-a-real-device\n".to_vec();
        let device = hex(&Sha256::digest(&body));
        write(&directory.join(ARCHIVE_MARKER), format!("{ARCHIVE}\n"));
        write(&directory.join(DEVICE_MARKER), format!("{device}\n"));
        let executable = directory.join(BIN_DIRECTORY).join(EXECUTABLE);
        fs::write(&executable, &body).expect("executable");
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o755)).expect("mode");
        Fixture { temp, base, device }
    }

    fn write(path: &Path, text: String) {
        fs::write(path, text).expect("marker");
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("marker mode");
    }

    impl Fixture {
        fn package(&self) -> Package<'_> {
            Package {
                base: &self.base,
                archive_sha256: ARCHIVE,
                device_sha256: &self.device,
            }
        }

        fn directory(&self) -> PathBuf {
            self.base.join(ARCHIVE)
        }

        fn executable(&self) -> PathBuf {
            self.directory().join(BIN_DIRECTORY).join(EXECUTABLE)
        }
    }

    fn refused(result: Result<(), Refused>, expected: Refused, what: &str) {
        assert!(
            matches!(result, Err(found) if found == expected),
            "{what} was not refused as {expected:?}"
        );
    }

    #[test]
    fn a_published_package_verifies() {
        let f = fixture();
        assert_eq!(verify(&f.package()), Ok(()));
    }

    #[test]
    fn a_verified_executable_keeps_the_hashed_file_after_its_name_changes() {
        use rustix::fd::AsRawFd;
        let f = fixture();
        let verified = open_verified(&f.package()).expect("verified descriptors");
        let path = f.executable();
        fs::rename(&path, path.with_extension("previous")).expect("move verified file");
        fs::write(&path, b"replacement").expect("replace the name");
        let held_path = format!("/proc/self/fd/{}", verified.executable.as_raw_fd());
        let bytes = fs::read(held_path).expect("read verified descriptor");
        assert_eq!(hex(&Sha256::digest(bytes)), f.device);
    }

    /// Every rule, one at a time: each case breaks ONE rule on a verifying
    /// package and the next case restores it.
    #[test]
    fn every_rule_is_held_on_its_own() {
        let f = fixture();
        let mode = |path: &Path, bits: u32| {
            fs::set_permissions(path, fs::Permissions::from_mode(bits)).expect("mode");
        };
        // `base/` writable by others.
        mode(&f.base, 0o777);
        refused(verify(&f.package()), Refused::Mismatch, "base 777");
        mode(&f.base, 0o700);
        // The package directory: 755 refused, 2700 admitted.
        mode(&f.directory(), 0o755);
        refused(verify(&f.package()), Refused::Mismatch, "package 755");
        mode(&f.directory(), 0o2700);
        assert_eq!(verify(&f.package()), Ok(()), "package 2700 is admitted");
        mode(&f.directory(), 0o700);
        // The archive marker: another archive's name.
        let archive_marker = f.directory().join(ARCHIVE_MARKER);
        let saved = fs::read(&archive_marker).expect("marker");
        write(&archive_marker, format!("{}\n", "cd".repeat(32)));
        refused(verify(&f.package()), Refused::Mismatch, "archive marker");
        fs::write(&archive_marker, &saved).expect("restore");
        // A marker readable by others.
        mode(&archive_marker, 0o644);
        refused(verify(&f.package()), Refused::Mismatch, "marker 644");
        mode(&archive_marker, 0o600);
        // The device marker names another executable.
        let device_marker = f.directory().join(DEVICE_MARKER);
        let saved = fs::read(&device_marker).expect("marker");
        write(&device_marker, format!("{}\n", "ef".repeat(32)));
        refused(verify(&f.package()), Refused::Mismatch, "device marker");
        fs::write(&device_marker, &saved).expect("restore");
        mode(&device_marker, 0o600);
        // `bin/` writable by others.
        mode(&f.directory().join(BIN_DIRECTORY), 0o777);
        refused(verify(&f.package()), Refused::Mismatch, "bin 777");
        mode(&f.directory().join(BIN_DIRECTORY), 0o755);
        // The executable not executable.
        mode(&f.executable(), 0o644);
        refused(verify(&f.package()), Refused::Mismatch, "executable 644");
        mode(&f.executable(), 0o755);
        // The executable's bytes.
        let body = fs::read(f.executable()).expect("body");
        fs::write(f.executable(), b"another body").expect("body");
        mode(&f.executable(), 0o755);
        refused(
            verify(&f.package()),
            Refused::Mismatch,
            "another executable",
        );
        fs::write(f.executable(), &body).expect("restore");
        mode(&f.executable(), 0o755);
        assert_eq!(verify(&f.package()), Ok(()), "restored");
    }

    #[test]
    fn a_link_standing_where_the_executable_must_be_is_refused() {
        let f = fixture();
        let real = f.temp.path().join("elsewhere");
        fs::rename(f.executable(), &real).expect("move");
        symlink(&real, f.executable()).expect("link");
        refused(
            verify(&f.package()),
            Refused::Mismatch,
            "a symlink at the executable",
        );
        // A link at the package directory is refused too, never followed.
        let moved = f.temp.path().join("moved");
        fs::rename(f.directory(), &moved).expect("move");
        symlink(&moved, f.directory()).expect("link");
        refused(
            verify(&f.package()),
            Refused::Mismatch,
            "a symlink at the package",
        );
    }

    #[test]
    fn the_digests_must_be_digests_and_the_package_must_exist() {
        let f = fixture();
        let bad = Package {
            base: &f.base,
            archive_sha256: "not-a-digest",
            device_sha256: &f.device,
        };
        refused(verify(&bad), Refused::Arguments, "archive is not a digest");
        let absent = Package {
            base: &f.base,
            archive_sha256: &"ef".repeat(32),
            device_sha256: &f.device,
        };
        refused(
            verify(&absent),
            Refused::Mismatch,
            "no such package directory",
        );
        // The same executable's bytes under the caller's own digest: the
        // caller must name the executable's real hash, not wish for one.
        let wished = Package {
            base: &f.base,
            archive_sha256: ARCHIVE,
            device_sha256: &"00".repeat(32),
        };
        refused(
            verify(&wished),
            Refused::Mismatch,
            "a wished-for executable hash",
        );
        assert_eq!(verify(&f.package()), Ok(()));
    }

    #[test]
    fn every_refusal_is_the_packages_own_status() {
        for refused in [Refused::Arguments, Refused::Mismatch, Refused::Unavailable] {
            assert_eq!(refused.status(), 53);
        }
        assert!(digest(&"ab".repeat(32)));
        for not in [&"AB".repeat(32), "short", &"ag".repeat(32)] {
            assert!(!digest(not));
        }
    }
}
