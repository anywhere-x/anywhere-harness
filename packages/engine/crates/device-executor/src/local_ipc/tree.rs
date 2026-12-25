//! Descriptor-relative traversal for scans and archive members. The caller
//! selects the starting OS path; descendants are opened without following links.

use std::{
    ffi::OsStr,
    fs::File,
    io,
    os::{
        fd::OwnedFd,
        unix::ffi::OsStrExt,
    },
    path::Path,
};

pub(super) use std::os::fd::AsFd;
use rustix::fs::{AtFlags, Dir, DirEntry, FileType, Mode, OFlags, Stat, fstat, openat, statat};

pub(super) const DIRECTORY_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);
const FILE_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::NOFOLLOW)
    .union(OFlags::NONBLOCK)
    .union(OFlags::NOCTTY)
    .union(OFlags::CLOEXEC);

pub(super) fn named(parent: impl AsFd, name: &Path) -> io::Result<Stat> {
    Ok(statat(parent, name, AtFlags::SYMLINK_NOFOLLOW)?)
}

pub(super) fn kind(stat: &Stat) -> FileType {
    FileType::from_raw_mode(stat.st_mode)
}

pub(super) fn same_entry(left: &Stat, right: &Stat) -> bool {
    (left.st_dev, left.st_ino) == (right.st_dev, right.st_ino) && kind(left) == kind(right)
}

pub(super) fn directory(parent: impl AsFd, name: &Path, expected: &Stat) -> io::Result<OwnedFd> {
    checked_open(parent, name, expected, DIRECTORY_FLAGS)
}

pub(super) fn regular(parent: impl AsFd, name: &Path, expected: &Stat) -> io::Result<File> {
    checked_open(parent, name, expected, FILE_FLAGS).map(File::from)
}

fn checked_open(
    parent: impl AsFd,
    name: &Path,
    expected: &Stat,
    flags: OFlags,
) -> io::Result<OwnedFd> {
    let file = openat(parent, name, flags, Mode::empty())?;
    if !same_entry(expected, &fstat(&file)?) {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "Device tree entry changed during traversal",
        ));
    }
    Ok(file)
}

pub(super) fn entries(directory: impl AsFd) -> io::Result<Dir> {
    Ok(Dir::read_from(directory)?)
}

pub(super) fn entry_name(entry: &DirEntry) -> Option<&OsStr> {
    let bytes = entry.file_name().to_bytes();
    (!matches!(bytes, b"." | b"..")).then(|| OsStr::from_bytes(bytes))
}

pub(super) fn escaped_or_missing(error: &io::Error) -> bool {
    use rustix::io::Errno;
    error.kind() == io::ErrorKind::NotFound
        || error.raw_os_error().is_some_and(|value| {
            [Errno::LOOP, Errno::NOTDIR].contains(&Errno::from_raw_os_error(value))
        })
}
