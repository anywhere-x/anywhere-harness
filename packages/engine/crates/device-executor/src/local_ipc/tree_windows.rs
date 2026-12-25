//! Windows handle-relative traversal shared by scans and directory archives.
use std::{ffi::{OsStr, OsString}, fs::File, io, os::windows::{fs::MetadataExt}, path::Path};
use anywhere_device_job_windows::{file_access::Identity, filesystem::{self, OpenKind}};

pub(super) type OwnedFd = File;
#[derive(Clone, Copy)]
pub(super) struct CurrentDirectory;
pub(super) const CWD: CurrentDirectory = CurrentDirectory;
pub(super) trait AsFd { fn directory(&self) -> Option<&File>; }
impl AsFd for CurrentDirectory { fn directory(&self) -> Option<&File> { None } }
impl AsFd for File { fn directory(&self) -> Option<&File> { Some(self) } }
impl<T: AsFd> AsFd for &T { fn directory(&self) -> Option<&File> { (**self).directory() } }
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FileType { Directory, RegularFile, Symlink, Other }
pub(super) struct Stat { identity: Identity, kind: FileType }
pub(super) fn stat(file: &File) -> io::Result<Stat> {
    let metadata = file.metadata()?;
    let kind = if metadata.file_attributes() & 0x400 != 0 { FileType::Symlink }
        else if metadata.is_dir() { FileType::Directory }
        else if metadata.is_file() { FileType::RegularFile } else { FileType::Other };
    Ok(Stat { identity: Identity::of(file)?, kind })
}
pub(super) fn named(parent: impl AsFd, name: &Path) -> io::Result<Stat> {
    stat(&filesystem::open(parent.directory(), name, OpenKind::Metadata)?)
}
pub(super) fn kind(stat: &Stat) -> FileType { stat.kind }
pub(super) fn same_entry(left: &Stat, right: &Stat) -> bool {
    left.identity == right.identity && left.kind == right.kind
}
pub(super) fn directory(parent: impl AsFd, name: &Path, expected: &Stat) -> io::Result<File> {
    checked(parent, name, expected, OpenKind::Directory)
}
pub(super) fn regular(parent: impl AsFd, name: &Path, expected: &Stat) -> io::Result<File> {
    checked(parent, name, expected, OpenKind::Read)
}
fn checked(parent: impl AsFd, name: &Path, expected: &Stat, kind: OpenKind) -> io::Result<File> {
    if expected.kind != if matches!(kind, OpenKind::Directory) { FileType::Directory } else { FileType::RegularFile } {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let file = filesystem::open(parent.directory(), name, kind)?;
    if !same_entry(expected, &stat(&file)?) { return Err(io::ErrorKind::NotFound.into()); }
    Ok(file)
}
pub(super) fn entries(directory: &File) -> io::Result<std::vec::IntoIter<io::Result<OsString>>> {
    Ok(filesystem::names(directory)?.into_iter().map(Ok).collect::<Vec<_>>().into_iter())
}
pub(super) fn entry_name(entry: &OsString) -> Option<&OsStr> { Some(entry.as_os_str()) }
pub(super) fn escaped_or_missing(error: &io::Error) -> bool {
    matches!(error.kind(), io::ErrorKind::NotFound | io::ErrorKind::NotADirectory)
}
