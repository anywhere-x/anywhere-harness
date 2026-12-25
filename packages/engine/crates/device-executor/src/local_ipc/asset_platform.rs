//! Native filesystem operations used by the directory-v1 archive implementation.
use std::{fs, io::{self, Write}, path::Path};
use super::tree;
#[cfg(unix)]
use std::fs::File;
#[cfg(unix)]
use std::os::{fd::{AsFd, OwnedFd}, unix::fs::PermissionsExt};
#[cfg(windows)]
use tree::{AsFd, OwnedFd};

pub(super) fn open_directory(parent: impl AsFd, name: &Path) -> io::Result<OwnedFd> {
    let stat = tree::named(&parent, name)?;
    tree::directory(parent, name, &stat)
}

#[cfg(unix)]
pub(super) fn mkdir(parent: &OwnedFd, name: &Path) -> io::Result<()> {
    Ok(rustix::fs::mkdirat(parent, name, rustix::fs::Mode::from_raw_mode(0o700))?)
}
#[cfg(windows)]
pub(super) fn mkdir(parent: &OwnedFd, name: &Path) -> io::Result<()> {
    anywhere_device_job_windows::filesystem::open(Some(parent), name,
        anywhere_device_job_windows::filesystem::OpenKind::CreateDirectory).map(drop)
}

#[cfg(unix)]
pub(super) fn stat(directory: &OwnedFd) -> io::Result<rustix::fs::Stat> {
    Ok(rustix::fs::fstat(directory)?)
}
#[cfg(windows)]
pub(super) fn stat(directory: &OwnedFd) -> io::Result<tree::Stat> { tree::stat(directory) }

#[cfg(unix)]
pub(super) fn private(directory: &OwnedFd) -> io::Result<bool> {
    let stat = stat(directory)?;
    Ok(stat.st_mode & 0o077 == 0 && stat.st_uid == rustix::process::geteuid().as_raw())
}
#[cfg(windows)]
pub(super) fn private(directory: &OwnedFd) -> io::Result<bool> {
    use anywhere_device_job_windows::file_access::{verify_private, Privacy};
    Ok(verify_private(directory)? == Privacy::Private)
}

#[cfg(unix)]
pub(super) fn write_entry(parent: &OwnedFd, name: &Path, bytes: &[u8], executable: u16) -> io::Result<()> {
    use rustix::fs::{Mode, OFlags, openat};
    let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut file = File::from(openat(parent, name, flags, Mode::from_raw_mode(0o600))?);
    file.write_all(bytes)?;
    if executable != 0 { file.set_permissions(fs::Permissions::from_mode(0o600 | u32::from(executable)))?; }
    Ok(())
}
#[cfg(windows)]
pub(super) fn write_entry(parent: &OwnedFd, name: &Path, bytes: &[u8], _executable: u16) -> io::Result<()> {
    let mut file = anywhere_device_job_windows::filesystem::open(Some(parent), name,
        anywhere_device_job_windows::filesystem::OpenKind::CreateFile)?;
    file.write_all(bytes)
}
#[cfg(unix)]
pub(super) fn executable(metadata: &fs::Metadata) -> u16 { (metadata.permissions().mode() & 0o111) as u16 }
#[cfg(windows)]
pub(super) fn executable(_: &fs::Metadata) -> u16 { 0 }

#[cfg(unix)]
pub(super) fn publish(parent: &OwnedFd, source: &Path, _file: &OwnedFd, name: &Path) -> io::Result<()> {
    Ok(rustix::fs::renameat_with(parent, source, parent, name, rustix::fs::RenameFlags::NOREPLACE)?)
}
#[cfg(windows)]
pub(super) fn publish(parent: &OwnedFd, source: &Path, file: &OwnedFd, name: &Path) -> io::Result<()> {
    // Opening with DELETE binds publication to the staged directory itself.
    let opened = anywhere_device_job_windows::filesystem::open(Some(parent), source,
        anywhere_device_job_windows::filesystem::OpenKind::Delete)?;
    if !tree::same_entry(&tree::stat(file)?, &tree::stat(&opened)?) {
        return Err(io::ErrorKind::NotFound.into());
    }
    anywhere_device_job_windows::filesystem::publish(&opened, parent, name.as_os_str())
}
#[cfg(unix)]
pub(super) fn remove(parent: &OwnedFd, name: &Path, directory: bool) -> io::Result<()> {
    use rustix::fs::{unlinkat, AtFlags};
    Ok(unlinkat(parent, name, if directory { AtFlags::REMOVEDIR } else { AtFlags::empty() })?)
}
#[cfg(windows)]
pub(super) fn remove(parent: &OwnedFd, name: &Path, _directory: bool) -> io::Result<()> {
    anywhere_device_job_windows::filesystem::remove(parent, name)
}
