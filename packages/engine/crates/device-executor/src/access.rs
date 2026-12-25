//! File replacement carries the destination's access metadata to the staged
//! inode. Source contents are never needed to do that.

use std::{
    fs::{self, File, Metadata, Permissions},
    io,
    os::unix::fs::{MetadataExt, PermissionsExt, fchown},
    path::Path,
};

#[derive(PartialEq, Eq)]
pub(super) struct FileAccess {
    owner: u32,
    group: u32,
    mode: u32,
    acl: Acl,
}

impl FileAccess {
    pub(super) fn capture(path: &Path, must_be_writable: bool) -> io::Result<Option<Self>> {
        let before = match fs::symlink_metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        super::require_regular_file(&before)?;
        if must_be_writable {
            check_write_permission(path)?;
        }
        let acl = read_acl(path)?;
        let after = fs::symlink_metadata(path)?;
        if !same_identity(&before, &after)
            || (before.ctime(), before.ctime_nsec()) != (after.ctime(), after.ctime_nsec())
            || (before.uid(), before.gid(), before.mode())
                != (after.uid(), after.gid(), after.mode())
        {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(Some(Self {
            owner: before.uid(),
            group: before.gid(),
            mode: before.mode() & 0o777,
            acl,
        }))
    }

    pub(super) fn apply(&self, file: &File, path: &Path) -> io::Result<()> {
        let staged = file.metadata()?;
        if !same_identity(&staged, &fs::symlink_metadata(path)?) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let owner = (staged.uid() != self.owner).then_some(self.owner);
        let group = (staged.gid() != self.group).then_some(self.group);
        if owner.is_some() || group.is_some() {
            fchown(file, owner, group)?;
        }
        file.set_permissions(Permissions::from_mode(self.mode))?;
        if read_acl(path)? != self.acl {
            write_acl(file, path, &self.acl)?;
        }
        if !same_identity(&staged, &fs::symlink_metadata(path)?)
            || Self::capture(path, false)?.as_ref() != Some(self)
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Device could not preserve the destination access metadata",
            ));
        }
        Ok(())
    }
}

fn same_identity(left: &Metadata, right: &Metadata) -> bool {
    right.is_file() && (left.dev(), left.ino()) == (right.dev(), right.ino())
}

fn check_write_permission(path: &Path) -> io::Result<()> {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        use rustix::fs::{Access, AtFlags, CWD, accessat};
        accessat(CWD, path, Access::WRITE_OK, AtFlags::EACCESS)?;
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let _ = path;
    Ok(())
}

#[cfg(target_os = "macos")]
type Acl = Vec<exacl::AclEntry>;

#[cfg(target_os = "macos")]
fn read_acl(path: &Path) -> io::Result<Acl> {
    exacl::getfacl(path, exacl::AclOption::SYMLINK_ACL)
}

#[cfg(target_os = "macos")]
fn write_acl(_: &File, path: &Path, acl: &Acl) -> io::Result<()> {
    exacl::setfacl(&[path], acl, exacl::AclOption::SYMLINK_ACL)
}

#[cfg(target_os = "linux")]
type Acl = Option<Vec<u8>>;

#[cfg(target_os = "linux")]
const ACCESS_ACL: &str = "system.posix_acl_access";

#[cfg(target_os = "linux")]
fn read_acl(path: &Path) -> io::Result<Acl> {
    use rustix::{fs::lgetxattr, io::Errno};
    let mut bytes = vec![0; 64 * 1024];
    match lgetxattr(path, ACCESS_ACL, bytes.as_mut_slice()) {
        Ok(size) => {
            bytes.truncate(size);
            Ok(Some(bytes))
        }
        Err(Errno::NODATA | Errno::NOTSUP) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

#[cfg(target_os = "linux")]
fn write_acl(file: &File, _: &Path, acl: &Acl) -> io::Result<()> {
    use rustix::fs::{XattrFlags, fremovexattr, fsetxattr};
    match acl {
        Some(bytes) => fsetxattr(file, ACCESS_ACL, bytes, XattrFlags::empty())?,
        None => fremovexattr(file, ACCESS_ACL)?,
    }
    Ok(())
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
type Acl = ();

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn read_acl(_: &Path) -> io::Result<Acl> {
    Ok(())
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn write_acl(_: &File, _: &Path, _: &Acl) -> io::Result<()> {
    Ok(())
}
