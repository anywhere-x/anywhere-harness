//! DV-41: merge a verified directory's inheritable root identity and Low label.

#![allow(unsafe_code)]

use std::{
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::Path,
    ptr::{null, null_mut},
};

use windows_sys::Win32::{
    Foundation::{HANDLE, INVALID_HANDLE_VALUE, WAIT_ABANDONED, WAIT_OBJECT_0, WAIT_TIMEOUT},
    Security::{
        ACL,
        Authorization::{
            DENY_ACCESS, EXPLICIT_ACCESS_W, GRANT_ACCESS, GetSecurityInfo, SE_FILE_OBJECT,
            SetEntriesInAclW, SetSecurityInfo, TRUSTEE_IS_SID, TRUSTEE_W,
        },
        CONTAINER_INHERIT_ACE, DACL_SECURITY_INFORMATION, GetLengthSid,
        InitializeSecurityDescriptor, LABEL_SECURITY_INFORMATION, OBJECT_INHERIT_ACE, PSID,
        SECURITY_DESCRIPTOR, SetKernelObjectSecurity, SetSecurityDescriptorDacl,
    },
    Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, CreateFileW, FILE_ATTRIBUTE_DIRECTORY,
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_DELETE_CHILD, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_GENERIC_EXECUTE, FILE_GENERIC_READ, FILE_READ_ATTRIBUTES, FILE_SHARE_READ,
        GetFileInformationByHandle, OPEN_EXISTING, READ_CONTROL, WRITE_DAC,
    },
    System::Threading::{CreateMutexW, ReleaseMutex, WaitForSingleObject},
};

use crate::{
    job::{LaunchError, last_error},
    sandbox_roots::{NAVIGATION_RIGHTS, NavigationDirectory, Root},
    sandbox_token::{Local, Sid},
};

const ALLOW_ACE: u8 = 0;
const DENY_ACE: u8 = 1;
const MANDATORY_ACE: u8 = 0x11;
const NO_WRITE_UP: u32 = 1;
const INHERIT_TREE: u8 = OBJECT_INHERIT_ACE as u8 | CONTAINER_INHERIT_ACE as u8;
const INHERIT_DIRECTORIES: u8 = CONTAINER_INHERIT_ACE as u8;
// File read/write/execute, DELETE, READ_CONTROL and SYNCHRONIZE. Not WRITE_DAC or WRITE_OWNER.
const GRANT_MASK: u32 = 0x0013_01ff;

pub(super) fn grant(root: &Root) -> Result<(), LaunchError> {
    grant_with_account(root, None)
}

pub(super) fn grant_with_account(root: &Root, account: Option<&Sid>) -> Result<(), LaunchError> {
    let _lock = Lock::new(&root.sid_text)?;
    let mut dacl = null_mut();
    let mut sacl = null_mut();
    let mut descriptor = null_mut();
    // SAFETY: the directory handle is pinned; the descriptors are out-pointers.
    let status = unsafe {
        GetSecurityInfo(
            root.handle(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | LABEL_SECURITY_INFORMATION,
            null_mut(),
            null_mut(),
            &mut dacl,
            &mut sacl,
            &mut descriptor,
        )
    };
    win32(status, "sandbox_read_directory_acl")?;
    let _descriptor = Local::new(descriptor);
    // SAFETY: non-null ACLs returned by Windows are contained in the live descriptor.
    let access = unsafe { acl_bytes(dacl) }
        .ok_or_else(|| LaunchError::at("sandbox_null_directory_dacl", 0))?;
    let labels = unsafe { acl_bytes(sacl) };
    let world = Sid::parse("S-1-1-0")?;
    let low = Sid::parse("S-1-16-4096")?;
    let aces = ace_slices(access)?;
    let root_sid = sid_bytes(&root.sid);
    let world_sid = sid_bytes(&world);
    let mut entries = Vec::new();
    if !aces.iter().any(|ace| {
        is_ace(
            ace,
            DENY_ACE,
            INHERIT_DIRECTORIES,
            FILE_DELETE_CHILD,
            world_sid,
        )
    }) {
        entries.push(entry(
            world.raw(),
            FILE_DELETE_CHILD,
            DENY_ACCESS,
            INHERIT_DIRECTORIES,
        ));
    }
    if !aces
        .iter()
        .any(|ace| is_ace(ace, ALLOW_ACE, INHERIT_TREE, GRANT_MASK, root_sid))
    {
        entries.push(entry(
            root.sid.raw(),
            GRANT_MASK,
            GRANT_ACCESS,
            INHERIT_TREE,
        ));
    }
    if let Some(account) = account {
        let sid = sid_bytes(account);
        // The account ACE satisfies the ordinary pass. Only the synthetic
        // root identity can satisfy the restricted token's write pass.
        if !aces
            .iter()
            .any(|ace| is_ace(ace, ALLOW_ACE, INHERIT_TREE, GRANT_MASK, sid))
        {
            entries.push(entry(account.raw(), GRANT_MASK, GRANT_ACCESS, INHERIT_TREE));
        }
    }
    let label = merge_label(labels, sid_bytes(&low))?;
    let mut changed = 0;
    let mut merged = null_mut();
    if !entries.is_empty() {
        // SAFETY: the input entries, their SIDs and the original DACL are live.
        win32(
            unsafe { SetEntriesInAclW(entries.len() as u32, entries.as_ptr(), dacl, &mut merged) },
            "sandbox_merge_directory_dacl",
        )?;
        changed |= DACL_SECURITY_INFORMATION;
    }
    let merged = Local::new(merged.cast());
    if label.is_some() {
        changed |= LABEL_SECURITY_INFORMATION;
    }
    if changed != 0 {
        // SAFETY: all ACL buffers are aligned and remain live for the call.
        win32(
            unsafe {
                SetSecurityInfo(
                    root.handle(),
                    SE_FILE_OBJECT,
                    changed,
                    null_mut(),
                    null_mut(),
                    merged.raw().cast(),
                    label.as_ref().map_or(null(), |acl| acl.as_ptr().cast()),
                )
            },
            "sandbox_install_directory_security",
        )?;
    }
    Ok(())
}

/// On a per-user install Windows may deny the managed account access to the
/// Device image. Grant only read/execute to that account on the image itself.
/// The returned handle pins the file through the caller's launch retry.
pub(super) fn grant_worker_image(image: &Path, account: &Sid) -> Result<OwnedHandle, LaunchError> {
    let path: Vec<u16> = image.as_os_str().encode_wide().chain([0]).collect();
    // SAFETY: the path is terminated and all optional pointers are null.
    let handle = unsafe {
        CreateFileW(
            path.as_ptr(),
            READ_CONTROL | WRITE_DAC | FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ,
            null(),
            OPEN_EXISTING,
            FILE_FLAG_OPEN_REPARSE_POINT,
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(LaunchError::at("sandbox_worker_image_open", last_error()));
    }
    // SAFETY: the successful open transferred ownership of the file handle.
    let file = unsafe { OwnedHandle::from_raw_handle(handle) };
    let mut information = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: the open handle and the complete metadata structure remain live.
    if unsafe { GetFileInformationByHandle(handle, &mut information) } == 0 {
        return Err(LaunchError::at(
            "sandbox_worker_image_metadata",
            last_error(),
        ));
    }
    if information.dwFileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT) != 0
    {
        return Err(LaunchError::at("sandbox_worker_image_not_regular", 0));
    }
    grant_read_execute(handle, account, 0)?;
    Ok(file)
}

pub(super) fn grant_working_directory(root: &Root, account: &Sid) -> Result<(), LaunchError> {
    let _lock = Lock::new(&root.sid_text)?;
    // The scoped working directory and its files must be readable during a
    // command, including siblings of a narrowed write root. This ACE contains
    // no write bits and the working-directory identity is outside the token's
    // write scope unless the caller independently authorized it.
    grant_read_execute(root.handle(), account, INHERIT_TREE)
}

pub(super) fn grant_navigation(
    directory: &NavigationDirectory,
    account: &Sid,
) -> Result<(), LaunchError> {
    let _lock = Lock::new(&directory.identity)?;
    grant_account_access(
        directory.handle.as_raw_handle(),
        account,
        NAVIGATION_RIGHTS,
        0,
        true,
    )
}

fn grant_read_execute(handle: HANDLE, account: &Sid, inheritance: u8) -> Result<(), LaunchError> {
    grant_account_access(
        handle,
        account,
        FILE_GENERIC_READ | FILE_GENERIC_EXECUTE,
        inheritance,
        inheritance == 0,
    )
}

fn grant_account_access(
    handle: HANDLE,
    account: &Sid,
    access: u32,
    inheritance: u8,
    direct: bool,
) -> Result<(), LaunchError> {
    let mut dacl = null_mut();
    let mut descriptor = null_mut();
    // SAFETY: the caller pins the object and every output pointer is valid.
    win32(
        unsafe {
            GetSecurityInfo(
                handle,
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                null_mut(),
                null_mut(),
                &mut dacl,
                null_mut(),
                &mut descriptor,
            )
        },
        "sandbox_worker_read_execute_acl",
    )?;
    let _descriptor = Local::new(descriptor);
    // SAFETY: the label buffer stays owned by _descriptor during inspection.
    let acl = unsafe { acl_bytes(dacl) }.ok_or_else(invalid_acl)?;
    if ace_slices(acl)?
        .iter()
        .any(|ace| is_ace(ace, ALLOW_ACE, inheritance, access, sid_bytes(account)))
    {
        return Ok(());
    }
    let entry = entry(account.raw(), access, GRANT_ACCESS, inheritance);
    let mut merged = null_mut();
    // SAFETY: both ACL owners and the trustee SID stay live through the merge.
    win32(
        unsafe { SetEntriesInAclW(1, &entry, dacl, &mut merged) },
        "sandbox_worker_read_execute_merge_acl",
    )?;
    let merged = Local::new(merged.cast());
    if direct {
        // Install the DACL on the pinned object without walking its descendants.
        let mut security = SECURITY_DESCRIPTOR::default();
        let descriptor = (&raw mut security).cast();
        // SAFETY: the stack descriptor and merged DACL remain live throughout.
        let installed = unsafe {
            InitializeSecurityDescriptor(descriptor, 1) != 0
                && SetSecurityDescriptorDacl(descriptor, 1, merged.raw().cast(), 0) != 0
                && SetKernelObjectSecurity(handle, DACL_SECURITY_INFORMATION, descriptor) != 0
        };
        if !installed {
            return Err(LaunchError::at("sandbox_worker_direct_dacl", last_error()));
        }
        return Ok(());
    }
    // SAFETY: the new ACL allocation and file handle are valid through the call.
    win32(
        unsafe {
            SetSecurityInfo(
                handle,
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                null_mut(),
                null_mut(),
                merged.raw().cast(),
                null(),
            )
        },
        "sandbox_worker_read_execute_install_acl",
    )?;
    Ok(())
}

fn win32(code: u32, step: &'static str) -> Result<(), LaunchError> {
    if code == 0 {
        Ok(())
    } else {
        Err(LaunchError::at(step, code))
    }
}

fn entry(sid: PSID, mask: u32, mode: i32, flags: u8) -> EXPLICIT_ACCESS_W {
    EXPLICIT_ACCESS_W {
        grfAccessPermissions: mask,
        grfAccessMode: mode,
        grfInheritance: flags.into(),
        Trustee: TRUSTEE_W {
            TrusteeForm: TRUSTEE_IS_SID,
            ptstrName: sid.cast(),
            ..Default::default()
        },
    }
}

/// Caller must keep the backing security descriptor live for the returned borrow.
unsafe fn acl_bytes<'a>(acl: *const ACL) -> Option<&'a [u8]> {
    // SAFETY: the caller provides a live ACL from the security descriptor API.
    unsafe {
        acl.as_ref()
            .map(|acl| std::slice::from_raw_parts((acl as *const ACL).cast(), acl.AclSize as usize))
    }
}

fn sid_bytes(sid: &Sid) -> &[u8] {
    // SAFETY: the SID is valid by construction and kept alive by the borrow.
    unsafe { std::slice::from_raw_parts(sid.raw().cast(), GetLengthSid(sid.raw()) as usize) }
}

fn invalid_acl() -> LaunchError {
    LaunchError::at("sandbox_invalid_acl", 0)
}

fn ace_slices(acl: &[u8]) -> Result<Vec<&[u8]>, LaunchError> {
    if acl.len() < 8
        || !matches!(acl[0], 2 | 4)
        || u16::from_le_bytes([acl[2], acl[3]]) as usize != acl.len()
    {
        return Err(invalid_acl());
    }
    let count = u16::from_le_bytes([acl[4], acl[5]]);
    let mut remaining = &acl[8..];
    let mut aces = Vec::new();
    for _ in 0..count {
        if remaining.len() < 4 {
            return Err(invalid_acl());
        }
        let len = u16::from_le_bytes([remaining[2], remaining[3]]) as usize;
        if len < 4 || len % 4 != 0 || len > remaining.len() {
            return Err(invalid_acl());
        }
        let (ace, rest) = remaining.split_at(len);
        aces.push(ace);
        remaining = rest;
    }
    Ok(aces)
}

fn is_ace(ace: &[u8], kind: u8, flags: u8, mask: u32, sid: &[u8]) -> bool {
    ace.len() == 8 + sid.len()
        && ace[0] == kind
        && ace[1] == flags
        && ace[4..8] == mask.to_le_bytes()
        && &ace[8..] == sid
}

/// Preserve non-label ACEs and union the current integrity policies. Only the
/// label security portion is passed to SetSecurityInfo, not the audit SACL.
fn merge_label(previous: Option<&[u8]>, low: &[u8]) -> Result<Option<Vec<u32>>, LaunchError> {
    let aces = previous.map(ace_slices).transpose()?.unwrap_or_default();
    let mut retained = Vec::new();
    let mut policy = NO_WRITE_UP;
    let mut label_count = 0;
    let mut already = false;
    for ace in aces {
        if ace[0] == MANDATORY_ACE {
            if ace.len() < 16 {
                return Err(invalid_acl());
            }
            let mask = u32::from_le_bytes(ace[4..8].try_into().unwrap());
            policy |= mask;
            label_count += 1;
            already |=
                mask & NO_WRITE_UP != 0 && is_ace(ace, MANDATORY_ACE, INHERIT_TREE, mask, low);
        } else {
            retained.push(ace);
        }
    }
    if label_count == 1 && already {
        return Ok(None);
    }
    let label_len = 8 + low.len();
    let total = 8 + retained.iter().map(|ace| ace.len()).sum::<usize>() + label_len;
    let size = u16::try_from(total).map_err(|_| invalid_acl())?;
    let count = u16::try_from(retained.len() + 1).map_err(|_| invalid_acl())?;
    let mut bytes = Vec::with_capacity(total);
    bytes.extend([previous.map_or(2, |acl| acl[0]), 0]);
    bytes.extend(size.to_le_bytes());
    bytes.extend(count.to_le_bytes());
    bytes.extend([0, 0]);
    for ace in retained {
        bytes.extend_from_slice(ace);
    }
    bytes.extend([MANDATORY_ACE, INHERIT_TREE]);
    bytes.extend((label_len as u16).to_le_bytes());
    bytes.extend(policy.to_le_bytes());
    bytes.extend_from_slice(low);
    // Win32 ACLs must be DWORD-aligned; Vec<u8> alone cannot promise that.
    Ok(Some(
        bytes
            .chunks_exact(4)
            .map(|part| u32::from_le_bytes(part.try_into().unwrap()))
            .collect(),
    ))
}

struct Lock(OwnedHandle);

impl Lock {
    fn new(sid: &str) -> Result<Self, LaunchError> {
        let name: Vec<_> = format!(r"Global\Anywhere.WindowsSandbox.Acl.{}", &sid[6..])
            .encode_utf16()
            .chain([0])
            .collect();
        // SAFETY: the name is NUL terminated, and no security attributes are supplied.
        let raw = unsafe { CreateMutexW(null(), 0, name.as_ptr()) };
        if raw.is_null() {
            return Err(LaunchError::at("sandbox_create_acl_lock", last_error()));
        }
        // SAFETY: the returned handle belongs to this caller.
        let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
        // SAFETY: the handle is live. WAIT_ABANDONED also confers ownership.
        match unsafe { WaitForSingleObject(raw, 20_000) } {
            WAIT_OBJECT_0 | WAIT_ABANDONED => Ok(Self(handle)),
            WAIT_TIMEOUT => Err(LaunchError::at("sandbox_wait_acl_lock", WAIT_TIMEOUT)),
            _ => Err(LaunchError::at("sandbox_wait_acl_lock", last_error())),
        }
    }
}

impl Drop for Lock {
    fn drop(&mut self) {
        // SAFETY: this guard acquired ownership on this thread.
        unsafe { ReleaseMutex(self.0.as_raw_handle() as HANDLE) };
    }
}

#[cfg(test)]
mod image_tests {
    use super::*;

    #[test]
    fn worker_image_grant_is_read_execute_only_on_a_linked_cargo_image() {
        let mut nonce = [0u8; 16];
        crate::sandbox_account::fill_random(&mut nonce).unwrap();
        let directory = std::env::temp_dir().join(format!(
            "anywhere-worker-image-{:032x}",
            u128::from_be_bytes(nonce),
        ));
        crate::create_private_directory(&directory).unwrap();
        struct Directory(std::path::PathBuf);
        impl Drop for Directory {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let directory = Directory(directory);
        let image = directory.0.join("fixture.exe");
        let alias = directory.0.join("alias.exe");
        std::fs::write(&image, b"local ACL fixture").unwrap();
        let account = Sid::parse("S-1-5-21-100-200-300-1001").unwrap();
        std::fs::hard_link(&image, &alias).unwrap();
        drop(grant_worker_image(&image, &account).unwrap());
        let held = grant_worker_image(&alias, &account).unwrap();
        let mut dacl = null_mut();
        let mut descriptor = null_mut();
        // SAFETY: the fixture handle and both output pointers are live.
        let result = unsafe {
            GetSecurityInfo(
                held.as_raw_handle(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                null_mut(),
                null_mut(),
                &mut dacl,
                null_mut(),
                &mut descriptor,
            )
        };
        assert_eq!(result, 0);
        let _descriptor = Local::new(descriptor);
        // SAFETY: the ACL is held by the preceding security descriptor.
        let aces = ace_slices(unsafe { acl_bytes(dacl) }.unwrap()).unwrap();
        let access = FILE_GENERIC_READ | FILE_GENERIC_EXECUTE;
        assert!(
            aces.iter()
                .any(|ace| is_ace(ace, ALLOW_ACE, 0, access, sid_bytes(&account)))
        );
        let error = grant_worker_image(&directory.0, &account).unwrap_err();
        assert!(matches!(
            error.step(),
            "sandbox_worker_image_not_regular" | "sandbox_worker_image_open"
        ));
    }
}
