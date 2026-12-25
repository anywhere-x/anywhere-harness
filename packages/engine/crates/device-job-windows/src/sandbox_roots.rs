//! DV-13, DV-41: verify Windows write roots by handle, not by canonicalizing caller paths.

#![allow(unsafe_code)]

use std::{
    fmt::Write as _,
    mem::size_of,
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::{Path, PathBuf},
    ptr::{null, null_mut},
};

use sha2::{Digest, Sha256};
use windows_sys::Win32::{
    Foundation::{ERROR_ACCESS_DENIED, HANDLE, INVALID_HANDLE_VALUE},
    Globalization::{
        CSTR_EQUAL, CompareStringOrdinal, LCMAP_UPPERCASE, LCMapStringEx, LOCALE_NAME_INVARIANT,
    },
    Security::{ImpersonateLoggedOnUser, RevertToSelf},
    Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, CreateFileW, FILE_ATTRIBUTE_DIRECTORY,
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_CASE_SENSITIVE_INFO, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_GENERIC_EXECUTE, FILE_GENERIC_READ, FILE_LIST_DIRECTORY,
        FILE_NAME_NORMALIZED, FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE,
        FILE_TRAVERSE, FileCaseSensitiveInfo, GetFileInformationByHandle,
        GetFileInformationByHandleEx, GetFinalPathNameByHandleW, GetVolumeInformationByHandleW,
        OPEN_EXISTING, READ_CONTROL, SYNCHRONIZE, VOLUME_NAME_GUID, WRITE_DAC, WRITE_OWNER,
    },
};

use crate::{
    job::{LaunchError, last_error},
    sandbox_token::Sid,
};

pub(super) const MAX_ROOTS: usize = 128;
const SEPARATOR: u16 = b'\\' as u16;

pub(super) struct Root {
    // All ancestors are pinned without FILE_SHARE_DELETE through preparation/startup.
    handles: Vec<OwnedHandle>,
    final_path: Vec<u16>,
    pub(super) sid: Sid,
    pub(super) sid_text: String,
}

impl Root {
    pub(super) fn handle(&self) -> HANDLE {
        self.handles.last().unwrap().as_raw_handle()
    }

    pub(super) fn prepare(
        writable: &[PathBuf],
        protected: &[&Path],
    ) -> Result<Vec<Self>, LaunchError> {
        Self::prepare_roots(writable, protected, true)
    }

    pub(super) fn prepare_working_directory(
        path: &Path,
        protected: &[&Path],
    ) -> Result<Self, LaunchError> {
        let mut roots = Self::prepare_roots(&[path.to_owned()], protected, false)?;
        Ok(roots.pop().unwrap())
    }

    pub(super) fn covers(&self, child: &Self) -> Result<bool, LaunchError> {
        contains(&self.final_path, &child.final_path)
    }

    fn prepare_roots(
        writable: &[PathBuf],
        protected: &[&Path],
        write_scope: bool,
    ) -> Result<Vec<Self>, LaunchError> {
        if writable.len() > MAX_ROOTS {
            return Err(LaunchError::at("sandbox_too_many_roots", 0));
        }
        if writable.is_empty() {
            return Ok(Vec::new());
        }
        let protected = protected
            .iter()
            .map(|path| {
                // These are host-selected locations, not authorization paths from the caller.
                let file = open(
                    path.as_os_str().encode_wide().collect(),
                    FILE_READ_ATTRIBUTES,
                    false,
                )?;
                let identity = final_path(file.as_raw_handle())?;
                Ok((file, identity))
            })
            .collect::<Result<Vec<_>, LaunchError>>()?;
        let mut verified = Vec::new();
        for path in writable {
            let root = Self::verify(path, write_scope)?;
            for (_, protected) in &protected {
                if contains(&root.final_path, protected)? || contains(protected, &root.final_path)?
                {
                    return Err(LaunchError::at("sandbox_protected_root_overlap", 0));
                }
            }
            verified.push(root);
        }
        // When one positively allowed root includes another, the ancestor's
        // inheritable grant suffices. No ACL changes occur until all roots pass.
        verified.sort_by_key(|root| root.final_path.len());
        let mut roots: Vec<Self> = Vec::new();
        'root: for candidate in verified {
            for root in &roots {
                if contains(&root.final_path, &candidate.final_path)? {
                    continue 'root;
                }
            }
            roots.push(candidate);
        }
        Ok(roots)
    }

    fn verify(path: &Path, write_scope: bool) -> Result<Self, LaunchError> {
        // Inspect the supplied spelling before Win32 can normalize it. In
        // particular a junction followed by .. cannot vanish before checking.
        let path = path.to_str().ok_or_else(invalid_root)?.replace('/', "\\");
        let bytes = path.as_bytes();
        if bytes.len() < 4 || !bytes[0].is_ascii_alphabetic() || &bytes[1..3] != b":\\" {
            return Err(invalid_root());
        }
        let tail = path[3..].trim_end_matches('\\');
        if tail.is_empty() {
            return Err(invalid_root());
        }
        let components: Vec<_> = tail.split('\\').collect();
        if components.iter().any(|part| {
            part.is_empty()
                || part.ends_with(['.', ' '])
                || part.chars().any(|ch| {
                    ch.is_control() || matches!(ch, '*' | '?' | ':' | '"' | '<' | '>' | '|')
                })
        }) {
            return Err(invalid_root());
        }
        let mut current: Vec<u16> = path[..3].encode_utf16().collect();
        let mut handles = vec![open_directory(current.clone(), 0)?];
        for (i, part) in components.iter().enumerate() {
            if i != 0 {
                current.push(SEPARATOR);
            }
            current.extend(part.encode_utf16());
            let access = if i + 1 == components.len() {
                READ_CONTROL | WRITE_DAC | if write_scope { WRITE_OWNER } else { 0 }
            } else {
                0
            };
            handles.push(open_directory(current.clone(), access)?);
        }
        let handle = handles.last().unwrap().as_raw_handle();
        let mut fs = [0u16; 16];
        // SAFETY: `handle` pins the directory and `fs` is a writable output buffer.
        let ok = unsafe {
            GetVolumeInformationByHandleW(
                handle,
                null_mut(),
                0,
                null_mut(),
                null_mut(),
                null_mut(),
                fs.as_mut_ptr(),
                fs.len() as u32,
            )
        };
        if ok == 0 {
            return Err(LaunchError::at("sandbox_query_root_volume", last_error()));
        }
        if &fs[..5] != [78, 84, 70, 83, 0] {
            // NTFS
            return Err(invalid_root());
        }
        let final_path = final_path(handle)?;
        // VOLUME_NAME_GUID rejects network volumes. Also reject a drive alias
        // whose fully resolved name denotes the physical volume root.
        let name = String::from_utf16(&final_path).map_err(|_| invalid_root())?;
        if !name.starts_with(r"\\?\Volume{") || name.split_once("}\\").is_none() {
            return Err(invalid_root());
        }
        let sid_text = derive_sid(&final_path)?;
        let sid = Sid::parse(&sid_text)?;
        Ok(Self {
            handles,
            final_path,
            sid,
            sid_text,
        })
    }
}

pub(super) fn worker_can_enter(path: &Path, token: &OwnedHandle) -> Result<bool, LaunchError> {
    worker_can_open(path, token, FILE_GENERIC_READ | FILE_GENERIC_EXECUTE)
}

// FileSystemProvider enumerates parent entries to resolve the name and casing.
// Grant this only on missing ancestors, without inheritance or any file rights.
pub(super) const NAVIGATION_RIGHTS: u32 =
    FILE_LIST_DIRECTORY | FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;

pub(super) struct NavigationDirectory {
    pub(super) handle: OwnedHandle,
    pub(super) identity: String,
}

pub(super) fn prepare_navigation(
    path: &Path,
    token: &OwnedHandle,
) -> Result<Vec<NavigationDirectory>, LaunchError> {
    let mut parents: Vec<_> = path
        .ancestors()
        .skip(1)
        .filter(|parent| parent.is_absolute())
        .collect();
    parents.reverse();
    let mut changes = Vec::new();
    let mut pins = Vec::new();
    for ancestor in parents {
        let name: Vec<u16> = ancestor.as_os_str().encode_wide().collect();
        // Walk and pin top-down, so no checked path can be redirected during preparation.
        pins.push(
            open_directory(name.clone(), 0)
                .map_err(|error| LaunchError::at("sandbox_navigation_owner_open", error.code()))?,
        );
        if !worker_can_open(ancestor, token, NAVIGATION_RIGHTS)
            .map_err(|error| LaunchError::at("sandbox_navigation_worker_open", error.code()))?
        {
            let handle = open_directory(name, READ_CONTROL | WRITE_DAC)
                .map_err(|error| LaunchError::at("sandbox_navigation_update_open", error.code()))?;
            let identity = derive_sid(&final_path(handle.as_raw_handle())?)?;
            changes.push(NavigationDirectory { handle, identity });
        }
    }
    Ok(changes)
}

fn worker_can_open(path: &Path, token: &OwnedHandle, rights: u32) -> Result<bool, LaunchError> {
    let name = path.as_os_str().encode_wide().collect();
    // SAFETY: the account token was obtained from a verified local logon.
    if unsafe { ImpersonateLoggedOnUser(token.as_raw_handle()) } == 0 {
        return Err(LaunchError::at(
            "sandbox_worker_working_directory_identity",
            last_error(),
        ));
    }
    struct Restore;
    impl Drop for Restore {
        fn drop(&mut self) {
            // SAFETY: this thread has the active impersonation context.
            if unsafe { RevertToSelf() } == 0 {
                std::process::abort();
            }
        }
    }
    let _restore = Restore;
    match open_directory(name, rights) {
        Ok(_) => Ok(true),
        Err(error) if error.code() == ERROR_ACCESS_DENIED => Ok(false),
        Err(error) => Err(error),
    }
}

fn invalid_root() -> LaunchError {
    LaunchError::at("sandbox_invalid_root", 0)
}

fn open(mut wide: Vec<u16>, access: u32, no_follow: bool) -> Result<OwnedHandle, LaunchError> {
    if wide.contains(&0) {
        return Err(invalid_root());
    }
    wide.push(0);
    let flags = FILE_FLAG_BACKUP_SEMANTICS
        | if no_follow {
            FILE_FLAG_OPEN_REPARSE_POINT
        } else {
            0
        };
    // SAFETY: `wide` is NUL terminated and the output handle is tested for failure.
    let raw = unsafe {
        CreateFileW(
            wide.as_ptr(),
            access,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            null(),
            OPEN_EXISTING,
            flags,
            null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(LaunchError::at("sandbox_open_directory", last_error()));
    }
    // SAFETY: CreateFileW transferred ownership of the handle.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

fn open_directory(wide: Vec<u16>, access: u32) -> Result<OwnedHandle, LaunchError> {
    let handle = open(wide, FILE_READ_ATTRIBUTES | access, true)?;
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    let mut sensitive = FILE_CASE_SENSITIVE_INFO::default();
    let raw = handle.as_raw_handle();
    // SAFETY: the handle is live; Windows writes to the provided structures.
    if unsafe { GetFileInformationByHandle(raw, &mut info) } == 0 {
        return Err(LaunchError::at(
            "sandbox_read_directory_attributes",
            last_error(),
        ));
    }
    if info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0
        || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
    {
        return Err(invalid_root());
    }
    // SAFETY: FileCaseSensitiveInfo expects exactly a FILE_CASE_SENSITIVE_INFO.
    if unsafe {
        GetFileInformationByHandleEx(
            raw,
            FileCaseSensitiveInfo,
            (&raw mut sensitive).cast(),
            size_of::<FILE_CASE_SENSITIVE_INFO>() as u32,
        )
    } == 0
    {
        return Err(LaunchError::at(
            "sandbox_query_case_sensitive_directory",
            last_error(),
        ));
    }
    if sensitive.Flags != 0 {
        return Err(invalid_root());
    }
    Ok(handle)
}

fn final_path(handle: HANDLE) -> Result<Vec<u16>, LaunchError> {
    let mut buf = vec![0u16; 32768];
    // SAFETY: `handle` is borrowed from a live file handle; buffer fits the supplied length.
    let length = unsafe {
        GetFinalPathNameByHandleW(
            handle,
            buf.as_mut_ptr(),
            buf.len() as u32,
            VOLUME_NAME_GUID | FILE_NAME_NORMALIZED,
        )
    } as usize;
    if length == 0 {
        return Err(LaunchError::at(
            "sandbox_resolve_directory_identity",
            last_error(),
        ));
    }
    if length >= buf.len() {
        return Err(invalid_root());
    }
    buf.truncate(length);
    while buf.last() == Some(&SEPARATOR) {
        buf.pop();
    }
    Ok(buf)
}

fn contains(root: &[u16], path: &[u16]) -> Result<bool, LaunchError> {
    if path.len() < root.len() || (path.len() > root.len() && path[root.len()] != SEPARATOR) {
        return Ok(false);
    }
    // SAFETY: both slices have at least the supplied length, no NUL required.
    let order = unsafe {
        CompareStringOrdinal(
            root.as_ptr(),
            root.len() as i32,
            path.as_ptr(),
            root.len() as i32,
            1,
        )
    };
    if order == 0 {
        return Err(LaunchError::at(
            "sandbox_compare_directory_identity",
            last_error(),
        ));
    }
    Ok(order == CSTR_EQUAL)
}

/// Parse only the identities derived for writable roots. Well-known, logon,
/// and per-process creation identities are outside this namespace.
pub(super) fn parse_root_sid(text: &str) -> Result<Sid, LaunchError> {
    let invalid = || LaunchError::at("sandbox_worker_root_identity", 0);
    let encoded = text.strip_prefix("S-1-4-").ok_or_else(invalid)?;
    let mut parts = encoded.split('-');
    for _ in 0..8 {
        let part = parts.next().ok_or_else(invalid)?;
        let value = part.parse::<u32>().map_err(|_| invalid())?;
        if value.to_string() != part {
            return Err(invalid());
        }
    }
    if parts.next().is_some() {
        return Err(invalid());
    }
    Sid::parse(text)
}

fn derive_sid(path: &[u16]) -> Result<String, LaunchError> {
    // Same domain and path identity as the previous launcher. Preserve
    // compatibility with directory ACEs already laid down by that launcher.
    // SAFETY: the first call queries the casing length; the second owns that output buffer.
    let length = unsafe {
        LCMapStringEx(
            LOCALE_NAME_INVARIANT,
            LCMAP_UPPERCASE,
            path.as_ptr(),
            path.len() as i32,
            null_mut(),
            0,
            null(),
            null(),
            0,
        )
    };
    if length <= 0 {
        return Err(LaunchError::at(
            "sandbox_casefold_directory_identity",
            last_error(),
        ));
    }
    let mut upper = vec![0u16; length as usize];
    // SAFETY: both buffers are live and their lengths are supplied explicitly.
    let count = unsafe {
        LCMapStringEx(
            LOCALE_NAME_INVARIANT,
            LCMAP_UPPERCASE,
            path.as_ptr(),
            path.len() as i32,
            upper.as_mut_ptr(),
            length,
            null(),
            null(),
            0,
        )
    };
    if count != length {
        return Err(LaunchError::at(
            "sandbox_casefold_directory_identity",
            last_error(),
        ));
    }
    let upper = String::from_utf16(&upper).map_err(|_| invalid_root())?;
    let mut hash = Sha256::new();
    hash.update(b"anywhere.windows-sandbox.write-root.v1\0");
    hash.update(upper.as_bytes());
    let mut text = String::from("S-1-4");
    for part in hash.finalize().chunks_exact(4) {
        write!(text, "-{}", u32::from_le_bytes(part.try_into().unwrap())).unwrap();
    }
    Ok(text)
}
