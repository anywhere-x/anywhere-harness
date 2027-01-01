//! Handle-bound file access for publishing one file over another (DV-16,
//! DV-34).
//!
//! # What this module is
//!
//! A file *publication* replaces the object at a destination name with a new,
//! complete file that was staged beside it. On Windows the new object arrives
//! with the access metadata of the file that staged it, not of the file it
//! replaces, so the publisher has to carry the destination's owner, group and
//! discretionary access list (DACL) across itself. This module holds the three
//! Win32 calls that need, behind owned handles:
//!
//! * [`Destination::open`] and [`Destination::access`] — read a file's owner,
//!   group and DACL through a handle that stays bound to the object it opened.
//! * [`Access::apply_to`] — install that access metadata on the staged file
//!   and confirm, by reading it back, that it took.
//! * [`rename_over`] — rename the staged file by its handle onto a name in a
//!   [`ParentDirectory`], replacing whatever entry is there.
//!
//! # Guarantees, stated honestly
//!
//! * **The access metadata belongs to the object the handle found.**
//!   `Destination::open` opens with `FILE_FLAG_OPEN_REPARSE_POINT`, so the
//!   handle refers to the object that was at the path when it was opened, and
//!   keeps referring to it after the path is renamed or replaced. Every later
//!   `access` on that `Destination` reads that same object, whatever the path
//!   names now.
//! * **A copied descriptor is confirmed, not assumed.** `apply_to` does not
//!   return `Ok` because `SetSecurityInfo` returned success; it reads the
//!   staged file back and compares the owner, group, DACL bytes and protection
//!   bit with the snapshot. Any difference is an error.
//! * **No handle is ever opened with write access to the destination.**
//!   `WRITE_OWNER` and `WRITE_DAC` are exercised only on the staged file,
//!   which the caller created and therefore owns. The destination is opened
//!   for `READ_CONTROL` alone, and nothing in this module can write to it
//!   except by renaming another file over its name.
//! * **The rename is bound to the staged object.** `rename_over` renames the
//!   file a handle refers to. A staged path swapped for another object between
//!   staging and publication cannot be published by mistake; the handle cannot
//!   be made to refer to that other object.
//!
//! # What is not guaranteed
//!
//! * **A failed rename settles nothing.** [`rename_over`] returning
//!   [`RenameFailure`] says only that the kernel reported failure. It does not
//!   say the destination was not replaced. [`Identity`] is published for a
//!   caller that needs to *establish* that the staged object is now at the
//!   destination; it can prove publication and can never prove absence —
//!   between the failed call and the lookup, a successful rename may have been
//!   followed by another replacement, and the new content was visible in that
//!   interval. A caller that cannot confirm must keep the outcome unknown
//!   (`RESULT_UNKNOWN`, DV-30), never report "not executed" from a mismatch.
//!   This module makes that inference nowhere, and a caller must not either.
//! * **Replacement is not atomic with respect to access metadata.** Win32 has
//!   no primitive that replaces a directory entry and installs a security
//!   descriptor in one operation: `FileRenameInfo` carries no descriptor,
//!   `ReplaceFileW` sets none and passes through an intermediate state, and no
//!   `FILE_RENAME_FLAG_*` carries security information. A destination whose
//!   access metadata is changed after the caller's last `access` comparison and
//!   before `rename_over` is therefore replaced under the earlier snapshot.
//!   This is the same residual window the Unix implementation has between its
//!   last `stat` and `rename`, and it cannot be closed from user mode. A
//!   caller narrows it by re-reading `access` immediately before renaming and
//!   refusing on any difference; it does not remove it.
//! * **A source conflict is the caller's to rule out.** `rename_over` takes any
//!   `File`. It must be given the staged file this process created with
//!   `DELETE` access; a handle without `DELETE` fails the rename, and a handle
//!   to a file this process does not own has no business being published.
//!   Ownership of the source is a precondition the type system cannot express,
//!   so it is stated here and checked in the tests, not enforced.
//! * **A descriptor this module cannot read is refused, not approximated.**
//!   A destination with no discretionary access list, or whose descriptor
//!   cannot be decoded, is an error. Nothing is published with a guessed ACL.
//! * **Replacement has a real-host compatibility boundary.** It relies on
//!   `FileRenameInformationEx` POSIX semantics for open readers and therefore requires
//!   a supported Windows version and a filesystem with rename support. Other
//!   failures are returned without claiming whether publication occurred.

// This crate denies `unsafe` at its root (lib.rs) so that this one sealed
// module can opt in. Nothing outside it may use `unsafe`.
#![allow(unsafe_code)]
#![deny(unsafe_op_in_unsafe_fn)]

use std::{
    alloc::Layout,
    ffi::c_void,
    fmt,
    fs::File,
    io,
    os::windows::ffi::OsStrExt,
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle},
    path::Path,
    ptr,
    thread,
    time::{Duration, Instant},
};

use windows_sys::Wdk::Storage::FileSystem::{FileRenameInformationEx, NtSetInformationFile};
use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;
use windows_sys::Win32::Foundation::{
    GENERIC_ALL, GENERIC_EXECUTE, GENERIC_READ, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE,
    LocalFree, RtlNtStatusToDosError, WIN32_ERROR,
};
use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};
use windows_sys::Win32::Security::Authorization::{GetSecurityInfo, SE_FILE_OBJECT, SetSecurityInfo};
use windows_sys::Win32::Security::{
    ACL, ACL_SIZE_INFORMATION, ACE_HEADER, DACL_SECURITY_INFORMATION, GROUP_SECURITY_INFORMATION,
    OBJECT_SECURITY_INFORMATION, OWNER_SECURITY_INFORMATION, PROTECTED_DACL_SECURITY_INFORMATION,
    PSECURITY_DESCRIPTOR, PSID, SE_DACL_PROTECTED, SE_DACL_PRESENT, TOKEN_QUERY, TOKEN_USER,
    UNPROTECTED_DACL_SECURITY_INFORMATION, AclSizeInformation, EqualSid, GetAce, GetAclInformation,
    GetLengthSid, GetSecurityDescriptorControl, GetSecurityDescriptorDacl, GetSecurityDescriptorGroup,
    GetSecurityDescriptorLength, GetSecurityDescriptorOwner, GetTokenInformation, IsValidAcl,
    CreatePrivateObjectSecurityEx, DestroyPrivateObjectSecurity, GENERIC_MAPPING,
    IsValidSecurityDescriptor, IsValidSid, SEF_DACL_AUTO_INHERIT, TokenUser,
};
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, CreateFileW, DELETE, FILE_ADD_FILE, FILE_APPEND_DATA,
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_ATTRIBUTE_TAG_INFO,
    FILE_FLAGS_AND_ATTRIBUTES, FILE_RENAME_INFO, FILE_RENAME_INFO_0, FILE_SHARE_DELETE,
    FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    FILE_ID_128, FILE_ID_INFO, FILE_READ_ATTRIBUTES, FILE_WRITE_ATTRIBUTES, FILE_WRITE_DATA,
    FILE_WRITE_EA, FileAttributeTagInfo, FileIdInfo, FILE_ALL_ACCESS, FILE_GENERIC_EXECUTE,
    FILE_GENERIC_READ, FILE_GENERIC_WRITE, GetFileInformationByHandle,
    GetFileInformationByHandleEx, OPEN_EXISTING, READ_CONTROL, WRITE_DAC, WRITE_OWNER,
};
use windows_sys::Win32::System::WindowsProgramming::{
    FILE_RENAME_FLAG_POSIX_SEMANTICS, FILE_RENAME_FLAG_REPLACE_IF_EXISTS,
};

/// An existing destination, opened for `READ_CONTROL` alone and bound to the
/// object that was at the path when it was opened.
///
/// Holding it is holding a reference to that object. It cannot be cloned, and
/// it cannot be built from a path that has no entry: [`Destination::open`]
/// returns `Ok(None)` for that.
pub struct Destination {
    handle: OwnedHandle,
}

impl fmt::Debug for Destination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Destination").finish_non_exhaustive()
    }
}

/// The folder a renamed entry is placed in, opened as a directory handle.
///
/// Publication, destination lookup and staging are relative to this handle.
/// Its share mode denies directory deletion while publication is in flight,
/// keeping the path and the pinned object bound to the same directory.
pub struct ParentDirectory {
    handle: OwnedHandle,
}

impl fmt::Debug for ParentDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParentDirectory").finish_non_exhaustive()
    }
}

impl ParentDirectory {
    /// Duplicate the directory handle for relative opens and staging.
    pub fn file(&self) -> io::Result<File> {
        self.handle.try_clone().map(File::from)
    }

    /// Open a folder so that entries can be renamed into it.
    ///
    /// A missing name is `NotFound`. A name that exists but is not a folder,
    /// or is a reparse point, is refused here rather than at the first
    /// rename: a handle that is not a directory must never be named as the
    /// root of a rename.
    pub fn open(path: &Path) -> io::Result<Self> {
        let path = std::fs::canonicalize(path).map_err(|error| io::Error::new(error.kind(), format!("canonicalize parent: {error}")))?;
        let name: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
        if name[..name.len() - 1].contains(&0) {
            return Err(io::Error::from(io::ErrorKind::InvalidInput));
        }
        // Deny delete sharing while the directory participates in a publish.
        // Relative opens and renames then remain bound to the requested path.
        let raw = unsafe {
            CreateFileW(
                name.as_ptr(),
                FILE_ADD_FILE | FILE_READ_ATTRIBUTES | 0x20 | READ_CONTROL,
                FILE_SHARE_READ | FILE_SHARE_WRITE,
                ptr::null(), OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                ptr::null_mut(),
            )
        };
        if raw == INVALID_HANDLE_VALUE {
            let error = io::Error::last_os_error();
            return Err(io::Error::new(error.kind(), format!("open parent handle: {error}")));
        }
        let handle = unsafe { OwnedHandle::from_raw_handle(raw as RawHandle) };
        // SAFETY: `handle` is a live `OwnedHandle` that this function still
        // owns, so the raw handle it lends is valid for the call.
        if !unsafe { is_plain_directory(handle.as_raw_handle())? } {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the device path must refer to a directory",
            ));
        }
        let identity = unsafe { identity_of(handle.as_raw_handle())? };
        let resolved = open_read_control(&path).map_err(|error| io::Error::new(error.kind(), format!("verify parent handle: {error}")))?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "verify parent handle: path missing"))?;
        if unsafe { identity_of(resolved.as_raw_handle())? } != identity {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        Ok(Self { handle })
    }
}

/// The identity of one file object: its volume and 128-bit file identifier.
///
/// Two handles with the same identity refer to the same object, whatever their
/// paths are now. See the module documentation: an identity establishes that
/// an object *is* at a name and can never establish that it never was.
impl Identity {
    /// Read the identity of the object bound to this file handle.
    pub fn of(file: &File) -> io::Result<Self> {
        // SAFETY: the borrowed file handle remains live throughout the query.
        unsafe { identity_of(file.as_raw_handle()) }
    }
}

#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub struct Identity {
    volume: u64,
    id: [u8; 16],
}

/// A rename the kernel reported as failed.
///
/// It carries the error and nothing else. In particular it does not carry a
/// verdict on whether the destination was replaced; see the module
/// documentation.
#[derive(Debug)]
pub struct RenameFailure {
    source: io::Error,
}

impl RenameFailure {
    /// The error the rename call returned.
    pub fn source(&self) -> &io::Error {
        &self.source
    }

    /// Consume the failure while retaining the original Win32 error kind.
    pub fn into_source(self) -> io::Error {
        self.source
    }
}

impl fmt::Display for RenameFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the staged file was not renamed: {}", self.source)
    }
}

impl std::error::Error for RenameFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// The access metadata of one file: owner, group and discretionary access
/// list as a self-relative security descriptor, plus whether the list is
/// protected from inheritance.
///
/// Compare the owner, group, ordered ACL entries and inheritance protection.
/// Equality is the only thing a caller should do with the value: it is a
/// snapshot to be compared and reinstalled, not a description to be read.
pub struct Access {
    descriptor: Descriptor,
    key: AccessKey,
    protected: bool,
}

impl PartialEq for Access {
    fn eq(&self, other: &Self) -> bool {
        self.protected == other.protected && self.key == other.key
    }
}

impl Eq for Access {}

#[derive(PartialEq, Eq)]
struct AccessKey {
    owner: Vec<u8>,
    group: Option<Vec<u8>>,
    acl_revision: u8,
    acl_entries: Vec<u8>,
}

impl fmt::Debug for Access {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The descriptor names accounts; it is not diagnostic output.
        f.debug_struct("Access")
            .field("bytes", &self.descriptor.0.len())
            .field("protected", &self.protected)
            .finish()
    }
}

/// Actual bytes captured for reinstallation.
struct Descriptor(Vec<u8>);

/// A descriptor that `GetSecurityInfo` allocated with `LocalAlloc`.
struct OwnedDescriptor(PSECURITY_DESCRIPTOR);

impl Drop for OwnedDescriptor {
    fn drop(&mut self) {
        // SAFETY: `self.0` was allocated by `LocalAlloc`, the documented
        // allocator of `GetSecurityInfo`'s output, and is freed exactly once
        // here. `LocalFree` accepts a null pointer and ignores it.
        unsafe { LocalFree(self.0) };
    }
}

/// The descriptor fields this module reads and writes, in one value.
const ACCESS_INFORMATION: OBJECT_SECURITY_INFORMATION =
    OWNER_SECURITY_INFORMATION | GROUP_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION;

impl Destination {
    /// Open a single destination entry relative to an already-open directory.
    pub fn open_in(parent: &File, name: &Path) -> io::Result<Option<Self>> {
        let file = match crate::filesystem::open(Some(parent), name, crate::filesystem::OpenKind::Metadata) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        // SAFETY: `file` owns a live handle throughout this check.
        if !unsafe { is_plain_file(file.as_raw_handle())? } {
            return Err(io::Error::new(io::ErrorKind::InvalidInput,
                "the device path must refer to a regular file"));
        }
        Ok(Some(Self { handle: file.into() }))
    }

    /// Open the object currently at a path, without following a final
    /// reparse point.
    ///
    /// Returns `Ok(None)` when no entry has that name. A name that is a
    /// directory or a reparse point (a symbolic link, a junction) is refused
    /// rather than opened: a publication replaces a regular file, and carrying
    /// a folder's or a link's access metadata onto a staged file would publish
    /// it under a name that was neither. Every other failure is returned
    /// unchanged, including a sharing violation: a destination that cannot be
    /// opened right now cannot have its access metadata preserved. The handle
    /// is opened with every share flag, so holding it does not block a
    /// concurrent rename of the path.
    pub fn open(path: &Path) -> io::Result<Option<Self>> {
        let Some(handle) = open_read_control(path)? else {
            return Ok(None);
        };
        // SAFETY: `handle` is a live `OwnedHandle` that this function still
        // owns, so the raw handle it lends is valid for the call.
        if !unsafe { is_plain_file(handle.as_raw_handle())? } {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the device path must refer to a regular file",
            ));
        }
        Ok(Some(Self { handle }))
    }

    /// Read the access metadata of the object this handle is bound to.
    pub fn access(&self) -> io::Result<Access> {
        // SAFETY: `self.handle` is a live `OwnedHandle`, so the raw handle it
        // lends is valid for the duration of the call.
        unsafe { read_access(self.handle.as_raw_handle()) }
    }

    /// The identity of the object this handle is bound to.
    pub fn identity(&self) -> io::Result<Identity> {
        // SAFETY: `self.handle` is a live `OwnedHandle`, so the raw handle it
        // lends is valid for the duration of the call.
        unsafe { identity_of(self.handle.as_raw_handle()) }
    }
}

impl Access {
    /// Derive the native access policy of a new regular file in this directory.
    pub fn inherited_file(parent: &File) -> io::Result<Self> {
        let parent = Self::of(parent)?;
        let mut token = ptr::null_mut();
        // SAFETY: this process handle and the out-pointer are valid.
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the successful call transferred the token handle.
        let token = unsafe { OwnedHandle::from_raw_handle(token) };
        let mut inherited = ptr::null_mut();
        // SAFETY: the parent snapshot, token handle, mapping and output live through the call.
        let created = unsafe {
            CreatePrivateObjectSecurityEx(
                parent.descriptor.0.as_ptr().cast_mut().cast(),
                ptr::null_mut(),
                &mut inherited,
                ptr::null(),
                0,
                SEF_DACL_AUTO_INHERIT,
                token.as_raw_handle(),
                &FILE_MAPPING,
            )
        };
        if created == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the API allocated the descriptor and it stays live for the copy.
        let access = unsafe { copy_descriptor(inherited) };
        // SAFETY: free the descriptor exactly once with its corresponding allocator.
        unsafe { DestroyPrivateObjectSecurity(&inherited) };
        access
    }
    /// Read the access metadata of the object a file handle refers to.
    ///
    /// This is how the staged file's own access is inspected after
    /// [`Access::apply_to`]; for a destination use [`Destination::access`],
    /// which binds the read to the object a path named when it was opened.
    pub fn of(file: &File) -> io::Result<Self> {
        // SAFETY: `file` is a live `File`, so the raw handle it lends is
        // valid for the duration of the call.
        unsafe { read_access(file.as_raw_handle()) }
    }

    /// Install this access metadata on the staged file and confirm it took.
    ///
    /// The DACL and its protection state are copied. Owner and group are
    /// installed when different, using the account's actual WRITE_OWNER
    /// rights. The descriptor is read back and compared before publication.
    pub fn apply_to(&self, staged: &File) -> io::Result<()> {
        // SAFETY: `staged` is a live `File`, so the raw handle it lends is
        // valid for the duration of both calls. `self` outlives both.
        let installed = unsafe {
            let current = read_access(staged.as_raw_handle())?;
            if current == *self {
                return Ok(());
            }
            let copy_identity = !same_owner_group(self, &current)?;
            install(self, staged.as_raw_handle(), copy_identity)?;
            read_access(staged.as_raw_handle())?
        };
        if installed != *self {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Device could not preserve the destination access metadata",
            ));
        }
        Ok(())
    }
}

/// Rename the file a handle refers to onto `name` in `directory`, replacing
/// whatever entry is there.
///
/// The rename is by handle, so it is the staged object that is published, not
/// whatever is at the staged path. `file` must hold `DELETE` access, which
/// `FileRenameInfo` requires. `directory` is the folder the entry goes into;
/// `name` is a single file name, not a path.
///
/// A returned [`RenameFailure`] means the kernel reported failure and says
/// nothing about whether the destination was replaced; the module
/// documentation says what a caller may and may not conclude from it. A
/// refusal the way a real-time scanner's momentary hold on a just-written file
/// gives one is asked again for up to a second before it is reported, so a
/// publication does not fail because a scan was in progress.
pub fn rename_over(
    file: &File,
    directory: &ParentDirectory,
    name: &str,
) -> Result<(), RenameFailure> {
    rename_to(file, directory, name, true)
}

/// Publish only when the destination name remains absent.
pub fn rename_new(
    file: &File,
    directory: &ParentDirectory,
    name: &str,
) -> Result<(), RenameFailure> {
    rename_to(file, directory, name, false)
}

fn rename_to(
    file: &File,
    directory: &ParentDirectory,
    name: &str,
    replace: bool,
) -> Result<(), RenameFailure> {
    // SAFETY: both handles stay live for the call. The kernel resolves the
    // single name relative to the open directory, including after it moves.
    let attempt = || unsafe {
        rename_handle(file.as_raw_handle(), directory.handle.as_raw_handle(), std::ffi::OsStr::new(name), replace)
    };
    rename_asking_again(name, RENAME_RETRY_WINDOW, attempt)
}

/// How long a rename asks again after the kernel refused it the way a real-time
/// scanner's momentary hold on a just-written file refuses it, and how often.
/// Observed on a Windows host with Defender's real-time protection on: a rename
/// onto a file written a moment earlier was refused with `ERROR_ACCESS_DENIED`
/// once under the full suite and never alone (2026-12-31).
const RENAME_RETRY_WINDOW: Duration = Duration::from_millis(1000);
const RENAME_RETRY_STEP: Duration = Duration::from_millis(10);

/// A refusal that is how such a hold on the source or the destination shows.
/// The kernel gives the same codes for a destination nobody may delete and for
/// a staged file opened without `DELETE`, so the refusal is reported once it
/// has lasted the window, and not at the first answer.
fn held_by_a_scan(error: &io::Error) -> bool {
    // ERROR_ACCESS_DENIED and ERROR_SHARING_VIOLATION respectively.
    error.kind() == io::ErrorKind::PermissionDenied || error.raw_os_error() == Some(32)
}

/// The name check, then `attempt` until it succeeds, fails for another reason,
/// or has been refused the scanner's way for `retry_window`.
fn rename_asking_again(
    name: &str,
    retry_window: Duration,
    mut attempt: impl FnMut() -> io::Result<()>,
) -> Result<(), RenameFailure> {
    if name.is_empty()
        || name.len() > 255 * 2
        || matches!(name, "." | "..")
        || name.chars().any(|c| c == '\\' || c == '/' || c == '\0')
    {
        return Err(RenameFailure { source: io::Error::new(
            io::ErrorKind::InvalidInput, "Device file name is not a single file name") });
    }
    let deadline = Instant::now() + retry_window;
    loop {
        match attempt() {
            Err(refused) if held_by_a_scan(&refused) && Instant::now() < deadline => {
                thread::sleep(RENAME_RETRY_STEP);
            }
            other => return other.map_err(|source| RenameFailure { source }),
        }
    }
}

// The function bodies below are `unsafe` because they take `RawHandle`; each
// one is called from exactly one safe wrapper that owns the handle it lends.
// `deny(unsafe_op_in_unsafe_fn)` makes every raw-pointer operation inside them
// an explicit block with its own SAFETY contract.

/// Read the identity of the object a raw handle refers to.
///
/// # Safety
///
/// `handle` must be a live file handle, borrowed for the call and not closed
/// here.
unsafe fn identity_of(handle: RawHandle) -> io::Result<Identity> {
    let mut info = FILE_ID_INFO {
        VolumeSerialNumber: 0,
        FileId: FILE_ID_128 { Identifier: [0; 16] },
    };
    // SAFETY: `handle` is live for the call. `FileIdInfo` writes exactly
    // `size_of::<FILE_ID_INFO>()` bytes, and the buffer is that large and
    // properly aligned; every field of the struct is an integer or byte array,
    // so any bit pattern the kernel leaves is a valid value.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            handle as HANDLE,
            FileIdInfo,
            (&mut info as *mut FILE_ID_INFO).cast::<c_void>(),
            u32::try_from(std::mem::size_of::<FILE_ID_INFO>()).unwrap_or(u32::MAX),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(Identity {
        volume: info.VolumeSerialNumber,
        id: info.FileId.Identifier,
    })
}

/// Whether the object a handle refers to is a regular file: neither a
/// directory nor a reparse point.
///
/// # Safety
///
/// `handle` must be a live file handle, borrowed for the call and not closed
/// here.
unsafe fn is_plain_file(handle: RawHandle) -> io::Result<bool> {
    let mut info = FILE_ATTRIBUTE_TAG_INFO {
        FileAttributes: 0,
        ReparseTag: 0,
    };
    // SAFETY: `handle` is live for the call. `FileAttributeTagInfo` writes
    // exactly `size_of::<FILE_ATTRIBUTE_TAG_INFO>()` bytes into a buffer of
    // that size and alignment; both fields are plain integers.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            handle as HANDLE,
            FileAttributeTagInfo,
            (&mut info as *mut FILE_ATTRIBUTE_TAG_INFO).cast::<c_void>(),
            u32::try_from(std::mem::size_of::<FILE_ATTRIBUTE_TAG_INFO>()).unwrap_or(u32::MAX),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(info.FileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT) == 0)
}

/// Whether a pinned handle refers to a directory, and not a reparse point.
///
/// # Safety
///
/// `handle` must be a live file handle borrowed for this call.
unsafe fn is_plain_directory(handle: RawHandle) -> io::Result<bool> {
    let mut info = FILE_ATTRIBUTE_TAG_INFO { FileAttributes: 0, ReparseTag: 0 };
    let ok = unsafe {
        GetFileInformationByHandleEx(
            handle as HANDLE,
            FileAttributeTagInfo,
            (&mut info as *mut FILE_ATTRIBUTE_TAG_INFO).cast::<c_void>(),
            u32::try_from(std::mem::size_of::<FILE_ATTRIBUTE_TAG_INFO>()).unwrap_or(u32::MAX),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(info.FileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0
        && info.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT == 0)
}

/// The owner, group and DACL pointers inside a captured self-relative
/// descriptor. They stay valid as long as the descriptor's bytes do.
struct Parts {
    owner: PSID,
    group: PSID,
    dacl: *mut ACL,
}

/// Decode the three pointers a self-relative descriptor carries, validating
/// each one against the buffer it points into.
///
/// # Safety
///
/// `bytes` must be a complete, self-relative security descriptor as
/// `GetSecurityInfo` produced it, of exactly the length the call reported.
unsafe fn parts_of(bytes: &[u8]) -> io::Result<Parts> {
    let raw = bytes.as_ptr().cast_mut().cast::<c_void>();
    // SAFETY: `bytes` is a complete self-relative descriptor copied from
    // `GetSecurityInfo`; `raw` points at its first byte and the call only
    // reads inside it. Every out-pointer is a valid, aligned local.
    unsafe {
        if IsValidSecurityDescriptor(raw) == 0 {
            return Err(invalid_descriptor());
        }
        let mut owner: PSID = ptr::null_mut();
        let mut group: PSID = ptr::null_mut();
        let mut defaulted = 0;
        if GetSecurityDescriptorOwner(raw, &mut owner, &mut defaulted) == 0
            || GetSecurityDescriptorGroup(raw, &mut group, &mut defaulted) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let mut present = 0;
        let mut dacl: *mut ACL = ptr::null_mut();
        if GetSecurityDescriptorDacl(raw, &mut present, &mut dacl, &mut defaulted) == 0 {
            return Err(io::Error::last_os_error());
        }
        // A descriptor without a DACL grants everyone full access. Reinstalling
        // "no list" on the staged file would publish exactly that, so a
        // destination in that state is refused rather than carried across.
        if present == 0 || dacl.is_null() || IsValidAcl(dacl) == 0 {
            return Err(no_access_list());
        }
        if owner.is_null() || IsValidSid(owner) == 0 {
            return Err(invalid_descriptor());
        }
        // The group may legitimately be absent in a descriptor; when present
        // it must be a valid SID.
        if !group.is_null() && IsValidSid(group) == 0 {
            return Err(invalid_descriptor());
        }
        Ok(Parts { owner, group, dacl })
    }
}

/// Install the DACL and its protection state on the staged file.
///
/// # Safety
///
/// `handle` must be a live file handle, borrowed for the call and not closed
/// here. `access` must be a value `read_access` produced, so its descriptor
/// bytes are well-formed. A handle without `WRITE_DAC` is a
/// misuse the kernel reports as an error, not undefined behaviour.
unsafe fn install(access: &Access, handle: RawHandle, copy_identity: bool) -> io::Result<()> {
    // SAFETY: `access.descriptor` holds exactly the bytes `GetSecurityInfo`
    // produced and copied, at exactly the length it reported.
    let parts = unsafe { parts_of(&access.descriptor.0)? };
    let protection = if access.protected {
        PROTECTED_DACL_SECURITY_INFORMATION
    } else {
        UNPROTECTED_DACL_SECURITY_INFORMATION
    };
    // SAFETY: the borrowed handle and all pointers stay live. Only the requested
    // security fields are copied and Windows leaves the audit list alone.
    let status = unsafe {
        SetSecurityInfo(
            handle as HANDLE,
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | protection
                | if copy_identity { OWNER_SECURITY_INFORMATION | GROUP_SECURITY_INFORMATION } else { 0 },
            if copy_identity { parts.owner } else { ptr::null_mut() },
            if copy_identity { parts.group } else { ptr::null_mut() },
            parts.dacl,
            ptr::null(),
        )
    };
    if status != 0 {
        return Err(io::Error::from_raw_os_error(status as i32));
    }
    Ok(())
}

/// Compare the owner and group SIDs without changing either identity.
///
/// # Safety
///
/// Both values must be snapshots returned by `read_access`.
unsafe fn same_owner_group(left: &Access, right: &Access) -> io::Result<bool> {
    let left = unsafe { parts_of(&left.descriptor.0)? };
    let right = unsafe { parts_of(&right.descriptor.0)? };
    let same_owner = unsafe { EqualSid(left.owner, right.owner) } != 0;
    let same_group = if left.group.is_null() || right.group.is_null() {
        left.group.is_null() && right.group.is_null()
    } else {
        (unsafe { EqualSid(left.group, right.group) }) != 0
    };
    Ok(same_owner && same_group)
}

/// Read owner, group and DACL of the object a handle refers to.
///
/// # Safety
///
/// `handle` must be a live file handle, borrowed for the call and not closed
/// here. A handle without `READ_CONTROL` is a misuse the kernel reports as an
/// error, not undefined behaviour.
unsafe fn read_access(handle: RawHandle) -> io::Result<Access> {
    let mut raw: PSECURITY_DESCRIPTOR = ptr::null_mut();
    // SAFETY: `handle` is live for the call and was opened with
    // `READ_CONTROL`, which is all `GetSecurityInfo` needs for these three
    // fields. `raw` is a valid out-pointer, set only on success. The four
    // per-field out-pointers are omitted (null): the self-relative descriptor
    // carries all three, and reading them from one buffer is what makes the
    // later comparison exact.
    let status: WIN32_ERROR = unsafe {
        GetSecurityInfo(
            handle as HANDLE,
            SE_FILE_OBJECT,
            ACCESS_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            &mut raw,
        )
    };
    if status != 0 {
        // `ERROR_NOT_FOUND` here means the object has security information
        // this call did not ask for; it is not "no such file" and must not be
        // read as "no destination". Every failure is an error.
        return Err(io::Error::from_raw_os_error(status as i32));
    }
    let descriptor = OwnedDescriptor(raw);
    // SAFETY: `descriptor` owns a descriptor `GetSecurityInfo` produced, or
    // null when the call succeeded without producing one, which the callee
    // refuses before dereferencing.
    unsafe { copy_descriptor(descriptor.0) }
}

/// Copy a Windows self-relative descriptor's bytes and control bits.
///
/// # Safety
///
/// `raw` must be null or point to a live self-relative security descriptor
/// returned by Windows. This function borrows it and frees nothing.
unsafe fn copy_descriptor(raw: PSECURITY_DESCRIPTOR) -> io::Result<Access> {
    // The API returned success; refuse rather than dereference a null pointer.
    if raw.is_null() {
        return Err(invalid_descriptor());
    }
    // SAFETY: `raw` is a live descriptor from `GetSecurityInfo`. The function
    // only reads its header.
    let length = unsafe { GetSecurityDescriptorLength(raw) };
    // A self-relative descriptor is at least its own header. A zero or
    // absurd length means the buffer cannot be trusted; refuse it.
    if length == 0 || length as usize > 64 * 1024 {
        return Err(invalid_descriptor());
    }
    let mut bytes = vec![0u8; length as usize];
    // SAFETY: the descriptor is self-relative, so `length` bytes from `raw`
    // are readable and initialised. The destination is a fresh `length`-byte
    // buffer, so there is no overlap.
    unsafe {
        ptr::copy_nonoverlapping(raw.cast::<u8>(), bytes.as_mut_ptr(), length as usize);
    }
    let mut control: u16 = 0;
    let mut revision: u32 = 0;
    // SAFETY: `raw` is a live descriptor; both out-pointers are valid locals.
    if unsafe { GetSecurityDescriptorControl(raw, &mut control, &mut revision) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if control & SE_DACL_PRESENT == 0 {
        return Err(no_access_list());
    }
    // Validate the copy, not the original: the copy is what gets reinstalled
    // later, so the copy is what must be well-formed.
    // SAFETY: `bytes` is the exact byte image of a descriptor `GetSecurityInfo`
    // produced, at the length it reported.
    let parts = unsafe { parts_of(&bytes)? };
    // SAFETY: the validated parts borrow from the complete descriptor above.
    let key = unsafe { access_key(&parts)? };
    Ok(Access {
        descriptor: Descriptor(bytes),
        key,
        protected: control & SE_DACL_PROTECTED != 0,
    })
}

/// Extract the fields enforced by the kernel. A self-relative descriptor's
/// offsets, unused ACL capacity and auto-inheritance bookkeeping can change
/// even when the ACL and owner are identical.
///
/// SAFETY: all three members of 'parts' must remain live and validated.
unsafe fn access_key(parts: &Parts) -> io::Result<AccessKey> {
    let mut size = ACL_SIZE_INFORMATION::default();
    // SAFETY: the ACL is validated and the out-pointer is a complete structure.
    let ok = unsafe { GetAclInformation(parts.dacl, (&raw mut size).cast(),
        std::mem::size_of_val(&size) as u32, AclSizeInformation) };
    if ok == 0 { return Err(invalid_descriptor()); }
    // SAFETY: parts_of verified the ACL and the owner and group SIDs.
    let (acl, owner, group) = unsafe {
        let acl = &*parts.dacl;
        let owner = std::slice::from_raw_parts(parts.owner.cast::<u8>(), GetLengthSid(parts.owner) as usize).to_vec();
        let group = (!parts.group.is_null()).then(|| {
            std::slice::from_raw_parts(parts.group.cast::<u8>(), GetLengthSid(parts.group) as usize).to_vec()
        });
        (acl, owner, group)
    };
    let header = std::mem::size_of::<ACL>();
    let used = size.AclBytesInUse as usize;
    if used < header || used > usize::from(acl.AclSize) { return Err(invalid_descriptor()); }
    // SAFETY: the reported used size lies within the verified ACL allocation.
    let acl_entries = unsafe { std::slice::from_raw_parts(parts.dacl.cast::<u8>().add(header), used - header) }.to_vec();
    Ok(AccessKey { owner, group, acl_revision: acl.AclRevision, acl_entries })
}

/// Open the object currently at a path for 'READ_CONTROL' only.
fn open_read_control(path: &Path) -> io::Result<Option<OwnedHandle>> {
    let name: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    // A NUL inside the path would silently truncate the name the kernel sees.
    if name[..name.len() - 1].contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Device path contains a NUL",
        ));
    }
    let flags: FILE_FLAGS_AND_ATTRIBUTES = FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS;
    // SAFETY: `name` is NUL-terminated and lives for the call. A null security
    // attributes pointer makes the handle non-inheritable. `OPEN_EXISTING`
    // never creates. `FILE_FLAG_OPEN_REPARSE_POINT` opens the link itself when
    // the last component is one, so the caller decides what a link means.
    // Share flags are all set so that holding this handle blocks no concurrent
    // open, write or rename of the path.
    let raw = unsafe {
        CreateFileW(
            name.as_ptr(),
            READ_CONTROL,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            ptr::null(),
            OPEN_EXISTING,
            flags,
            0 as HANDLE,
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        let error = io::Error::last_os_error();
        return match error.kind() {
            io::ErrorKind::NotFound => Ok(None),
            _ => Err(error),
        };
    }
    // SAFETY: `CreateFileW` returned a new, valid, owned handle that nobody
    // else holds; `OwnedHandle` closes it exactly once.
    Ok(Some(unsafe { OwnedHandle::from_raw_handle(raw as RawHandle) }))
}

/// Rename a file handle to a fully qualified target path, replacing any
/// existing entry of that name.
///
/// # Safety
///
/// The file handle must be live for the duration of the call. A file without
/// `DELETE` access is refused by the kernel.
pub(super) unsafe fn rename_handle(
    file: RawHandle,
    directory: RawHandle,
    name: &std::ffi::OsStr,
    replace: bool,
) -> io::Result<()> {
    let wide: Vec<u16> = name.encode_wide().collect();
    if wide.contains(&0) || wide.len() > u16::MAX as usize / 2 {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    let length = u32::try_from(wide.len() * 2)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "Device file name is too long"))?;
    // `FILE_RENAME_INFO` ends in a one-element array that stands for the name
    // that follows it. The name begins at the array's own offset, which is not
    // the struct's size: `repr(C)` pads the tail to the struct's alignment.
    const NAME_OFFSET: usize = std::mem::offset_of!(FILE_RENAME_INFO, FileName);
    // Keep a trailing NUL after the byte-counted name. Some Windows builds
    // inspect the terminator even though FileNameLength excludes it.
    let total = (NAME_OFFSET + (wide.len() + 1) * 2)
        .max(std::mem::size_of::<FILE_RENAME_INFO>())
        .max(1);
    let layout = Layout::from_size_align(total, std::mem::align_of::<FILE_RENAME_INFO>())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "Device file name is too long"))?;
    let buffer = RenameBuffer::allocate(layout)?;
    // SAFETY: `buffer.pointer` refers to `total` writable bytes, and `total`
    // is at least `size_of::<FILE_RENAME_INFO>()`. Writing the struct header
    // through the pointer initialises it. The header's one-element array is
    // part of the struct and is written here as zero.
    unsafe {
        ptr::write(
            buffer.pointer.cast::<FILE_RENAME_INFO>(),
            FILE_RENAME_INFO {
                Anonymous: FILE_RENAME_INFO_0 {
                    Flags: if replace { FILE_RENAME_FLAG_REPLACE_IF_EXISTS | FILE_RENAME_FLAG_POSIX_SEMANTICS } else { 0 },
                },
                RootDirectory: directory as HANDLE,
                FileNameLength: length,
                FileName: [0; 1],
            },
        );
        // SAFETY: the name area begins at `NAME_OFFSET`, inside the header's
        // one-element array, and extends `wide.len() * 2` bytes from there,
        // which ends at or before `total`. `wide` does not overlap the buffer.
        ptr::copy_nonoverlapping(
            wide.as_ptr(),
            buffer.pointer.add(NAME_OFFSET).cast::<u16>(),
            wide.len(),
        );
        ptr::write(buffer.pointer.add(NAME_OFFSET + wide.len() * 2).cast::<u16>(), 0);
    }
    // SAFETY: the buffer holds a `FILE_RENAME_INFO` followed by its name and is
    // `total` bytes long, which is the size passed. `file` is a live handle to
    // the staged file; a file without `DELETE` is refused by the kernel, not
    // undefined behaviour.
    let mut io_status: IO_STATUS_BLOCK = unsafe { std::mem::zeroed() };
    let status = unsafe {
        NtSetInformationFile(
            file as HANDLE,
            &mut io_status,
            buffer.pointer.cast::<c_void>(),
            u32::try_from(total).map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "Device file name is too long"))?,
            FileRenameInformationEx,
        )
    };
    if status < 0 {
        // SAFETY: this function only translates the returned NTSTATUS value.
        return Err(io::Error::from_raw_os_error(unsafe { RtlNtStatusToDosError(status) } as i32));
    }
    Ok(())
}

/// A heap buffer that is freed on drop.
struct RenameBuffer {
    pointer: *mut u8,
    layout: Layout,
}

impl RenameBuffer {
    /// Allocate a non-empty buffer, reporting allocation failure as an error.
    fn allocate(layout: Layout) -> io::Result<Self> {
        // SAFETY: `layout` has a non-zero size, because `total` is at least
        // `size_of::<FILE_RENAME_INFO>()`, which is the contract `alloc`
        // requires. A null result is checked before the pointer is used.
        let pointer = unsafe { std::alloc::alloc(layout) };
        if pointer.is_null() {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "Device could not allocate the rename request",
            ));
        }
        Ok(Self { pointer, layout })
    }
}

impl Drop for RenameBuffer {
    fn drop(&mut self) {
        // SAFETY: `pointer` was allocated with exactly `layout` by `alloc`
        // and is still live; it is deallocated once here.
        unsafe { std::alloc::dealloc(self.pointer, self.layout) };
    }
}

fn invalid_descriptor() -> io::Error {
    io::Error::other("Device access metadata is not a valid security descriptor")
}

fn no_access_list() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "Device destination has no access list to preserve",
    )
}

// ---------------------------------------------------------------------------
// Private-file verification (DV-44): read-only, handle-bound
// ---------------------------------------------------------------------------
//
// The Device reads private material from disk — the credential digest, and
// the TLS private key or bundle — and must refuse any file another account
// could read or replace. On POSIX that is a mode-bit fact (`0600`, owner,
// one link). On Windows the same fact is the file's owner, its discretionary
// access list and its link count, and it can be read only through a handle
// bound to the object that was opened. This section adds exactly those reads.
// It opens nothing with write access, writes nothing, and follows no reparse
// point.
//
// The rule is stated once, in [`verify_private`]:
//
// * The owner is the account this process runs as (its process token's user).
// * Every access entry either grants nothing (a deny entry, an audit or
//   mandatory-label entry, an inherit-only entry, which applies to children
//   and not to this file) or grants read/write to one of three trustees: the
//   owner, `SYSTEM` (S-1-5-18) or the local administrators group
//   (S-1-5-32-544). Those two are the machine's own accounts; a right held
//   by either is not a right held by another user. Any other trustee is a
//   refusal, whatever the right — `Everyone`, `Authenticated Users`,
//   `BUILTIN\Users` and `CREATOR OWNER` included.
// * The object has one name: its link count is one, as POSIX counts it
//   (`nlink == 1`). A second hard link is a second path to the same bytes,
//   and a verification made on one name says nothing about what the other
//   name's entry was swapped to be.
//
// What this does **not** do, on purpose: it does not evaluate group
// membership or effective access (`Authz`, `GetEffectiveRightsFromAcl`), so a
// group that happens to contain only the owner is still refused; and it does
// not treat a protected DACL as proof of anything. Both would be a guess
// dressed as a check. The price is that an operator must make the file
// owner-only explicitly, which is what the POSIX rule already asks.

/// `ACCESS_ALLOWED_ACE_TYPE`: an entry that grants a right. Stated as a
/// literal because the constant lives in a `windows-sys` feature this crate
/// does not enable, and adding a feature for one number is not worth it.
const ALLOW_ACE_TYPE: u32 = 0;
/// `ACCESS_ALLOWED_OBJECT_ACE_TYPE`: an allow entry scoped to an object type
/// (a directory-service object). No file carries one legitimately; it is
/// named so the arm below is exhaustive about what grants a right.
const ALLOW_OBJECT_ACE_TYPE: u32 = 5;

/// Whether a file is private to the account this process runs as.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Privacy {
    /// Owned by the running account, named once, and readable and writable by
    /// it alone (besides `SYSTEM` and administrators).
    Private,
    /// A reparse point, an object with multiple names, or an object owned
    /// by or accessible to another account.
    Shared,
}

impl Privacy {
    /// `Ok(())` for [`Privacy::Private`], and the refusal otherwise.
    pub fn ensure_private(self) -> io::Result<()> {
        match self {
            Self::Private => Ok(()),
            Self::Shared => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "Device private file is readable or writable by another account",
            )),
        }
    }
}

/// Verify, through a live file handle, that the object it refers to is owned
/// by the account this process runs as, accessible to no other account, and
/// named by exactly one directory entry, and is not a reparse point.
///
/// This is the Windows counterpart of the POSIX rule "owner-private ordinary
/// file": the owner must be the process's own user, every access entry must
/// grant nothing or grant rights to the owner, `SYSTEM` or administrators
/// alone, and the link count must be one, which is what `nlink == 1` is on
/// POSIX. The reads go through `file`'s handle, so the object verified is the
/// object that was opened; a path swapped after the open is never the file
/// that gets verified. The handle needs `READ_CONTROL`.
///
/// `Err` means privacy could not be established — a descriptor that cannot
/// be read or decoded, a file system without security descriptors or without
/// link information, a handle without `READ_CONTROL`. It is never `Shared`:
/// a caller refuses on it and reads no bytes.
pub fn verify_private(file: &File) -> io::Result<Privacy> {
    // SAFETY: `file` is a live `File`, so the raw handle it lends is valid
    // for the duration of the call, which borrows it and closes nothing.
    let access = unsafe { read_access(file.as_raw_handle())? };
    // SAFETY: `access.descriptor` holds exactly the bytes `GetSecurityInfo`
    // produced and copied, at exactly the length it reported, and outlives
    // the comparison below.
    let parts = unsafe { parts_of(&access.descriptor.0)? };
    let user = process_user()?;
    // SAFETY: `parts.owner` points into `access.descriptor`, which is alive
    // for the call; `user.as_sid()` is a valid SID that `user` still owns.
    let owned = unsafe { EqualSid(parts.owner, user.as_sid()) } != 0;
    // SAFETY: `file` is live for the call.
    let direct = unsafe { has_single_direct_name(file.as_raw_handle())? };
    // SAFETY: `parts.dacl` is a valid ACL inside `access.descriptor`, which
    // is alive for the call; `parts.owner` is a valid SID in the same buffer.
    let private = owned && direct && unsafe { dacl_is_private(parts.dacl, parts.owner)? };
    Ok(if private { Privacy::Private } else { Privacy::Shared })
}

/// Check both properties on the pinned object in the same metadata read.
/// A reparse point can have one name and a private ACL. Ordinary directory
/// handles used by archive staging must still be eligible.
///
/// # Safety
///
/// `handle` must be a live file handle, borrowed for the call and not closed
/// here.
unsafe fn has_single_direct_name(handle: RawHandle) -> io::Result<bool> {
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: `handle` is live for the call. The call writes exactly
    // `size_of::<BY_HANDLE_FILE_INFORMATION>()` bytes into a buffer of that
    // size and alignment; every field is an integer or a `FILETIME` of two,
    // so any bit pattern the kernel leaves is a valid value.
    let ok = unsafe { GetFileInformationByHandle(handle as HANDLE, &mut info) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(info.nNumberOfLinks == 1 && info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT == 0)
}

/// Whether every entry of an access list grants nothing, or grants rights to
/// the owner, `SYSTEM` or administrators alone. A list with no entries grants
/// nothing to anyone, which is private (the owner still reaches the file
/// through its ownership); a null list never reaches this function, because
/// `parts_of` refuses it.
///
/// # Safety
///
/// `dacl` must point into a descriptor `parts_of` validated, which stays
/// alive for the call; `owner` must be a valid SID that outlives the call.
unsafe fn dacl_is_private(dacl: *mut ACL, owner: PSID) -> io::Result<bool> {
    let mut size = ACL_SIZE_INFORMATION {
        AceCount: 0,
        AclBytesInUse: 0,
        AclBytesFree: 0,
    };
    // SAFETY: `dacl` is a valid ACL inside a live descriptor; `size` is a
    // valid out-pointer of the class `AclSizeInformation` writes.
    if unsafe { GetAclInformation(dacl, (&mut size as *mut ACL_SIZE_INFORMATION).cast(), u32::try_from(std::mem::size_of::<ACL_SIZE_INFORMATION>()).unwrap_or(u32::MAX), AclSizeInformation) } == 0 {
        return Err(invalid_descriptor());
    }
    for index in 0..size.AceCount {
        let mut ace: *mut ACE_HEADER = ptr::null_mut();
        // SAFETY: `dacl` is valid and `index` is below the count it reported;
        // `ace` is a valid out-pointer set only on success.
        if unsafe { GetAce(dacl, index, (&mut ace as *mut *mut ACE_HEADER).cast()) } == 0 || ace.is_null() {
            return Err(invalid_descriptor());
        }
        // SAFETY: `GetAce` returned a pointer to the header of the `index`th
        // entry inside `dacl`, whose bytes are live for the call.
        let header = unsafe { *ace };
        // An inherit-only entry applies to children this file does not have,
        // and grants nothing on this object. `INHERIT_ONLY_ACE` is 8; the
        // flags field is one byte, so the constant is stated at that width.
        if header.AceFlags & 8 != 0 {
            continue;
        }
        match header.AceType as u32 {
            // Only an allow entry grants a right. Every other type — deny,
            // audit, mandatory label, resource attribute, scoped policy —
            // either restricts or describes, and grants nothing.
            t if t == ALLOW_ACE_TYPE || t == ALLOW_OBJECT_ACE_TYPE => {
                // The common prefix of both allow types is the ACE_HEADER,
                // then the 32-bit access mask, then the SID. The object-type
                // variant carries its GUIDs after the mask; its SID is at an
                // offset the mask alone does not give, so it is refused rather
                // than parsed: no private file needs an object-specific entry.
                if t != ALLOW_ACE_TYPE || header.AceSize < 8 {
                    return Ok(false);
                }
                // The entry's layout is fixed by Win32: the 4-byte header, the
                // 4-byte access mask, then the trustee's SID. Offsetting by
                // the header's own size would land on the mask, not the SID,
                // so the offset is stated in bytes.
                // SAFETY: the entry is at least `AceSize` bytes, which the
                // check above made at least 8; the pointer arithmetic stays
                // inside the entry.
                let sid = unsafe { ace.cast::<u8>().add(8).cast::<c_void>() };
                // SAFETY: `sid` is the SID of a validated ACL entry, at an
                // offset the ACE layout fixes; `owner` is valid for the call.
                let trusted = unsafe { EqualSid(sid, owner) != 0 || is_machine_account(sid)? };
                if !trusted {
                    return Ok(false);
                }
            }
            _ => (),
        }
    }
    Ok(true)
}

/// The two accounts that are the machine's own: `SYSTEM` (S-1-5-18) and the
/// local administrators group (S-1-5-32-544). A right held by either is not a
/// right held by another user: both can already reach every file the owner
/// can, through privilege rather than through this list.
///
/// # Safety
///
/// `sid` must be a valid SID that outlives the call.
unsafe fn is_machine_account(sid: PSID) -> io::Result<bool> {
    // S-1-5-18 and S-1-5-32-544: authority 5, one sub-authority (18) or two
    // (32, 544).
    // SAFETY: `sid` is valid for the call.
    Ok(unsafe { sid_is(sid, 5, &[18])? || sid_is(sid, 5, &[32, 544])? })
}

/// Whether a SID is exactly the one `authority` and `sub_authorities` name,
/// read from the SID's own bytes without allocating or converting. A
/// sub-authority is read only after the count says it exists, so a SID is
/// never read past its own length.
///
/// # Safety
///
/// `sid` must be a valid SID that outlives the call.
unsafe fn sid_is(sid: PSID, authority: u64, sub_authorities: &[u32]) -> io::Result<bool> {
    // SAFETY: `sid` is valid for the call, and every byte read below is one
    // its own count places inside it.
    unsafe {
        let bytes = sid.cast::<u8>();
        let revision = *bytes;
        if revision != 1 {
            return Err(invalid_descriptor());
        }
        let count = usize::from(*bytes.add(1));
        if count == 0 || count != sub_authorities.len() {
            return Ok(false);
        }
        // The identifier authority occupies six bytes after `Revision` and
        // `SubAuthorityCount`: a 64-bit big-endian integer, so the two
        // high bytes are zero.
        let named = u64::from_be_bytes([
            0, 0,
            *bytes.add(2), *bytes.add(3), *bytes.add(4), *bytes.add(5), *bytes.add(6), *bytes.add(7),
        ]);
        if named != authority {
            return Ok(false);
        }
        for (index, expected) in sub_authorities.iter().enumerate() {
            // Each sub-authority is a 32-bit little-endian integer after the
            // 8-byte identifier-authority header.
            let at = 8 + index * 4;
            let value = u32::from_le_bytes([
                *bytes.add(at),
                *bytes.add(at + 1),
                *bytes.add(at + 2),
                *bytes.add(at + 3),
            ]);
            if value != *expected {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// The account this process runs as, as a self-contained copy of its SID.
///
/// The bytes are copied out of the token's buffer, so the value owns them and
/// no pointer into a freed allocation survives.
struct ProcessUser(Vec<u8>);

impl ProcessUser {
    /// The copied SID, valid for as long as this value lives.
    fn as_sid(&self) -> PSID {
        self.0.as_ptr() as PSID
    }
}

/// The account this process runs as, from its own process token.
fn process_user() -> io::Result<ProcessUser> {
    // SAFETY: `GetCurrentProcess` returns a pseudo-handle that needs no
    // closing; `token` is a valid out-pointer set only on success.
    let token = unsafe {
        let mut token: HANDLE = 0 as HANDLE;
        if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) == 0 {
            return Err(io::Error::last_os_error());
        }
        token
    };
    // SAFETY: `token` is a live token handle nobody else holds; closing it
    // exactly once is what `OwnedHandle` does.
    let token = unsafe { OwnedHandle::from_raw_handle(token as RawHandle) };
    let mut needed = 0u32;
    // SAFETY: `token` is live; `needed` is a valid out-pointer. The call
    // reports the buffer size it wants, and the null buffer is documented for
    // that use.
    unsafe {
        GetTokenInformation(token.as_raw_handle() as HANDLE, TokenUser, ptr::null_mut(), 0, &mut needed);
    }
    if needed < std::mem::size_of::<TOKEN_USER>() as u32 {
        return Err(invalid_descriptor());
    }
    let mut buffer = vec![0u8; needed as usize];
    // SAFETY: `buffer` is `needed` bytes long, which the previous call asked
    // for, and a heap allocation is aligned for a `TOKEN_USER`, whose first
    // field is a pointer.
    let sid = unsafe {
        if GetTokenInformation(token.as_raw_handle() as HANDLE, TokenUser, buffer.as_mut_ptr().cast(), needed, &mut needed) == 0 {
            return Err(io::Error::last_os_error());
        }
        let user = std::ptr::read_unaligned(buffer.as_ptr().cast::<TOKEN_USER>());
        if user.User.Sid.is_null() || IsValidSid(user.User.Sid) == 0 {
            return Err(invalid_descriptor());
        }
        // The SID lies inside `buffer`; copy its exact bytes out before the
        // buffer goes away, so the returned value owns what it points to.
        let length = GetLengthSid(user.User.Sid) as usize;
        if length == 0 || length > buffer.len() {
            return Err(invalid_descriptor());
        }
        let start = user.User.Sid.cast::<u8>() as usize;
        let base = buffer.as_ptr() as usize;
        if start < base || start + length > base + buffer.len() {
            return Err(invalid_descriptor());
        }
        let offset = start - base;
        buffer[offset..offset + length].to_vec()
    };
    Ok(ProcessUser(sid))
}

// ---------------------------------------------------------------------------
// Public-file verification: writable by the owner alone
// ---------------------------------------------------------------------------
//
// A public file — the Device's TLS certificate, which every account may
// read — is held to one rule: nobody but its owner may write it, because
// whoever can replace it can replace the Device's identity. On POSIX that is
// the mode bits `0o022`. On Windows it is the same descriptor
// [`verify_private`] reads, asked a different question: `verify_private`
// answers "private", which is stricter and would refuse a legitimate
// world-readable certificate, so this section answers exactly "writable by
// others". It opens nothing itself and writes nothing; the caller's handle
// is the only one read.

/// The rights by which an account other than the owner could replace the
/// file or take it over: writing, appending to or changing the attributes of
/// its data, and the three rights that dispose of the object itself —
/// `DELETE`, `WRITE_DAC`, `WRITE_OWNER`. Reading and executing touch none.
/// Stated in specific rights alone: `FILE_GENERIC_WRITE` also carries
/// `READ_CONTROL` and `SYNCHRONIZE`, which every read grant carries too, so
/// a generic write entry is recognised by expanding it into these bits (see
/// [`grants_a_write`]), never by the generic constant itself.
const WRITES_TO_THE_FILE: u32 = FILE_WRITE_DATA
    | FILE_APPEND_DATA
    | FILE_WRITE_EA
    | FILE_WRITE_ATTRIBUTES
    | DELETE
    | WRITE_DAC
    | WRITE_OWNER;

/// How the file system expands the four generic rights for a file. An entry's
/// mask is read with the same expansion the kernel applies at access check,
/// because an entry written from SDDL (`GW`, `GA`) carries the generic bit
/// unexpanded; inherited access is derived with it too.
const FILE_MAPPING: GENERIC_MAPPING = GENERIC_MAPPING {
    GenericRead: FILE_GENERIC_READ,
    GenericWrite: FILE_GENERIC_WRITE,
    GenericExecute: FILE_GENERIC_EXECUTE,
    GenericAll: FILE_ALL_ACCESS,
};

/// Whether an access mask, generic rights expanded as for a file, grants a
/// right [`WRITES_TO_THE_FILE`] names.
fn grants_a_write(mask: u32) -> bool {
    let mut specific = mask & !(GENERIC_READ | GENERIC_WRITE | GENERIC_EXECUTE | GENERIC_ALL);
    if mask & GENERIC_READ != 0 {
        specific |= FILE_MAPPING.GenericRead;
    }
    if mask & GENERIC_WRITE != 0 {
        specific |= FILE_MAPPING.GenericWrite;
    }
    if mask & GENERIC_EXECUTE != 0 {
        specific |= FILE_MAPPING.GenericExecute;
    }
    if mask & GENERIC_ALL != 0 {
        specific |= FILE_MAPPING.GenericAll;
    }
    specific & WRITES_TO_THE_FILE != 0
}

/// Whether the object a file handle refers to is writable by any account
/// other than its owner — the Windows fact behind the POSIX rule "not
/// writable by group or other", which a public file must still satisfy.
///
/// `Ok(true)`, some entry granting a write right to a trustee that is not
/// the owner, is the refusal a caller must make. `Ok(false)` is that no
/// entry does. `Err` means the answer could not be established — a descriptor
/// that cannot be read or decoded, a list that is absent (which grants
/// everyone everything, and is reported as undecidable rather than guessed
/// at), an entry this reader cannot parse — and a caller refuses on it as on
/// `Ok(true)`.
///
/// The read goes through `file`'s handle, which needs `READ_CONTROL`, so the
/// object answered about is the object that was opened. The rule:
///
/// * The owner is the descriptor's owner. The owner's entries are one for
///   the owner's own SID and one for `OWNER RIGHTS` (S-1-3-4), which the
///   kernel resolves to whoever owns the object.
/// * `SYSTEM` and the local administrators group are the machine's own
///   accounts, as in [`verify_private`]: both already reach every file the
///   owner can through privilege rather than through this list, so an entry
///   for either is not an entry for another user. On POSIX the same fact is
///   why root is not a "group or other" bit.
/// * Every other trustee is another account — `Everyone`, `Authenticated
///   Users`, `BUILTIN\Users`, `CREATOR OWNER`, a group the owner belongs to —
///   whatever the right granted to it.
/// * A right is a write right when, with generic rights expanded as the file
///   system expands them, it includes any [`WRITES_TO_THE_FILE`]. Reading
///   and executing are not.
/// * Only an allow entry grants. A deny entry is not weighed against an
///   allow beside it: whether a deny placed before an allow cancels it is
///   the kernel's ordering decision, and an allow entry for another trustee
///   is reported regardless, which is the refusing side.
/// * An inherit-only entry applies to children this file does not have, and
///   grants nothing on it.
pub fn writable_by_others(file: &File) -> io::Result<bool> {
    // SAFETY: `file` is a live `File`, so the raw handle it lends is valid
    // for the duration of the call, which borrows it and closes nothing.
    let access = unsafe { read_access(file.as_raw_handle())? };
    // SAFETY: `access.descriptor` holds exactly the bytes `GetSecurityInfo`
    // produced and copied, at exactly the length it reported, and outlives
    // the read below.
    let parts = unsafe { parts_of(&access.descriptor.0)? };
    // SAFETY: `parts.dacl` is a valid ACL and `parts.owner` a valid SID, both
    // inside `access.descriptor`, which is alive for the call.
    unsafe { dacl_writable_by_others(parts.dacl, parts.owner) }
}

/// Whether any entry of an access list grants a write right to a trustee
/// other than the owner or the machine's own accounts. A list with no entries
/// grants nothing, which is not writable; a null list never reaches this
/// function, because `parts_of` refuses it.
///
/// # Safety
///
/// `dacl` must point into a descriptor `parts_of` validated, which stays
/// alive for the call; `owner` must be a valid SID that outlives the call.
unsafe fn dacl_writable_by_others(dacl: *mut ACL, owner: PSID) -> io::Result<bool> {
    let mut size = ACL_SIZE_INFORMATION {
        AceCount: 0,
        AclBytesInUse: 0,
        AclBytesFree: 0,
    };
    // SAFETY: `dacl` is a valid ACL inside a live descriptor; `size` is a
    // valid out-pointer of the class `AclSizeInformation` writes.
    if unsafe { GetAclInformation(dacl, (&mut size as *mut ACL_SIZE_INFORMATION).cast(), u32::try_from(std::mem::size_of::<ACL_SIZE_INFORMATION>()).unwrap_or(u32::MAX), AclSizeInformation) } == 0 {
        return Err(invalid_descriptor());
    }
    for index in 0..size.AceCount {
        let mut ace: *mut ACE_HEADER = ptr::null_mut();
        // SAFETY: `dacl` is valid and `index` is below the count it reported;
        // `ace` is a valid out-pointer set only on success.
        if unsafe { GetAce(dacl, index, (&mut ace as *mut *mut ACE_HEADER).cast()) } == 0 || ace.is_null() {
            return Err(invalid_descriptor());
        }
        // SAFETY: `GetAce` returned a pointer to the header of the `index`th
        // entry inside `dacl`, whose bytes are live for the call.
        let header = unsafe { *ace };
        // An inherit-only entry applies to children this file does not have,
        // and grants nothing on this object. `INHERIT_ONLY_ACE` is 8; the
        // flags field is one byte, so the constant is stated at that width.
        if header.AceFlags & 8 != 0 {
            continue;
        }
        // Only an allow entry grants a right; every other type either
        // restricts or describes.
        let kind = u32::from(header.AceType);
        if kind != ALLOW_ACE_TYPE && kind != ALLOW_OBJECT_ACE_TYPE {
            continue;
        }
        // The object-type variant carries its GUIDs after the mask, so its
        // trustee sits at an offset the mask alone does not give: it is
        // refused as undecidable rather than parsed or skipped. The common
        // entry's layout is fixed by Win32 — the 4-byte header, the 4-byte
        // access mask, then the trustee's SID, whose own header is 8 bytes —
        // and an entry too short for that is not decoded either.
        if kind != ALLOW_ACE_TYPE || header.AceSize < 16 {
            return Err(invalid_descriptor());
        }
        // SAFETY: the entry is at least the 16 bytes the check above made
        // it, so the mask at offset 4 and the SID header at offset 8 lie
        // inside it. `GetLengthSid` reads only the count byte of that header.
        let (mask, sid, length) = unsafe {
            let bytes = ace.cast::<u8>();
            (
                bytes.add(4).cast::<u32>().read_unaligned(),
                bytes.add(8).cast::<c_void>(),
                GetLengthSid(bytes.add(8).cast::<c_void>()),
            )
        };
        // SAFETY: `8 + length` is the SID's whole size; once it fits in the
        // entry, `IsValidSid` reads inside it, as every read below does.
        if u32::from(header.AceSize) < 8 + length || unsafe { IsValidSid(sid) } == 0 {
            return Err(invalid_descriptor());
        }
        // SAFETY: `sid` is a valid SID and `owner` a valid SID, both live for
        // the call; the SID reads stay inside the entry, as bounded above.
        let not_another_account = unsafe {
            EqualSid(sid, owner) != 0 || sid_is(sid, 3, &[4])? || is_machine_account(sid)?
        };
        if not_another_account {
            continue;
        }
        if grants_a_write(mask) {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `ERROR_ACCESS_DENIED`, as the kernel reports a rename it refused while a
    /// scanner held the file: the hold itself comes from a file system filter
    /// and cannot be raised from here, so the attempts are a stand-in for it.
    fn denied() -> io::Error {
        io::Error::from_raw_os_error(5)
    }

    #[test]
    fn a_refusal_that_clears_within_the_window_is_asked_again_until_it_does() {
        let mut attempts = 0;
        let outcome = rename_asking_again("file", Duration::from_secs(5), || {
            attempts += 1;
            if attempts < 4 { Err(denied()) } else { Ok(()) }
        });
        assert!(outcome.is_ok(), "{outcome:?}");
        assert_eq!(attempts, 4, "asked again after each refusal");
    }

    #[test]
    fn a_refusal_that_lasts_the_window_is_reported_with_the_kernel_own_code() {
        let started = Instant::now();
        let mut attempts = 0;
        let refused = rename_asking_again("file", Duration::from_millis(100), || {
            attempts += 1;
            Err(denied())
        }).unwrap_err();
        assert_eq!(refused.source.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(refused.source.raw_os_error(), Some(5), "the kernel's code travels with the refusal");
        assert!(started.elapsed() >= Duration::from_millis(100), "reported before the window: {:?}", started.elapsed());
        assert!(attempts >= 2, "asked at least once more: {attempts}");
    }

    #[test]
    fn a_sharing_violation_is_waited_out_like_a_denial() {
        let mut attempts = 0;
        let outcome = rename_asking_again("file", Duration::from_secs(5), || {
            attempts += 1;
            if attempts < 3 { Err(io::Error::from_raw_os_error(32)) } else { Ok(()) }
        });
        assert!(outcome.is_ok(), "{outcome:?}");
        assert_eq!(attempts, 3);
    }

    #[test]
    fn any_other_failure_is_reported_at_once_and_not_asked_about_again() {
        // Not found, already exists, a name the kernel refused.
        for source in [io::Error::from_raw_os_error(2), io::Error::from_raw_os_error(183),
            io::Error::new(io::ErrorKind::InvalidInput, "Device file name is not a single file name")] {
            let mut attempts = 0;
            let refused = rename_asking_again("file", Duration::from_secs(5), || {
                attempts += 1;
                Err(io::Error::new(source.kind(), source.to_string()))
            }).unwrap_err();
            assert_eq!(refused.source.kind(), source.kind());
            assert_eq!(attempts, 1, "asked once for {:?}", source);
        }
    }

    #[test]
    fn a_name_that_is_not_a_single_file_name_is_refused_before_any_attempt() {
        for name in ["", ".", "..", "a/b", "a\\b", "a\0b"] {
            let refused = rename_asking_again(name, Duration::from_secs(5), || -> io::Result<()> {
                panic!("no attempt for {name:?}")
            }).unwrap_err();
            assert_eq!(refused.source.kind(), io::ErrorKind::InvalidInput, "{name:?}");
        }
    }
}
