//! Handle-relative Windows filesystem access for Device traversal and assets.
#![allow(unsafe_code)]
#![deny(unsafe_op_in_unsafe_fn)]

use std::{ffi::{OsStr, OsString}, fs::{File, OpenOptions}, io, mem::size_of,
    os::windows::{ffi::{OsStrExt, OsStringExt}, fs::OpenOptionsExt, io::{AsRawHandle, FromRawHandle}},
    path::Path, ptr::{null, null_mut}};
use windows_sys::{Wdk::{Foundation::OBJECT_ATTRIBUTES, Storage::FileSystem::{
    NtCreateFile, NtQueryDirectoryFile, NtSetInformationFile, FileNamesInformation,
    FileDispositionInformationEx,
}}, Win32::{Foundation::{HANDLE, RtlNtStatusToDosError, UNICODE_STRING},
    Storage::FileSystem::MoveFileExW, System::IO::IO_STATUS_BLOCK}};

const READ_CONTROL: u32 = 0x20000;
const SYNCHRONIZE: u32 = 0x100000;
const DELETE: u32 = 0x10000;
const READ_ATTRIBUTES: u32 = 0x80;
const FILE_OPEN_REPARSE_POINT: u32 = 0x00200000;
const FILE_SYNCHRONOUS_IO_NONALERT: u32 = 0x20;

#[derive(Clone, Copy)]
pub enum OpenKind { Metadata, Directory, Read, CreateFile, CreateStagedFile, CreateDirectory, Delete }

/// Open a child relative to a live directory. Descendant reparse points remain unopened.
pub fn open(parent: Option<&File>, name: &Path, kind: OpenKind) -> io::Result<File> {
    let directory = matches!(kind, OpenKind::Directory | OpenKind::CreateDirectory);
    let create = matches!(kind, OpenKind::CreateDirectory | OpenKind::CreateFile | OpenKind::CreateStagedFile);
    let access = READ_CONTROL | SYNCHRONIZE | READ_ATTRIBUTES | match kind {
        OpenKind::Directory => 1,
        OpenKind::Read => 0x80000000,
        OpenKind::CreateFile => 0x40000000 | DELETE,
        OpenKind::CreateStagedFile => 0x40000000 | DELETE | 0x40000 | 0x80000,
        OpenKind::CreateDirectory => 1 | 2 | 4 | DELETE,
        OpenKind::Delete => DELETE,
        OpenKind::Metadata => 0,
    };
    if parent.is_none() {
        if create { return Err(io::ErrorKind::InvalidInput.into()); }
        return OpenOptions::new().access_mode(access)
            .share_mode(7).custom_flags(0x00200000 | 0x02000000).open(name);
    }
    let mut wide = child_name(name.as_os_str())?;
    let length = u16::try_from(wide.len() * 2).map_err(|_| io::ErrorKind::InvalidInput)?;
    let unicode = UNICODE_STRING { Length: length, MaximumLength: length, Buffer: wide.as_mut_ptr() };
    let descriptor = if matches!(kind, OpenKind::CreateDirectory | OpenKind::CreateStagedFile) {
        Some(crate::sandbox_token::private_descriptor()?)
    } else { None };
    let attributes = OBJECT_ATTRIBUTES {
        Length: size_of::<OBJECT_ATTRIBUTES>() as u32,
        RootDirectory: parent.unwrap().as_raw_handle(), ObjectName: &unicode,
        Attributes: 0x40, SecurityDescriptor: descriptor.as_ref().map_or(null(), |value| value.raw().cast()),
        SecurityQualityOfService: null(),
    };
    let mut handle: HANDLE = null_mut();
    let mut status = IO_STATUS_BLOCK::default();
    // SAFETY: name, attributes, optional descriptor and parent handle remain live.
    let share = if matches!(kind, OpenKind::CreateStagedFile) { 0 } else { 7 };
    let result = unsafe { NtCreateFile(&mut handle, access, &attributes, &mut status, null(), 0x80, share,
        if create { 2 } else { 1 }, FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT
            | if directory { 1 } else if matches!(kind, OpenKind::Read | OpenKind::CreateFile | OpenKind::CreateStagedFile) { 0x40 } else { 0 },
        null(), 0) };
    check(result)?;
    // SAFETY: the successful NtCreateFile transfers ownership of one handle.
    Ok(unsafe { File::from_raw_handle(handle) })
}

/// Enumerate through the directory handle with bounded output allocation.
pub fn names(directory: &File) -> io::Result<Vec<OsString>> {
    let mut result = Vec::new();
    let mut bytes = 0usize;
    let mut buffer = vec![0u64; 8192];
    let mut restart = true;
    loop {
        let mut io_status = IO_STATUS_BLOCK::default();
        // SAFETY: the live synchronous directory handle writes at most the buffer size.
        let status = unsafe { NtQueryDirectoryFile(directory.as_raw_handle(), null_mut(), None, null(),
            &mut io_status, buffer.as_mut_ptr().cast(), (buffer.len() * 8) as u32,
            FileNamesInformation, false, null(), restart) };
        if status as u32 == 0x80000006 { break; }
        check(status)?;
        restart = false;
        let used = io_status.Information;
        if used == 0 || used > buffer.len() * 8 { return Err(io::ErrorKind::InvalidData.into()); }
        // SAFETY: the kernel initialized exactly `used` bytes in the allocated buffer.
        let chunk = unsafe { std::slice::from_raw_parts(buffer.as_ptr().cast::<u8>(), used) };
        let mut offset = 0;
        loop {
            let header = chunk.get(offset..offset + 12).ok_or(io::ErrorKind::InvalidData)?;
            let next = u32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
            let length = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
            let name = chunk.get(offset + 12..offset + 12 + length).ok_or(io::ErrorKind::InvalidData)?;
            if length % 2 != 0 { return Err(io::ErrorKind::InvalidData.into()); }
            let wide: Vec<u16> = name.chunks_exact(2).map(|unit| u16::from_le_bytes([unit[0], unit[1]])).collect();
            let name = OsString::from_wide(&wide);
            if name != "." && name != ".." {
                bytes += length;
                if bytes > 24 * 1024 * 1024 || result.len() >= 500001 { return Err(io::ErrorKind::OutOfMemory.into()); }
                result.push(name);
            }
            if next == 0 { break; }
            if next < 12 || offset + next >= used { return Err(io::ErrorKind::InvalidData.into()); }
            offset += next;
        }
    }
    Ok(result)
}

/// Remove only the entry opened relative to this directory, without following links.
pub fn remove(parent: &File, name: &Path) -> io::Result<()> {
    let file = open(Some(parent), name, OpenKind::Delete)?;
    remove_opened(&file)
}

/// Remove the exact opened entry, even if its name has changed.
pub fn remove_opened(file: &File) -> io::Result<()> {
    let flags = 1u32 | 2u32;
    let mut io_status = IO_STATUS_BLOCK::default();
    // SAFETY: both local buffers and the delete-capable handle remain live.
    check(unsafe { NtSetInformationFile(file.as_raw_handle(), &mut io_status,
        (&flags as *const u32).cast(), size_of::<u32>() as u32, FileDispositionInformationEx) })
}

/// Atomically rename an entry, preserving the requested overwrite intent.
pub fn move_entry(source: &Path, destination: &Path, overwrite: bool) -> io::Result<()> {
    let wide = |path: &Path| -> io::Result<Vec<u16>> {
        let mut name: Vec<u16> = path.as_os_str().encode_wide().collect();
        if !path.is_absolute() || name.contains(&0) { return Err(io::ErrorKind::InvalidInput.into()); }
        name.push(0); Ok(name)
    };
    let source = wide(source)?; let destination = wide(destination)?;
    // SAFETY: both absolute paths are NUL-terminated and remain live.
    if unsafe { MoveFileExW(source.as_ptr(), destination.as_ptr(), u32::from(overwrite)) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Publish a staged directory through its handle without replacing an occupant.
pub fn publish(file: &File, parent: &File, name: &OsStr) -> io::Result<()> {
    child_name(name)?;
    // SAFETY: both owned file handles remain live during the rename.
    unsafe { crate::file_access::rename_handle(file.as_raw_handle(), parent.as_raw_handle(), name, false) }
}

fn child_name(name: &OsStr) -> io::Result<Vec<u16>> {
    let wide: Vec<u16> = name.encode_wide().collect();
    if wide.is_empty() || wide.len() > 255 || name == "." || name == ".."
        || wide.iter().any(|&unit| [0, b'/' as u16, b'\\' as u16, b':' as u16].contains(&unit))
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(wide)
}

fn check(status: i32) -> io::Result<()> {
    if status < 0 {
        // SAFETY: scalar NTSTATUS conversion has no pointer arguments.
        Err(io::Error::from_raw_os_error(unsafe { RtlNtStatusToDosError(status) } as i32))
    } else { Ok(()) }
}
