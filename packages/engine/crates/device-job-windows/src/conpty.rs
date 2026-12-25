//! Windows pseudoconsole (ConPTY) terminal for one launched client, created
//! inside the same Job Object that owns the tree (DV-07, DV-11, DV-21).
//!
//! # What this module is
//!
//! A *pseudoconsole* is a console that the kernel emulates for one client
//! process and exposes to us as two byte streams: bytes we write go in as if
//! typed, bytes the client writes come out as VT (ANSI) text with cursor
//! movement instead of a screen buffer. That is what an interactive terminal
//! needs on Windows, and it is the only supported mechanism here.
//!
//! # Relation to `job`
//!
//! The Job owner is [`crate::job`]. This module adds exactly one thing the
//! pipe-only `job::launch` cannot carry: a pseudoconsole on the client's
//! standard handles. The two launches share the primitives — the [`Program`]
//! description and its validation, the command-line quoting, the Job owner,
//! and the `Unconfirmed` vocabulary — and differ only in what the one
//! `CreateProcessW` call passes. They cannot be one function: `job::launch`
//! sets `STARTF_USESTDHANDLES` with exactly two inherited pipe ends, and this
//! one sets `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE` and inherits nothing.
//!
//! # Guarantees, stated honestly
//!
//! * **The client is in its Job before any of its code runs.** The pseudoconsole
//!   handle is passed through the *same* attribute list that names the Job
//!   (`PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE` + `PROC_THREAD_ATTRIBUTE_JOB_LIST`),
//!   so `CreateProcessW` either returns a client that is attached to the
//!   pseudoconsole *and* inside the Job, or it fails. There is no window in
//!   which the client exists outside the Job, and no `AssignProcessToJobObject`
//!   afterwards that could race the client's first instruction.
//! * **The size is the size we asked for, and only our own resize changes it.**
//!   `CreatePseudoConsole` takes the initial `COORD` (width, height);
//!   `ResizePseudoConsole` is the only other writer. Nothing in this module
//!   guesses a size, reads it back from the client, or scales it.
//! * **Input is ours to control.** The parent holds exactly one end of the
//!   input pipe (writable) and one end of the output pipe (readable). The two
//!   ends the pseudoconsole needs are handed to it at creation and this module
//!   closes its own copies immediately, so no third writer can inject input and
//!   no extra reader can steal output.
//! * **Nothing is inherited.** `bInheritHandles` is false and no handle list is
//!   set: the client's three standard handles come from the pseudoconsole, so
//!   not one of this process's handles reaches it.
//! * **Typing never waits without end.** Input is offered to a non-blocking
//!   pipe in bounded pieces until the pipe accepts it or the limit passes
//!   ([`Terminal::write_input`]), so a client that has stopped reading its
//!   console stalls its own input and not the caller. Resizing and closing are
//!   the waits that remain unbounded here; see below.
//! * **Closing the pseudoconsole ends the client.** `ClosePseudoConsole` is
//!   documented to terminate the attached client. This module then waits, for a
//!   bounded time, for two facts together: the leader's handle is signaled and
//!   the Job's active-process count is zero. It never reports a close it could
//!   not observe.
//! * **`terminate` is a tree kill, not a single-process kill.** It is
//!   `TerminateJobObject`, the same operation `job::Tree::terminate` uses, so
//!   descendants the client started go too.
//!
//! # What is not guaranteed
//!
//! * **The output pipe must be drained while the client runs, by its one
//!   owner.** `ClosePseudoConsole` waits for conhost to finish, and conhost
//!   can block writing into a full output pipe. Whoever took the read end
//!   ([`Terminal::take_output`]) keeps reading until the client is gone; this
//!   module holds no reader of its own and drains nothing (DV-07: observation
//!   lifetime is the caller's). The tests in `tests/conpty_on_host.rs` do it
//!   with one reader thread.
//! * **`resize` has no limit.** [`Terminal::resize`] calls `ResizePseudoConsole`
//!   on the calling thread, and that call has no timeout; a console host stuck
//!   on a full output pipe keeps the caller there. Bounding it needs one thread
//!   to own the pseudoconsole, which is not built yet.
//! * **Bytes out are VT, not a screen.** Line wrapping, cursor position and
//!   colours are encoded in the byte stream. Measuring "how wide is the
//!   terminal" therefore means asking the client, not counting columns in our
//!   buffer.
//! * **ConPTY version behaviour is the host's.** This module works on Windows
//!   10 1809 (build 17763) and later; earlier builds have no `CreatePseudoConsole`
//!   at all and must be refused, not emulated. Early builds have known conhost
//!   defects (recorded in `semantic/issues/Q-0068.md`, 「ConPTY 版本边界」),
//!   which is why the Device must keep probing a real terminal before
//!   advertising the PTY capability.
//! * **`PIPE_NOWAIT` on an anonymous pipe is not an observed fact here.**
//!   `CreatePipe` returns named-pipe handles, but what a full pipe reports to a
//!   write under `PIPE_NOWAIT` (a short success, a zero-byte success, or one of
//!   several errors) is not specified. [`Terminal::write_input`] trusts no such
//!   signal: every outcome other than "the other end is gone" counts as "not
//!   yet accepted" and is retried until the limit. None of this has been run on
//!   Windows; see `semantic/issues/Q-0068.md` (「ConPTY 输入语义」).
//! * **Dropping a `Terminal` confirms nothing.** The HPCON is closed on drop and,
//!   if enrolled, closing the last Job handle starts reclamation, but no wait
//!   happens there. A caller that needs to know the tree is gone calls `close`
//!   or `terminate` and keeps the `Terminal` until it returns `Ok`.

// The workspace forbids `unsafe`. This crate denies it at its root (lib.rs) so
// that two sealed modules — `job` and this one — can opt in. Nothing outside
// them may use `unsafe`.
#![allow(unsafe_code)]
#![deny(unsafe_op_in_unsafe_fn)]

use std::{
    fs::File,
    io::{self, Write},
    os::windows::ffi::OsStrExt,
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    ptr::{null, null_mut},
    sync::OnceLock,
    time::{Duration, Instant},
};

use windows_sys::Win32::Foundation::{ERROR_BROKEN_PIPE, ERROR_INVALID_HANDLE, HANDLE, HMODULE, WAIT_OBJECT_0};
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::System::Console::{COORD, HPCON};
use windows_sys::Win32::System::JobObjects::{
    JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JobObjectBasicAccountingInformation,
    JobObjectExtendedLimitInformation, IsProcessInJob, QueryInformationJobObject, SetInformationJobObject,
    TerminateJobObject,
};
use windows_sys::Win32::System::LibraryLoader::{GetModuleHandleW, GetProcAddress};
use windows_sys::Win32::System::Pipes::{CreatePipe, PIPE_NOWAIT, SetNamedPipeHandleState};
use windows_sys::Win32::System::Threading::{
    CreateProcessAsUserW, CreateProcessW, DeleteProcThreadAttributeList, EXTENDED_STARTUPINFO_PRESENT,
    GetExitCodeProcess, InitializeProcThreadAttributeList, LPPROC_THREAD_ATTRIBUTE_LIST,
    PROCESS_INFORMATION, PROC_THREAD_ATTRIBUTE_JOB_LIST, PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE,
    CREATE_SUSPENDED, ResumeThread, GetProcessId, GetProcessIdOfThread,
    STARTF_USESTDHANDLES, STARTUPINFOEXW, STARTUPINFOW, TerminateProcess, WaitForSingleObject, CREATE_UNICODE_ENVIRONMENT,
};

// The Job half of this module is the same vocabulary `job` already publishes.
// One definition of each: a caller that handles a `job::Unconfirmed` handles
// this module's too.
pub use crate::job::{LaunchError, Program, Unconfirmed};

use crate::job::{copy_worker_handle, create_job, last_error};
use crate::sandbox_worker_pipe::RemoteConsole;
use windows_sys::Win32::Storage::FileSystem::{FILE_TYPE_PIPE, GetFileType};

/// A pseudoconsole terminal plus the Job that owns its client tree.
///
/// Holding it is holding the terminal, the input pipe and the right to
/// terminate the tree. It cannot be cloned and cannot be rebuilt from a PID.
pub struct Terminal {
    hpc: HPCON,
    closed: bool,
    job: OwnedHandle,
    leader: OwnedHandle,
    pid: u32,
    enrolled: bool,
    input: Option<File>,
    output: Option<File>,
    cols: u16,
    rows: u16,
    remote: Option<RemoteConsole>,
}

/// The three `ConPTY` entry points, resolved at run time.
///
/// # Why this module exists at all
///
/// `CreatePseudoConsole`, `ResizePseudoConsole` and `ClosePseudoConsole` are
/// absent from Windows 10 before 1809. Linking them the ordinary way (`windows_link`
/// `link!`, which is what `windows-sys` generates) puts them in the PE import
/// table, and the loader resolves every import **before any code of ours runs**.
/// On a pre-1809 host that means the process never starts at all: the loader
/// fails with `STATUS_ENTRYPOINT_NOT_FOUND` and the Device dies with a message
/// nobody can act on. A `GetProcAddress` probe would never be reached, so it
/// would protect nothing.
///
/// So these three are the only Windows APIs in this crate that are **not**
/// statically imported. They are looked up once, and the absence is turned into
/// an ordinary `Err` that the caller can report as "this host has no ConPTY".
/// Everything else (Job objects, pipes, `CreateProcessW`) has been present since
/// Windows 10's first release and stays statically imported.
///
/// Verified against the built binary: the PE import table of the test
/// executable names no `*PseudoConsole` symbol at all. The one static check of
/// this crate that has been made; see `semantic/issues/Q-0068.md`
/// (「ConPTY 导入表」).
///
/// # Scope
///
/// This guard makes the *crate* loadable on a host without ConPTY. It does not,
/// and cannot, make the *terminal* work there: `launch` returns `Err` with step
/// `conpty_unavailable`. Advertising the PTY capability stays the Device's job
/// and still has to be a real create/write/read/close probe (DV-11).
#[derive(Clone, Copy)]
struct Api {
    create: unsafe extern "system" fn(COORD, HANDLE, HANDLE, u32, *mut HPCON) -> windows_sys::core::HRESULT,
    resize: unsafe extern "system" fn(HPCON, COORD) -> windows_sys::core::HRESULT,
    close: unsafe extern "system" fn(HPCON),
}

/// Which symbol was missing, and the loader's error for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unavailable {
    /// The missing export, or `kernel32.dll` if the module itself was missing.
    pub symbol: &'static str,
    /// The `GetLastError` value from the failed lookup.
    pub code: u32,
}

fn symbol(name: &str) -> Vec<u8> {
    let mut bytes = name.as_bytes().to_vec();
    bytes.push(0);
    bytes
}

/// Resolve one export by name; `Err` carries the loader's error code.
fn resolve(module: HMODULE, name: &str) -> Result<isize, u32> {
    let name_bytes = symbol(name);
    // SAFETY: `module` is a live module handle; `name_bytes` is a
    // NUL-terminated ASCII symbol name.
    let address = unsafe { GetProcAddress(module, name_bytes.as_ptr()) };
    address.map(|function| function as isize).ok_or_else(last_error)
}

impl Api {
    /// Look the three exports up, at most once per process.
    ///
    /// `kernel32.dll` is always already loaded, so this asks the loaded module
    /// rather than loading a second copy by name.
    fn get() -> Result<&'static Api, Unavailable> {
        static API: OnceLock<Result<Api, Unavailable>> = OnceLock::new();
        API.get_or_init(Self::load).as_ref().map_err(|error| *error)
    }

    fn load() -> Result<Api, Unavailable> {
        let kernel32: [u16; 13] = [
            b'k' as u16, b'e' as u16, b'r' as u16, b'n' as u16, b'e' as u16, b'l' as u16, b'3' as u16,
            b'2' as u16, b'.' as u16, b'd' as u16, b'l' as u16, b'l' as u16, 0,
        ];
        // SAFETY: the name is a NUL-terminated UTF-16 string.
        let module = unsafe { GetModuleHandleW(kernel32.as_ptr()) };
        if module.is_null() {
            return Err(Unavailable { symbol: "kernel32.dll", code: last_error() });
        }
        let create = resolve(module, "CreatePseudoConsole")
            .map_err(|code| Unavailable { symbol: "CreatePseudoConsole", code })?;
        let resize = resolve(module, "ResizePseudoConsole")
            .map_err(|code| Unavailable { symbol: "ResizePseudoConsole", code })?;
        let close = resolve(module, "ClosePseudoConsole")
            .map_err(|code| Unavailable { symbol: "ClosePseudoConsole", code })?;
        // SAFETY: each address was returned by `GetProcAddress` for a symbol of
        // this exact name, and the signatures below are the documented ones
        // (`HRESULT` return, `__stdcall`, which `"system"` is on Windows).
        // Transmuting a `FARPROC` to the matching signature is the standard
        // dynamic-loading pattern; the name asked for is what fixes the type.
        Ok(unsafe {
            Api {
                create: std::mem::transmute::<
                    isize,
                    unsafe extern "system" fn(COORD, HANDLE, HANDLE, u32, *mut HPCON) -> windows_sys::core::HRESULT,
                >(create),
                resize: std::mem::transmute::<isize, unsafe extern "system" fn(HPCON, COORD) -> windows_sys::core::HRESULT>(
                    resize,
                ),
                close: std::mem::transmute::<isize, unsafe extern "system" fn(HPCON)>(close),
            }
        })
    }
}

/// Whether this host has a pseudoconsole at all.
///
/// `false` means Windows 10 before 1809 (or a stripped `kernel32.dll`). Callers
/// that only need to decide what to advertise can ask this without creating
/// anything. It is not a substitute for the real terminal probe required by
/// DV-11: a host that answers `true` can still fail to make a working console.
pub fn conpty_available() -> bool {
    Api::get().is_ok()
}

/// Why this host cannot run a pseudoconsole, or `None` if it can.
pub fn conpty_unavailable() -> Option<Unavailable> {
    Api::get().err()
}

/// Both ends of one pipe, created non-inheritable so no other
/// `CreateProcess` can pick them up.
struct Pipe {
    read: OwnedHandle,
    write: OwnedHandle,
}

impl Pipe {
    fn new() -> Result<Self, LaunchError> {
        let mut read: HANDLE = null_mut();
        let mut write: HANDLE = null_mut();
        let attributes = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: null_mut(),
            bInheritHandle: 0,
        };
        // SAFETY: `read` and `write` are valid out-pointers; `attributes` is a
        // valid `SECURITY_ATTRIBUTES` of the declared length.
        if unsafe { CreatePipe(&mut read, &mut write, &attributes, 0) } == 0 {
            return Err(LaunchError::at("create_pipe", last_error()));
        }
        // SAFETY: on success `CreatePipe` returned two valid handles owned by
        // this caller.
        let (read, write) =
            unsafe { (OwnedHandle::from_raw_handle(read as _), OwnedHandle::from_raw_handle(write as _)) };
        Ok(Self { read, write })
    }

    /// The pipe we type into. Its write end is switched to `PIPE_NOWAIT` before
    /// it is handed out, so a write to a full pipe reports instead of parking
    /// the caller until the console host reads.
    ///
    /// This is the one setting that makes bounded input possible, and the one
    /// thing here that rests on documented-but-unobserved behaviour: `CreatePipe`
    /// yields named-pipe handles and the pipe functions are documented to
    /// accept them, yet no run on Windows has confirmed the call succeeds on
    /// this handle. So it is refused loudly rather than worked around — a host
    /// where it fails gets no terminal at all (`set_input_mode`), never one
    /// whose input can block without end.
    fn for_input() -> Result<Self, LaunchError> {
        let pipe = Self::new()?;
        let mode: u32 = PIPE_NOWAIT;
        // SAFETY: `pipe.write` is a live pipe handle owned by `pipe`; `mode`
        // points at one `NAMED_PIPE_MODE`; the two null out-pointers are
        // allowed and leave the collection settings unchanged.
        if unsafe { SetNamedPipeHandleState(pipe.write.as_raw_handle() as HANDLE, &mode, null(), null()) } == 0 {
            return Err(LaunchError::at("set_input_mode", last_error()));
        }
        Ok(pipe)
    }
}

/// The attribute list: the pseudoconsole the client attaches to and the Job it
/// is created into, both applied by the same `CreateProcessW`. Freed on every
/// path.
struct AttributeList {
    list: LPPROC_THREAD_ATTRIBUTE_LIST,
    _buffer: Vec<u64>,
}

impl AttributeList {
    fn new(count: u32) -> Result<Self, LaunchError> {
        let mut size: usize = 0;
        // SAFETY: a null list with a valid size out-pointer is the documented
        // way to ask for the required size; it returns zero by design.
        unsafe {
            InitializeProcThreadAttributeList(null_mut(), count, 0, &mut size);
        }
        let words = size.div_ceil(std::mem::size_of::<u64>());
        let mut buffer = vec![0u64; words.max(1)];
        let list = buffer.as_mut_ptr() as LPPROC_THREAD_ATTRIBUTE_LIST;
        // SAFETY: `buffer` holds at least `size` bytes, as the sizing call
        // required, and `count` is the same.
        if unsafe { InitializeProcThreadAttributeList(list, count, 0, &mut size) } == 0 {
            return Err(LaunchError::at("init_attribute_list", last_error()));
        }
        Ok(Self { list, _buffer: buffer })
    }

    fn add<T>(&self, attribute: u32, value: *const T, size: usize, step: &'static str) -> Result<(), LaunchError> {
        // SAFETY: `value` points at `size` readable bytes owned by the caller
        // for the duration of the call; the previous-value and return-size
        // pointers may be null.
        if unsafe {
            windows_sys::Win32::System::Threading::UpdateProcThreadAttribute(
                self.list,
                0,
                attribute as usize,
                value as *const _,
                size,
                null_mut(),
                null(),
            )
        } == 0
        {
            return Err(LaunchError::at(step, last_error()));
        }
        Ok(())
    }

    /// Add an attribute whose `lpValue` *is* a handle, not a pointer to one.
    ///
    /// `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE` belongs to the handle-valued family
    /// of attributes (like `PROC_THREAD_ATTRIBUTE_PARENT_PROCESS`): `lpValue` is
    /// the `HPCON` itself and `cbSize` is `sizeof(HPCON)`. That is what
    /// Microsoft's *Creating a Pseudoconsole session* sample passes (`hPC`) and
    /// what Windows Terminal's `winconpty.cpp` passes. Passing `&hpc` would hand
    /// the kernel the address of a local variable while it is expecting a console
    /// handle, so the client would be created against a bogus pseudo console.
    fn add_handle(&self, attribute: u32, handle: HPCON, step: &'static str) -> Result<(), LaunchError> {
        // The address here carries the handle value; the kernel stores that
        // pointer-sized value rather than dereferencing it, which is why no
        // stack buffer needs to outlive the call.
        self.add(attribute, handle as *const HPCON, std::mem::size_of::<HPCON>(), step)
    }
}

impl Drop for AttributeList {
    fn drop(&mut self) {
        // SAFETY: `self.list` was initialised successfully and is freed once.
        unsafe { DeleteProcThreadAttributeList(self.list) };
    }
}

/// Everything that must be undone if the launch fails after part of it
/// succeeded. Run exactly once, on the failure path only.
fn abandon(api: &Api, hpc: Option<HPCON>, leader: Option<&OwnedHandle>) {
    if let Some(leader) = leader {
        // SAFETY: `leader` is a live process handle with PROCESS_TERMINATE.
        unsafe { TerminateProcess(leader.as_raw_handle() as HANDLE, 1) };
        // SAFETY: bounded wait on a handle this function owns.
        unsafe { WaitForSingleObject(leader.as_raw_handle() as HANDLE, 5_000) };
    }
    if let Some(hpc) = hpc {
        // SAFETY: `hpc` came from `CreatePseudoConsole` and is closed once.
        unsafe { (api.close)(hpc) };
    }
}

/// Create a pseudoconsole of `cols` x `rows` and start `program` attached to it,
/// already inside a new Job.
///
/// The order is fixed and each step is the only one that can fail:
/// `CreatePseudoConsole` → attribute list with the pseudoconsole *and* the Job →
/// `CreateProcessW`. Every `Err` means nothing is running.
pub fn launch(program: &Program<'_>, cols: u16, rows: u16) -> Result<Terminal, LaunchError> {
    launch_with_token(program, cols, rows, None)
}

pub(crate) fn launch_with_token(
    program: &Program<'_>,
    cols: u16,
    rows: u16,
    token: Option<&crate::sandbox_token::Token>,
) -> Result<Terminal, LaunchError> {
    prepare_terminal(program, cols, rows, token, false).map(|(terminal, _)| terminal)
}

fn prepare_terminal(
    program: &Program<'_>,
    cols: u16,
    rows: u16,
    token: Option<&crate::sandbox_token::Token>,
    suspended: bool,
) -> Result<(Terminal, OwnedHandle), LaunchError> {
    program.validate()?;
    if !size_in_range(cols, rows) {
        return Err(LaunchError::at("size_out_of_range", 0));
    }
    // Everything that needs the pseudoconsole is behind this one lookup, so a
    // host without ConPTY fails here with a step we can report, instead of
    // failing to load the binary at all.
    let api = match Api::get() {
        Ok(api) => api,
        Err(unavailable) => return Err(LaunchError::at("conpty_unavailable", unavailable.code)),
    };

    // Two pipes. `input` is what we type into; `output` is what the client
    // prints. Only our ends survive this function. The input pipe is the
    // non-blocking one, so typing can be bounded; if that cannot be set,
    // nothing has been created yet and nothing is.
    let input = Pipe::for_input()?;
    let output = Pipe::new()?;

    let mut hpc: HPCON = 0;
    // SAFETY: both handles are valid, live pipe ends; the pseudoconsole
    // duplicates what it needs, so our copies may be closed straight after;
    // `hpc` is a valid out-pointer. No inherited cursor.
    let hr = unsafe {
        (api.create)(
            COORD { X: cols as i16, Y: rows as i16 },
            input.read.as_raw_handle() as HANDLE,
            output.write.as_raw_handle() as HANDLE,
            0, // no PSEUDOCONSOLE_INHERIT_CURSOR: a fresh cursor for each client
            &mut hpc,
        )
    };
    if hr < 0 {
        return Err(LaunchError::at("create_pseudoconsole", hr as u32));
    }
    // The pseudoconsole now holds its own references. Close ours so exactly one
    // writer (us) and one reader (us) remain on the two byte streams.
    drop(input.read);
    drop(output.write);

    let job = match create_job() {
        Ok(job) => job,
        Err(error) => {
            abandon(api, Some(hpc), None);
            return Err(error);
        }
    };

    let attributes = match AttributeList::new(2) {
        Ok(list) => list,
        Err(error) => {
            abandon(api, Some(hpc), None);
            return Err(error);
        }
    };
    // The pseudoconsole attribute's `lpValue` is the HPCON handle value itself
    // (channel contract: handle-valued, not a pointer to a handle), and
    // `cbSize` is one `HPCON`. Microsoft's pseudoconsole sample and Windows
    // Terminal both pass the handle directly.
    if let Err(error) = attributes.add_handle(PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE, hpc, "set_pseudoconsole") {
        abandon(api, Some(hpc), None);
        return Err(error);
    }
    // The Job attribute carries an array of Job handles; one here. Combined with
    // the pseudoconsole attribute, the client is created attached and owned in a
    // single `CreateProcessW` (DV-11).
    let jobs: [HANDLE; 1] = [job.as_raw_handle() as HANDLE];
    if let Err(error) = attributes.add(
        PROC_THREAD_ATTRIBUTE_JOB_LIST,
        jobs.as_ptr(),
        std::mem::size_of_val(&jobs),
        "set_job_list",
    ) {
        abandon(api, Some(hpc), None);
        return Err(error);
    }

    let mut command_line = program.command_line();
    let environment = program.environment_block();
    let directory: Vec<u16> = program.directory.as_os_str().encode_wide().chain(Some(0)).collect();
    let application: Vec<u16> = program.program.as_os_str().encode_wide().chain(Some(0)).collect();

    // Explicit null standard handles let the pseudoconsole fill them in.
    // Otherwise Windows can duplicate the host's redirected stdio even with
    // `bInheritHandles` false (microsoft/terminal#11276).
    let startup = STARTUPINFOEXW {
        StartupInfo: STARTUPINFOW {
            cb: std::mem::size_of::<STARTUPINFOEXW>() as u32,
            dwFlags: STARTF_USESTDHANDLES,
            ..Default::default()
        },
        lpAttributeList: attributes.list,
    };
    let mut information = PROCESS_INFORMATION::default();
    let flags = CREATE_UNICODE_ENVIRONMENT | EXTENDED_STARTUPINFO_PRESENT
        | if suspended { CREATE_SUSPENDED } else { 0 };

    // SAFETY: every pointer is valid for the whole call; the attribute list is
    // live; `command_line` is a writable NUL-terminated buffer; the environment
    // block is double-NUL-terminated with sorted uppercase names.
    let created = unsafe {
        if let Some(token) = token {
            CreateProcessAsUserW(
                token.raw(), application.as_ptr(), command_line.as_mut_ptr(),
                null(), null(), 0, flags, environment.as_ptr().cast(),
                directory.as_ptr(), &startup.StartupInfo, &mut information,
            )
        } else {
        CreateProcessW(
            application.as_ptr(),
            command_line.as_mut_ptr(),
            null(),
            null(),
            0,
            flags,
            environment.as_ptr() as *const _,
            directory.as_ptr(),
            &startup.StartupInfo,
            &mut information,
        )
        }
    };
    if created == 0 {
        let code = last_error();
        abandon(api, Some(hpc), None);
        return Err(LaunchError::at("create_process", code));
    }

    // From here nothing fails. `CreateProcessW` handed this caller the only
    // references to both handles.
    // SAFETY: the call succeeded, so both are valid handles nobody else owns.
    let (leader, thread) = unsafe {
        (OwnedHandle::from_raw_handle(information.hProcess as _), OwnedHandle::from_raw_handle(information.hThread as _))
    };
    let pid = information.dwProcessId;
    Ok((Terminal {
        hpc,
        closed: false,
        job,
        leader,
        pid,
        enrolled: false,
        input: Some(File::from(input.write)),
        output: Some(File::from(output.read)),
        cols,
        rows,
        remote: None,
    }, thread))
}

pub(super) const TERMINAL_OFFER_BYTES: usize = 44;

/// A client whose initial thread remains suspended until the broker admits it.
pub struct PendingTerminal {
    terminal: Option<Terminal>,
    initial_thread: OwnedHandle,
    pub(super) pinned_roots: Vec<crate::sandbox_roots::Root>,
}

pub(super) fn stage_account_terminal(
    program: &Program<'_>,
    cols: u16,
    rows: u16,
    roots: &[&crate::sandbox_token::Sid],
) -> Result<PendingTerminal, LaunchError> {
    let token = crate::sandbox_token::Token::new(roots)?;
    let (terminal, initial_thread) = prepare_terminal(program, cols, rows, Some(&token), true)?;
    Ok(PendingTerminal {
        terminal: Some(terminal),
        initial_thread,
        pinned_roots: Vec::new(),
    })
}

impl PendingTerminal {
    pub(super) fn offer(&self) -> [u8; TERMINAL_OFFER_BYTES] {
        let terminal = self.terminal.as_ref().unwrap();
        let handles = [
            terminal.job.as_raw_handle(),
            terminal.leader.as_raw_handle(),
            self.initial_thread.as_raw_handle(),
            terminal.input.as_ref().unwrap().as_raw_handle(),
            terminal.output.as_ref().unwrap().as_raw_handle(),
        ];
        let mut offer = [0u8; TERMINAL_OFFER_BYTES];
        for (field, handle) in offer[..40].chunks_exact_mut(8).zip(handles) {
            field.copy_from_slice(&(handle as usize as u64).to_le_bytes());
        }
        offer[40..].copy_from_slice(&terminal.pid.to_le_bytes());
        offer
    }

    pub(super) fn receive(
        worker: &OwnedHandle,
        offer: [u8; TERMINAL_OFFER_BYTES],
        cols: u16,
        rows: u16,
        remote: RemoteConsole,
    ) -> Result<Self, LaunchError> {
        let pid = u32::from_le_bytes(offer[40..].try_into().unwrap());
        let invalid = || LaunchError::at("sandbox_worker_invalid_terminal_offer", 0);
        if !size_in_range(cols, rows) || pid == 0 {
            return Err(invalid());
        }
        let mut handles = offer[..40]
            .chunks_exact(8)
            .map(|value| copy_worker_handle(worker, value));
        let job = handles.next().unwrap()?;
        let leader = handles.next().unwrap()?;
        let initial_thread = handles.next().unwrap()?;
        let input = handles.next().unwrap()?;
        let output = handles.next().unwrap()?;
        let mut in_job = 0;
        // SAFETY: each handle was duplicated into this process and the APIs verify the object types.
        let verified = unsafe {
            GetProcessId(leader.as_raw_handle()) == pid
                && GetProcessIdOfThread(initial_thread.as_raw_handle()) == pid
                && IsProcessInJob(leader.as_raw_handle(), job.as_raw_handle(), &mut in_job) != 0
                && in_job != 0
                && GetFileType(input.as_raw_handle()) == FILE_TYPE_PIPE
                && GetFileType(output.as_raw_handle()) == FILE_TYPE_PIPE
        };
        if !verified {
            return Err(invalid());
        }
        let terminal = Terminal {
            hpc: 0,
            closed: false,
            job,
            leader,
            pid,
            enrolled: false,
            input: Some(File::from(input)),
            output: Some(File::from(output)),
            cols,
            rows,
            remote: Some(remote),
        };
        Ok(Self {
            terminal: Some(terminal),
            initial_thread,
            pinned_roots: Vec::new(),
        })
    }

    pub(super) fn confirm_transfer(&mut self) -> Result<(), LaunchError> {
        self.terminal
            .as_mut()
            .unwrap()
            .remote
            .as_mut()
            .unwrap()
            .confirm_transfer()
    }

    pub(super) fn finish_transfer(mut self) -> Terminal {
        let mut terminal = self.terminal.take().unwrap();
        terminal.input.take();
        terminal.output.take();
        terminal
    }

    /// Release the initial thread after Device authorization is confirmed.
    pub fn start(mut self) -> Result<Terminal, LaunchError> {
        // SAFETY: the handle owns the primary thread created suspended.
        let count = unsafe { ResumeThread(self.initial_thread.as_raw_handle()) };
        if count != 1 {
            let code = if count == u32::MAX {
                last_error()
            } else {
                count
            };
            return Err(LaunchError::at("sandbox_worker_resume_terminal", code));
        }
        Ok(self.terminal.take().unwrap())
    }
}

impl Drop for PendingTerminal {
    fn drop(&mut self) {
        if let Some(terminal) = &mut self.terminal {
            let _ = terminal.terminate(Duration::from_secs(2));
        }
    }
}

/// The one place a terminal size is judged. `terminal.open` and
/// `terminal.resize` accept `1..=1000` on both axes, and this is the same
/// bound, so a request the contract admits is never refused here and one it
/// does not admit never reaches `CreatePseudoConsole`.
fn size_in_range(cols: u16, rows: u16) -> bool {
    (1..=1000).contains(&cols) && (1..=1000).contains(&rows)
}

/// How long [`Terminal::write`] offers its bytes before it reports. The same
/// figure as the Device's POSIX terminal input (`INPUT_TIMEOUT`), so a typed
/// line gets one budget whichever platform it lands on.
pub const INPUT_LIMIT: Duration = Duration::from_millis(750);

/// How long to wait before offering the next piece to a full pipe. A full
/// anonymous pipe is drained by one reader, the console host, in its own time;
/// polling faster than this only burns the caller's CPU.
const INPUT_RETRY: Duration = Duration::from_millis(5);

/// The largest piece offered in one write. An anonymous pipe's buffer is a few
/// pages; offering no more than one page keeps each attempt short whether the
/// pipe is nearly empty or nearly full.
const INPUT_PIECE: usize = 4096;

/// How far one [`Terminal::write_input`] got, in the pipe's own accounting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Written {
    /// Every byte was accepted by the input pipe.
    Complete,
    /// `n` bytes were accepted, then the pipe stayed full to the limit. The
    /// stream holds a cut-off prefix; see [`Terminal::write_input`] for why
    /// the remainder must not simply be sent again.
    Partial(usize),
    /// Not one byte was accepted in the whole `limit`. The stream is unchanged.
    Blocked,
}

/// What one write to the input pipe came to.
enum Piece {
    /// The pipe took `count` bytes.
    Taken(usize),
    /// The pipe has no room. Nothing is known about how long that lasts.
    Full,
    /// The other end of the pipe is gone: the pseudoconsole is closed or the
    /// console host closed its side. `code` is the raw Win32 error.
    Gone(u32),
}

/// Offer at most [`INPUT_PIECE`] bytes to the non-blocking input pipe, once.
fn write_piece(input: &mut File, bytes: &[u8]) -> Piece {
    let piece = &bytes[..bytes.len().min(INPUT_PIECE)];
    // `File::write` is one `WriteFile`: on a `PIPE_NOWAIT` handle it returns
    // instead of waiting for room. A partial success comes back as `Ok(n)`
    // with `n < piece.len()`; an empty pipe end reports `Ok(0)` for an empty
    // slice only, so `Ok(0)` here is read as "no room", not as "closed".
    match input.write(piece) {
        Ok(count) if count > 0 => Piece::Taken(count),
        Ok(_) => Piece::Full,
        Err(error) if error.kind() == io::ErrorKind::Interrupted => Piece::Full,
        Err(error) => match error.raw_os_error() {
            Some(code) if code == ERROR_BROKEN_PIPE as i32 || code == ERROR_INVALID_HANDLE as i32 => {
                Piece::Gone(code as u32)
            }
            _ => Piece::Full,
        },
    }
}

impl Terminal {
    /// The client's process ID, for reporting only. It confers no authority.
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// The size this pseudoconsole was created with (or last resized to).
    pub fn size(&self) -> (u16, u16) {
        (self.cols, self.rows)
    }

    /// Whether closing the last Job handle will kill the tree.
    pub fn is_enrolled(&self) -> bool {
        self.enrolled
    }

    /// Whether the pseudoconsole has been closed.
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// Take the readable end of the client's output. Exactly one caller can
    /// own it; after this the terminal no longer holds a reader.
    ///
    /// Only one read at a time makes sense on a console stream, so it is moved
    /// out rather than shared. The caller must keep reading until the client
    /// exits, or `close` may block.
    pub fn take_output(&mut self) -> Option<File> {
        self.output.take()
    }

    /// Type `bytes` into the pseudoconsole, waiting at most [`INPUT_LIMIT`] for
    /// the pipe to take them. See [`Terminal::write_input`].
    pub fn write(&mut self, bytes: &[u8]) -> Result<Written, io::Error> {
        self.write_input(bytes, INPUT_LIMIT)
    }

    /// Offer `bytes` to the pseudoconsole's input, for at most `limit`.
    ///
    /// The answer says exactly how far the bytes got, and the three cases are
    /// the three things a caller can do about them:
    ///
    /// * `Complete` — every byte is in the pipe. The console host owns them now.
    /// * `Partial(n)` — the pipe took `n` bytes and then stayed full until the
    ///   limit. The stream holds a cut-off prefix of `bytes`; **the rest must
    ///   not be sent again on its own**, because nothing says where in the
    ///   client's input the cut fell. A caller that reports delivery reports
    ///   it as unconfirmed.
    /// * `Blocked` — the pipe took nothing in the whole `limit`. The stream is
    ///   exactly as it was, so a later attempt starts from the first byte.
    ///
    /// `Err` means there is no input end left to write to: the pseudoconsole
    /// is closed, or the console host has closed its side. Nothing was sent.
    ///
    /// `n` counts only bytes a write reported as accepted. A write that fails
    /// contributes nothing, even if the operating system may have put part of
    /// it in the pipe; the honest answer is then one low `n`, never one high.
    pub fn write_input(&mut self, bytes: &[u8], limit: Duration) -> Result<Written, io::Error> {
        let input = self.input.as_mut().ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotConnected, "the pseudoconsole is closed")
        })?;
        let mut accepted = 0usize;
        // At least one attempt whatever the limit: a zero limit still offers
        // the first piece once, so "accepted immediately" is never reported as
        // blocked by a caller that passed a short budget.
        let deadline = Instant::now() + limit;
        loop {
            match write_piece(input, &bytes[accepted..]) {
                Piece::Taken(count) => {
                    accepted += count;
                    if accepted == bytes.len() {
                        return Ok(Written::Complete);
                    }
                }
                Piece::Gone(code) => {
                    return Err(io::Error::from_raw_os_error(code as i32));
                }
                Piece::Full => {}
            }
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            std::thread::sleep((deadline - now).min(INPUT_RETRY));
        }
        Ok(match accepted {
            0 => Written::Blocked,
            accepted => Written::Partial(accepted),
        })
    }

    /// Change the terminal size. This is the only way the size changes after
    /// creation, and it is applied by the console host, not emulated here.
    pub fn resize(&mut self, cols: u16, rows: u16) -> Result<(), Unconfirmed> {
        if self.closed {
            return Err(Unconfirmed::CallFailed { step: "resize_closed", code: 0 });
        }
        if !size_in_range(cols, rows) {
            return Err(Unconfirmed::CallFailed { step: "size_out_of_range", code: 0 });
        }
        if let Some(remote) = &mut self.remote {
            remote.resize(cols, rows)?;
            self.cols = cols;
            self.rows = rows;
            return Ok(());
        }
        let api = Api::get().map_err(|_| Unconfirmed::CallFailed { step: "conpty_unavailable", code: 0 })?;
        // SAFETY: `self.hpc` is a live pseudoconsole handle owned by `self`;
        // the new size is a plain value.
        let hr = unsafe { (api.resize)(self.hpc, COORD { X: cols as i16, Y: rows as i16 }) };
        if hr < 0 {
            return Err(Unconfirmed::CallFailed { step: "resize_pseudoconsole", code: hr as u32 });
        }
        self.cols = cols;
        self.rows = rows;
        Ok(())
    }

    /// Whether the client's leader has exited. Does not wait.
    pub fn leader_exited(&self) -> bool {
        // SAFETY: `self.leader` is a live handle owned by `self`.
        unsafe { WaitForSingleObject(self.leader.as_raw_handle() as HANDLE, 0) == WAIT_OBJECT_0 }
    }

    /// The client's exit code, or `None` while it is still running.
    pub fn exit_code(&self) -> Option<u32> {
        if !self.leader_exited() {
            return None;
        }
        let mut code: u32 = 0;
        // SAFETY: `self.leader` is a live process handle; `code` is a valid
        // out-pointer.
        let ok = unsafe { GetExitCodeProcess(self.leader.as_raw_handle() as HANDLE, &mut code) };
        (ok != 0).then_some(code)
    }

    /// How many processes in the Job have not yet exited.
    pub fn active(&self) -> Result<u32, Unconfirmed> {
        let mut accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: `self.job` is a Job handle; `accounting` is a complete
        // structure; the return-length pointer may be null.
        let ok = unsafe {
            QueryInformationJobObject(
                self.job.as_raw_handle() as HANDLE,
                JobObjectBasicAccountingInformation,
                &mut accounting as *mut _ as *mut _,
                std::mem::size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                null_mut(),
            )
        };
        if ok == 0 {
            return Err(Unconfirmed::CallFailed { step: "query_job", code: last_error() });
        }
        Ok(accounting.ActiveProcesses)
    }

    /// Whether the whole tree is gone: the client has exited and the Job holds
    /// no process.
    pub fn tree_gone(&self) -> Result<bool, Unconfirmed> {
        Ok(self.leader_exited() && self.active()? == 0)
    }

    /// Make this tree the Device's to reclaim: closing the last Job handle will
    /// then kill every process in the Job. Same meaning as `job::Tree::enroll`,
    /// taken only when a command really moves to the background.
    pub fn enroll(&mut self) -> Result<(), Unconfirmed> {
        if self.enrolled {
            return Ok(());
        }
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: `self.job` is a Job handle; `limits` is a complete structure.
        let ok = unsafe {
            SetInformationJobObject(
                self.job.as_raw_handle() as HANDLE,
                JobObjectExtendedLimitInformation,
                &limits as *const _ as *const _,
                std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        if ok == 0 {
            return Err(Unconfirmed::CallFailed { step: "set_kill_on_close", code: last_error() });
        }
        self.enrolled = true;
        Ok(())
    }

    /// Close the pseudoconsole and wait until the client and every process in
    /// its Job are gone, all within `limit`.
    ///
    /// Order matters: our write end of the input goes first (no more typing),
    /// then the pseudoconsole is closed (which ends the client), then the tree
    /// is observed.
    ///
    /// **`limit` covers the whole call, including the close itself.**
    /// `ClosePseudoConsole` is synchronous and blocks until the console host has
    /// finished, which it cannot do while the output pipe is full and nobody is
    /// reading. So the close runs on a helper thread and this call waits for it
    /// with the remaining budget: a close that cannot finish in time returns
    /// `TimedOut` instead of hanging, and the console host is left to finish in
    /// the background (the helper thread owns the handle and closes it when it
    /// can). That helper thread is the only thread this module ever creates; it
    /// is a cleanup thread, not an observation thread, so DV-07's "observation
    /// lifetime belongs to the caller" still holds.
    pub fn close(&mut self, limit: Duration) -> Result<(), Unconfirmed> {
        let deadline = Instant::now() + limit;
        self.close_by(deadline)?;
        self.wait_gone(deadline)
    }

    /// Terminate the whole tree now, then close the pseudoconsole, all within
    /// `limit`.
    ///
    /// `TerminateJobObject` is addressed to the Job, so descendants the client
    /// started are included; a single-process kill is never used as a
    /// substitute. This is also the recovery path for a `close` that timed out
    /// with output still backed up: killing the Job ends the client, after which
    /// the console host unblocks and the job reports empty.
    pub fn terminate(&mut self, limit: Duration) -> Result<(), Unconfirmed> {
        let deadline = Instant::now() + limit;
        // SAFETY: `self.job` is a live Job handle.
        if unsafe { TerminateJobObject(self.job.as_raw_handle() as HANDLE, 1) } == 0 {
            return Err(Unconfirmed::CallFailed { step: "terminate_job", code: last_error() });
        }
        self.close_by(deadline)?;
        self.wait_gone(deadline)
    }

    /// Hand the pseudoconsole to a helper thread and wait for the close, but
    /// never past `deadline`. After this returns — successfully or not — this
    /// value no longer owns the pseudoconsole and refuses further input.
    fn close_by(&mut self, deadline: Instant) -> Result<(), Unconfirmed> {
        if let Some(remote) = &mut self.remote {
            self.input.take();
            if !self.closed {
                remote.close(deadline)?;
                self.closed = true;
            }
            return Ok(());
        }
        if self.closed {
            return Ok(());
        }
        self.input.take();
        self.closed = true;
        let hpc = std::mem::replace(&mut self.hpc, 0);
        let close = Api::get().map_err(|_| Unconfirmed::CallFailed { step: "conpty_unavailable", code: 0 })?.close;
        // The handle is moved into the thread, so it is closed exactly once even
        // if this call gives up waiting.
        let (done, finished) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            // SAFETY: `hpc` was a live pseudoconsole handle and this thread is
            // its only owner; `ClosePseudoConsole` is called once.
            unsafe { close(hpc) };
            let _ = done.send(());
        });
        match finished.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(()) => Ok(()),
            // The sender is gone without sending: the thread panicked after
            // closing, which still means the handle is closed.
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Ok(()),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => Err(Unconfirmed::TimedOut),
        }
    }

    /// Poll until `tree_gone` holds, or `deadline` passes. A deadline, never a
    /// fixed sleep: it returns the moment the fact is observed.
    fn wait_gone(&self, deadline: Instant) -> Result<(), Unconfirmed> {
        loop {
            if self.tree_gone()? {
                return Ok(());
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Unconfirmed::TimedOut);
            }
            std::thread::sleep((deadline - now).min(Duration::from_millis(5)));
        }
    }
}

impl Drop for Terminal {
    fn drop(&mut self) {
        if !self.closed && self.hpc != 0 {
            // Closing here is synchronous on purpose: `Drop` cannot be bounded
            // and must not leave the handle open, so a caller that may have
            // output backed up should call `close`/`terminate` instead of
            // relying on this path.
            if let Ok(api) = Api::get() {
                // SAFETY: the pseudoconsole handle is live, owned by `self`, and
                // `Drop` runs once.
                unsafe { (api.close)(self.hpc) };
            }
            self.closed = true;
            self.hpc = 0;
        }
        // Job and leader handles close with the struct. If the tree was
        // enrolled, that starts reclamation in the kernel; nothing is waited
        // for here, which is why `close`/`terminate` exist.
    }
}

/// Compute the command line `launch` would pass, without launching anything.
/// The same quoting rule as `job::command_line_for`, so both launches hand
/// `CreateProcessW` the same bytes for the same `Program`.
pub fn command_line_for(arguments: &[String]) -> String {
    let mut line = String::new();
    for (index, argument) in arguments.iter().enumerate() {
        if index > 0 {
            line.push(' ');
        }
        line.push_str(&crate::job::quote(argument));
    }
    line
}
