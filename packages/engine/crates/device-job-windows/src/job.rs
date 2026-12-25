//! Windows Job Object ownership for one launched process tree (DV-07, DV-11,
//! DV-19).
//!
//! # Guarantees, stated honestly
//!
//! * **The tree is owned before any target code runs.** The process is created
//!   already inside its Job (`PROC_THREAD_ATTRIBUTE_JOB_LIST`):
//!   `CreateProcessW` either hands back a process that is in the Job or fails,
//!   with nothing in between. This needs Windows 10 or later, which is the
//!   whole supported matrix; there is no older-host path here.
//! * **Every launch starts out unmanaged.** Closing the Job handle does not
//!   kill the tree until the caller enrolls it. That matches DV-07 and the
//!   foreground execution: the Device enrolls the same `Tree` only when the command really moves to the background.
//! * **Termination reaches the whole tree, not one process.** `terminate`
//!   calls `TerminateJobObject`, which the kernel applies to every process in
//!   the Job, then waits for two facts together: the leader's handle is
//!   signaled and the Job's active-process count is zero. A single-process
//!   kill is never used as a substitute.
//! * **Owning the value is owning the right to terminate.** `Tree` holds the
//!   Job and leader handles. It cannot be cloned. There is no way to build one
//!   from a PID, so a recycled PID confers nothing.
//! * **A non-interactive command sees EOF on stdin.** [`launch`] closes the
//!   child's stdin inside the launch, before the caller gets anything back.
//!   There is no way to start a command that waits forever on a pipe nobody
//!   writes to. A caller that *does* write to the child — a protocol peer —
//!   uses [`launch_with_stdio`], which keeps the write end and makes the
//!   caller the one who closes it; the two share one `CreateProcessW`.
//! * **Only the two standard streams are inherited.** The attribute list
//!   names exactly the child's stdin and stdout pipe ends. The child's stderr
//!   is the same handle as its stdout, so one reader drains both. The Job,
//!   process and thread handles, and the parent's pipe ends, are not
//!   inherited.
//!
//! # What is not guaranteed
//!
//! * A process that already belongs to a Job that forbids nesting cannot be
//!   placed in this one; the launch fails.
//! * Dropping a `Tree` confirms nothing. If the tree was enrolled, closing the
//!   last Job handle makes the kernel start reclaiming it, but this returns
//!   before that is observed. A caller that needs to know the tree is gone
//!   calls `terminate` and keeps the `Tree` until it returns `Ok`.
//! * `terminate` waits a bounded time. If the tree is not reclaimed by then it
//!   returns an error; it never reports a success it cannot observe.
//! * Reads on the returned `File` are ordinary blocking std I/O. Bounding them
//!   is the caller's job. This module starts no threads. The one exception is
//!   [`Stdio::read_ready`], which is bounded by construction because it reads
//!   only bytes the pipe already holds.

// This crate denies `unsafe` at its root (lib.rs) so that this one sealed
// module can opt in. Nothing outside it may use `unsafe`. The crate does not
// inherit the engine workspace's `forbid`, which is delivered on the command
// line and cannot be overridden by any in-source attribute; that is why the
// Job owner lives in its own crate with its own, narrower lint contract.
#![allow(unsafe_code)]
#![deny(unsafe_op_in_unsafe_fn)]

use std::{
    fs::File,
    io::{self, Read},
    os::windows::ffi::OsStrExt,
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    path::Path,
    ptr::{null, null_mut},
    time::{Duration, Instant},
};

use windows_sys::Win32::Foundation::{
    DUPLICATE_SAME_ACCESS, DuplicateHandle, ERROR_BROKEN_PIPE, HANDLE, HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE, WAIT_OBJECT_0,
};
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::Storage::FileSystem::{FILE_TYPE_PIPE, GetFileType};
use windows_sys::Win32::System::JobObjects::{
    CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectBasicAccountingInformation,
    JobObjectExtendedLimitInformation, IsProcessInJob, QueryInformationJobObject, SetInformationJobObject,
    TerminateJobObject,
};
use windows_sys::Win32::System::Pipes::{CreatePipe, PeekNamedPipe};
use windows_sys::Win32::System::Threading::{
    CREATE_NO_WINDOW, CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT, CreateProcessAsUserW, CreateProcessW,
    DeleteProcThreadAttributeList, EXTENDED_STARTUPINFO_PRESENT, GetCurrentProcess, GetExitCodeProcess, GetProcessId, GetProcessIdOfThread,
    InitializeProcThreadAttributeList, LPPROC_THREAD_ATTRIBUTE_LIST,
    PROC_THREAD_ATTRIBUTE_HANDLE_LIST, PROC_THREAD_ATTRIBUTE_JOB_LIST, PROCESS_INFORMATION, ResumeThread,
    STARTF_USESHOWWINDOW, STARTF_USESTDHANDLES, STARTUPINFOEXW, STARTUPINFOW, WaitForSingleObject,
};

/// One launched tree. Holding it is holding the right to terminate it.
pub struct Tree {
    job: OwnedHandle,
    leader: OwnedHandle,
    pid: u32,
    enrolled: bool,
    restricted: bool,
    _account_worker_job: Option<OwnedHandle>,
}

/// The parent's end of the child's output, as a plain file. The child's
/// stderr is the same pipe, so this carries both.
pub struct Output {
    pub stdout: File,
}

/// A started tree with its output.
pub struct Started {
    pub tree: Tree,
    pub output: Output,
}

/// The parent's two ends of a bidirectional launch: the child's stdin for
/// the caller to write, and the child's stdout (which also carries stderr)
/// for the caller to read. See [`launch_with_stdio`].
pub struct Stdio {
    /// The write end of the child's stdin, while it is open. `None` once
    /// [`Stdio::close_stdin`] has closed it: from then on the child's reads
    /// on stdin return EOF, and there is no handle left to write to — the
    /// type says so, rather than a write silently going somewhere else.
    stdin: Option<File>,
    /// The read end of the child's output, carrying both stdout and stderr.
    pub stdout: File,
}

/// A started tree with both of its standard pipes left open to the caller.
pub struct StartedStdio {
    pub tree: Tree,
    pub io: Stdio,
}

impl Stdio {
    /// The write end of the child's stdin, or `None` once it has been closed.
    /// A write on it is an ordinary blocking write; see [`launch_with_stdio`].
    pub fn stdin(&mut self) -> Option<&mut File> {
        self.stdin.as_mut()
    }

    /// Whether the child's stdin is still open for the caller to write.
    pub fn stdin_open(&self) -> bool {
        self.stdin.is_some()
    }

    /// How many bytes are waiting on the child's output pipe right now.
    ///
    /// Never blocks and never consumes anything: it asks the pipe, not the
    /// child. `Ok(0)` means "nothing to read at this instant", not EOF; EOF
    /// is what [`Stdio::read_ready`] reports once every writer has gone.
    pub fn readable(&self) -> io::Result<usize> {
        let mut available: u32 = 0;
        // SAFETY: `self.stdout` is a live pipe handle owned by `self`; a null
        // buffer with size 0 reads nothing; the out-pointers are valid.
        let ok = unsafe {
            PeekNamedPipe(
                self.stdout.as_raw_handle() as HANDLE,
                null_mut(),
                0,
                null_mut(),
                &mut available,
                null_mut(),
            )
        };
        if ok == 0 {
            let code = io::Error::last_os_error();
            // Every writer on the pipe has closed: there is nothing to read
            // and never will be. That is the end of the stream, not a fault.
            return if code.raw_os_error() == Some(ERROR_BROKEN_PIPE as i32) {
                Ok(0)
            } else {
                Err(code)
            };
        }
        Ok(available as usize)
    }

    /// Read what is already on the pipe, up to `buf.len()`, without ever
    /// blocking.
    ///
    /// Returns `Ok(0)` when nothing is waiting. Because the number of bytes
    /// read is bounded by what [`Stdio::readable`] just reported, the `read`
    /// that follows cannot block: the data is already in the parent's pipe
    /// buffer, whatever the child does afterwards. A caller that must tell
    /// "no data yet" from "the child is gone" asks [`Tree::leader_exited`]
    /// of the tree it still holds.
    pub fn read_ready(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let waiting = self.readable()?;
        if waiting == 0 || buf.is_empty() {
            return Ok(0);
        }
        let limit = buf.len().min(waiting);
        self.stdout.read(&mut buf[..limit])
    }

    /// Close the write end of the child's stdin. The child's next read on
    /// stdin returns EOF. Calling it again does nothing.
    ///
    /// This is how a driver tells a peer "no more input" without touching
    /// the output it may still be producing.
    pub fn close_stdin(&mut self) {
        self.stdin = None;
    }
}

/// Nothing was started when this is returned.
#[derive(Debug)]
pub struct LaunchError {
    step: &'static str,
    code: u32,
}

impl LaunchError {
    /// Build the error from a step and a code. The only constructor outside
    /// this module: `conpty` reports `HRESULT` values and plain-zero codes
    /// that `step_error` (which reads `GetLastError`) cannot express, and the
    /// fields stay private so no caller can assemble one with a foreign step.
    pub(crate) fn at(step: &'static str, code: u32) -> Self {
        LaunchError { step, code }
    }

    /// Which step failed, as a fixed word.
    pub fn step(&self) -> &'static str {
        self.step
    }

    /// The Win32 error code. Zero when the failure is not a Win32 error.
    pub fn code(&self) -> u32 {
        self.code
    }
}

impl std::fmt::Display for LaunchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "launch failed at {}: Win32 error {}",
            self.step, self.code
        )
    }
}

impl std::error::Error for LaunchError {}

/// What went wrong, stated so a caller can tell the cases apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unconfirmed {
    /// The Win32 call named by the step failed. `code` is its error.
    CallFailed { step: &'static str, code: u32 },
    /// The tree was still there when the time ran out. Nothing is known about
    /// whether it will go on to exit.
    TimedOut,
}

impl std::fmt::Display for Unconfirmed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CallFailed { step, code } => write!(f, "{step} failed: Win32 error {code}"),
            Self::TimedOut => write!(f, "the tree was not gone in time"),
        }
    }
}

impl std::error::Error for Unconfirmed {}

pub(crate) fn last_error() -> u32 {
    // SAFETY: reads thread-local storage; no preconditions.
    unsafe { windows_sys::Win32::Foundation::GetLastError() }
}

fn step_error(step: &'static str) -> LaunchError {
    LaunchError {
        step,
        code: last_error(),
    }
}

/// The program to start, with its arguments and environment.
pub struct Program<'a> {
    /// The absolute path of the executable, given to `CreateProcessW` as the
    /// application name so it is never searched for on PATH.
    pub program: &'a Path,
    /// The arguments, the program's own name first, each quoted with the C
    /// runtime rule.
    pub arguments: Vec<String>,
    /// The working directory, passed as its own parameter. It is never part of
    /// the command line.
    pub directory: &'a Path,
    /// The child's whole environment as `NAME=value` pairs, with uppercase
    /// names in sorted order. Nothing is inherited from this process.
    pub environment: Vec<(String, String)>,
}

/// Whether a path contains a NUL code unit. `encode_wide` stops at the first
/// one, so a NUL would silently truncate the path handed to Win32 and could
/// turn `C:\Windows\System32\cmd.exe\0.evil` into a run of `cmd.exe`.
pub(crate) fn contains_nul(path: &Path) -> bool {
    path.as_os_str().encode_wide().any(|unit| unit == 0)
}

impl Program<'_> {
    pub(crate) fn command_line(&self) -> Vec<u16> {
        let mut line: Vec<u16> = Vec::new();
        for (index, argument) in self.arguments.iter().enumerate() {
            if index > 0 {
                line.push(u16::from(b' '));
            }
            line.extend(quote(argument).encode_utf16());
        }
        line.push(0);
        line
    }

    pub(crate) fn environment_block(&self) -> Vec<u16> {
        let mut block: Vec<u16> = Vec::new();
        for (name, value) in &self.environment {
            block.extend(name.encode_utf16());
            block.push(u16::from(b'='));
            block.extend(value.encode_utf16());
            block.push(0);
        }
        block.push(0);
        block
    }

    /// Refuse every way a program description cannot be started: a relative
    /// program, a relative directory, or a NUL inside any path, argument or
    /// environment value. All are checked before anything is created.
    pub fn validate(&self) -> Result<(), LaunchError> {
        if !self.program.is_absolute() {
            return Err(LaunchError {
                step: "program_not_absolute",
                code: 0,
            });
        }
        if !self.directory.is_absolute() {
            return Err(LaunchError {
                step: "directory_not_absolute",
                code: 0,
            });
        }
        if contains_nul(self.program) || contains_nul(self.directory) {
            return Err(LaunchError {
                step: "nul_in_path",
                code: 0,
            });
        }
        if self.arguments.iter().any(|a| a.contains('\0'))
            || self
                .environment
                .iter()
                .any(|(n, v)| n.is_empty() || n.contains(['\0', '=']) || v.contains('\0'))
        {
            return Err(LaunchError {
                step: "nul_or_bad_name",
                code: 0,
            });
        }
        Ok(())
    }
}

/// Quote one argument by the rule the C runtime uses to split a command line.
/// Backslashes only escape a following double quote, or the closing quote.
pub(crate) fn quote(argument: &str) -> String {
    if !argument.is_empty() && !argument.bytes().any(|b| b == b' ' || b == b'\t' || b == b'"') {
        return argument.to_owned();
    }
    let mut out = String::from("\"");
    let mut backslashes = 0;
    for character in argument.chars() {
        if character == '\\' {
            backslashes += 1;
            continue;
        }
        if character == '"' {
            out.push_str(&"\\".repeat(backslashes * 2 + 1));
            out.push('"');
        } else {
            out.push_str(&"\\".repeat(backslashes));
            out.push(character);
        }
        backslashes = 0;
    }
    out.push_str(&"\\".repeat(backslashes * 2));
    out.push('"');
    out
}

/// Both ends of one pipe. Neither end is inheritable until the child's end is
/// explicitly made so, so no other `CreateProcess` can leak them.
struct Pipe {
    parent: OwnedHandle,
    child: OwnedHandle,
}

impl Pipe {
    /// A pipe for the child's stdin: the child reads, the parent writes.
    /// `CreatePipe` returns (read, write); this hands them back in the order
    /// the launch uses, so the ends are named by role and never swapped by
    /// accident.
    fn for_stdin() -> Result<Self, LaunchError> {
        let Pipe {
            parent: read,
            child: write,
        } = Self::new()?;
        Ok(Self {
            parent: write,
            child: read,
        })
    }

    /// A pipe for the child's output: the child writes, the parent reads.
    fn for_output() -> Result<Self, LaunchError> {
        Self::new()
    }

    fn new() -> Result<Self, LaunchError> {
        let mut read: HANDLE = null_mut();
        let mut write: HANDLE = null_mut();
        // No security descriptor and `bInheritHandle` false: both ends start
        // out non-inheritable.
        let attributes = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: null_mut(),
            bInheritHandle: 0,
        };
        // SAFETY: `read` and `write` are valid out-pointers; `attributes` is a
        // valid `SECURITY_ATTRIBUTES` of the declared length.
        if unsafe { CreatePipe(&mut read, &mut write, &attributes, 0) } == 0 {
            return Err(step_error("create_pipe"));
        }
        // SAFETY: on success `CreatePipe` returned two valid handles and gave
        // this caller sole ownership of them.
        let (read, write) = unsafe {
            (
                OwnedHandle::from_raw_handle(read as _),
                OwnedHandle::from_raw_handle(write as _),
            )
        };
        Ok(Self {
            parent: read,
            child: write,
        })
    }
}

/// Mark an owned handle inheritable so the child can receive it.
fn make_inheritable(handle: &OwnedHandle) -> Result<(), LaunchError> {
    // SAFETY: `handle` is owned by the caller and valid.
    if unsafe {
        windows_sys::Win32::Foundation::SetHandleInformation(
            handle.as_raw_handle() as HANDLE,
            HANDLE_FLAG_INHERIT,
            HANDLE_FLAG_INHERIT,
        )
    } == 0
    {
        return Err(step_error("inherit_handle"));
    }
    Ok(())
}

/// The attribute list: the handles the child may inherit, and the Job it is
/// created into. Freed on every path.
struct AttributeList {
    list: LPPROC_THREAD_ATTRIBUTE_LIST,
    _buffer: Vec<u64>,
}

impl AttributeList {
    fn new() -> Result<Self, LaunchError> {
        let count: u32 = 2;
        let mut size: usize = 0;
        // SAFETY: a null list with a valid size out-pointer is the documented
        // way to ask for the required size; it returns false by design.
        unsafe {
            InitializeProcThreadAttributeList(null_mut(), count, 0, &mut size);
        }
        let words = size.div_ceil(std::mem::size_of::<u64>());
        let mut buffer = vec![0u64; words.max(1)];
        let list = buffer.as_mut_ptr() as LPPROC_THREAD_ATTRIBUTE_LIST;
        // SAFETY: `buffer` holds at least `size` bytes, as the sizing call
        // required, and `count` is the same.
        if unsafe { InitializeProcThreadAttributeList(list, count, 0, &mut size) } == 0 {
            return Err(step_error("init_attribute_list"));
        }
        Ok(Self {
            list,
            _buffer: buffer,
        })
    }

    fn add(
        &self,
        attribute: u32,
        values: &[HANDLE],
        step: &'static str,
    ) -> Result<(), LaunchError> {
        // SAFETY: `values` is a valid slice, so its pointer and length match;
        // the previous-value and return-size pointers may be null.
        if unsafe {
            windows_sys::Win32::System::Threading::UpdateProcThreadAttribute(
                self.list,
                0,
                attribute as usize,
                values.as_ptr() as *const _,
                std::mem::size_of_val(values),
                null_mut(),
                null(),
            )
        } == 0
        {
            return Err(step_error(step));
        }
        Ok(())
    }
}

impl Drop for AttributeList {
    fn drop(&mut self) {
        // SAFETY: `self.list` was initialised successfully and is freed once.
        unsafe { DeleteProcThreadAttributeList(self.list) };
    }
}

/// Launch `program` into a new Job, unmanaged, with stdin already at EOF.
///
/// There is exactly one step that can start a process, and it is the last one
/// that can fail: once `CreateProcessW` returns success the tree exists, is in
/// its Job, and has its stdin closed. So every `Err` from here means nothing
/// is running.
pub fn launch(program: &Program<'_>) -> Result<Started, LaunchError> {
    launch_with_token(program, None)
}

/// A validated native write scope. Preparation can persist ACL entries and
/// Low labels on the granted directories; it never starts target code.
/// Keep this value through the caller's final authorization check and launch.
pub struct PreparedSandbox {
    token: crate::sandbox_token::Token,
    _roots: Vec<crate::sandbox_roots::Root>,
}

impl PreparedSandbox {
    /// Validate all paths and build the restricted token before touching ACLs.
    pub fn prepare(
        writable: &[std::path::PathBuf],
        protected: &[&Path],
    ) -> Result<Self, LaunchError> {
        let roots = crate::sandbox_roots::Root::prepare(writable, protected)?;
        let identities = roots.iter().map(|root| &root.sid).collect::<Vec<_>>();
        let token = crate::sandbox_token::Token::new(&identities)?;
        for root in &roots {
            crate::sandbox_acl::grant(root)?;
        }
        Ok(Self {
            token,
            _roots: roots,
        })
    }

    /// Start the target already restricted and in its existing Job boundary.
    /// There is no fallback to the caller's token.
    pub fn launch(self, program: &Program<'_>) -> Result<Started, LaunchError> {
        self.stage_command(program)?.start()
    }

    /// Stage an in-Job target without letting its initial thread run.
    pub fn stage_command(self, program: &Program<'_>) -> Result<PendingCommand, LaunchError> {
        let (started, initial_thread) = prepare_command(program, Some(&self.token), true)?;
        Ok(PendingCommand {
            started: Some(started),
            initial_thread,
            pinned_roots: self._roots,
        })
    }

    /// Start a pseudoconsole client under the same prepared write restriction.
    pub fn launch_terminal(
        self,
        program: &Program<'_>,
        cols: u16,
        rows: u16,
    ) -> Result<crate::conpty::Terminal, LaunchError> {
        crate::conpty::launch_with_token(program, cols, rows, Some(&self.token))
    }
}

/// Owns an in-Job command whose initial thread is still suspended. Failure to
/// complete the handoff reclaims the Job without running the command.
pub struct PendingCommand {
    started: Option<Started>,
    initial_thread: OwnedHandle,
    pinned_roots: Vec<crate::sandbox_roots::Root>,
}

/// The authenticated worker offers four handles and its staged child PID.
/// The broker treats these numbers as references into the worker's handle table.
pub(super) const COMMAND_OFFER_BYTES: usize = 36;

pub(super) fn copy_worker_handle(worker: &OwnedHandle, encoded: &[u8]) -> Result<OwnedHandle, LaunchError> {
    let invalid = || LaunchError::at("sandbox_worker_invalid_offered_handle", 0);
    let value = u64::from_le_bytes(encoded.try_into().unwrap());
    let value = usize::try_from(value).map_err(|_| invalid())?;
    if value == 0 || value > isize::MAX as usize {
        return Err(invalid());
    }
    let mut owned = null_mut();
    // SAFETY: the source process is live, and the kernel validates the offered handle.
    if unsafe {
        DuplicateHandle(
            worker.as_raw_handle(),
            value as HANDLE,
            GetCurrentProcess(),
            &mut owned,
            0,
            0,
            DUPLICATE_SAME_ACCESS,
        )
    } == 0
    {
        return Err(step_error("sandbox_worker_duplicate_command_handle"));
    }
    // SAFETY: the successful call moved one new, non-inheritable handle to this process.
    Ok(unsafe { OwnedHandle::from_raw_handle(owned) })
}

impl PendingCommand {
    pub(super) fn offer(&self) -> [u8; COMMAND_OFFER_BYTES] {
        let started = self.started.as_ref().unwrap();
        let handles = [
            started.tree.job.as_raw_handle(),
            started.tree.leader.as_raw_handle(),
            self.initial_thread.as_raw_handle(),
            started.output.stdout.as_raw_handle(),
        ];
        let mut offer = [0; COMMAND_OFFER_BYTES];
        for (destination, handle) in offer[..32].chunks_exact_mut(8).zip(handles) {
            destination.copy_from_slice(&(handle as usize as u64).to_le_bytes());
        }
        offer[32..].copy_from_slice(&started.tree.pid.to_le_bytes());
        offer
    }

    /// Release this side after the broker has duplicated all of the handles.
    pub(super) fn finish_transfer(mut self) {
        drop(self.started.take());
    }

    pub(super) fn receive_offer(
        worker: &OwnedHandle,
        offer: [u8; COMMAND_OFFER_BYTES],
    ) -> Result<Self, LaunchError> {
        let pid = u32::from_le_bytes(offer[32..].try_into().unwrap());
        let invalid = || LaunchError::at("sandbox_worker_invalid_command_offer", 0);
        if pid == 0 {
            return Err(invalid());
        }
        let mut handles = offer[..32].chunks_exact(8).map(|encoded| {
            copy_worker_handle(worker, encoded)
        });
        let job = handles.next().unwrap()?;
        let leader = handles.next().unwrap()?;
        let initial_thread = handles.next().unwrap()?;
        let stdout = handles.next().unwrap()?;
        let mut in_job = 0;
        // SAFETY: the calls validate the kernel object types and write only to in_job.
        if unsafe { GetProcessId(leader.as_raw_handle()) } != pid
            || unsafe { GetProcessIdOfThread(initial_thread.as_raw_handle()) } != pid
            || unsafe { IsProcessInJob(leader.as_raw_handle(), job.as_raw_handle(), &mut in_job) }
                == 0
            || in_job == 0
            || unsafe { GetFileType(stdout.as_raw_handle()) } != FILE_TYPE_PIPE
        {
            return Err(invalid());
        }
        Ok(Self {
            started: Some(Started {
                tree: Tree {
                    job,
                    leader,
                    pid,
                    enrolled: false,
                    restricted: true,
                    _account_worker_job: None,
                },
                output: Output {
                    stdout: File::from(stdout),
                },
            }),
            initial_thread,
            pinned_roots: Vec::new(),
        })
    }

    pub(super) fn retain_writable_roots(&mut self, roots: Vec<crate::sandbox_roots::Root>) {
        self.pinned_roots = roots;
    }

    pub(super) fn retain_account_worker_job(&mut self, job: OwnedHandle) {
        self.started.as_mut().unwrap().tree._account_worker_job = Some(job);
    }

    /// Release the initial thread after all authorization checks succeed.
    pub fn start(mut self) -> Result<Started, LaunchError> {
        if let Some(worker_job) = self.started.as_mut().unwrap().tree._account_worker_job.take() {
            // The launch worker has already exited. Its outer Job was a
            // pre-release guard. Remove its kill-on-close flag before resuming
            // the target, which retains its own Job for management.
            let limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            // SAFETY: the broker holds the original worker Job and a complete limits buffer.
            if unsafe { SetInformationJobObject(worker_job.as_raw_handle(), JobObjectExtendedLimitInformation,
                (&raw const limits).cast(), std::mem::size_of_val(&limits) as u32) } == 0 {
                return Err(step_error("sandbox_worker_release_launch_job"));
            }
        }
        // SAFETY: this is the live initial thread the launcher created suspended.
        let count = unsafe { ResumeThread(self.initial_thread.as_raw_handle()) };
        if count == u32::MAX {
            return Err(step_error("resume_restricted_process"));
        }
        if count != 1 {
            return Err(LaunchError::at("resume_restricted_process", count));
        }
        Ok(self.started.take().unwrap())
    }
}

impl Drop for PendingCommand {
    fn drop(&mut self) {
        if let Some(started) = &self.started {
            let _ = started.tree.terminate(Duration::from_secs(3));
        }
    }
}

fn launch_with_token(
    program: &Program<'_>,
    token: Option<&crate::sandbox_token::Token>,
) -> Result<Started, LaunchError> {
    prepare_command(program, token, false).map(|(started, _)| started)
}

pub(super) fn stage_account_command(
    program: &Program<'_>,
    roots: &[&crate::sandbox_token::Sid],
) -> Result<PendingCommand, LaunchError> {
    let token = crate::sandbox_token::Token::new(roots)?;
    let (started, initial_thread) = prepare_command(program, Some(&token), true)?;
    Ok(PendingCommand {
        started: Some(started),
        initial_thread,
        pinned_roots: Vec::new(),
    })
}

fn prepare_command(
    program: &Program<'_>,
    token: Option<&crate::sandbox_token::Token>,
    suspended: bool,
) -> Result<(Started, OwnedHandle), LaunchError> {
    program.validate()?;
    // For stdin the child reads and the parent writes; for output the child
    // writes and the parent reads. Each constructor names the ends by role.
    let Pipe {
        parent: stdin_parent,
        child: child_stdin,
    } = Pipe::for_stdin()?;
    let Pipe {
        parent: stdout_parent,
        child: stdout_child,
    } = Pipe::for_output()?;
    make_inheritable(&child_stdin)?;
    make_inheritable(&stdout_child)?;
    // Exactly two handles are inheritable and named. The child's stderr is its
    // stdout handle, so no third pipe exists to be inherited or to fill up.
    let handles: [HANDLE; 2] = [
        child_stdin.as_raw_handle() as HANDLE,
        stdout_child.as_raw_handle() as HANDLE,
    ];

    let job = create_job()?;
    let (leader, thread, pid) =
        create_in_job(program, &handles, handles[1], &job, token, suspended)?;

    // The child now holds its own copies. The parent's copies of the child's
    // ends must go, or the pipes would never report EOF. And the parent's
    // write end of stdin goes too: that is what gives a non-interactive
    // command EOF on stdin (DV-11), here rather than wherever the caller
    // remembers to do it.
    drop(child_stdin);
    drop(stdout_child);
    drop(stdin_parent);

    Ok((
        Started {
            tree: Tree {
                job,
                leader,
                pid,
                enrolled: false,
                restricted: token.is_some(),
                _account_worker_job: None,
            },
            output: Output {
                stdout: File::from(stdout_parent),
            },
        },
        thread,
    ))
}

/// Launch `program` into a new Job, unmanaged, with **both** standard pipes
/// left open for the caller: `stdin` for the caller to write, `stdout` (which
/// also carries the child's stderr) for the caller to read.
///
/// This is the start a long-lived protocol peer needs — a child the caller
/// talks to over newline-delimited frames, not a command whose output is
/// drained once. It is the same launch as [`launch`] in every guarantee that
/// matters for ownership: validated before anything is created, created
/// already inside its Job, exactly two handles inherited, the Job held by the
/// returned `Tree`, and termination reaching the whole tree. The one thing it
/// does not do is close the parent's write end of stdin. So the caller owns
/// one more fact than with [`launch`]:
///
/// * **The child's stdin reaches EOF only when the caller closes it.** A
///   child that reads stdin waits until [`Stdio::close_stdin`] is called (or
///   the `Stdio` is dropped). That is the point: a peer is told "no more
///   input" by its driver, not by the launcher.
///
/// Reads are bounded by the caller through [`Stdio::readable`] and
/// [`Stdio::read_ready`], which never block. **Writes are not bounded here**:
/// a Windows anonymous pipe has no query for free buffer space, so
/// `Stdio::stdin` is an ordinary blocking `File`. A caller that must not
/// block on a write gives it its own thread, exactly as the POSIX owner does.
///
/// A caller whose output stream must carry nothing but frames — a protocol
/// peer whose stderr would otherwise mix into them — wants
/// [`launch_with_stdio_stderr_discarded`] instead.
pub fn launch_with_stdio(program: &Program<'_>) -> Result<StartedStdio, LaunchError> {
    launch_with_stdio_stderr(program, false)
}

/// The same launch as [`launch_with_stdio`], with the child's **stderr sent
/// to the null device** instead of being merged into its stdout.
///
/// This is the start a strict protocol peer needs. The Device's STDIO MCP
/// owner reads one JSON-RPC frame per line from the child's stdout and
/// validates every line; a single diagnostic the child writes to stderr
/// would, merged, be read as a malformed frame and end the session. Discarded,
/// nothing the child writes to stderr reaches the caller — which is also
/// what the POSIX owner does for its STDIO peers (`Stdio::null()`).
///
/// Every ownership guarantee of [`launch_with_stdio`] holds unchanged. The
/// one difference in what is inherited: the child receives one further
/// handle, the null device, as its stderr. It is write-only, and it is named
/// in the same handle allowlist as the child's stdin and stdout, so it is
/// the only addition and the Job, process and parent pipe ends remain
/// uninherited.
pub fn launch_with_stdio_stderr_discarded(
    program: &Program<'_>,
) -> Result<StartedStdio, LaunchError> {
    launch_with_stdio_stderr(program, true)
}

/// One `CreateProcessW` path for both bidirectional launches; `discard` says
/// where the child's stderr goes.
fn launch_with_stdio_stderr(
    program: &Program<'_>,
    discard: bool,
) -> Result<StartedStdio, LaunchError> {
    program.validate()?;
    let Pipe {
        parent: stdin_parent,
        child: child_stdin,
    } = Pipe::for_stdin()?;
    let Pipe {
        parent: stdout_parent,
        child: stdout_child,
    } = Pipe::for_output()?;
    make_inheritable(&child_stdin)?;
    make_inheritable(&stdout_child)?;
    // The null device for a discarded stderr. It is opened here, before the
    // process exists, and made inheritable so the child can receive it; it
    // is dropped here as soon as `CreateProcessW` returns, because the child
    // then holds its own copy and no parent end of it should remain.
    let null = if discard {
        Some(open_null_device()?)
    } else {
        None
    };
    if let Some(null) = &null {
        make_inheritable(null)?;
    }
    // Exactly the handles the child may inherit, and no others. With a
    // merged stderr the list is the same two as `launch`; with a discarded
    // one it is those two plus the null device, which becomes the child's
    // stderr.
    let mut handles: Vec<HANDLE> = vec![
        child_stdin.as_raw_handle() as HANDLE,
        stdout_child.as_raw_handle() as HANDLE,
    ];
    let child_stderr = match &null {
        Some(null) => {
            let handle = null.as_raw_handle() as HANDLE;
            handles.push(handle);
            handle
        }
        None => handles[1],
    };
    let job = create_job()?;
    let (leader, thread, pid) = create_in_job(program, &handles, child_stderr, &job, None, false)?;
    drop(thread);
    // The child holds its own copies of its ends. The parent's copies of
    // those ends must go, or the pipes would never report EOF. The parent's
    // *write* end of stdin is kept: it is the caller's to close.
    drop(child_stdin);
    drop(stdout_child);
    drop(null);
    Ok(StartedStdio {
        tree: Tree {
            job,
            leader,
            pid,
            enrolled: false,
            restricted: false,
            _account_worker_job: None,
        },
        io: Stdio {
            stdin: Some(File::from(stdin_parent)),
            stdout: File::from(stdout_parent),
        },
    })
}

/// The parent's handle to the null device, for a child's discarded stderr.
///
/// Write access only: a child's stderr is write-only, and a handle that could
/// read the null device would be one more right than the launch needs to
/// hand over. The caller makes it inheritable and drops it right after the
/// process is created.
fn open_null_device() -> Result<OwnedHandle, LaunchError> {
    use windows_sys::Win32::Foundation::GENERIC_WRITE;
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
    };
    // `\\.\NUL` rather than `NUL`: the dotted form is the device-namespace
    // path and cannot be resolved relative to the working directory, so a
    // directory that happens to contain an entry named `NUL` cannot capture
    // the child's stderr. The string is NUL-terminated for `CreateFileW`.
    let path: Vec<u16> = "\\\\.\\NUL".encode_utf16().chain(Some(0)).collect();
    // SAFETY: `path` is a valid NUL-terminated wide string; a null security
    // descriptor is allowed; no template file; the return value is checked
    // for `INVALID_HANDLE_VALUE` before it is owned.
    let raw = unsafe {
        CreateFileW(
            path.as_ptr(),
            GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            null(),
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(step_error("open_null_device"));
    }
    // SAFETY: `CreateFileW` succeeded, so it returned a valid handle that
    // this caller alone owns.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw as _) })
}

/// The one `CreateProcessW` in this module. Every launch reaches it with the
/// handles the child may inherit and the Job it is created into; everything
/// that differs between the launches is what the caller puts in `handles`
/// and which of them is named as the child's stderr.
///
/// `handles` is the complete inheritance list: the child's stdin at index 0
/// and its stdout at index 1, in that order, followed by any further handle
/// the launch admits (today only the null device). `stderr` is the handle the
/// child's stderr is set to; it must be one of `handles`, or the child would
/// receive a handle it was not granted.
///
/// On `Err` nothing is running. On `Ok` the caller owns the process and
/// initial thread handles, with execution suspended when requested.
fn create_in_job(
    program: &Program<'_>,
    handles: &[HANDLE],
    stderr: HANDLE,
    job: &OwnedHandle,
    token: Option<&crate::sandbox_token::Token>,
    suspended: bool,
) -> Result<(OwnedHandle, OwnedHandle, u32), LaunchError> {
    debug_assert!(
        handles.len() >= 2 && handles.contains(&stderr),
        "the child's stdin and stdout are inherited, and stderr is one of the inherited handles"
    );
    let attributes = AttributeList::new()?;
    attributes.add(
        PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
        handles,
        "set_handle_list",
    )?;
    // One Job handle: the child is created inside this Job.
    let jobs: [HANDLE; 1] = [job.as_raw_handle() as HANDLE];
    attributes.add(PROC_THREAD_ATTRIBUTE_JOB_LIST, &jobs, "set_job_list")?;

    let mut command_line = program.command_line();
    let environment = program.environment_block();
    let directory: Vec<u16> = program
        .directory
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect();
    let application: Vec<u16> = program
        .program
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect();

    let startup = STARTUPINFOEXW {
        StartupInfo: STARTUPINFOW {
            cb: std::mem::size_of::<STARTUPINFOEXW>() as u32,
            dwFlags: STARTF_USESTDHANDLES
                | if token.is_some() {
                    STARTF_USESHOWWINDOW
                } else {
                    0
                },
            hStdInput: handles[0],
            hStdOutput: handles[1],
            hStdError: stderr,
            ..Default::default()
        },
        lpAttributeList: attributes.list,
    };
    let mut information = PROCESS_INFORMATION::default();
    let flags = CREATE_NO_WINDOW | CREATE_UNICODE_ENVIRONMENT | EXTENDED_STARTUPINFO_PRESENT
        | if suspended { CREATE_SUSPENDED } else { 0 };

    // SAFETY: every pointer is valid for the whole call; the attribute list
    // is live; `command_line` is a writable NUL-terminated buffer; the
    // environment block is double-NUL-terminated with sorted uppercase names.
    let created = unsafe {
        if let Some(token) = token {
            CreateProcessAsUserW(
                token.raw(),
                application.as_ptr(),
                command_line.as_mut_ptr(),
                null(),
                null(),
                1,
                // The host kernel aborts restricted console initialization with CREATE_NO_WINDOW.
                // STARTF_USESHOWWINDOW with SW_HIDE keeps the console hidden instead.
                flags & !CREATE_NO_WINDOW,
                environment.as_ptr().cast(),
                directory.as_ptr(),
                &startup.StartupInfo,
                &mut information,
            )
        } else {
            CreateProcessW(
                application.as_ptr(),
                command_line.as_mut_ptr(),
                null(),
                null(),
                1,
                flags,
                environment.as_ptr() as *const _,
                directory.as_ptr(),
                &startup.StartupInfo,
                &mut information,
            )
        }
    };
    if created == 0 {
        return Err(step_error(if token.is_some() {
            "create_restricted_process"
        } else {
            "create_process"
        }));
    }
    // From here nothing fails. The handles `CreateProcessW` returned belong to
    // this caller alone.
    // SAFETY: the call succeeded, so both are valid handles nobody else owns.
    let (leader, thread) = unsafe {
        (
            OwnedHandle::from_raw_handle(information.hProcess as _),
            OwnedHandle::from_raw_handle(information.hThread as _),
        )
    };
    let pid = information.dwProcessId;
    Ok((leader, thread, pid))
}

/// Create the Job. No limits are set: in particular nothing kills the tree
/// when the handle closes, until `enroll` is called.
///
/// Shared by the pipe-only `launch` here and the pseudoconsole `launch` in
/// `conpty`: one Job owner, two ways to create a process already inside it.
pub(crate) fn create_job() -> Result<OwnedHandle, LaunchError> {
    // SAFETY: a null security descriptor and a null name are both allowed.
    let raw = unsafe { CreateJobObjectW(null(), null()) };
    if raw.is_null() || raw == INVALID_HANDLE_VALUE {
        return Err(step_error("create_job"));
    }
    // SAFETY: `CreateJobObjectW` returned a valid handle owned by this caller.
    let job = unsafe { OwnedHandle::from_raw_handle(raw as _) };
    Ok(job)
}

impl Tree {
    #[cfg(test)]
    pub(super) fn duplicate_for_worker_handoff(&self) -> Result<OwnedHandle, LaunchError> {
        self.leader.try_clone().map_err(|error| LaunchError::at(
            "sandbox_worker_test_duplicate_process_handle", error.raw_os_error().unwrap_or_default() as u32,
        ))
    }

    /// The leader's process ID, for reporting only. It confers no authority.
    #[cfg(test)]
    pub(super) fn duplicate_worker_job(&self) -> std::io::Result<OwnedHandle> {
        self.job.try_clone()
    }

    /// The leader's process ID, for reporting only. It confers no authority.
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// Whether this tree is reclaimed when the last Job handle closes.
    pub fn is_enrolled(&self) -> bool {
        self.enrolled
    }

    /// Make this tree the Device's to reclaim: closing the last Job handle
    /// will then kill every process in the Job.
    ///
    /// This is the step that turns a foreground command into a managed
    /// background one, and it is taken only when that really happens. It
    /// works on the same process; nothing is restarted and no authority is
    /// rebuilt from a PID. Calling it again on an enrolled tree does nothing.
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
            return Err(Unconfirmed::CallFailed {
                step: "set_kill_on_close",
                code: last_error(),
            });
        }
        self.enrolled = true;
        Ok(())
    }

    /// Whether the leader has exited. Does not wait.
    pub fn leader_exited(&self) -> bool {
        // SAFETY: `self.leader` is a live handle owned by `self`.
        let state = unsafe { WaitForSingleObject(self.leader.as_raw_handle() as HANDLE, 0) };
        state == WAIT_OBJECT_0
    }

    /// The leader's exit code, or `None` while it is still running.
    pub fn exit_code(&self) -> Option<u32> {
        if !self.leader_exited() {
            return None;
        }
        let mut code: u32 = 0;
        // SAFETY: `self.leader` is a live process handle with
        // PROCESS_QUERY_LIMITED_INFORMATION; `code` is a valid out-pointer.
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
            return Err(Unconfirmed::CallFailed {
                step: "query_job",
                code: last_error(),
            });
        }
        Ok(accounting.ActiveProcesses)
    }

    /// A sandboxed launch retains the Job while any restricted descendant
    /// is alive. Bare launches retain their existing leader-based lifetime.
    pub fn requires_tree_completion(&self) -> bool {
        self.restricted
    }

    /// Whether the whole tree is gone: the leader has exited and the Job holds
    /// no process. False while any of that is still unobserved.
    pub fn tree_gone(&self) -> Result<bool, Unconfirmed> {
        Ok(self.leader_exited() && self.active()? == 0)
    }

    /// Terminate the whole tree and wait until it is gone.
    ///
    /// `TerminateJobObject` is addressed to the Job, so every process in it is
    /// told to exit, including descendants the leader started. This then waits
    /// until `tree_gone` holds. If `limit` passes first the tree may still be
    /// running, and the error says so: it is never reported as reclaimed.
    pub fn terminate(&self, limit: Duration) -> Result<(), Unconfirmed> {
        // SAFETY: `self.job` is a live Job handle.
        if unsafe { TerminateJobObject(self.job.as_raw_handle() as HANDLE, 1) } == 0 {
            return Err(Unconfirmed::CallFailed {
                step: "terminate_job",
                code: last_error(),
            });
        }
        let deadline = Instant::now() + limit;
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

impl Read for Output {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.stdout.read(buf)
    }
}

/// Compute the command line `launch` would pass, without launching anything.
/// Tests use it to check the quoting rule on its own.
pub fn command_line_for(arguments: &[String]) -> String {
    let mut line = String::new();
    for (index, argument) in arguments.iter().enumerate() {
        if index > 0 {
            line.push(' ');
        }
        line.push_str(&quote(argument));
    }
    line
}

/// Whether a process is still running, asked of a handle this module holds.
///
/// A PID can be reused; a handle cannot. The tests keep a duplicate of the
/// leader's handle through this type, so "is it gone" is answered from the
/// same object the `Tree` terminates, not from a process-table string match.
pub struct LeaderView {
    handle: OwnedHandle,
}

impl Tree {
    /// A second handle to the same leader process, for a test that drops the
    /// `Tree` and still needs to ask whether the process is alive. It confers
    /// no right to terminate: only `WaitForSingleObject` is ever called on it.
    pub fn leader_view(&self) -> Result<LeaderView, Unconfirmed> {
        let mut duplicate: HANDLE = null_mut();
        // SAFETY: `self.leader` is a live process handle; the current-process
        // pseudo-handle is valid; `duplicate` is a valid out-pointer. Only
        // SYNCHRONIZE is requested, so the copy cannot terminate anything.
        let ok = unsafe {
            windows_sys::Win32::Foundation::DuplicateHandle(
                windows_sys::Win32::System::Threading::GetCurrentProcess(),
                self.leader.as_raw_handle() as HANDLE,
                windows_sys::Win32::System::Threading::GetCurrentProcess(),
                &mut duplicate,
                windows_sys::Win32::System::Threading::PROCESS_SYNCHRONIZE,
                0,
                0,
            )
        };
        if ok == 0 {
            return Err(Unconfirmed::CallFailed {
                step: "duplicate_leader",
                code: last_error(),
            });
        }
        // SAFETY: `DuplicateHandle` succeeded and returned a valid handle.
        let handle = unsafe { OwnedHandle::from_raw_handle(duplicate as _) };
        Ok(LeaderView { handle })
    }
}

impl LeaderView {
    /// Whether the process has exited. Does not wait.
    pub fn exited(&self) -> bool {
        // SAFETY: `self.handle` is a live handle owned by `self`.
        let state = unsafe { WaitForSingleObject(self.handle.as_raw_handle() as HANDLE, 0) };
        state == WAIT_OBJECT_0
    }
}

/// A second handle to the leader that can terminate it. Handed out only for
/// test cleanup, after a test has dropped its `Tree` on purpose and so has no
/// other way to stop the process it started. The Device itself never drops a
/// `Tree` and then reaches for the process by another route: it stops a tree
/// through the `Tree` it holds, or not at all.
///
/// It exists only under `test` or the `test-cleanup` feature. As a `pub` item
/// of a standalone crate it would be a second route to terminate that does
/// not go through the `Tree`, which is exactly what "owning the value is
/// owning the right to terminate" rules out; so a production build does not
/// compile it at all. The on-host integration tests opt in explicitly.
#[cfg(any(test, feature = "test-cleanup"))]
pub struct LeaderControl {
    handle: OwnedHandle,
}

#[cfg(any(test, feature = "test-cleanup"))]
impl Tree {
    /// A terminate-capable handle to the same leader process, for test
    /// cleanup. This is a handle to the process object, not a PID, so it
    /// cannot come to name a different process.
    pub fn leader_control(&self) -> Result<LeaderControl, Unconfirmed> {
        let mut duplicate: HANDLE = null_mut();
        // SAFETY: `self.leader` is a live process handle; the current-process
        // pseudo-handle is valid; `duplicate` is a valid out-pointer.
        let ok = unsafe {
            windows_sys::Win32::Foundation::DuplicateHandle(
                windows_sys::Win32::System::Threading::GetCurrentProcess(),
                self.leader.as_raw_handle() as HANDLE,
                windows_sys::Win32::System::Threading::GetCurrentProcess(),
                &mut duplicate,
                windows_sys::Win32::System::Threading::PROCESS_TERMINATE,
                0,
                0,
            )
        };
        if ok == 0 {
            return Err(Unconfirmed::CallFailed {
                step: "duplicate_leader",
                code: last_error(),
            });
        }
        // SAFETY: `DuplicateHandle` succeeded and returned a valid handle.
        let handle = unsafe { OwnedHandle::from_raw_handle(duplicate as _) };
        Ok(LeaderControl { handle })
    }
}

#[cfg(any(test, feature = "test-cleanup"))]
impl LeaderControl {
    /// Terminate the leader and wait until it is gone. One process only: this
    /// has no Job, so it is not a tree kill and is never used in place of
    /// `Tree::terminate`.
    pub fn terminate_and_wait(&self, limit: Duration) -> Result<(), Unconfirmed> {
        // SAFETY: `self.handle` was duplicated with PROCESS_TERMINATE.
        let ok = unsafe {
            windows_sys::Win32::System::Threading::TerminateProcess(
                self.handle.as_raw_handle() as HANDLE,
                1,
            )
        };
        if ok == 0 {
            let code = last_error();
            // Already gone is the one acceptable failure.
            if code != windows_sys::Win32::Foundation::ERROR_PROCESS_ABORTED {
                return Err(Unconfirmed::CallFailed {
                    step: "terminate_leader",
                    code,
                });
            }
        }
        let deadline = Instant::now() + limit;
        // SAFETY: `self.handle` is a live handle with SYNCHRONIZE implied by
        // PROCESS_TERMINATE's duplication; waiting with a timeout is bounded.
        loop {
            let state = unsafe { WaitForSingleObject(self.handle.as_raw_handle() as HANDLE, 0) };
            if state == WAIT_OBJECT_0 {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Unconfirmed::TimedOut);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

#[cfg(test)]
mod staged_command_tests {
    use super::*;

    #[test]
    fn dropping_a_staged_command_reclaims_it_before_its_first_instruction() {
        let system = std::env::var_os("SystemRoot").unwrap();
        let directory = std::path::PathBuf::from(&system).join("System32");
        let program = directory.join("cmd.exe");
        let command = Program {
            program: &program,
            directory: &directory,
            arguments: vec![program.to_string_lossy().into_owned(), "/d".into(), "/c".into(), "echo launched".into()],
            environment: vec![("SYSTEMROOT".into(), system.into_string().unwrap())],
        };
        let pending = PreparedSandbox::prepare(&[], &[]).unwrap().stage_command(&command).unwrap();
        let staged = pending.started.as_ref().unwrap();
        let view = staged.tree.leader_view().unwrap();
        assert_eq!(staged.tree.active().unwrap(), 1);
        assert!(!view.exited());
        let mut output = staged.output.stdout.try_clone().unwrap();
        drop(pending);
        assert!(view.exited());
        let mut bytes = Vec::new();
        output.read_to_end(&mut bytes).unwrap();
        assert!(bytes.is_empty(), "the staged process produced output before start");
    }
}
