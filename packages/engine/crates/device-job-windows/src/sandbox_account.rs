//! Provision the Windows identity used for dedicated sandbox execution.

#![allow(unsafe_code)]

use std::{
    ffi::OsString,
    io::Read,
    mem::size_of,
    os::windows::{
        ffi::{OsStrExt, OsStringExt},
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::{Path, PathBuf},
    ptr::{null, null_mut},
    time::{Duration, Instant},
};

use sha2::{Digest, Sha256};
use windows_sys::Win32::{
    Foundation::{ERROR_ACCESS_DENIED, WAIT_ABANDONED, WAIT_OBJECT_0, WAIT_TIMEOUT},
    NetworkManagement::NetManagement::{
        NERR_UserNotFound as NERR_USER_NOT_FOUND, NetApiBufferFree, NetUserAdd, NetUserGetInfo,
        UF_ACCOUNTDISABLE, UF_DONT_EXPIRE_PASSWD, UF_LOCKOUT, UF_NORMAL_ACCOUNT, UF_SCRIPT,
        USER_INFO_1, USER_INFO_23, USER_PRIV_USER,
    },
    Security::{
        Authorization::ConvertSidToStringSidW,
        CheckTokenMembership,
        Cryptography::{BCRYPT_USE_SYSTEM_PREFERRED_RNG, BCryptGenRandom},
        EqualSid, GetLengthSid, LOGON32_LOGON_INTERACTIVE, LOGON32_PROVIDER_DEFAULT, LogonUserW,
        PSID, SID_AND_ATTRIBUTES, TOKEN_GROUPS, TOKEN_QUERY, TOKEN_USER, TokenGroups, TokenUser,
    },
    System::{
        JobObjects::{
            AssignProcessToJobObject, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
            SetInformationJobObject,
        },
        SystemInformation::GetSystemDirectoryW,
        Threading::{
            CREATE_NO_WINDOW, CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT, CreateMutexW,
            CreateProcessWithLogonW, GetCurrentProcess, GetExitCodeProcess, LOGON_WITH_PROFILE,
            OpenProcessToken, PROCESS_INFORMATION, ReleaseMutex, ResumeThread, STARTUPINFOW,
            TerminateProcess, WaitForSingleObject,
        },
    },
};
use zeroize::Zeroizing;

use crate::{
    conpty::{PendingTerminal, stage_account_terminal},
    job::{
        LaunchError, PendingCommand, PreparedSandbox, Program, Started, command_line_for,
        create_job, last_error,
    },
    sandbox_account_secret, sandbox_acl,
    sandbox_roots::{MAX_ROOTS, Root, parse_root_sid, prepare_navigation, worker_can_enter},
    sandbox_token::{Local, Sid, query},
    sandbox_worker_pipe,
};

const LOCK_PREFIX: &str = r"Global\Anywhere.WindowsSandbox.LocalAccount.v2.";
const ADMINISTRATORS: &str = "S-1-5-32-544";
const PASSWORD_PREFIX: &[u8] = b"Az0!";
const RANDOM_BYTES: usize = 32;
pub(super) const PASSWORD_BYTES: usize = RANDOM_BYTES * 2 + PASSWORD_PREFIX.len();
const MARKER_PREFIX: &str = "anywhere-sandbox v2 ";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Unprovisioned,
    Ready,
}

/// Derive the local SAM name from the Device owner's Windows SID, which is
/// stable across account renames, logon sessions and same-user elevation.
pub fn account_name() -> Result<String, LaunchError> {
    with_current_user_sid(|sid| {
        // SAFETY: Windows supplies a valid SID held by the queried token buffer.
        let bytes =
            unsafe { std::slice::from_raw_parts(sid.cast::<u8>(), GetLengthSid(sid) as usize) };
        Ok(name_for_sid(bytes))
    })
}

pub(super) fn current_user_sid_text() -> Result<String, LaunchError> {
    with_current_user_sid(sid_text)
}

fn with_current_user_sid<T>(
    f: impl FnOnce(PSID) -> Result<T, LaunchError>,
) -> Result<T, LaunchError> {
    let mut token = null_mut();
    // SAFETY: GetCurrentProcess returns a valid pseudohandle and token is writable.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(LaunchError::at("sandbox_account_owner_token", last_error()));
    }
    // SAFETY: the successful call returned an owned token handle.
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    let buffer = query(token.as_raw_handle(), TokenUser)?;
    // SAFETY: query supplies a TOKEN_USER with a live SID within its buffer.
    let user = unsafe { &*buffer.as_ptr().cast::<TOKEN_USER>() };
    if user.User.Sid.is_null() {
        return Err(LaunchError::at("sandbox_account_owner_sid", 0));
    }
    f(user.User.Sid)
}

pub(super) fn sid_text(sid: PSID) -> Result<String, LaunchError> {
    if sid.is_null() {
        return Err(identity_mismatch());
    }
    let mut raw = null_mut();
    // SAFETY: the caller holds the Windows SID live and raw is a writable out-pointer.
    if unsafe { ConvertSidToStringSidW(sid, &mut raw) } == 0 {
        return Err(LaunchError::at("sandbox_account_format_sid", last_error()));
    }
    let _allocation = Local::new(raw.cast());
    // SAFETY: Windows returned a valid NUL-terminated SID string.
    let units: Vec<_> = unsafe {
        (0..)
            .map(|n| *raw.add(n))
            .take_while(|unit| *unit != 0)
            .collect()
    };
    String::from_utf16(&units).map_err(|_| LaunchError::at("sandbox_account_format_sid", 0))
}

pub(super) fn name_for_sid(sid: &[u8]) -> String {
    let digest = Sha256::digest(sid);
    // Local SAM names have a 20-character limit. The independent credential
    // and ownership marker reject any name collision in this 52-bit namespace.
    let suffix = u64::from_be_bytes(digest[..8].try_into().unwrap()) >> 12;
    format!("aw-sbx-{suffix:013x}")
}

pub fn status() -> Result<Status, LaunchError> {
    status_for(&account_name()?)
}

/// A present account needs the invoking user's matching ownership marker,
/// password and ordinary token.
fn status_for(name: &str) -> Result<Status, LaunchError> {
    let pinned = sandbox_account_secret::read_account_sid()?;
    let account = local_account(name)?;
    match (account, pinned) {
        (None, None) => Ok(Status::Unprovisioned),
        (None, Some(_)) => Err(identity_mismatch()),
        (Some(account), None) => {
            // The installer may have been interrupted after creating the account.
            let password = read_password()?.ok_or_else(name_in_use)?;
            account.verify_marker(&password)?;
            Ok(Status::Unprovisioned)
        }
        (Some(account), Some(pinned)) => {
            account.verify_pin(&pinned)?;
            let password = read_password()?.ok_or_else(name_in_use)?;
            account.verify(name, &password)?;
            Ok(Status::Ready)
        }
    }
}

/// Run in the trusted installation context of the Device's owner. A repeated
/// initialization verifies the existing account. An unrelated account is left
/// alone if its name collides with the derived name.
/// Initialize for the unelevated caller, including over-the-shoulder UAC.
pub fn initialize_interactive() -> Result<Status, LaunchError> {
    let name = account_name()?;
    if status_for(&name)? == Status::Ready {
        return Ok(Status::Ready);
    }
    if require_admin().is_ok() {
        return initialize();
    }
    let _guard = ProvisionLock::acquire(&name)?;
    if status_for(&name)? == Status::Ready {
        return Ok(Status::Ready);
    }
    // The credential is scoped to the unelevated user. UAC cancellation leaves
    // an unmodified account database and can be retried with the same secret.
    let password = match read_password()? {
        Some(password) => password,
        None => generate_password()?,
    };
    crate::sandbox_provision::run_elevated(&password, || {
        if read_password()?.is_none() {
            sandbox_account_secret::write(&password)?;
        }
        Ok(())
    })?;
    let account = local_account(&name)?
        .ok_or_else(|| LaunchError::at("sandbox_account_verify_creation", 0))?;
    finish_provisioning(&name, &account, &password)
}

#[doc(hidden)]
pub fn elevated_provision_worker(
    key: &str,
    owner_sid: &str,
    broker_pid: u32,
) -> Result<(), LaunchError> {
    crate::sandbox_provision::serve_elevated(key, owner_sid, broker_pid)
}

pub fn initialize() -> Result<Status, LaunchError> {
    let name = account_name()?;
    if status_for(&name)? == Status::Ready {
        return Ok(Status::Ready);
    }
    require_admin()?;
    let _guard = ProvisionLock::acquire(&name)?;
    if status_for(&name)? == Status::Ready {
        return Ok(Status::Ready);
    }

    // The user's credential slot is saved before the OS account is created.
    // A stopped installer can retry with the same password and ownership marker.
    let password = match read_password()? {
        Some(password) => password,
        None => {
            let password = generate_password()?;
            sandbox_account_secret::write(&password)?;
            password
        }
    };
    if let Some(account) = local_account(&name)? {
        // Complete a prior interrupted initialization only after validating
        // the marker, credential and ordinary Windows token against the SAM.
        return finish_provisioning(&name, &account, &password);
    }
    create_or_verify(&name, &password)?;
    let account = local_account(&name)?
        .ok_or_else(|| LaunchError::at("sandbox_account_verify_creation", 0))?;
    finish_provisioning(&name, &account, &password)
}

pub(super) fn create_or_verify(name: &str, password: &[u8]) -> Result<(), LaunchError> {
    require_admin()?;
    if !valid_password(password) {
        return Err(LaunchError::at("sandbox_account_credential_format", 0));
    }
    if let Some(account) = local_account(name)? {
        return account.verify(name, password);
    }
    let mut name_wide = wide(name);
    let mut password_wide = wide_password(&password);
    let mut comment = wide(&ownership_marker(&password));
    let info = USER_INFO_1 {
        usri1_name: name_wide.as_mut_ptr(),
        usri1_password: password_wide.as_mut_ptr(),
        usri1_priv: USER_PRIV_USER,
        usri1_comment: comment.as_mut_ptr(),
        usri1_flags: UF_SCRIPT | UF_NORMAL_ACCOUNT | UF_DONT_EXPIRE_PASSWD,
        ..Default::default()
    };
    // SAFETY: every referenced field stays live and terminated during this level-1 local SAM call.
    let result = unsafe { NetUserAdd(null(), 1, (&raw const info).cast(), null_mut()) };
    if result != 0 {
        return Err(LaunchError::at("sandbox_account_create", result));
    }
    let account = local_account(name)?
        .ok_or_else(|| LaunchError::at("sandbox_account_verify_creation", 0))?;
    account.verify(name, password)
}

fn finish_provisioning(
    name: &str,
    account: &Account,
    password: &[u8],
) -> Result<Status, LaunchError> {
    account.verify(name, password)?;
    sandbox_account_secret::publish_account_sid(account.sid_bytes()?)?;
    Ok(Status::Ready)
}

/// Start the installed Device worker under the managed account. Verify its
/// token while suspended and require an authenticated native launch probe.
pub fn probe_launch() -> Result<Status, LaunchError> {
    let account = configured_account()?
        .ok_or_else(|| LaunchError::at("sandbox_account_not_provisioned", 0))?;
    let request = probe_command_request()?;
    let command = stage_worker_command(&account, &request, "__worker-probe")?;
    verify_probe_command(command.start()?)?;
    Ok(Status::Ready)
}

struct ConfiguredAccount {
    name: String,
    account: Account,
    password: Zeroizing<Vec<u8>>,
    token: OwnedHandle,
}

fn configured_account() -> Result<Option<ConfiguredAccount>, LaunchError> {
    let Some(pinned) = sandbox_account_secret::read_account_sid()? else {
        if read_password()?.is_some() {
            return Err(LaunchError::at(
                "sandbox_account_provisioning_incomplete",
                0,
            ));
        }
        return Ok(None);
    };
    let name = account_name()?;
    let account = local_account(&name)?.ok_or_else(identity_mismatch)?;
    account.verify_pin(&pinned)?;
    let password = read_password()?.ok_or_else(name_in_use)?;
    let token = account.verified_logon(&name, &password)?;
    Ok(Some(ConfiguredAccount {
        name,
        account,
        password,
        token,
    }))
}

/// Prepare a command under the current Windows user's provisioned sandbox account.
/// Once configured, a sandbox-account failure is returned to the caller.
pub fn stage_configured_command(
    program: &Program<'_>,
    writable: &[PathBuf],
    protected: &[&Path],
) -> Result<Option<PendingCommand>, LaunchError> {
    let Some(account) = configured_account()? else {
        return Ok(None);
    };
    let worker = Sid::parse(&account.account.sid_text()?)?;
    let (request, roots) =
        prepare_scoped_program(program, writable, protected, &worker, Some(&account.token))?;
    let request = request.encode()?;
    let mut command = stage_worker_command(&account, &request, "__worker-command")?;
    command.retain_writable_roots(roots);
    Ok(Some(command))
}

#[cfg(test)]
pub(super) fn prepare_scoped_request(
    program: &Program<'_>,
    writable: &[PathBuf],
    protected: &[&Path],
    worker: &Sid,
) -> Result<(Vec<u8>, Vec<Root>), LaunchError> {
    let (request, roots) = prepare_scoped_program(program, writable, protected, worker, None)?;
    Ok((request.encode()?, roots))
}

fn prepare_scoped_program(
    program: &Program<'_>,
    writable: &[PathBuf],
    protected: &[&Path],
    worker: &Sid,
    logon: Option<&OwnedHandle>,
) -> Result<(WorkerProgram, Vec<Root>), LaunchError> {
    let mut roots = Root::prepare(writable, protected)?;
    let directory = match logon {
        Some(token) if !worker_can_enter(program.directory, token)? => Some(
            Root::prepare_working_directory(program.directory, protected)?,
        ),
        _ => None,
    };
    let navigation = match logon {
        Some(token) => prepare_navigation(program.directory, token)?,
        None => Vec::new(),
    };
    let request = WorkerProgram::new(
        program,
        roots.iter().map(|root| root.sid_text.clone()).collect(),
    )?;
    for ancestor in &navigation {
        sandbox_acl::grant_navigation(ancestor, worker)?;
    }
    for root in &roots {
        sandbox_acl::grant_with_account(root, Some(worker))?;
    }
    if let Some(directory) = directory {
        let mut already_writable = false;
        for root in &roots {
            if root.covers(&directory)? {
                already_writable = true;
                break;
            }
        }
        if !already_writable {
            sandbox_acl::grant_working_directory(&directory, worker)?;
        }
        // The directory pin protects the launch. Its SID was never added to
        // the encoded writable set.
        roots.push(directory);
    }
    Ok((request, roots))
}

/// Start an account worker and stage its PTY before releasing the client.
pub fn stage_configured_terminal(
    program: &Program<'_>,
    writable: &[PathBuf],
    protected: &[&Path],
    cols: u16,
    rows: u16,
) -> Result<Option<PendingTerminal>, LaunchError> {
    let Some(account) = configured_account()? else {
        return Ok(None);
    };
    let sid = Sid::parse(&account.account.sid_text()?)?;
    let (program, roots) =
        prepare_scoped_program(program, writable, protected, &sid, Some(&account.token))?;
    let request = WorkerTerminalRequest {
        program,
        cols,
        rows,
    }
    .encode()?;
    let worker = start_worker(&account, "__worker-terminal")?;
    let process = worker.process.into_handle();
    let mut terminal = worker
        .pipe
        .receive_terminal(worker.pid, &process, &request, cols, rows, worker.job)?;
    terminal.pinned_roots = roots;
    Ok(Some(terminal))
}

fn stage_worker_command(
    setup: &ConfiguredAccount,
    request: &[u8],
    entry: &str,
) -> Result<PendingCommand, LaunchError> {
    let worker = start_worker(setup, entry)?;
    let mut pending = worker
        .pipe
        .receive_command(worker.pid, worker.process.handle(), request)?;
    let handle = worker.process.handle().as_raw_handle();
    // SAFETY: this is the live worker process. The wait is bounded.
    match unsafe { WaitForSingleObject(handle, 10_000) } {
        WAIT_OBJECT_0 => {}
        WAIT_TIMEOUT => return Err(LaunchError::at("sandbox_account_probe_wait", WAIT_TIMEOUT)),
        _ => return Err(LaunchError::at("sandbox_account_probe_wait", last_error())),
    }
    let mut code = 0;
    // SAFETY: handle remains live and code is a writable DWORD.
    if unsafe { GetExitCodeProcess(handle, &mut code) } == 0 {
        return Err(LaunchError::at("sandbox_account_probe_exit", last_error()));
    }
    if code != 0 {
        return Err(LaunchError::at("sandbox_account_probe_command", code));
    }
    pending.retain_account_worker_job(worker.job);
    Ok(pending)
}

struct SpawnedWorker {
    process: ProbeProcess,
    pid: u32,
    pipe: sandbox_worker_pipe::Server,
    job: OwnedHandle,
}

fn start_worker(setup: &ConfiguredAccount, entry: &str) -> Result<SpawnedWorker, LaunchError> {
    let job = worker_job()?;
    let account = &setup.account;
    let owner_sid = current_user_sid_text()?;
    let worker_sid = account.sid_text()?;
    let pipe = sandbox_worker_pipe::Server::create(&owner_sid, &worker_sid)?;
    let system = system_directory()?;
    let directory = wide(&system);
    let environment = worker_environment(&system)?;
    let device =
        std::env::current_exe().map_err(|_| LaunchError::at("sandbox_account_worker_path", 0))?;
    let executable = device
        .to_str()
        .ok_or_else(|| LaunchError::at("sandbox_account_worker_path", 0))?;
    let command = wide(&command_line_for(&[
        executable.to_owned(),
        "sandbox-account".into(),
        entry.into(),
        pipe.key().to_owned(),
        std::process::id().to_string(),
    ]));
    let executable = wide(executable);
    let name = wide(&setup.name);
    let local = wide(".");
    let password = wide_password(&setup.password);
    let startup = STARTUPINFOW {
        cb: size_of::<STARTUPINFOW>() as u32,
        ..Default::default()
    };
    let mut launched = PROCESS_INFORMATION::default();
    let create = |launched: &mut PROCESS_INFORMATION| {
        let mut command = command.clone();
        // SAFETY: both structures and the terminated strings stay live. The API may change command.
        unsafe {
            CreateProcessWithLogonW(
                name.as_ptr(),
                local.as_ptr(),
                password.as_ptr(),
                LOGON_WITH_PROFILE,
                executable.as_ptr(),
                command.as_mut_ptr(),
                CREATE_SUSPENDED | CREATE_NO_WINDOW | CREATE_UNICODE_ENVIRONMENT,
                environment.as_ptr().cast(),
                directory.as_ptr(),
                &startup,
                launched,
            )
        }
    };
    if create(&mut launched) == 0 {
        let code = last_error();
        if code != ERROR_ACCESS_DENIED {
            return Err(LaunchError::at("sandbox_account_start_probe", code));
        }
        let sid = Sid::parse(&worker_sid)?;
        let _pinned_image = sandbox_acl::grant_worker_image(&device, &sid)?;
        if create(&mut launched) == 0 {
            return Err(LaunchError::at("sandbox_account_start_probe", last_error()));
        }
    }
    // SAFETY: the successful call transfers both process and thread handles.
    let process = ProbeProcess(Some(unsafe {
        OwnedHandle::from_raw_handle(launched.hProcess)
    }));
    let thread = unsafe { OwnedHandle::from_raw_handle(launched.hThread) };
    let handle = process.handle().as_raw_handle();
    // SAFETY: this is a live suspended process and a live kill-on-close Job.
    if unsafe { AssignProcessToJobObject(job.as_raw_handle(), handle) } == 0 {
        return Err(LaunchError::at(
            "sandbox_account_probe_assign_job",
            last_error(),
        ));
    }
    let mut token = null_mut();
    // SAFETY: the process handle is live and token is a writable output pointer.
    if unsafe { OpenProcessToken(handle, TOKEN_QUERY, &mut token) } == 0 {
        return Err(LaunchError::at("sandbox_account_probe_token", last_error()));
    }
    // SAFETY: a successful token query transfers an owned handle.
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    account.verify_token(&token)?;
    // SAFETY: this is the primary thread of the validated suspended probe.
    let suspend_count = unsafe { ResumeThread(thread.as_raw_handle()) };
    if suspend_count != 1 {
        let code = if suspend_count == u32::MAX {
            last_error()
        } else {
            suspend_count
        };
        return Err(LaunchError::at("sandbox_account_probe_resume", code));
    }
    Ok(SpawnedWorker {
        process,
        pid: launched.dwProcessId,
        pipe,
        job,
    })
}

pub(super) fn system_directory() -> Result<String, LaunchError> {
    let mut directory = vec![0u16; 260];
    // SAFETY: the supplied allocation holds the advertised number of UTF-16 units.
    let length =
        unsafe { GetSystemDirectoryW(directory.as_mut_ptr(), directory.len() as u32) } as usize;
    if length == 0 || length >= directory.len() {
        let code = if length == 0 { last_error() } else { 0 };
        return Err(LaunchError::at("sandbox_account_system_directory", code));
    }
    String::from_utf16(&directory[..length])
        .map_err(|_| LaunchError::at("sandbox_account_system_directory", 0))
}

fn system_root(system: &str) -> Result<&str, LaunchError> {
    system
        .rsplit_once('\\')
        .map(|(root, _)| root)
        .ok_or_else(|| LaunchError::at("sandbox_account_system_directory", 0))
}

fn worker_environment(system: &str) -> Result<Vec<u16>, LaunchError> {
    let mut environment = wide(&format!("SystemRoot={}", system_root(system)?));
    environment.push(0);
    Ok(environment)
}

/// Internal entry point for an authenticated sandbox command worker.
#[doc(hidden)]
pub fn worker_probe(key: &str, broker_pid: u32) -> Result<(), LaunchError> {
    sandbox_worker_pipe::offer_command(key, broker_pid, stage_probe_command)
}

#[doc(hidden)]
pub fn worker_command(key: &str, broker_pid: u32) -> Result<(), LaunchError> {
    sandbox_worker_pipe::offer_command(key, broker_pid, WorkerProgram::stage)
}

#[doc(hidden)]
pub fn worker_terminal(key: &str, broker_pid: u32) -> Result<(), LaunchError> {
    sandbox_worker_pipe::offer_terminal(key, broker_pid, WorkerTerminalRequest::stage)
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkerTerminalRequest {
    program: WorkerProgram,
    cols: u16,
    rows: u16,
}

impl WorkerTerminalRequest {
    fn encode(&self) -> Result<Vec<u8>, LaunchError> {
        serde_json::to_vec(self).map_err(|_| LaunchError::at("sandbox_worker_encode_request", 0))
    }

    fn stage(bytes: &[u8]) -> Result<PendingTerminal, LaunchError> {
        let request: Self = serde_json::from_slice(bytes)
            .map_err(|_| LaunchError::at("sandbox_worker_decode_request", 0))?;
        request.program.with_program(|program, roots| {
            stage_account_terminal(program, request.cols, request.rows, roots)
        })
    }
}

#[cfg(test)]
pub(super) fn terminal_fixture_request(
    program: &Program<'_>,
    cols: u16,
    rows: u16,
) -> Result<Vec<u8>, LaunchError> {
    WorkerTerminalRequest {
        program: WorkerProgram::new(program, Vec::new())?,
        cols,
        rows,
    }
    .encode()
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkerProgram {
    program: Vec<u16>,
    directory: Vec<u16>,
    arguments: Vec<String>,
    environment: Vec<(String, String)>,
    writable_root_ids: Vec<String>,
}

impl WorkerProgram {
    fn new(program: &Program<'_>, writable_root_ids: Vec<String>) -> Result<Self, LaunchError> {
        program.validate()?;
        Ok(Self {
            program: program.program.as_os_str().encode_wide().collect(),
            directory: program.directory.as_os_str().encode_wide().collect(),
            arguments: program.arguments.clone(),
            environment: program.environment.clone(),
            writable_root_ids,
        })
    }

    fn encode(&self) -> Result<Vec<u8>, LaunchError> {
        serde_json::to_vec(self).map_err(|_| LaunchError::at("sandbox_worker_encode_request", 0))
    }

    fn stage(bytes: &[u8]) -> Result<PendingCommand, LaunchError> {
        let request: Self = serde_json::from_slice(bytes)
            .map_err(|_| LaunchError::at("sandbox_worker_decode_request", 0))?;
        request.with_program(crate::job::stage_account_command)
    }

    fn with_program<T>(
        self,
        action: impl FnOnce(&Program<'_>, &[&Sid]) -> Result<T, LaunchError>,
    ) -> Result<T, LaunchError> {
        let program = PathBuf::from(OsString::from_wide(&self.program));
        let directory = PathBuf::from(OsString::from_wide(&self.directory));
        if self.writable_root_ids.len() > MAX_ROOTS {
            return Err(LaunchError::at("sandbox_too_many_roots", 0));
        }
        let identities = self
            .writable_root_ids
            .iter()
            .map(|text| parse_root_sid(text))
            .collect::<Result<Vec<_>, LaunchError>>()?;
        let roots = identities.iter().collect::<Vec<_>>();
        action(
            &Program {
                program: &program,
                directory: &directory,
                arguments: self.arguments,
                environment: self.environment,
            },
            &roots,
        )
    }
}

pub(super) fn probe_command_request() -> Result<Vec<u8>, LaunchError> {
    let system = system_directory()?;
    let directory = PathBuf::from(&system);
    let image = directory.join("cmd.exe");
    WorkerProgram::new(
        &Program {
            program: &image,
            directory: &directory,
            arguments: vec![
                image.to_string_lossy().into_owned(),
                "/d".into(),
                "/c".into(),
                "echo AW_CMD_PROBE".into(),
            ],
            environment: vec![("SYSTEMROOT".into(), system_root(&system)?.into())],
        },
        Vec::new(),
    )?
    .encode()
}

fn stage_probe_command(request: &[u8]) -> Result<PendingCommand, LaunchError> {
    let system = system_directory()?;
    let directory = PathBuf::from(&system);
    let path = directory.join("cmd.exe");
    let environment = vec![
        ("SYSTEMROOT".into(), system_root(&system)?.into()),
        ("AW_SANDBOX_PROBE_MARKER".into(), "NATIVE".into()),
    ];
    let program = |arguments: &[&str]| Program {
        program: &path,
        directory: &directory,
        arguments: std::iter::once(path.to_string_lossy().into_owned())
            .chain(arguments.iter().map(|argument| (*argument).to_owned()))
            .collect(),
        environment: environment.clone(),
    };
    probe_terminal(&program(&["/d", "/q"]))?;
    WorkerProgram::stage(request)
}

pub(super) fn verify_probe_command(mut command: Started) -> Result<(), LaunchError> {
    let run_budget = Duration::from_secs(2);
    if command.tree.enroll().is_err() {
        let _ = command.tree.terminate(run_budget);
        return Err(LaunchError::at("sandbox_account_probe_command_job", 0));
    }
    let deadline = Instant::now() + run_budget;
    while !command.tree.leader_exited() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    match command.tree.exit_code() {
        Some(0) => {}
        Some(code) => return Err(LaunchError::at("sandbox_account_probe_command", code)),
        None => {
            return Err(LaunchError::at(
                "sandbox_account_probe_command_wait",
                WAIT_TIMEOUT,
            ));
        }
    }
    if command.tree.tree_gone() != Ok(true) {
        return Err(LaunchError::at("sandbox_account_probe_command_job", 0));
    }
    let mut output = [0; 64];
    let size = command
        .output
        .stdout
        .read(&mut output)
        .map_err(|_| LaunchError::at("sandbox_account_probe_command_output", 0))?;
    if !output[..size]
        .windows(b"AW_CMD_PROBE".len())
        .any(|window| window == b"AW_CMD_PROBE")
    {
        return Err(LaunchError::at("sandbox_account_probe_command_output", 0));
    }
    Ok(())
}

fn probe_terminal(program: &Program<'_>) -> Result<(), LaunchError> {
    let mut terminal = PreparedSandbox::prepare(&[], &[])?.launch_terminal(program, 80, 24)?;
    let mut console = terminal
        .take_output()
        .ok_or_else(|| LaunchError::at("sandbox_account_probe_terminal_output", 0))?;
    let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let mut output = Vec::new();
        let success = console.by_ref().take(8192).read_to_end(&mut output).is_ok()
            && output
                .windows(b"AW_PTY_NATIVE_PROBE".len())
                .any(|window| window == b"AW_PTY_NATIVE_PROBE");
        let _ = result_tx.send(success);
    });
    let run_budget = Duration::from_secs(2);
    let check = (|| {
        terminal
            .enroll()
            .map_err(|_| LaunchError::at("sandbox_account_probe_terminal_job", 0))?;
        // Expansion produces a marker whose spelling does not appear in the input echo.
        let written = terminal
            .write_input(
                b"echo AW_PTY_%AW_SANDBOX_PROBE_MARKER%_PROBE\rexit 0\r",
                run_budget,
            )
            .map_err(|_| LaunchError::at("sandbox_account_probe_terminal_input", 0))?;
        if !matches!(written, crate::conpty::Written::Complete) {
            return Err(LaunchError::at(
                "sandbox_account_probe_terminal_input",
                WAIT_TIMEOUT,
            ));
        }
        let deadline = Instant::now() + run_budget;
        while !terminal.leader_exited() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        if terminal.exit_code() != Some(0) {
            return Err(LaunchError::at("sandbox_account_probe_terminal_exit", 0));
        }
        terminal
            .close(run_budget)
            .map_err(|_| LaunchError::at("sandbox_account_probe_terminal_close", 0))?;
        if result_rx.recv_timeout(run_budget) != Ok(true) {
            return Err(LaunchError::at("sandbox_account_probe_terminal_output", 0));
        }
        Ok(())
    })();
    if check.is_err() && !terminal.is_closed() {
        let _ = terminal.terminate(run_budget);
    }
    check
}

fn worker_job() -> Result<OwnedHandle, LaunchError> {
    let job = create_job()?;
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    // SAFETY: the initialized limits live through the call and the job is live.
    if unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&raw const limits).cast(),
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    } == 0
    {
        return Err(LaunchError::at(
            "sandbox_account_probe_set_job_limits",
            last_error(),
        ));
    }
    Ok(job)
}

struct ProbeProcess(Option<OwnedHandle>);

impl ProbeProcess {
    fn handle(&self) -> &OwnedHandle {
        self.0.as_ref().unwrap()
    }
    fn into_handle(mut self) -> OwnedHandle {
        self.0.take().unwrap()
    }
}

impl Drop for ProbeProcess {
    fn drop(&mut self) {
        let Some(process) = &self.0 else { return };
        let handle = process.as_raw_handle();
        // SAFETY: the handle remains live in this guard. This also reclaims a
        // suspended process rejected before it could be assigned to the Job.
        unsafe {
            if WaitForSingleObject(handle, 0) != WAIT_OBJECT_0 {
                TerminateProcess(handle, 1);
                WaitForSingleObject(handle, 3_000);
            }
        }
    }
}

fn identity_mismatch() -> LaunchError {
    LaunchError::at("sandbox_account_identity_mismatch", 0)
}

fn name_in_use() -> LaunchError {
    LaunchError::at("sandbox_account_name_in_use", 0)
}

fn wide(text: &str) -> Vec<u16> {
    text.encode_utf16().chain([0]).collect()
}

fn wide_password(password: &[u8]) -> Zeroizing<Vec<u16>> {
    Zeroizing::new(password.iter().copied().map(u16::from).chain([0]).collect())
}

fn ownership_marker(password: &[u8]) -> String {
    format!("{MARKER_PREFIX}{:x}", Sha256::digest(password))
}

pub(super) fn valid_password(bytes: &[u8]) -> bool {
    bytes.len() == PASSWORD_BYTES
        && bytes.strip_prefix(PASSWORD_PREFIX).is_some_and(|random| {
            random
                .iter()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        })
}

pub(super) fn fill_random(bytes: &mut [u8]) -> Result<(), LaunchError> {
    // SAFETY: the system RNG writes only into the supplied byte range.
    let result = unsafe {
        BCryptGenRandom(
            null_mut(),
            bytes.as_mut_ptr(),
            bytes.len() as u32,
            BCRYPT_USE_SYSTEM_PREFERRED_RNG,
        )
    };
    if result < 0 {
        Err(LaunchError::at(
            "sandbox_account_password_rng",
            result as u32,
        ))
    } else {
        Ok(())
    }
}

fn generate_password() -> Result<Zeroizing<Vec<u8>>, LaunchError> {
    let mut random = Zeroizing::new([0u8; RANDOM_BYTES]);
    fill_random(&mut *random)?;
    let mut password = Zeroizing::new(Vec::with_capacity(PASSWORD_BYTES));
    password.extend_from_slice(PASSWORD_PREFIX);
    let digits = b"0123456789abcdef";
    for value in random.iter().copied() {
        password.push(digits[usize::from(value >> 4)]);
        password.push(digits[usize::from(value & 15)]);
    }
    Ok(password)
}

fn read_password() -> Result<Option<Zeroizing<Vec<u8>>>, LaunchError> {
    let password = sandbox_account_secret::read()?;
    if password
        .as_ref()
        .is_some_and(|bytes| !valid_password(bytes))
    {
        return Err(LaunchError::at("sandbox_account_credential_format", 0));
    }
    Ok(password)
}

struct Account(*mut USER_INFO_23);

impl Drop for Account {
    fn drop(&mut self) {
        // SAFETY: this allocation came from a successful level-23 NetUserGetInfo.
        unsafe { NetApiBufferFree(self.0.cast()) };
    }
}

impl Account {
    fn sid_text(&self) -> Result<String, LaunchError> {
        // SAFETY: this SAM record holds the account SID for the duration of the call.
        sid_text(unsafe { (*self.0).usri23_user_sid })
    }

    fn sid_bytes(&self) -> Result<&[u8], LaunchError> {
        // SAFETY: this SAM record retains a live binary SID for the borrow.
        let sid = unsafe { (*self.0).usri23_user_sid };
        if sid.is_null() {
            return Err(identity_mismatch());
        }
        // SAFETY: the SID allocation comes from Windows and stays live with the record.
        Ok(unsafe { std::slice::from_raw_parts(sid.cast::<u8>(), GetLengthSid(sid) as usize) })
    }

    fn verify_pin(&self, pinned: &[u8]) -> Result<(), LaunchError> {
        if self.sid_bytes()? != pinned {
            return Err(identity_mismatch());
        }
        Ok(())
    }

    fn verify(&self, name: &str, password: &[u8]) -> Result<(), LaunchError> {
        self.verified_logon(name, password).map(drop)
    }

    fn verified_logon(&self, name: &str, password: &[u8]) -> Result<OwnedHandle, LaunchError> {
        self.verify_marker(password)?;
        let token = logon(name, password)?;
        self.verify_token(&token)?;
        Ok(token)
    }

    fn verify_marker(&self, password: &[u8]) -> Result<(), LaunchError> {
        // SAFETY: the NetAPI record and all contained pointers live through this method.
        let info = unsafe { &*self.0 };
        let marker = wide(&ownership_marker(password));
        if info.usri23_comment.is_null() || info.usri23_user_sid.is_null() {
            return Err(name_in_use());
        }
        for (offset, expected) in marker.into_iter().enumerate() {
            // SAFETY: the NetAPI comment is terminated. The loop stops at the first mismatch,
            // including a terminator that appears earlier than our fixed-length marker.
            if unsafe { *info.usri23_comment.add(offset) } != expected {
                return Err(name_in_use());
            }
        }
        if info.usri23_flags & UF_NORMAL_ACCOUNT == 0
            || info.usri23_flags & (UF_ACCOUNTDISABLE | UF_LOCKOUT) != 0
        {
            return Err(LaunchError::at("sandbox_account_unavailable", 0));
        }
        Ok(())
    }

    fn verify_token(&self, token: &OwnedHandle) -> Result<(), LaunchError> {
        // SAFETY: this is the validated level-23 SAM record retained by Account.
        let info = unsafe { &*self.0 };
        let user = query(token.as_raw_handle(), TokenUser)?;
        // SAFETY: query confirms the aligned buffer covers TOKEN_USER on successful return.
        let user = unsafe { &*user.as_ptr().cast::<TOKEN_USER>() };
        // SAFETY: the token user field and the NetAPI record each own a live SID.
        if user.User.Sid.is_null() || unsafe { EqualSid(user.User.Sid, info.usri23_user_sid) } == 0
        {
            return Err(identity_mismatch());
        }
        reject_admin_token(token)
    }
}

fn local_account(name: &str) -> Result<Option<Account>, LaunchError> {
    let name = wide(name);
    let mut raw = null_mut();
    // SAFETY: the name is terminated and raw is a writable allocation pointer.
    match unsafe { NetUserGetInfo(null(), name.as_ptr(), 23, &mut raw) } {
        NERR_USER_NOT_FOUND => Ok(None),
        0 if !raw.is_null() => Ok(Some(Account(raw.cast()))),
        error => Err(LaunchError::at("sandbox_account_lookup", error)),
    }
}

fn logon(name: &str, password: &[u8]) -> Result<OwnedHandle, LaunchError> {
    let name = wide(name);
    let local = wide(".");
    let password = wide_password(password);
    let mut token = null_mut();
    // SAFETY: the three strings are terminated and token is a writable handle out-pointer.
    if unsafe {
        LogonUserW(
            name.as_ptr(),
            local.as_ptr(),
            password.as_ptr(),
            LOGON32_LOGON_INTERACTIVE,
            LOGON32_PROVIDER_DEFAULT,
            &mut token,
        )
    } == 0
    {
        return Err(LaunchError::at("sandbox_account_logon", last_error()));
    }
    // SAFETY: successful LogonUserW assigns an owned access token handle.
    Ok(unsafe { OwnedHandle::from_raw_handle(token) })
}

fn reject_admin_token(token: &OwnedHandle) -> Result<(), LaunchError> {
    let admin = Sid::parse(ADMINISTRATORS)?;
    let buffer = query(token.as_raw_handle(), TokenGroups)?;
    // SAFETY: query ensures this allocation covers the aligned header.
    let groups = unsafe { &*buffer.as_ptr().cast::<TOKEN_GROUPS>() };
    let offset = std::mem::offset_of!(TOKEN_GROUPS, Groups);
    let count = groups.GroupCount as usize;
    if count > (buffer.len() * size_of::<usize>() - offset) / size_of::<SID_AND_ATTRIBUTES>() {
        return Err(LaunchError::at("sandbox_account_token_groups", 0));
    }
    // SAFETY: the checked range contains the complete variable-length group array.
    let entries = unsafe {
        std::slice::from_raw_parts(
            buffer
                .as_ptr()
                .cast::<u8>()
                .add(offset)
                .cast::<SID_AND_ATTRIBUTES>(),
            count,
        )
    };
    for entry in entries {
        // Include deny-only membership, which is still present on a filtered administrator token.
        // SAFETY: the operating system supplies these SIDs and the buffers remain live.
        if !entry.Sid.is_null() && unsafe { EqualSid(entry.Sid, admin.raw()) } != 0 {
            return Err(LaunchError::at(
                "sandbox_account_is_administrator",
                ERROR_ACCESS_DENIED,
            ));
        }
    }
    Ok(())
}

pub(super) fn require_admin() -> Result<(), LaunchError> {
    let admin = Sid::parse(ADMINISTRATORS)?;
    let mut member = 0;
    // SAFETY: the current effective token is selected by NULL, admin is a live SID and member is writable.
    if unsafe { CheckTokenMembership(null_mut(), admin.raw(), &mut member) } == 0 {
        return Err(LaunchError::at(
            "sandbox_account_check_elevation",
            last_error(),
        ));
    }
    if member == 0 {
        return Err(LaunchError::at(
            "sandbox_account_requires_elevation",
            ERROR_ACCESS_DENIED,
        ));
    }
    Ok(())
}

struct ProvisionLock(OwnedHandle);

impl ProvisionLock {
    fn acquire(account_name: &str) -> Result<Self, LaunchError> {
        let name = wide(&format!("{LOCK_PREFIX}{account_name}"));
        // SAFETY: name is terminated and the process's default object security is used.
        let raw = unsafe { CreateMutexW(null(), 0, name.as_ptr()) };
        if raw.is_null() {
            return Err(LaunchError::at("sandbox_account_create_lock", last_error()));
        }
        // SAFETY: the successful call transfers ownership of the mutex handle.
        let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
        // SAFETY: the handle remains live during the bounded wait.
        match unsafe { WaitForSingleObject(raw, 10_000) } {
            WAIT_OBJECT_0 | WAIT_ABANDONED => Ok(Self(handle)),
            WAIT_TIMEOUT => Err(LaunchError::at("sandbox_account_wait_lock", WAIT_TIMEOUT)),
            _ => Err(LaunchError::at("sandbox_account_wait_lock", last_error())),
        }
    }
}

impl Drop for ProvisionLock {
    fn drop(&mut self) {
        // SAFETY: the guard acquired this mutex on the current thread.
        unsafe { ReleaseMutex(self.0.as_raw_handle()) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_sandbox_names_are_stable_and_distinct_for_windows_users() {
        fn name(text: &str) -> String {
            let sid = Sid::parse(text).unwrap();
            // SAFETY: Sid owns the valid allocation throughout this expression.
            let bytes = unsafe {
                std::slice::from_raw_parts(sid.raw().cast::<u8>(), GetLengthSid(sid.raw()) as usize)
            };
            name_for_sid(bytes)
        }

        let alice = name("S-1-5-21-100-200-300-1001");
        let bob = name("S-1-5-21-100-200-300-1002");
        let other_authority = name("S-1-5-21-100-200-301-1001");
        assert_eq!(alice, name("S-1-5-21-100-200-300-1001"));
        assert_ne!(alice, bob);
        assert_ne!(alice, other_authority);
        assert_eq!(alice.len(), 20);
        assert!(
            alice
                .strip_prefix("aw-sbx-")
                .unwrap()
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
        );
        assert_eq!(account_name().unwrap(), account_name().unwrap());
    }

    #[test]
    fn a_recreated_account_cannot_reuse_a_persisted_sid() {
        let original = Sid::parse("S-1-5-21-100-200-300-1001").unwrap();
        let replacement = Sid::parse("S-1-5-21-100-200-300-1002").unwrap();
        let mut original_record = USER_INFO_23 {
            usri23_user_sid: original.raw(),
            ..Default::default()
        };
        let mut replacement_record = USER_INFO_23 {
            usri23_user_sid: replacement.raw(),
            ..Default::default()
        };
        // The test owns these records, so suppress NetApiBufferFree.
        let original_account = std::mem::ManuallyDrop::new(Account(&mut original_record));
        let replacement_account = std::mem::ManuallyDrop::new(Account(&mut replacement_record));
        let pinned = original_account.sid_bytes().unwrap();
        assert!(original_account.verify_pin(pinned).is_ok());
        let error = replacement_account.verify_pin(pinned).unwrap_err();
        assert_eq!(error.step(), "sandbox_account_identity_mismatch");
    }

    #[test]
    fn account_credentials_fit_the_vault_format_and_pin_the_ownership_marker() {
        let first = generate_password().unwrap();
        let second = generate_password().unwrap();
        assert!(valid_password(&first));
        assert_ne!(first.as_slice(), second.as_slice());
        assert_ne!(ownership_marker(&first), ownership_marker(&second));
        assert!(!valid_password(&first[1..]));
        assert_eq!(wide_password(&first).last(), Some(&0));
    }
}
