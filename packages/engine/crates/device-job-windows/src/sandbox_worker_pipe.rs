//! A local Windows pipe shared by the Device broker and its account worker.

#![allow(unsafe_code)]

use std::{
    fs::File,
    io::{Read, Write},
    mem::size_of,
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    ptr::{null, null_mut},
    thread,
    time::{Duration, Instant},
};

use windows_sys::Win32::{
    Foundation::{
        ERROR_INVALID_PARAMETER, ERROR_NO_DATA, ERROR_PIPE_CONNECTED, ERROR_PIPE_LISTENING,
        INVALID_HANDLE_VALUE, WAIT_TIMEOUT,
    },
    Security::{
        Authorization::{ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1},
        SECURITY_ATTRIBUTES,
    },
    Storage::FileSystem::{
        CreateFileW, FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_READ_ATTRIBUTES, FILE_READ_DATA,
        FILE_WRITE_DATA, OPEN_EXISTING, PIPE_ACCESS_DUPLEX, SECURITY_IDENTIFICATION,
        SECURITY_SQOS_PRESENT, SYNCHRONIZE,
    },
    System::JobObjects::{
        JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JobObjectBasicAccountingInformation,
        QueryInformationJobObject, TerminateJobObject,
    },
    System::Pipes::{
        ConnectNamedPipe, CreateNamedPipeW, GetNamedPipeClientProcessId,
        GetNamedPipeServerProcessId, PIPE_NOWAIT, PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE,
        PeekNamedPipe,
    },
};

use crate::{
    conpty::{PendingTerminal, TERMINAL_OFFER_BYTES, Unconfirmed},
    job::{COMMAND_OFFER_BYTES, LaunchError, PendingCommand, last_error},
    sandbox_account::fill_random,
    sandbox_token::Local,
};

const PREFIX: &str = r"\\.\pipe\Anywhere.WindowsSandbox.";
const ACCESS: u32 = FILE_READ_DATA | FILE_WRITE_DATA | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
const PROBE_REQUEST: &[u8; 8] = b"AWSPv1??";
const MAX_COMMAND_BYTES: usize = 1024 * 1024;
const COMMAND_ACK: &[u8; 8] = b"AWSPv1AC";
#[cfg(test)]
const PROBE_REPLY: &[u8; 8] = b"AWSPv1OK";
const BUDGET: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(10);

pub(super) struct Server {
    key: String,
    file: File,
}

impl Server {
    /// `owner` and `worker` are canonical SID strings returned by Windows.
    pub(super) fn create(owner: &str, worker: &str) -> Result<Self, LaunchError> {
        Self::create_named(random_key()?, owner, worker)
    }

    pub(super) fn create_named(
        key: String,
        owner: &str,
        worker: &str,
    ) -> Result<Self, LaunchError> {
        let pipe = pipe_name(&key)?;
        // FILE_CREATE_PIPE_INSTANCE shares the FILE_APPEND_DATA bit. The
        // worker receives only the explicit rights needed for its client end.
        let sddl = wide(&format!(
            "D:P(A;;GA;;;{owner})(A;;0x{ACCESS:08x};;;{worker})S:(ML;;NRNW;;;ME)"
        ));
        let mut security = null_mut();
        // SAFETY: SDDL is NUL-terminated and `security` is writable.
        if unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl.as_ptr(),
                SDDL_REVISION_1,
                &mut security,
                null_mut(),
            )
        } == 0
        {
            return Err(error("sandbox_worker_pipe_descriptor"));
        }
        let security = Local::new(security);
        let attributes = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: security.raw(),
            bInheritHandle: 0,
        };
        // SAFETY: pipe name and security attributes remain live for the call.
        let raw = unsafe {
            CreateNamedPipeW(
                pipe.as_ptr(),
                PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE,
                PIPE_TYPE_BYTE | PIPE_NOWAIT | PIPE_REJECT_REMOTE_CLIENTS,
                1,
                4096,
                4096,
                0,
                &attributes,
            )
        };
        if raw == INVALID_HANDLE_VALUE {
            return Err(error("sandbox_worker_pipe_create"));
        }
        // SAFETY: the pipe handle has been transferred to the caller.
        Ok(Self {
            key,
            file: unsafe { File::from_raw_handle(raw) },
        })
    }

    pub(super) fn file(&mut self) -> &mut File {
        &mut self.file
    }

    pub(super) fn key(&self) -> &str {
        &self.key
    }

    pub(super) fn receive_command(
        mut self,
        worker_pid: u32,
        worker: &OwnedHandle,
        request: &[u8],
    ) -> Result<PendingCommand, LaunchError> {
        let deadline = self.send_launch_request(worker_pid, request)?;
        let mut offer = [0; COMMAND_OFFER_BYTES];
        read_bytes(&mut self.file, &mut offer, deadline)?;
        let command = PendingCommand::receive_offer(worker, offer)?;
        write_bytes(&mut self.file, COMMAND_ACK)?;
        Ok(command)
    }

    pub(super) fn receive_terminal(
        mut self,
        worker_pid: u32,
        worker: &OwnedHandle,
        request: &[u8],
        cols: u16,
        rows: u16,
        worker_job: OwnedHandle,
    ) -> Result<PendingTerminal, LaunchError> {
        let deadline = self.send_launch_request(worker_pid, request)?;
        let mut offer = [0; TERMINAL_OFFER_BYTES];
        read_bytes(&mut self.file, &mut offer, deadline)?;
        let mut pending = PendingTerminal::receive(
            worker,
            offer,
            cols,
            rows,
            RemoteConsole {
                pipe: Some(self.file),
                worker_job,
            },
        )?;
        pending.confirm_transfer()?;
        Ok(pending)
    }

    fn send_launch_request(
        &mut self,
        worker_pid: u32,
        request: &[u8],
    ) -> Result<Instant, LaunchError> {
        let deadline = Instant::now() + BUDGET;
        if request.is_empty() || request.len() > MAX_COMMAND_BYTES {
            return Err(LaunchError::at("sandbox_worker_request_size", 0));
        }
        self.accept(worker_pid, deadline)?;
        write_request(
            &mut self.file,
            &(request.len() as u32).to_le_bytes(),
            deadline,
        )?;
        write_request(&mut self.file, request, deadline)?;
        Ok(deadline)
    }

    #[cfg(test)]
    fn verify_probe(mut self, worker_pid: u32) -> Result<(), LaunchError> {
        let deadline = Instant::now() + BUDGET;
        self.accept(worker_pid, deadline)?;
        read_probe(&mut self.file, PROBE_REPLY, deadline)
    }

    pub(super) fn accept(&mut self, worker_pid: u32, deadline: Instant) -> Result<(), LaunchError> {
        let raw = self.file.as_raw_handle();
        loop {
            // SAFETY: the server owns this nonblocking pipe and passes no overlapped state.
            if unsafe { ConnectNamedPipe(raw, null_mut()) } != 0 {
                break;
            }
            match last_error() {
                ERROR_PIPE_CONNECTED => break,
                ERROR_PIPE_LISTENING => wait(deadline)?,
                code => return Err(LaunchError::at("sandbox_worker_pipe_accept", code)),
            }
        }
        let mut peer = 0;
        // SAFETY: the pipe is connected and `peer` is a writable output pointer.
        if unsafe { GetNamedPipeClientProcessId(raw, &mut peer) } == 0 {
            return Err(error("sandbox_worker_pipe_client_pid"));
        }
        verify_peer(worker_pid, peer)?;
        write_bytes(&mut self.file, PROBE_REQUEST)
    }
}

pub(super) fn offer_command(
    key: &str,
    broker_pid: u32,
    prepare: impl FnOnce(&[u8]) -> Result<PendingCommand, LaunchError>,
) -> Result<(), LaunchError> {
    let mut file = connect_to_broker(key, broker_pid)?;
    let request = read_launch_request(&mut file)?;
    let command = prepare(&request)?;
    write_bytes(&mut file, &command.offer())?;
    read_probe(&mut file, COMMAND_ACK, Instant::now() + BUDGET)?;
    command.finish_transfer();
    Ok(())
}

fn read_launch_request(file: &mut File) -> Result<Vec<u8>, LaunchError> {
    let deadline = Instant::now() + BUDGET;
    let mut header = [0; 4];
    read_bytes(file, &mut header, deadline)?;
    let length = u32::from_le_bytes(header) as usize;
    if length == 0 || length > MAX_COMMAND_BYTES {
        return Err(LaunchError::at("sandbox_worker_request_size", 0));
    }
    let mut request = vec![0; length];
    read_bytes(file, &mut request, deadline)?;
    Ok(request)
}

const RESIZE: u8 = 1;
const CLOSE: u8 = 2;
const CONTROL_TIMEOUT: Duration = Duration::from_secs(2);

/// Only the account worker owns the pseudoconsole. The Device owns its Job
/// and uses this connection for the operations that need the pseudoconsole.
pub(super) struct RemoteConsole {
    pipe: Option<File>,
    worker_job: OwnedHandle,
}

impl RemoteConsole {
    pub(super) fn confirm_transfer(&mut self) -> Result<(), LaunchError> {
        write_bytes(self.pipe.as_mut().unwrap(), COMMAND_ACK)
    }

    pub(super) fn resize(&mut self, cols: u16, rows: u16) -> Result<(), Unconfirmed> {
        let mut request = [RESIZE, 0, 0, 0, 0];
        request[1..3].copy_from_slice(&cols.to_le_bytes());
        request[3..5].copy_from_slice(&rows.to_le_bytes());
        self.control(request, Instant::now() + CONTROL_TIMEOUT)
    }

    pub(super) fn close(&mut self, deadline: Instant) -> Result<(), Unconfirmed> {
        if self.pipe.is_some() && self.control([CLOSE, 0, 0, 0, 0], deadline).is_err() {
            self.stop_worker();
        }
        self.pipe.take();
        loop {
            let mut accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
            // SAFETY: the handle and the complete accounting buffer live through the call.
            let result = unsafe {
                QueryInformationJobObject(
                    self.worker_job.as_raw_handle(),
                    JobObjectBasicAccountingInformation,
                    (&raw mut accounting).cast(),
                    size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                    null_mut(),
                )
            };
            if result == 0 {
                return Err(Unconfirmed::CallFailed {
                    step: "sandbox_terminal_worker_job",
                    code: last_error(),
                });
            }
            if accounting.ActiveProcesses == 0 {
                return Ok(());
            }
            wait(deadline).map_err(|_| Unconfirmed::TimedOut)?;
        }
    }

    fn control(&mut self, request: [u8; 5], deadline: Instant) -> Result<(), Unconfirmed> {
        let disconnected = || Unconfirmed::CallFailed {
            step: "sandbox_terminal_control_closed",
            code: 0,
        };
        let pipe = self.pipe.as_mut().ok_or_else(disconnected)?;
        let mut reply = [0];
        let outcome = write_request(pipe, &request, deadline)
            .and_then(|()| read_bytes(pipe, &mut reply, deadline));
        if let Err(error) = outcome {
            // After an incomplete exchange no subsequent request can trust a reply.
            self.pipe.take();
            self.stop_worker();
            return Err(if error.code() == WAIT_TIMEOUT {
                Unconfirmed::TimedOut
            } else {
                Unconfirmed::CallFailed {
                    step: error.step(),
                    code: error.code(),
                }
            });
        }
        if reply != [0] {
            return Err(Unconfirmed::CallFailed {
                step: "sandbox_terminal_control_failed",
                code: u32::from(reply[0]),
            });
        }
        Ok(())
    }

    fn stop_worker(&self) {
        // SAFETY: the broker owns this worker Job and its entire process tree.
        unsafe { TerminateJobObject(self.worker_job.as_raw_handle(), 1) };
    }
}

pub(super) fn offer_terminal(
    key: &str,
    broker_pid: u32,
    prepare: impl FnOnce(&[u8]) -> Result<PendingTerminal, LaunchError>,
) -> Result<(), LaunchError> {
    let mut file = connect_to_broker(key, broker_pid)?;
    let request = read_launch_request(&mut file)?;
    let terminal = prepare(&request)?;
    write_bytes(&mut file, &terminal.offer())?;
    read_probe(&mut file, COMMAND_ACK, Instant::now() + BUDGET)?;
    let mut terminal = terminal.finish_transfer();
    let result = loop {
        let mut request = [0; 5];
        if file.read_exact(&mut request).is_err() {
            break Ok(());
        }
        let response = match request[0] {
            RESIZE => terminal.resize(
                u16::from_le_bytes([request[1], request[2]]),
                u16::from_le_bytes([request[3], request[4]]),
            ),
            CLOSE => terminal.close(CONTROL_TIMEOUT),
            _ => {
                break Err(LaunchError::at(
                    "sandbox_terminal_control_request",
                    ERROR_INVALID_PARAMETER,
                ));
            }
        };
        if let Err(error) = write_bytes(&mut file, &[u8::from(response.is_err())]) {
            break Err(error);
        }
        if request[0] == CLOSE {
            break Ok(());
        }
    };
    if !terminal.is_closed() {
        let _ = terminal.terminate(CONTROL_TIMEOUT);
    }
    result
}

#[cfg(test)]
fn respond_to_probe(
    key: &str,
    broker_pid: u32,
    probe: impl FnOnce() -> Result<(), LaunchError>,
) -> Result<(), LaunchError> {
    let mut file = connect_to_broker(key, broker_pid)?;
    probe()?;
    write_bytes(&mut file, PROBE_REPLY)
}

fn connect_to_broker(key: &str, broker_pid: u32) -> Result<File, LaunchError> {
    connect(key, broker_pid, Instant::now() + BUDGET)
}

pub(super) fn connect(key: &str, broker_pid: u32, deadline: Instant) -> Result<File, LaunchError> {
    let pipe = pipe_name(key)?;
    // SAFETY: pipe is NUL-terminated. The server may identify the worker
    // through the kernel but cannot impersonate its security context.
    let raw = unsafe {
        CreateFileW(
            pipe.as_ptr(),
            ACCESS,
            0,
            null(),
            OPEN_EXISTING,
            SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION,
            null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(error("sandbox_worker_pipe_open"));
    }
    // SAFETY: CreateFileW returned an owned handle.
    let mut file = unsafe { File::from_raw_handle(raw) };
    let mut peer = 0;
    // SAFETY: the client pipe is live and `peer` is writable.
    if unsafe { GetNamedPipeServerProcessId(raw, &mut peer) } == 0 {
        return Err(error("sandbox_worker_pipe_server_pid"));
    }
    verify_peer(broker_pid, peer)?;
    read_probe(&mut file, PROBE_REQUEST, deadline)?;
    Ok(file)
}

fn verify_peer(expected: u32, actual: u32) -> Result<(), LaunchError> {
    if expected == 0 || expected != actual {
        Err(LaunchError::at("sandbox_worker_pipe_peer_mismatch", 0))
    } else {
        Ok(())
    }
}

pub(super) fn random_key() -> Result<String, LaunchError> {
    let mut nonce = [0u8; 16];
    fill_random(&mut nonce)?;
    Ok(format!("{:032x}", u128::from_be_bytes(nonce)))
}

fn pipe_name(key: &str) -> Result<Vec<u16>, LaunchError> {
    if key.len() != 32
        || !key
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(LaunchError::at(
            "sandbox_worker_pipe_key",
            ERROR_INVALID_PARAMETER,
        ));
    }
    Ok(wide(&format!("{PREFIX}{key}")))
}

fn read_probe(file: &mut File, expected: &[u8; 8], deadline: Instant) -> Result<(), LaunchError> {
    let mut bytes = [0; 8];
    read_bytes(file, &mut bytes, deadline)?;
    if &bytes != expected {
        return Err(LaunchError::at("sandbox_worker_pipe_probe_protocol", 0));
    }
    Ok(())
}

pub(super) fn read_bytes(
    file: &mut File,
    bytes: &mut [u8],
    deadline: Instant,
) -> Result<(), LaunchError> {
    let mut filled = 0;
    while filled < bytes.len() {
        if Instant::now() >= deadline {
            return Err(LaunchError::at("sandbox_worker_pipe_timeout", WAIT_TIMEOUT));
        }
        let mut available = 0;
        // SAFETY: file owns a pipe. This reads only the queue length from the kernel.
        if unsafe {
            PeekNamedPipe(
                file.as_raw_handle(),
                null_mut(),
                0,
                null_mut(),
                &mut available,
                null_mut(),
            )
        } == 0
        {
            return Err(error("sandbox_worker_pipe_peek"));
        }
        let chunk = (bytes.len() - filled).min(available as usize);
        if chunk == 0 {
            wait(deadline)?;
            continue;
        }
        file.read_exact(&mut bytes[filled..filled + chunk])
            .map_err(|error| {
                LaunchError::at(
                    "sandbox_worker_pipe_read",
                    error.raw_os_error().unwrap_or_default() as u32,
                )
            })?;
        filled += chunk;
    }
    Ok(())
}

fn write_request(file: &mut File, mut bytes: &[u8], deadline: Instant) -> Result<(), LaunchError> {
    // The broker end is in PIPE_NOWAIT. The worker drains input concurrently.
    while !bytes.is_empty() {
        if Instant::now() >= deadline {
            return Err(LaunchError::at("sandbox_worker_pipe_timeout", WAIT_TIMEOUT));
        }
        match file.write(&bytes[..bytes.len().min(4096)]) {
            Ok(0) => wait(deadline)?,
            Ok(written) => bytes = &bytes[written..],
            Err(error) if error.raw_os_error() == Some(ERROR_NO_DATA as i32) => wait(deadline)?,
            Err(error) => {
                return Err(LaunchError::at(
                    "sandbox_worker_pipe_write",
                    error.raw_os_error().unwrap_or_default() as u32,
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn write_bytes(file: &mut File, bytes: &[u8]) -> Result<(), LaunchError> {
    // Each protocol message fits in the pipe's 4 KiB buffer.
    file.write_all(bytes).map_err(|e| {
        LaunchError::at(
            "sandbox_worker_pipe_write",
            e.raw_os_error().unwrap_or_default() as u32,
        )
    })
}

fn wait(deadline: Instant) -> Result<(), LaunchError> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(LaunchError::at("sandbox_worker_pipe_timeout", WAIT_TIMEOUT));
    }
    thread::sleep(left.min(POLL));
    Ok(())
}

fn wide(text: &str) -> Vec<u16> {
    text.encode_utf16().chain([0]).collect()
}

fn error(step: &'static str) -> LaunchError {
    LaunchError::at(step, last_error())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sandbox_account::{
        current_user_sid_text, prepare_scoped_request, probe_command_request,
        terminal_fixture_request, verify_probe_command,
    };

    fn server() -> Server {
        let sid = current_user_sid_text().unwrap();
        Server::create(&sid, &sid).unwrap()
    }

    #[test]
    fn probe_round_trip_uses_the_connected_windows_processes() {
        let server = server();
        let key = server.key().to_owned();
        let pid = std::process::id();
        let worker = thread::spawn(move || respond_to_probe(&key, pid, || Ok(())));
        server.verify_probe(pid).unwrap();
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn account_worker_fixture() {
        let Ok(key) = std::env::var("ANYWHERE_WORKER_TEST_PIPE") else {
            return;
        };
        let broker = std::env::var("ANYWHERE_WORKER_TEST_BROKER")
            .unwrap()
            .parse()
            .unwrap();
        if std::env::var_os("ANYWHERE_WORKER_TEST_TERMINAL").is_some() {
            crate::sandbox_account::worker_terminal(&key, broker).unwrap();
        } else if std::env::var_os("ANYWHERE_WORKER_TEST_PROBE").is_some() {
            crate::sandbox_account::worker_probe(&key, broker).unwrap();
        } else {
            crate::sandbox_account::worker_command(&key, broker).unwrap();
        }
    }

    fn launch_fixture_worker(mode: Option<&str>) -> (Server, crate::Started) {
        let server = server();
        let exe = std::env::current_exe().unwrap();
        let directory = exe.parent().unwrap();
        let mut environment = vec![
            ("ANYWHERE_WORKER_TEST_PIPE".into(), server.key().to_owned()),
            (
                "ANYWHERE_WORKER_TEST_BROKER".into(),
                std::process::id().to_string(),
            ),
            ("SYSTEMROOT".into(), std::env::var("SystemRoot").unwrap()),
        ];
        if let Some(mode) = mode {
            environment.push((mode.into(), "1".into()));
        }
        let program = crate::Program {
            program: &exe,
            directory,
            arguments: vec![
                exe.to_string_lossy().into_owned(),
                "--exact".into(),
                "sandbox_worker_pipe::tests::account_worker_fixture".into(),
                "--nocapture".into(),
            ],
            environment,
        };
        let mut worker = crate::job::launch(&program).unwrap();
        worker.tree.enroll().unwrap();
        (server, worker)
    }

    fn stage_in_worker(request: &[u8], probe: bool) -> (PendingCommand, crate::Tree) {
        let (server, mut worker) =
            launch_fixture_worker(probe.then_some("ANYWHERE_WORKER_TEST_PROBE"));
        let worker_handle = worker.tree.duplicate_for_worker_handoff().unwrap();
        let command = server.receive_command(worker.tree.pid(), &worker_handle, request);
        let deadline = Instant::now() + BUDGET;
        while !worker.tree.leader_exited() && Instant::now() < deadline {
            thread::sleep(POLL);
        }
        assert!(worker.tree.leader_exited(), "account worker remained alive");
        let mut output = String::new();
        worker.output.stdout.read_to_string(&mut output).unwrap();
        assert_eq!(worker.tree.exit_code(), Some(0), "{output}");
        (command.unwrap(), worker.tree)
    }

    #[test]
    fn a_worker_process_in_a_job_probes_restricted_command_and_terminal() {
        let mut request = probe_command_request().unwrap();
        request.resize(6000, b' ');
        let (pending, worker) = stage_in_worker(&request, true);
        assert!(
            worker.active().unwrap() >= 1,
            "the broker's Job retains the staged target"
        );
        verify_probe_command(pending.start().unwrap()).unwrap();
        let deadline = Instant::now() + BUDGET;
        while !worker.tree_gone().unwrap() && Instant::now() < deadline {
            thread::sleep(POLL);
        }
        assert!(worker.tree_gone().unwrap());
    }

    #[test]
    fn account_worker_terminal_can_type_resize_close_and_reap() {
        let (server, worker) = launch_fixture_worker(Some("ANYWHERE_WORKER_TEST_TERMINAL"));
        let system = std::env::var("SystemRoot").unwrap();
        let directory = std::path::PathBuf::from(&system).join("System32");
        let cmd = directory.join("cmd.exe");
        let program = crate::Program {
            program: &cmd,
            directory: &directory,
            arguments: vec![cmd.to_string_lossy().into_owned(), "/d".into(), "/q".into()],
            environment: vec![
                ("SYSTEMROOT".into(), system),
                ("AW_TERMINAL_MARKER".into(), "NATIVE".into()),
            ],
        };
        let request = terminal_fixture_request(&program, 80, 24).unwrap();
        let process = worker.tree.duplicate_for_worker_handoff().unwrap();
        let worker_job = worker.tree.duplicate_worker_job().unwrap();
        let pending = server
            .receive_terminal(worker.tree.pid(), &process, &request, 80, 24, worker_job)
            .unwrap();
        let mut terminal = pending.start().unwrap();
        terminal.enroll().unwrap();
        let mut output = terminal.take_output().unwrap();
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        thread::spawn(move || {
            let mut bytes = Vec::new();
            let _ = output.read_to_end(&mut bytes);
            let _ = send.send(bytes);
        });
        assert_eq!(terminal.size(), (80, 24));
        terminal.resize(117, 37).unwrap();
        assert_eq!(terminal.size(), (117, 37));
        let written = terminal
            .write(b"echo AW_PTY_%AW_TERMINAL_MARKER%_MARKER\rexit 0\r")
            .unwrap();
        assert_eq!(written, crate::conpty::Written::Complete);
        let limit = Instant::now() + BUDGET;
        while !terminal.leader_exited() && Instant::now() < limit {
            thread::sleep(POLL);
        }
        assert_eq!(terminal.exit_code(), Some(0));
        terminal.close(BUDGET).unwrap();
        let bytes = receive.recv_timeout(BUDGET).unwrap();
        assert!(
            bytes
                .windows(b"AW_PTY_NATIVE_MARKER".len())
                .any(|part| part == b"AW_PTY_NATIVE_MARKER")
        );
        let limit = Instant::now() + BUDGET;
        while !worker.tree.tree_gone().unwrap() && Instant::now() < limit {
            thread::sleep(POLL);
        }
        assert!(worker.tree.tree_gone().unwrap());
    }

    #[test]
    fn dropping_a_staged_terminal_reaps_the_worker_and_its_client() {
        let (server, worker) = launch_fixture_worker(Some("ANYWHERE_WORKER_TEST_TERMINAL"));
        let system = std::env::var("SystemRoot").unwrap();
        let directory = std::path::PathBuf::from(&system).join("System32");
        let cmd = directory.join("cmd.exe");
        let program = crate::Program {
            program: &cmd,
            directory: &directory,
            arguments: vec![cmd.to_string_lossy().into_owned(), "/d".into(), "/q".into()],
            environment: vec![("SYSTEMROOT".into(), system)],
        };
        let request = terminal_fixture_request(&program, 80, 24).unwrap();
        let process = worker.tree.duplicate_for_worker_handoff().unwrap();
        let job = worker.tree.duplicate_worker_job().unwrap();
        let pending = server
            .receive_terminal(worker.tree.pid(), &process, &request, 80, 24, job)
            .unwrap();
        assert!(!worker.tree.leader_exited());
        drop(pending);
        assert!(worker.tree.tree_gone().unwrap());
    }

    #[test]
    fn account_worker_honors_only_the_root_identities_in_this_command() {
        let mut nonce = [0u8; 16];
        fill_random(&mut nonce).unwrap();
        let fixture = std::env::temp_dir().join(format!(
            "anywhere-worker-roots-{:032x}",
            u128::from_be_bytes(nonce)
        ));
        crate::create_private_directory(&fixture).unwrap();
        struct Directory(std::path::PathBuf);
        impl Drop for Directory {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let fixture = Directory(fixture);
        let allowed = fixture.0.join("allowed");
        let previous = fixture.0.join("previous");
        std::fs::create_dir(&allowed).unwrap();
        std::fs::create_dir(&previous).unwrap();
        let system = std::env::var("SystemRoot").unwrap();
        let cmd = std::path::PathBuf::from(&system).join(r"System32\cmd.exe");
        let program = crate::Program {
            program: &cmd,
            directory: &fixture.0,
            arguments: vec![
                cmd.to_string_lossy().into_owned(),
                "/d".into(),
                "/c".into(),
                r"echo marker>allowed\marker.txt & echo previous>previous\marker.txt".into(),
            ],
            environment: vec![("SYSTEMROOT".into(), system)],
        };
        let sid = crate::sandbox_token::Sid::parse(&current_user_sid_text().unwrap()).unwrap();
        drop(prepare_scoped_request(&program, std::slice::from_ref(&previous), &[], &sid).unwrap());
        let (request, pinned_roots) =
            prepare_scoped_request(&program, std::slice::from_ref(&allowed), &[], &sid).unwrap();
        let (pending, worker) = stage_in_worker(&request, false);
        assert!(
            !allowed.join("marker.txt").exists(),
            "the staged command ran before release"
        );
        let started = pending.start().unwrap();
        drop(pinned_roots);
        let deadline = Instant::now() + BUDGET;
        while !worker.tree_gone().unwrap() && Instant::now() < deadline {
            thread::sleep(POLL);
        }
        assert!(worker.tree_gone().unwrap());
        assert!(started.tree.tree_gone().unwrap());
        assert_eq!(
            std::fs::read_to_string(allowed.join("marker.txt"))
                .unwrap()
                .trim(),
            "marker"
        );
        assert!(!previous.join("marker.txt").exists());
    }

    #[test]
    fn worker_rejects_an_unexpected_broker_process() {
        let server = server();
        let error = respond_to_probe(server.key(), u32::MAX, || {
            panic!("called probe without authenticating")
        })
        .unwrap_err();
        assert_eq!(error.step(), "sandbox_worker_pipe_peer_mismatch");
    }

    #[test]
    fn broker_rejects_an_unexpected_worker_process() {
        let server = server();
        let key = server.key().to_owned();
        let worker = thread::spawn(move || {
            respond_to_probe(&key, std::process::id(), || {
                panic!("called probe before broker accepted")
            })
        });
        assert_eq!(
            server.verify_probe(u32::MAX).unwrap_err().step(),
            "sandbox_worker_pipe_peer_mismatch"
        );
        assert!(worker.join().unwrap().is_err());
    }
}
