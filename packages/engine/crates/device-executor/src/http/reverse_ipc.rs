//! Private Node host binding for authenticated device WS dispatch.
//!
//! The host launches `anywhere-device reverse-ipc` and sends `initialize`
//! over its dedicated pipes. That frame declares the credential digest, the
//! host operation scope and any explicit launch constraints.

use std::{
    collections::HashSet,
    ffi::OsString,
    io::{self, IsTerminal, Read, Write},
    path::PathBuf,
    sync::{Mutex, atomic::Ordering},
    thread,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json, value::RawValue};
use sha2::{Digest, Sha256};

use super::{
    Binding, Caller, State,
    credentials::{Authorization, Credential},
    state::{Lane, ObservationOwner, command_session::Session},
    wire,
};
use crate::local_ipc::{Fault, SessionError, read_frame, write_frame};

/// The version of this private IPC, read from the generated manifest rather than stated here: the
/// contract build takes it from `reverse-host-ipc.schema.json`, so the schema, the manifest, this
/// child and the Node host read one number (DV-26). It is the one thing `initialize` pairs on.
const IPC_VERSION: u32 = crate::contract::REVERSE_IPC_VERSION;
const MAX_CONTROL_BYTES: usize = 8192;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Call<'a> {
    id: &'a str,
    method: Method,
    #[serde(borrow)]
    params: &'a RawValue,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Method {
    Initialize,
    Dispatch,
    ObserveAuthorize,
    ObserveNext,
    ObserveCancel,
    ObserveDetach,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Init {
    ipc_version: u32,
    device_id: String,
    credential_sha256: String,
    operations: Vec<String>,
    #[serde(default, deserialize_with = "wire::present")]
    run: Option<RunConfig>,
}

/// The `run` half of an `initialize`, as the trusted host wrote it. Parsed on
/// every host so the frame is read by its shape wherever it arrives; the
/// fields are `pub(super)` because the host that serves a Run installs them
/// (`http.rs`), and this module only hands the value over.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RunConfig {
    pub(super) allow_unsandboxed: bool,
    pub(super) enable_pty: bool,
    pub(super) allow_http_mcp: bool,
    pub(super) stdio_cwd: PathBuf,
}

impl RunConfig {
    pub(super) fn authorization_scope(&self, operations: &HashSet<String>) -> Result<String, Fault> {
        let mut operations: Vec<_> = operations.iter().collect();
        operations.sort_unstable();
        let scope = (
            "device-reverse-scope-v1",
            operations,
            self.allow_unsandboxed,
            self.enable_pty,
            self.allow_http_mcp,
            &self.stdio_cwd,
        );
        let canonical = serde_json_canonicalizer::to_vec(&scope).map_err(|_| {
            Fault::rejected("INVALID_ARGUMENT", "Invalid fixed Device MCP scope")
        })?;
        Ok(format!("{:x}", Sha256::digest(canonical)))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ObservationCall {
    stream_id: String,
    #[serde(default, deserialize_with = "wire::present")]
    authorization: Option<Authorization>,
}

/// The trusted host opens inherited private pipes and supplies bootstrap authority.
#[doc(hidden)]
pub fn run(mut args: impl Iterator<Item = OsString>) -> Result<(), String> {
    if args.next().is_some() || io::stdin().is_terminal() || io::stdout().is_terminal() {
        return Err("Reverse Device requires dedicated inherited stdin and stdout".to_owned());
    }
    serve(io::stdin().lock(), io::stdout())
        .map_err(|error| format!("{}: Private reverse Device channel ended", error.code()))
}

fn parse(frame: &[u8]) -> Result<Call<'_>, SessionError> {
    let call: Call<'_> = serde_json::from_slice(frame).map_err(|_| SessionError::InvalidFrame)?;
    if !wire::id(call.id) {
        return Err(SessionError::InvalidFrame);
    }
    Ok(call)
}

fn initialize(call: &Call<'_>) -> Result<State, Fault> {
    let invalid = || Fault::rejected("INVALID_ARGUMENT", "Invalid private Device initialization");
    let mut init: Init = serde_json::from_str(call.params.get()).map_err(|_| invalid())?;
    if init.ipc_version != IPC_VERSION {
        return Err(Fault::rejected("DEVICE_PROTOCOL_INCOMPATIBLE", "Private Device IPC version differs"));
    }
    if !wire::id(&init.device_id) {
        return Err(invalid());
    }
    if let Some(run) = init.run.as_mut() {
        if !run.stdio_cwd.is_absolute() || run.stdio_cwd.as_os_str().as_encoded_bytes().contains(&0) {
            return Err(invalid());
        }
        run.stdio_cwd = std::fs::canonicalize(&run.stdio_cwd).map_err(|_| {
            Fault::rejected("INVALID_ARGUMENT", "Managed STDIO MCP launch directory is unavailable")
        })?;
    }
    let count = init.operations.len();
    let operations: HashSet<String> = init.operations.into_iter().collect();
    if count != operations.len() {
        return Err(invalid());
    }
    let credential = Credential::from_digest_hex(&init.credential_sha256).map_err(|_| invalid())?;
    let authorization_scope = init.run.as_ref()
        .filter(|run| run.allow_http_mcp)
        .map(|run| run.authorization_scope(&operations))
        .transpose()?;
    let binding = Binding::Reverse { operations };
    let mut state = State::new_bound(init.device_id, credential, binding)
        .map_err(|_| Fault::rejected("DEVICE_UNAVAILABLE", "Private Device profile is unavailable"))?;
    if let Some(run) = init.run {
        state.install_reverse_run(run, authorization_scope)?;
    } else {
        state.install_default_commands()?;
    }
    Ok(state)
}

fn serve(mut input: impl Read, mut output: impl Write + Send) -> Result<(), SessionError> {
    let Some(first) = read_frame(&mut input)? else { return Ok(()) };
    let state = {
        let call = parse(&first)?;
        if call.method != Method::Initialize || first.len() > MAX_CONTROL_BYTES {
            return Err(SessionError::InvalidFrame);
        }
        let state = match initialize(&call) {
            Ok(state) => state,
            Err(fault) => {
                let (code, detail) = fault.code_and_detail();
                return error(&mut output, call.id, code, detail);
            }
        };
        reply(&mut output, call.id, json!({"ipc_version":IPC_VERSION,"identity":state.identity_facts()}))?;
        state
    };
    drop(first);
    let output = Mutex::new(output);
    let result = thread::scope(|workers| {
        let result = receive_operations(&state, &mut input, &output, workers);
        state.closing.store(true, Ordering::Release);
        result
    });
    if !state.finish_commands() {
        return Err(SessionError::CleanupUnverified);
    }
    // The workers have drained. A failed write must still be reported if
    // the reader reached EOF before the worker tried to deliver its reply.
    if result.is_ok() && state.lane_lost_flag.load(Ordering::Acquire) {
        return Err(SessionError::ReplyLost);
    }
    result
}

fn parse_dispatch(
    state: &State,
    call: &Call<'_>,
) -> Result<(wire::Envelope, String), wire::ParseError> {
    if call.method != Method::Dispatch {
        return Err(wire::BAD_REQUEST);
    }
    let request = state.schema.parse(call.params.get().as_bytes())?;
    let fingerprint = request.fingerprint()?;
    Ok((request, fingerprint))
}

fn receive_operations<'scope, 'env>(
    state: &'env State,
    input: &mut impl Read,
    output: &'env Mutex<impl Write + Send>,
    workers: &'scope thread::Scope<'scope, 'env>,
) -> Result<(), SessionError> {
    // This binding's session is always a host session, never the private
    // fixture, so its operations travel the public (non-fixture) lane of the
    // reverse transport.
    let lane = Caller::REVERSE;
    while let Some(frame) = read_frame(input)? {
        let call = parse(&frame)?;
        if call.method != Method::Dispatch {
            // The child has one binding for its lifetime. A second
            // initialization is a protocol violation that ends the stream.
            if call.method == Method::Initialize || frame.len() > MAX_CONTROL_BYTES {
                return Err(SessionError::InvalidFrame);
            }
            receive_observation(state, call, output, workers)?;
            continue;
        }
        let (request, fingerprint) = match parse_dispatch(state, &call) {
            Ok(parsed) => parsed,
            Err(wire::ParseError(code, message)) => {
                error(&mut *output.lock().unwrap(), call.id, code, message)?;
                continue;
            }
        };
        let id = call.id.to_owned();
        // One authorization for the whole request: the subject is reused by
        // every dispatch below, so the credential's SHA-256 and the bound
        // subject are not rebuilt per dispatch.
        let subject = match state.authorize(&request, lane) {
            Ok(subject) => subject.into_owned(),
            Err(fault) => {
                let result = state.operation_receipt(&request, &fingerprint, fault.into());
                reply(&mut *output.lock().unwrap(), &id, result)?;
                continue;
            }
        };
        if request.operation == "capabilities" && !request.probes_sandbox() {
            let outcome = state.execute_authorized(&request, &fingerprint, lane, subject, &|| false);
            let result = state.operation_receipt(&request, &fingerprint, outcome);
            reply(&mut *output.lock().unwrap(), &id, result)?;
            continue;
        }
        spawn(workers, output, &id, |worker_id| move || {
            // A read-only wait may outlast its reply window. Retire that
            // observation considerably before the host's IPC watchdog.
            let deadline = (request.operation == "process.wait")
                .then(|| Instant::now() + Duration::from_secs(30));
            let outcome = state.execute_authorized(&request, &fingerprint, lane, subject, &|| {
                deadline.is_some_and(|deadline| Instant::now() >= deadline)
            });
            let result = state.operation_receipt(&request, &fingerprint, outcome);
            let mut output = output.lock().unwrap();
            let sent = if request.is_mcp_tool_call() {
                write_mcp_reply(&mut *output, &worker_id, result)
            } else {
                reply(&mut *output, &worker_id, result)
            };
            if sent.is_err() {
                state.lane_reply_lost();
            }
        })?;
    }
    Ok(())
}

fn receive_observation<'scope, 'env>(
    state: &'env State,
    call: Call<'_>,
    output: &'env Mutex<impl Write + Send>,
    workers: &'scope thread::Scope<'scope, 'env>,
) -> Result<(), SessionError> {
    let method = call.method;
    let (request, session) = match observation_input(state, &call) {
        Ok(input) => input,
        Err(fault) => return observation_reply(&mut *output.lock().unwrap(), call.id, Err(fault)),
    };
    if method == Method::ObserveDetach {
        // The host's own cleanup, with no caller to verify: it may retire the
        // streams this lane opened and no other, so a bridge that went away
        // cannot end a stream the HTTP lane's caller is still reading.
        session.detach_observation(&request.stream_id, ObservationOwner::Lane(Lane::Reverse));
        return reply(&mut *output.lock().unwrap(), call.id, json!({"ok":true}));
    }
    let authorization = request.authorization.expect("checked observation shape");
    let subject = match state.authenticate(&authorization, Caller::REVERSE) {
        Ok(subject) => subject,
        Err(fault) => return observation_reply(&mut *output.lock().unwrap(), call.id, Err(fault)),
    };
    let id = request.stream_id;
    let authorized = session.authorize_observation(&id, &subject);
    if method == Method::ObserveAuthorize || authorized.is_err() {
        return observation_reply(&mut *output.lock().unwrap(), call.id, authorized.map(|()| json!({"ok":true})));
    }
    if method == Method::ObserveCancel {
        session.detach_observation(&id, ObservationOwner::Subject(&subject));
        return reply(&mut *output.lock().unwrap(), call.id, json!({"ok":true}));
    }
    spawn(workers, output, call.id, |worker_id| move || {
        let result = session.observation_next(&id, &subject, &|| {
            if state.closing.load(Ordering::Acquire) {
                return Err(Fault::rejected("DEVICE_UNAVAILABLE", "Device Runtime is closing"));
            }
            state.authenticate(&authorization, Caller::REVERSE)?;
            Ok(())
        });
        if observation_reply(&mut *output.lock().unwrap(), &worker_id, result).is_err() {
            state.lane_reply_lost();
        }
    })
}

fn observation_input<'a>(state: &'a State, call: &Call<'_>) -> Result<(ObservationCall, &'a Session), Fault> {
    let invalid = || Fault::rejected("INVALID_ARGUMENT", "Invalid private observation request");
    let request: ObservationCall = serde_json::from_str(call.params.get()).map_err(|_| invalid())?;
    if !wire::id(&request.stream_id) || (call.method == Method::ObserveDetach) != request.authorization.is_none() {
        return Err(invalid());
    }
    let session = state.command_session.as_ref().ok_or_else(|| {
        Fault::rejected("DEVICE_UNSUPPORTED", "Device output observation is unavailable")
    })?;
    if state.closing.load(Ordering::Acquire) {
        return Err(Fault::rejected("DEVICE_UNAVAILABLE", "Device Runtime is closing"));
    }
    Ok((request, session))
}

fn spawn<'scope, 'env, F: FnOnce() + Send + 'scope>(
    workers: &'scope thread::Scope<'scope, 'env>, output: &Mutex<impl Write>, id: &str,
    job: impl FnOnce(String) -> F,
) -> Result<(), SessionError> {
    if thread::Builder::new().name("reverse-device-operation".into()).spawn_scoped(workers, job(id.to_owned())).is_err() {
        error(&mut *output.lock().unwrap(), id, "RESOURCE_EXHAUSTED", "Private Device operation worker is unavailable")?;
    }
    Ok(())
}

fn observation_reply(output: &mut impl Write, id: &str, result: Result<Value, Fault>) -> Result<(), SessionError> {
    match result {
        Ok(result) => reply(output, id, result),
        Err(fault) => {
            let (code, detail) = fault.code_and_detail();
            error(output, id, code, detail)
        }
    }
}

fn error(output: &mut impl Write, id: &str, code: &str, message: &str) -> Result<(), SessionError> {
    write_frame(output, &json!({"id":id,"error":{"code":code,"message":message}}))
        .map_err(|_| SessionError::ReplyLost)
}

#[derive(Serialize)]
struct Reply<'a, T> {
    id: &'a str,
    result: T,
}

fn reply(output: &mut impl Write, id: &str, result: impl Serialize) -> Result<(), SessionError> {
    write_frame(output, &Reply { id, result }).map_err(|_| SessionError::ReplyLost)
}

fn write_mcp_reply(output: &mut impl Write, id: &str, result: impl Serialize) -> Result<(), SessionError> {
    let body = serde_json::to_vec(&Reply { id, result }).map_err(|_| SessionError::ReplyLost)?;
    if body.len() > super::MCP_TOOL_CALL_REPLY_BYTES {
        return error(output, id, "RESULT_UNKNOWN", "Private Device receipt exceeds its byte limit");
    }
    output.write_all(&(body.len() as u32).to_be_bytes())
        .and_then(|()| output.write_all(&body))
        .and_then(|()| output.flush())
        .map_err(|_| SessionError::ReplyLost)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_ipc::MAX_FRAME_BYTES;
    use crate::local_ipc::PROTOCOL_VERSION;
    use crate::local_ipc::mcp::{Invocation, McpPool};
    use std::{
        env, fs,
        io::{BufRead, BufReader},
        process::{Command, Stdio},
    };

    const DEVICE: &str = "reverse-pipe-device";
    const PRODUCT: &str = "reverse-pipe-product";
    const TOKEN: &str = "synthetic-reverse-pipe-token";

    fn init() -> Value {
        json!({"id":"init", "method":"initialize", "params":{
            "ipc_version":IPC_VERSION, "device_id":DEVICE,
            "credential_sha256":format!("{:x}", Sha256::digest(TOKEN)),
            "operations":["capabilities", "file.stat"]
        }})
    }

    fn request(operation: &str, params: Value) -> Value {
        json!({"protocol_version":PROTOCOL_VERSION, "device_id":DEVICE, "request_id":"reverse-pipe-request",
            "operation":operation, "params":params, "authorization":{
                "stage":"device_dispatch", "transport":"ws",
                "auth_context":{"kind":"direct_device", "authorization_context_id":"pipe-caller",
                    "product_id":PRODUCT, "product_auth_version":"1", "product_key_version":"1"},
                "device_auth":{"scheme":"bearer", "credential":TOKEN}
            }})
    }

    fn frame(value: &Value) -> Vec<u8> {
        let mut wire = Vec::new();
        write_frame(&mut wire, value).unwrap();
        wire
    }

    fn dispatch(id: &str, request: Value) -> Vec<u8> {
        frame(&json!({"id":id, "method":"dispatch", "params":request}))
    }

    fn next_reply(output: &mut &[u8], id: &str, key: &str) -> Value {
        let body = read_frame(output).unwrap().unwrap();
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(reply["id"], id);
        assert_eq!(reply.as_object().unwrap().len(), 2);
        assert!(reply.get(key).is_some(), "{reply}");
        reply[key].clone()
    }

    // @proves DV-26
    //
    // `initialize` pairs on this one number, and it is not stated here: it is the schema's
    // `initialize.ipc_version` const, carried by the manifest and read from it. A schema that
    // moved without a rebuilt manifest, or a manifest that moved without the schema, fails here.
    #[test]
    fn the_ipc_version_this_binding_pairs_on_is_the_schema_const() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../../../device-protocol/contracts/reverse-host-ipc.schema.json"
        ))
        .unwrap();
        let declared = schema["$defs"]["initialize"]["properties"]["ipc_version"]["const"]
            .as_u64()
            .expect("reverse-host-ipc.schema.json declares initialize.ipc_version as an integer const");
        assert_eq!(u64::from(IPC_VERSION), declared);
        assert_eq!(u64::from(IPC_VERSION), u64::from(crate::contract::REVERSE_IPC_VERSION));
    }

    // @proves DV-28 DV-30 DV-33 DE-04
    #[test]
    fn one_initialization_allows_distinct_callers_with_the_device_credential() {
        let capabilities = request("capabilities", json!({}));
        let mut output = Vec::new();
        assert_eq!(serve(dispatch("too-early", capabilities.clone()).as_slice(), &mut output),
            Err(SessionError::InvalidFrame));
        assert!(output.is_empty());

        let mut wrong_version = init();
        wrong_version["params"]["ipc_version"] = json!(IPC_VERSION + 1);
        assert_eq!(serve(frame(&wrong_version).as_slice(), &mut output), Ok(()));
        assert_eq!(next_reply(&mut output.as_slice(), "init", "error")["code"], "DEVICE_PROTOCOL_INCOMPATIBLE");
        output.clear();

        let mut input = frame(&init());
        let mut other = capabilities.clone();
        other["authorization"]["auth_context"]["product_id"] = json!("other-product");
        input.extend(dispatch("other-product", other));
        for (id, path, value) in [
            ("wrong-transport", "/authorization/transport", "http"),
            ("wrong-token", "/authorization/device_auth/credential", "other-token"),
        ] {
            let mut denied = capabilities.clone();
            *denied.pointer_mut(path).unwrap() = json!(value);
            input.extend(dispatch(id, denied));
        }
        input.extend(dispatch("allowed", capabilities.clone()));
        let mut second = init();
        second["id"] = json!("second-init");
        input.extend(frame(&second));
        input.extend(dispatch("too-late", capabilities));
        assert_eq!(serve(input.as_slice(), &mut output), Err(SessionError::InvalidFrame));
        let mut output = output.as_slice();
        let identity = next_reply(&mut output, "init", "result")["identity"].clone();
        assert_eq!(identity["device_id"], DEVICE);
        let other = next_reply(&mut output, "other-product", "result");
        assert_eq!(other["state"], "completed");
        assert_eq!(other["runtime_instance_id"], identity["runtime_instance_id"]);
        for (id, code) in [("wrong-transport", "CREDENTIAL_INVALID"), ("wrong-token", "CREDENTIAL_INVALID")] {
            let denied = next_reply(&mut output, id, "result");
            assert_eq!(denied["state"], "rejected");
            assert_eq!(denied["result_certainty"], "not_executed");
            assert_eq!(denied["error"]["code"], code, "{denied}");
        }
        let allowed = next_reply(&mut output, "allowed", "result");
        assert_eq!(allowed["state"], "completed");
        assert_eq!(allowed["runtime_instance_id"], identity["runtime_instance_id"]);
        assert!(output.is_empty());
    }

    // @proves DV-30 DV-36
    #[test]
    fn the_child_rejects_an_overlong_frame_from_its_header_alone() {
        for (length, expected) in [
            (MAX_FRAME_BYTES as u32 + 1, SessionError::FrameTooLarge),
            (u32::MAX, SessionError::FrameTooLarge),
            // The exact limit permits allocation and reads the body. This
            // frame then fails because its declared body was never sent.
            (MAX_FRAME_BYTES as u32, SessionError::InvalidFrame),
        ] {
            for initialized in [false, true] {
                let mut input = if initialized { frame(&init()) } else { vec![] };
                input.extend(length.to_be_bytes());
                let mut output = Vec::new();
                assert_eq!(serve(input.as_slice(), &mut output), Err(expected));
                let mut output = output.as_slice();
                if initialized {
                    assert_eq!(next_reply(&mut output, "init", "result")["ipc_version"], IPC_VERSION);
                }
                assert!(output.is_empty());
            }
        }
    }

    fn admitted_stat(sample: &Value, root: &std::path::Path) -> Value {
        let mut stat = request("file.stat", json!({"root":root, "path":"."}));
        stat["runtime_instance_id"] = sample["runtime_instance_id"].clone();
        stat["admission_clock_id"] = sample["clock_id"].clone();
        stat["admission_sample_id"] = sample["sample_id"].clone();
        stat["admission_deadline_at"] = json!(super::super::admission_deadline(
            sample["device_sent_at"].as_str().unwrap(), 30_000,
        ).unwrap());
        stat
    }

    // @proves DV-30 DE-06
    #[test]
    fn a_worker_reply_lost_during_eof_drain_is_not_a_clean_exit() {
        use std::{
            net::{Shutdown, TcpListener, TcpStream},
            sync::{atomic::AtomicBool, mpsc},
        };

        struct SignalEof(TcpStream, mpsc::Sender<()>);
        impl Read for SignalEof {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let read = self.0.read(buf)?;
                if read == 0 {
                    self.1.send(()).unwrap();
                }
                Ok(read)
            }
        }

        struct FailAtEof<'a>(TcpStream, &'a AtomicBool, mpsc::Receiver<()>);
        impl Write for FailAtEof<'_> {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                if self.1.load(Ordering::Acquire) {
                    self.2.recv_timeout(Duration::from_secs(10)).unwrap();
                    return Err(io::Error::from(io::ErrorKind::BrokenPipe));
                }
                self.0.write(bytes)
            }

            fn flush(&mut self) -> io::Result<()> {
                self.0.flush()
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let timeout = Duration::from_secs(10);
        let mut host = TcpStream::connect_timeout(&listener.local_addr().unwrap(), timeout).unwrap();
        let (child, _) = listener.accept().unwrap();
        host.set_write_timeout(Some(timeout)).unwrap();
        child.set_write_timeout(Some(timeout)).unwrap();
        host.set_read_timeout(Some(timeout)).unwrap();
        child.set_read_timeout(Some(timeout)).unwrap();
        let (end, eof) = mpsc::channel();
        let fail = AtomicBool::new(false);
        let work = tempfile::tempdir().unwrap();
        thread::scope(|scope| {
            let reader = SignalEof(child.try_clone().unwrap(), end);
            let writer = FailAtEof(child, &fail, eof);
            let running = scope.spawn(move || serve(reader, writer));
            host.write_all(&frame(&init())).unwrap();
            let initialized: Value = serde_json::from_slice(&read_frame(&mut host).unwrap().unwrap()).unwrap();
            assert_eq!(initialized["result"]["ipc_version"], IPC_VERSION);
            host.write_all(&dispatch("caps", request("capabilities", json!({})))).unwrap();
            let caps: Value = serde_json::from_slice(&read_frame(&mut host).unwrap().unwrap()).unwrap();
            assert_eq!(caps["result"]["state"], "completed");
            let stat = admitted_stat(&caps["result"]["result"]["admission_clock"], work.path());
            fail.store(true, Ordering::Release);
            host.write_all(&dispatch("lost", stat)).unwrap();
            host.shutdown(Shutdown::Write).unwrap();
            assert_eq!(running.join().unwrap(), Err(SessionError::ReplyLost));
        });
    }

    // @proves DV-28 DV-30 DV-32
    #[test]
    fn independent_dispatches_return_correlated_receipts() {
        let bootstrap = serde_json::to_vec(&init()).unwrap();
        let state = initialize(&parse(&bootstrap).unwrap()).unwrap_or_else(|fault| {
            panic!("initialization failed: {}", fault.code_and_detail().0)
        });
        let exchange = |input: Vec<u8>| {
            let output = Mutex::new(Vec::new());
            thread::scope(|workers| receive_operations(&state, &mut input.as_slice(), &output, workers)).unwrap();
            output.into_inner().unwrap()
        };
        let output = exchange(dispatch("caps", request("capabilities", json!({}))));
        let sample = next_reply(&mut output.as_slice(), "caps", "result")["result"]["admission_clock"].clone();
        let work = tempfile::tempdir().unwrap();
        let stat = admitted_stat(&sample, work.path());
        let mut requests = dispatch("first", stat.clone());
        requests.extend(dispatch("second", stat.clone()));
        let output = exchange(requests);
        let mut replies = output.as_slice();
        let mut seen = HashSet::new();
        for _ in 0..2 {
            let frame = read_frame(&mut replies).unwrap().unwrap();
            let receipt: Value = serde_json::from_slice(&frame).unwrap();
            assert_eq!(receipt["result"]["state"], "completed");
            assert!(seen.insert(receipt["id"].as_str().unwrap().to_owned()));
        }
        assert_eq!(seen, HashSet::from(["first".to_owned(), "second".to_owned()]));

        let output = exchange(dispatch("available", stat));
        let completed = next_reply(&mut output.as_slice(), "available", "result");
        assert_eq!(completed["state"], "completed", "{completed}");
        assert_eq!(completed["runtime_instance_id"], sample["runtime_instance_id"]);
        assert_eq!(completed["result"]["exists"], true);
        assert!(!state.closing.load(Ordering::Acquire));
    }

    /// A `run` Device configuration as the trusted host declares it. The two variants differ only
    /// in the declared operation set, which is a legitimate host configuration, never a request input.
    fn run_config() -> RunConfig {
        let raw = json!({
            "allow_unsandboxed": false, "enable_pty": false, "allow_http_mcp": true,
            "stdio_cwd": "/",
        });
        serde_json::from_value(raw).unwrap()
    }

    fn scope_of(config: &RunConfig, operations: &[&str]) -> String {
        let operations: HashSet<String> = operations.iter().map(|op| op.to_string()).collect();
        config
            .authorization_scope(&operations)
            .unwrap_or_else(|fault| panic!("scope derivation failed: {}", fault.code_and_detail().0))
    }

    /// The subject a real reverse caller earns from the verified credential and caller context.
    fn authenticated_subject() -> String {
        let body = serde_json::to_vec(&init()).unwrap();
        let state = initialize(&parse(&body).unwrap()).unwrap_or_else(|fault| {
            panic!("initialization failed: {}", fault.code_and_detail().0)
        });
        let authorization: Authorization = serde_json::from_value(request("capabilities", json!({}))["authorization"].clone()).unwrap();
        state
            .authenticate(&authorization, Caller::REVERSE)
            .unwrap_or_else(|fault| panic!("authentication failed: {}", fault.code_and_detail().0))
            .into_owned()
    }

    /// The domain exactly as `http.rs` derives it for a dispatched `mcp.*` request.
    fn domain_of(scope: &str) -> String {
        let authorization: Authorization = serde_json::from_value(request("capabilities", json!({}))["authorization"].clone()).unwrap();
        authorization.mcp_authorization_domain(&authenticated_subject(), scope)
    }

    struct FixtureProcess(std::process::Child);

    impl Drop for FixtureProcess {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn upstream() -> (tempfile::TempDir, FixtureProcess, String) {
        let node = env::var_os("ANYWHERE_TEST_NODE")
            .map(std::path::PathBuf::from)
            .or_else(|| {
                env::var_os("PATH")
                    .into_iter()
                    .flat_map(|path| env::split_paths(&path).collect::<Vec<_>>())
                    .map(|entry| entry.join(if cfg!(windows) { "node.exe" } else { "node" }))
                    .find(|entry| entry.is_file())
            })
            .expect("Node is required for the synthetic HTTP MCP fixture");
        let node = std::path::absolute(node).unwrap();
        let root = tempfile::tempdir().unwrap();
        let script = root.path().join("reverse-domain-fixture-server.mjs");
        fs::write(
            &script,
            include_str!("../local_ipc/mcp/http/server.mjs"),
        )
        .unwrap();
        let mut child = Command::new(node)
            .arg(&script)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let started = BufReader::new(stdout)
            .lines()
            .map_while(|line| line.ok())
            .next()
            .expect("the synthetic HTTP MCP fixture did not report its port");
        let port = serde_json::from_str::<Value>(&started).unwrap()["port"]
            .as_u64()
            .unwrap() as u16;
        let url = format!("http://127.0.0.1:{port}/mcp");
        (root, FixtureProcess(child), url)
    }

    fn mcp(pool: &McpPool, domain: &str, operation: &str, params: Value) -> Value {
        let params = serde_json::value::to_raw_value(&params).unwrap();
        let call = Invocation {
            runtime_instance_id: "reverse-domain-runtime",
            request_id: "reverse-domain-request",
            namespace: "reverse-domain-session",
            authorization_domain: Some(domain),
            operation,
            params: &params,
        };
        let outcome = match pool.dispatch(call, &|| Ok(()), &|| false) {
            Ok(result) => crate::local_ipc::Outcome::Completed {
                result,
                result_certainty: crate::local_ipc::Certainty::Known,
                page: None,
            },
            Err(fault) => fault.into(),
        };
        serde_json::to_value(outcome).unwrap()
    }

    fn opened(receipt: &Value) -> &str {
        assert_eq!(receipt["state"], "completed", "{receipt}");
        receipt["result"]["instance_id"].as_str().unwrap()
    }

    // @proves TL-29 DV-28
    // @scenario mcp-http-fixed-pool-isolation@69ff4218e72518c7
    #[test]
    fn a_wider_declared_scope_is_another_authorization_domain_and_the_pool_keeps_it_apart() {
        let config = run_config();
        let narrow_scope = scope_of(&config, &["capabilities", "file.stat", "mcp.open", "mcp.send"]);
        let wide_scope = scope_of(&config, &["capabilities", "file.stat", "file.list", "mcp.open", "mcp.send"]);
        // Same Device, product and credential: the scope, and with it the authorization
        // domain the Device derives for a dispatched request, differ by the one operation.
        assert_ne!(narrow_scope, wide_scope);
        let narrow = domain_of(&narrow_scope);
        let wide = domain_of(&wide_scope);
        assert_ne!(narrow, wide);
        let (root, _child, url) = upstream();
        let pool = McpPool::default();
        let open = |domain: &str| {
            mcp(
                &pool,
                domain,
                "mcp.open",
                json!({"transport":"http","root":root.path(),"owner":"owner-one","name":"fixed",
                    "url":url,"headers":{},"timeout_s":4.0,"stateful":false}),
            )
        };
        let narrow_id = opened(&open(&narrow)).to_owned();
        let wide_id = opened(&open(&wide)).to_owned();
        assert_ne!(narrow_id, wide_id, "an equal URL under another domain never shares the instance");
        // The same domain still reuses its own instance.
        assert_eq!(opened(&open(&narrow)), narrow_id);
        // A handle from one domain is not reachable from the other.
        let foreign = mcp(
            &pool,
            &wide,
            "mcp.send",
            json!({"instance_id":narrow_id,"timeout_s":4.0,
                "message":{"jsonrpc":"2.0","id":"foreign","method":"tools/call","params":{}}}),
        );
        assert_eq!(foreign["state"], "rejected", "{foreign}");
        assert_eq!(foreign["result_certainty"], "not_executed");
        assert_eq!(foreign["error"]["code"], "MCP_INSTANCE_NOT_FOUND");
        assert!(pool.finish());
    }
}
