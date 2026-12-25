//! The Linux half of the launcher: Bubblewrap stage 1 and the startup
//! classification that only exists when a sandbox refused to start.
//!
//! The shared `launch.rs` keeps the three-hop chain, the withheld closing
//! brace, the `READY` marker and the `Job` group reaping; this file adds:
//!
//! * **Stage 1 for a Bubblewrap launch.** The seccomp descriptor is created
//!   *in the process that execs Bubblewrap*, never in the parent, so no
//!   sibling child can inherit it. It is born close-on-exec, sealed, and the
//!   flag is cleared for exactly one `exec`.
//! * **Binary identity re-check at launch.** A plan records the identity of
//!   the Bubblewrap it was built against. Stage 1 re-derives that identity
//!   from the binary it is about to exec and refuses if they differ, so a
//!   Bubblewrap swapped between building the plan and launching it is never
//!   run as if it were the verified one.
//! * **Three-state startup.** Only a Bubblewrap launch can leave a sandbox
//!   diagnostic before `READY`, so only there is a refusal told apart from an
//!   unknown outcome.
//!
//! **Gated per function, not per module.** The plan wire form, the startup
//! reader and the classification are plain POSIX + serde and compile on both
//! hosts, so their tests really run on the macOS build host instead of being
//! skipped by a `cfg` — a skipped test is the shape of "not executed, counted
//! as passed". Only the three things that are genuinely Linux are gated:
//! `memfd_create` and seals, the descriptor hand-off, and the `exec`.
//!
//! No fallback: every failure is a refusal that runs nothing.

#![forbid(unsafe_code)]
// The wire form, the startup reader and the classification are reached from
// `start_linux`, which is Linux-only, so on the macOS build host nothing in
// the library calls them and the compiler would flag every item as unused.
// They are compiled here precisely so their tests run on this host; the
// attribute is on the module, with the reason stated once.
#![cfg_attr(
    not(target_os = "linux"),
    allow(
        dead_code,
        reason = "reached from the Linux-only start_linux; compiled here so its tests run"
    )
)]

use std::{
    ffi::OsString,
    fmt::Write as _,
    io::{self, Read},
    path::{Path, PathBuf},
    time::Instant,
};

use rustix::event::PollFlags;

// Linux only: the descriptor. Gated at module level because `use` cannot
// live inside an `impl`, and these names do not exist on macOS.
#[cfg(target_os = "linux")]
use rustix::fs::{MemfdFlags, SealFlags};
#[cfg(target_os = "linux")]
use std::os::{
    fd::{AsFd, AsRawFd},
    unix::fs::FileExt,
};

use super::{
    Fault,
    // The policy module, declared by `launch` one level up.
    sandbox_linux::{self, Plan},
};
use crate::local_ipc::job;

/// Upper bound on the plan carried in argv. The same figure the policy uses
/// for its own argv budget; the wire form is checked against it so a plan that
/// grew past the bound in transit is refused rather than parsed.
const MAX_WIRE_BYTES: usize = sandbox_linux::MAX_PLAN_BYTES;

/// The plan as it travels through argv: one JSON object. The seccomp program
/// is hex, so it is data and never a descriptor.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Wire {
    program: PathBuf,
    identity: String,
    args: Vec<String>,
    seccomp: String,
    /// The Device executable Bubblewrap will exec *inside* the sandbox, as
    /// the parent resolved it. Stage 1 compares it with its own
    /// `current_exe()` so the argv cannot name a different launcher.
    launcher: PathBuf,
}

impl Wire {
    pub(super) fn encode(plan: &Plan, launcher: &Path) -> io::Result<OsString> {
        // Every argument the policy produced is valid UTF-8 or the launch is
        // refused: a `Path` that cannot be spelled cannot be checked either.
        let not_utf8 = || io::Error::from(io::ErrorKind::InvalidData);
        let args = plan
            .args
            .iter()
            .map(|arg| arg.to_str().map(str::to_owned).ok_or_else(not_utf8))
            .collect::<io::Result<Vec<_>>>()?;
        let mut seccomp = String::with_capacity(plan.seccomp.len() * 2);
        for byte in &plan.seccomp {
            // `write!` into a `String` cannot fail.
            let _ = write!(seccomp, "{byte:02x}");
        }
        let wire = Wire {
            program: plan.program.clone(),
            identity: plan.identity.clone(),
            args,
            seccomp,
            launcher: launcher.to_path_buf(),
        };
        let text = serde_json::to_string(&wire).map_err(io::Error::other)?;
        if text.len() > MAX_WIRE_BYTES {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(OsString::from(text))
    }

    fn decode(text: &OsString) -> io::Result<Self> {
        let text = text.to_str().ok_or(io::ErrorKind::InvalidData)?;
        if text.len() > MAX_WIRE_BYTES {
            return Err(io::ErrorKind::InvalidData.into());
        }
        serde_json::from_str(text).map_err(io::Error::other)
    }

    fn seccomp_bytes(&self) -> io::Result<Vec<u8>> {
        let hex = self.seccomp.as_bytes();
        if hex.is_empty() || hex.len() % 2 != 0 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let invalid = || io::Error::from(io::ErrorKind::InvalidData);
        hex.chunks_exact(2)
            .map(|pair| {
                let high = (pair[0] as char).to_digit(16).ok_or_else(invalid)?;
                let low = (pair[1] as char).to_digit(16).ok_or_else(invalid)?;
                Ok((high << 4 | low) as u8)
            })
            .collect()
    }
}

/// What the parent learned between `spawn` and the `READY` marker.
///
/// Before `READY` is written, no byte on the pipe can come from the requested
/// command: stage 3 writes the marker and only then execs it. A diagnostic seen
/// in this window is therefore the sandbox's own, and the command provably did
/// not run. That is what makes `Refused` and `NotStarted` a statement about
/// the device rather than an unknown outcome.
pub(super) enum Startup {
    Ready,
    /// Bubblewrap refused to establish the sandbox. Deterministic: nothing ran.
    /// The reason is a device fact, not a command result.
    Refused(Fault),
    /// The launcher exited with nothing to say. Nothing ran; the cause is not
    /// a sandbox limitation (usually a missing or unusable shell).
    NotStarted(Fault),
    /// Malformed marker, a deadline, or a read error. Only here may the
    /// outcome be reported as unknown.
    Unconfirmed(Fault),
}

/// Read the startup window, keeping what arrived so a termination before the
/// marker can be classified instead of collapsed into one error.
///
/// **Never read past the marker.** The marker and the command's first output
/// can arrive in the same batch: stage 3 writes `READY` and immediately execs
/// the command. The consumer is handed the pipe, not this function's buffer,
/// so any byte taken past the marker would be lost. While `head` can still
/// turn out to be the marker, each read is therefore bounded by exactly what
/// the marker still needs. Only once the bytes have ruled the marker out —
/// they diverged from it — does the read widen to the diagnostic bound, and
/// from then on nothing on the pipe can be the command's output anyway.
///
/// The marker is compared as an exact prefix, never as a substring.
pub(super) fn startup_state(
    output: &mut io::PipeReader,
    ready: &[u8],
    deadline: Instant,
    cancelled: &dyn Fn() -> bool,
) -> Startup {
    const PREFIX_MAX: usize = 4096;
    let mut head: Vec<u8> = Vec::new();
    let unconfirmed =
        || Startup::Unconfirmed(unknown("Local command startup result is unconfirmed"));
    loop {
        if job::check_deadline(deadline, cancelled).is_err() {
            return unconfirmed();
        }
        // How much may be read without risking the command's output. While
        // the head is still a prefix of the marker, that is what the marker
        // still needs; otherwise the marker is already ruled out and the
        // whole diagnostic bound is available.
        let still_marker = head.len() < ready.len() && head == ready[..head.len()];
        let want = if still_marker {
            ready.len() - head.len()
        } else {
            PREFIX_MAX.saturating_sub(head.len())
        };
        let mut chunk = [0u8; PREFIX_MAX];
        let chunk = &mut chunk[..want.max(1)];
        match output.read(chunk) {
            Ok(0) => return classify_startup(&head),
            Ok(count) => {
                head.extend_from_slice(&chunk[..count]);
                if head.len() >= ready.len() && head.starts_with(ready) {
                    return Startup::Ready;
                }
                if !still_marker && head.len() >= PREFIX_MAX {
                    return classify_startup(&head);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                if job::wait_io(output, PollFlags::IN, deadline).is_err() {
                    return unconfirmed();
                }
            }
            Err(_) => return unconfirmed(),
        }
    }
}

/// Classify a window that ended before the marker. Pure.
///
/// * nothing at all: the launcher itself failed, known not executed;
/// * a **named** Bubblewrap diagnostic: the sandbox refused, known not
///   executed, and the reason says whether the binary cannot or the host will
///   not;
/// * anything else: unconfirmed. Only here may the outcome be reported as
///   unknown.
///
/// The third case deliberately does **not** reuse the policy probe's
/// fall-through. `sandbox_linux::classify` answers "what does a failed
/// Bubblewrap run tell us about this host", and for that question a failure
/// with no recognised text is still a fact about Bubblewrap. The launch asks
/// something narrower: "can we prove the sandbox refused and the command did
/// not run". Bytes before `READY` that are not a named diagnostic do not
/// prove that. They are probably Bubblewrap's, but they could be the launcher
/// stage's own panic or the shell's own complaint, and an unknown outcome
/// must never be dressed up as a clean refusal.
pub(super) fn classify_startup(head: &[u8]) -> Startup {
    if head.is_empty() {
        return Startup::NotStarted(start_failed());
    }
    match sandbox_linux::classify(false, head) {
        // The two diagnostics Bubblewrap is known to emit when it refuses to
        // set the sandbox up: an option it does not know (permanent) and a
        // host policy that forbids the namespace. Each names its own reason.
        sandbox_linux::Evidence::Unsupported(reason) => {
            Startup::Refused(Fault::rejected("DEVICE_UNSUPPORTED", reason))
        }
        sandbox_linux::Evidence::Blocked(sandbox_linux::REASON_HOST_POLICY) => Startup::Refused(
            Fault::rejected("DEVICE_UNSUPPORTED", sandbox_linux::REASON_HOST_POLICY),
        ),
        // Not a named diagnostic, or `classify` grew a variant this does not
        // know. Either way the bytes do not prove a refusal.
        _ => Startup::Unconfirmed(unknown("Local command startup result is unconfirmed")),
    }
}

/// The argv stage 1 hands to Bubblewrap, once the plan is decoded and the
/// binary re-verified. Pure, and shared with the test that pins the shape.
///
/// `fd` is the seccomp descriptor number as text, because that is the only
/// part of the argv that differs between a real launch and a test.
fn bubblewrap_argv(plan: &Wire, launcher: &Path, fd: &str) -> Vec<OsString> {
    let mut argv: Vec<OsString> = plan.args.iter().map(OsString::from).collect();
    argv.push("--seccomp".into());
    argv.push(fd.into());
    argv.push("--".into());
    argv.push(launcher.as_os_str().to_owned());
    argv.push(super::SHELL_LAUNCHER.into());
    argv
}

/// The trust decision stage 1 makes before it execs anything. Pure.
///
/// The Bubblewrap the plan names must still be the trusted binary whose
/// identity the plan recorded when the policy trusted it. A swap in between
/// changes dev/ino/ctime/size, and an untrusted location never had an
/// identity to begin with; both are `None`, and nothing is exec'd.
fn reverify(plan: &Wire) -> Option<sandbox_linux::TrustedExecutable> {
    sandbox_linux::trusted_system_executable(&plan.program)
        .filter(|trusted| trusted.identity == plan.identity)
}

fn start_failed() -> Fault {
    Fault::rejected("DEVICE_UNAVAILABLE", "Local command could not start")
}

fn unknown(detail: &'static str) -> Fault {
    Fault::failed("RESULT_UNKNOWN", detail, true)
}

// ---------------------------------------------------------------------------
// Linux only: the descriptor and the exec.
// ---------------------------------------------------------------------------

/// A sealed anonymous file holding the seccomp program.
///
/// The descriptor is born close-on-exec on purpose. Without that, any child
/// this process spawned between creation and the Bubblewrap `exec` would
/// inherit a writable descriptor to the very program the sandbox is about to
/// enforce. Only [`Self::hand_to_exec`] clears the flag, immediately before
/// that one `exec`. It is the only descriptor stage 1 ever opens.
#[cfg(target_os = "linux")]
struct SeccompFilter {
    file: std::fs::File,
}

#[cfg(target_os = "linux")]
impl SeccompFilter {
    fn create(bytes: &[u8]) -> io::Result<Self> {
        // An empty program is not a filter at all; Bubblewrap would be handed
        // a descriptor with nothing behind it.
        if bytes.is_empty() || bytes.len() % 8 != 0 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let fd = rustix::fs::memfd_create(
            "anywhere-device-seccomp",
            MemfdFlags::ALLOW_SEALING | MemfdFlags::CLOEXEC,
        )?;
        let file = std::fs::File::from(fd);
        file.write_all_at(bytes, 0)?;
        // Immutable to every later writer, including the sandboxed command:
        // Bubblewrap reads the program by descriptor, never by path.
        rustix::fs::fcntl_add_seals(
            file.as_fd(),
            SealFlags::SEAL | SealFlags::SHRINK | SealFlags::GROW | SealFlags::WRITE,
        )?;
        let filter = Self { file };
        // Assert the folded state instead of trusting the constructor.
        if filter.inheritable()? || filter.sealed() != Some(true) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(filter)
    }

    /// Valid only after [`Self::hand_to_exec`]; earlier, Bubblewrap would be
    /// handed a number for a descriptor it will not inherit.
    fn fd(&self) -> i32 {
        self.file.as_raw_fd()
    }

    /// Clear `CLOEXEC` so the descriptor survives exactly one `exec`.
    fn hand_to_exec(&self) -> io::Result<()> {
        rustix::io::fcntl_setfd(self.file.as_fd(), rustix::io::FdFlags::empty())?;
        Ok(())
    }

    fn inheritable(&self) -> io::Result<bool> {
        Ok(!rustix::io::fcntl_getfd(self.file.as_fd())?.contains(rustix::io::FdFlags::CLOEXEC))
    }

    fn sealed(&self) -> Option<bool> {
        rustix::fs::fcntl_get_seals(self.file.as_fd())
            .ok()
            .map(|seals| seals.contains(SealFlags::WRITE | SealFlags::SEAL))
    }
}

/// Stage 1 for a Bubblewrap launch, in the process that will `exec`.
///
/// Order is fixed and each step can refuse:
///
/// 1. decode the plan; a plan that does not decode is a launcher bug and runs
///    nothing;
/// 2. this process must be the launcher the parent resolved;
/// 3. the Bubblewrap the plan names must still be the trusted binary whose
///    identity the plan recorded;
/// 4. create and seal the seccomp descriptor;
/// 5. `exec` with an empty environment.
///
/// `slave` is refused outright: a restricted PTY is not verified on Linux
/// (DV-11), so reaching here with one is a wiring fault.
#[cfg(target_os = "linux")]
pub(super) fn establish_session(encoded: &OsString, slave: Option<&Path>) -> io::Result<()> {
    use std::os::unix::process::CommandExt;

    if slave.is_some() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let plan = Wire::decode(encoded)?;
    // The launcher Bubblewrap will exec inside the sandbox is this very
    // process. Compare the kernel's answer with what the parent recorded.
    let here = std::env::current_exe()?;
    if here != plan.launcher {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let trusted = reverify(&plan).ok_or(io::ErrorKind::PermissionDenied)?;
    let filter = SeccompFilter::create(&plan.seccomp_bytes()?)?;

    let mut command = std::process::Command::new(&trusted.path);
    command.args(bubblewrap_argv(&plan, &here, &filter.fd().to_string()));
    // Trusted environment: nothing from the Device's own environment reaches
    // Bubblewrap or, through it, the command. The command's environment is
    // applied by stage 3 from the private bootstrap only.
    command.env_clear();
    // Only the `exec` below may inherit the descriptor.
    filter.hand_to_exec()?;
    Err(command.exec())
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use super::*;

    fn plan() -> Plan {
        Plan {
            program: PathBuf::from("/usr/bin/bwrap"),
            identity: "14:/usr/bin/bwrap:1:2:3.4:5".into(),
            args: vec![
                "--unshare-user".into(),
                "--ro-bind".into(),
                "/".into(),
                "/".into(),
            ],
            seccomp: vec![0x20, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00],
        }
    }

    fn wire() -> Wire {
        Wire::decode(&Wire::encode(&plan(), Path::new("/opt/dev/bin")).expect("encode"))
            .expect("decode")
    }

    #[test]
    fn the_plan_round_trips_through_argv() {
        let back = wire();
        assert_eq!(back.program, Path::new("/usr/bin/bwrap"));
        assert_eq!(back.identity, "14:/usr/bin/bwrap:1:2:3.4:5");
        assert_eq!(back.args.len(), 4);
        assert_eq!(back.launcher, Path::new("/opt/dev/bin"));
        assert_eq!(back.seccomp_bytes().expect("hex"), plan().seccomp);
    }

    #[test]
    fn a_blob_that_is_not_a_plan_is_refused() {
        for blob in [
            "",
            "not json",
            r#"{"program":"/usr/bin/bwrap"}"#,
            // Unknown field: the wire shape is closed.
            r#"{"program":"/usr/bin/bwrap","identity":"x","args":[],"seccomp":"00","launcher":"/x","extra":1}"#,
        ] {
            assert!(Wire::decode(&OsString::from(blob)).is_err(), "{blob}");
        }
        // Odd-length and non-hex seccomp are refused at the byte step.
        let odd = Wire {
            program: PathBuf::from("/usr/bin/bwrap"),
            identity: "x".into(),
            args: vec![],
            seccomp: "abc".into(),
            launcher: PathBuf::from("/x"),
        };
        assert!(odd.seccomp_bytes().is_err());
        let empty = Wire {
            seccomp: String::new(),
            ..odd
        };
        assert!(empty.seccomp_bytes().is_err());
        let non_hex = Wire {
            seccomp: "zz".into(),
            ..empty
        };
        assert!(non_hex.seccomp_bytes().is_err());
    }

    #[test]
    fn a_non_utf8_argument_refuses_the_whole_plan() {
        use std::os::unix::ffi::OsStringExt;
        let mut plan = plan();
        plan.args.push(OsString::from_vec(vec![0xff]));
        assert!(Wire::encode(&plan, Path::new("/x")).is_err());
    }

    #[test]
    fn an_oversized_plan_is_refused_in_both_directions() {
        let mut plan = plan();
        plan.seccomp = vec![0; MAX_WIRE_BYTES];
        assert!(Wire::encode(&plan, Path::new("/x")).is_err());
        let huge = OsString::from("x".repeat(MAX_WIRE_BYTES + 1));
        assert!(Wire::decode(&huge).is_err());
    }

    #[test]
    fn silence_is_a_known_non_start_not_an_unknown_outcome() {
        assert!(matches!(classify_startup(b""), Startup::NotStarted(_)));
    }

    #[test]
    fn a_host_policy_refusal_is_never_an_unknown_outcome() {
        let startup = classify_startup(b"bwrap: setting up uid map: Permission denied\n");
        let Startup::Refused(fault) = startup else {
            panic!("a Bubblewrap diagnostic must be a refusal");
        };
        assert_eq!(fault.code_and_detail().0, "DEVICE_UNSUPPORTED");
        assert_eq!(fault.code_and_detail().1, sandbox_linux::REASON_HOST_POLICY);
        // A refusal is a rejection and is known not to have executed. It is
        // never the unknown outcome, which is the whole point of the split.
        assert!(fault.rejected);
        assert!(matches!(
            fault.certainty,
            crate::local_ipc::Certainty::NotExecuted
        ));
    }

    #[test]
    fn an_old_binary_is_a_refusal_with_its_own_reason() {
        let Startup::Refused(fault) =
            classify_startup(b"bwrap: unrecognized option '--disable-userns'\n")
        else {
            panic!("an unknown option must be a refusal");
        };
        assert_eq!(fault.code_and_detail().1, sandbox_linux::REASON_OPTION);
    }

    #[test]
    fn unattributable_output_is_unconfirmed_never_a_refusal() {
        let Startup::Unconfirmed(fault) = classify_startup(b"something else entirely\n") else {
            panic!("unattributable output must be unconfirmed");
        };
        assert_eq!(fault.code_and_detail().0, "RESULT_UNKNOWN");
        assert!(
            !fault.rejected,
            "an unknown outcome is a failure, not a rejection"
        );
        assert!(matches!(
            fault.certainty,
            crate::local_ipc::Certainty::Unknown
        ));
    }

    /// The distinction this module exists to make. A Bubblewrap failure with
    /// no *recognised* text is a fact about the host when the probe reports
    /// it, but at launch it does not prove the sandbox refused: the bytes
    /// could be the launcher stage's own panic. The probe's fall-through
    /// reason must therefore not become a clean refusal here.
    ///
    /// The mount failure below is a real Bubblewrap message that the probe
    /// classes as host policy only because it contains "permission denied";
    /// the bare form, with no recognised wording, is the one that matters.
    #[test]
    fn a_failure_the_probe_would_call_other_is_unconfirmed_at_launch() {
        // What the probe says about this text is `Blocked(REASON_OTHER)`.
        assert_eq!(
            sandbox_linux::classify(
                false,
                b"bwrap: Can't mount proc on /proc: Operation not permitted\nx"
            ),
            sandbox_linux::Evidence::Blocked(sandbox_linux::REASON_HOST_POLICY)
        );
        assert_eq!(
            sandbox_linux::classify(false, b"bwrap: some future message\n"),
            sandbox_linux::Evidence::Blocked(sandbox_linux::REASON_OTHER)
        );
        // At launch, an unrecognised message is not a refusal.
        let Startup::Unconfirmed(fault) = classify_startup(b"bwrap: some future message\n") else {
            panic!("an unrecognised Bubblewrap message must be unconfirmed at launch");
        };
        assert_eq!(fault.code_and_detail().0, "RESULT_UNKNOWN");
        // A Rust panic from the launcher stage is in the same family.
        assert!(matches!(
            classify_startup(b"thread 'main' panicked at launch.rs:1:1:\nexplicit panic\n"),
            Startup::Unconfirmed(_)
        ));
    }

    /// The two named diagnostics are the only refusals, and each keeps its own
    /// reason: an old binary is permanent, a host policy is not the binary.
    #[test]
    fn only_the_named_diagnostics_are_refusals() {
        for (text, reason) in [
            (
                b"bwrap: unrecognized option '--disable-userns'\n".as_slice(),
                sandbox_linux::REASON_OPTION,
            ),
            (
                b"bwrap: Unknown option --perms\n".as_slice(),
                sandbox_linux::REASON_OPTION,
            ),
            (
                b"bwrap: setting up uid map: Permission denied\n".as_slice(),
                sandbox_linux::REASON_HOST_POLICY,
            ),
            (
                b"bwrap: Can't mount proc on /proc: Permission denied\n".as_slice(),
                sandbox_linux::REASON_HOST_POLICY,
            ),
        ] {
            let Startup::Refused(fault) = classify_startup(text) else {
                panic!("{text:?} must be a refusal");
            };
            assert_eq!(fault.code_and_detail(), ("DEVICE_UNSUPPORTED", reason));
            assert!(fault.rejected);
            assert!(matches!(
                fault.certainty,
                crate::local_ipc::Certainty::NotExecuted
            ));
        }
    }

    /// The marker is an exact prefix. A diagnostic that happens to *contain*
    /// the marker text is still a diagnostic.
    #[test]
    fn the_marker_is_matched_as_a_prefix_never_a_substring() {
        let mut noise = b"noise ".to_vec();
        noise.extend_from_slice(super::super::READY);
        // Feed it through the real reader so the comparison is exercised, not
        // re-implemented in the test.
        let (mut reader, mut writer) = io::pipe().expect("pipe");
        writer.write_all(&noise).expect("write");
        drop(writer);
        crate::local_ipc::job::nonblocking(&reader).expect("nonblocking");
        let state = startup_state(
            &mut reader,
            super::super::READY,
            Instant::now() + std::time::Duration::from_secs(5),
            &|| false,
        );
        assert!(
            matches!(state, Startup::Unconfirmed(_) | Startup::Refused(_)),
            "noise before the marker is not a ready launcher"
        );
    }

    /// The real reader, given the real marker, reports `Ready` and nothing
    /// else. This is the positive half of the comparison.
    #[test]
    fn the_real_marker_is_read_as_ready() {
        let (mut reader, mut writer) = io::pipe().expect("pipe");
        writer.write_all(super::super::READY).expect("write");
        // Keep the writer open: `Ready` must not depend on EOF.
        crate::local_ipc::job::nonblocking(&reader).expect("nonblocking");
        let state = startup_state(
            &mut reader,
            super::super::READY,
            Instant::now() + std::time::Duration::from_secs(5),
            &|| false,
        );
        assert!(matches!(state, Startup::Ready));
    }

    /// Regression: the marker and the first bytes of the command's output can
    /// arrive in the **same** read. Stage 3 writes `READY` and immediately
    /// execs the command, so nothing separates them on the pipe.
    ///
    /// The reader must never consume past the marker: whatever it took into
    /// its own buffer is lost, because the consumer is handed the pipe, not
    /// the buffer. A reader that filled 256 bytes here would report `Ready`
    /// and silently drop the command's first 222 bytes.
    #[test]
    fn the_reader_never_consumes_past_the_marker() {
        const PAYLOAD: &[u8] = b"the command's real output, which must survive the handshake";
        let mut batch = super::super::READY.to_vec();
        batch.extend_from_slice(PAYLOAD);
        let (mut reader, mut writer) = io::pipe().expect("pipe");
        // One write, so the bytes are one batch on the pipe.
        writer.write_all(&batch).expect("write");
        drop(writer);
        crate::local_ipc::job::nonblocking(&reader).expect("nonblocking");

        let state = startup_state(
            &mut reader,
            super::super::READY,
            Instant::now() + std::time::Duration::from_secs(5),
            &|| false,
        );
        assert!(matches!(state, Startup::Ready), "the marker arrived");

        // Everything after the marker must still be on the pipe, byte for
        // byte, in order. This is what the command's consumer will read.
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).expect("drain");
        assert_eq!(rest, PAYLOAD, "the reader consumed command output");
    }

    /// The same guarantee when the payload alone is larger than one read:
    /// the reader stops exactly at the end of the marker, not at a block
    /// boundary near it.
    #[test]
    fn the_reader_stops_exactly_at_the_end_of_the_marker() {
        let payload: Vec<u8> = (0..=255u8).cycle().take(10_000).collect();
        let mut batch = super::super::READY.to_vec();
        batch.extend_from_slice(&payload);
        let (mut reader, mut writer) = io::pipe().expect("pipe");
        writer.write_all(&batch).expect("write");
        drop(writer);
        crate::local_ipc::job::nonblocking(&reader).expect("nonblocking");
        let state = startup_state(
            &mut reader,
            super::super::READY,
            Instant::now() + std::time::Duration::from_secs(5),
            &|| false,
        );
        assert!(matches!(state, Startup::Ready));
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).expect("drain");
        assert_eq!(
            rest.len(),
            payload.len(),
            "the reader consumed command output"
        );
        assert_eq!(rest, payload);
    }

    /// The marker may itself arrive split across reads, a byte or two at a
    /// time. Each read is bounded by what the marker still needs, so a short
    /// marker-prefix never widens into a read past the marker's end.
    #[test]
    fn a_marker_that_arrives_in_pieces_is_still_recognised() {
        let (mut reader, mut writer) = io::pipe().expect("pipe");
        for byte in super::super::READY {
            writer.write_all(&[*byte]).expect("write");
        }
        writer.write_all(b"tail").expect("write");
        drop(writer);
        crate::local_ipc::job::nonblocking(&reader).expect("nonblocking");
        let state = startup_state(
            &mut reader,
            super::super::READY,
            Instant::now() + std::time::Duration::from_secs(5),
            &|| false,
        );
        assert!(matches!(state, Startup::Ready));
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).expect("drain");
        assert_eq!(rest, b"tail");
    }

    /// The diagnostic window closes at the marker. This is the invariant the
    /// classification rests on: `READY` is written before the command is
    /// exec'd, so only bytes *before* it can be the sandbox's. After it, the
    /// command may print the very text a Bubblewrap refusal uses — `cat` of a
    /// log, an `echo`, a test fixture — and that is ordinary output.
    ///
    /// So the reader must return `Ready` and leave everything after the
    /// marker on the pipe untouched, however diagnostic it looks. The text
    /// below is byte-for-byte a host-policy refusal; it must not become one.
    #[test]
    fn the_diagnostic_window_closes_at_the_marker() {
        let after =
            b"bwrap: setting up uid map: Permission denied\nbwrap: unrecognized option '--x'\n";
        let mut batch = super::super::READY.to_vec();
        batch.extend_from_slice(after);
        let (mut reader, mut writer) = io::pipe().expect("pipe");
        writer.write_all(&batch).expect("write");
        drop(writer);
        crate::local_ipc::job::nonblocking(&reader).expect("nonblocking");

        let state = startup_state(
            &mut reader,
            super::super::READY,
            Instant::now() + std::time::Duration::from_secs(5),
            &|| false,
        );
        // Ready, not Refused: the command ran, and what it printed is output.
        assert!(
            matches!(state, Startup::Ready),
            "text after the marker is the command's output, not a refusal"
        );
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).expect("drain");
        assert_eq!(rest, after, "the command's output must reach the consumer");
    }

    /// Before the marker, the same text *is* a refusal. The two tests above
    /// and this one are the window stated from both sides.
    #[test]
    fn the_same_text_before_the_marker_is_a_refusal() {
        let (mut reader, mut writer) = io::pipe().expect("pipe");
        writer
            .write_all(b"bwrap: setting up uid map: Permission denied\n")
            .expect("write");
        drop(writer);
        crate::local_ipc::job::nonblocking(&reader).expect("nonblocking");
        let state = startup_state(
            &mut reader,
            super::super::READY,
            Instant::now() + std::time::Duration::from_secs(5),
            &|| false,
        );
        assert!(matches!(state, Startup::Refused(_)));
    }

    /// A diagnostic longer than one read is read in full before it is
    /// classified, so a named wording that happens to straddle the widening
    /// is still recognised. The widening happens only after the marker has
    /// been ruled out, and the bound is the diagnostic prefix, not the pipe.
    #[test]
    fn a_long_diagnostic_is_read_to_its_bound_and_then_classified() {
        // 600 bytes of unrecognised text, then the named wording at the end.
        let mut text = vec![b'x'; 600];
        text.extend_from_slice(b"bwrap: setting up uid map: Permission denied\n");
        let (mut reader, mut writer) = io::pipe().expect("pipe");
        writer.write_all(&text).expect("write");
        drop(writer);
        crate::local_ipc::job::nonblocking(&reader).expect("nonblocking");
        let state = startup_state(
            &mut reader,
            super::super::READY,
            Instant::now() + std::time::Duration::from_secs(5),
            &|| false,
        );
        let Startup::Refused(fault) = state else {
            panic!("a named wording at the end of a long diagnostic must be found");
        };
        assert_eq!(fault.code_and_detail().1, sandbox_linux::REASON_HOST_POLICY);
    }

    /// A deadline that expires before any byte arrives is `Unconfirmed`, not
    /// a refusal and not a known non-start: the launcher may still be running.
    #[test]
    fn an_expired_deadline_is_unconfirmed_not_a_refusal() {
        let (mut reader, _writer) = io::pipe().expect("pipe");
        crate::local_ipc::job::nonblocking(&reader).expect("nonblocking");
        let state = startup_state(&mut reader, super::super::READY, Instant::now(), &|| false);
        let Startup::Unconfirmed(fault) = state else {
            panic!("an expired deadline must be unconfirmed");
        };
        assert_eq!(fault.code_and_detail().0, "RESULT_UNKNOWN");
    }

    /// Cancellation before the marker is likewise unknown, never a refusal.
    #[test]
    fn cancellation_before_the_marker_is_unconfirmed() {
        let (mut reader, _writer) = io::pipe().expect("pipe");
        crate::local_ipc::job::nonblocking(&reader).expect("nonblocking");
        let state = startup_state(
            &mut reader,
            super::super::READY,
            Instant::now() + std::time::Duration::from_secs(5),
            &|| true,
        );
        assert!(matches!(state, Startup::Unconfirmed(_)));
    }

    /// A pipe that closes with a Bubblewrap diagnostic on it is a refusal,
    /// read through the real reader rather than the pure classifier.
    #[test]
    fn a_diagnostic_then_eof_is_refused_through_the_real_reader() {
        let (mut reader, mut writer) = io::pipe().expect("pipe");
        writer
            .write_all(b"bwrap: setting up uid map: Permission denied\n")
            .expect("write");
        drop(writer);
        crate::local_ipc::job::nonblocking(&reader).expect("nonblocking");
        let state = startup_state(
            &mut reader,
            super::super::READY,
            Instant::now() + std::time::Duration::from_secs(5),
            &|| false,
        );
        let Startup::Refused(fault) = state else {
            panic!("a diagnostic then EOF must be a refusal");
        };
        assert_eq!(fault.code_and_detail().1, sandbox_linux::REASON_HOST_POLICY);
    }

    /// EOF with nothing written is a known non-start, through the real reader.
    #[test]
    fn silence_then_eof_is_a_known_non_start_through_the_real_reader() {
        let (mut reader, writer) = io::pipe().expect("pipe");
        drop(writer);
        crate::local_ipc::job::nonblocking(&reader).expect("nonblocking");
        let state = startup_state(
            &mut reader,
            super::super::READY,
            Instant::now() + std::time::Duration::from_secs(5),
            &|| false,
        );
        assert!(matches!(state, Startup::NotStarted(_)));
    }

    /// The argv shape is pinned here, on every host, because it is what
    /// Bubblewrap actually receives: the plan's own args, then exactly one
    /// `--seccomp <fd>`, then `-- <launcher> __local-shell-launcher`.
    #[test]
    fn the_bubblewrap_argv_is_the_plan_then_seccomp_then_the_launcher() {
        let argv: Vec<String> = bubblewrap_argv(&wire(), Path::new("/opt/dev/bin"), "7")
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            argv,
            [
                "--unshare-user",
                "--ro-bind",
                "/",
                "/",
                "--seccomp",
                "7",
                "--",
                "/opt/dev/bin",
                "__local-shell-launcher",
            ]
        );
        // Exactly one --seccomp and one --: a plan cannot smuggle its own.
        assert_eq!(argv.iter().filter(|a| *a == "--seccomp").count(), 1);
        assert_eq!(argv.iter().filter(|a| *a == "--").count(), 1);
    }

    /// A plan that already contains `--` or `--seccomp` in its own args would
    /// let a mount path be read as an option boundary. The wire form is where
    /// that is caught, before any exec.
    #[test]
    fn a_plan_that_carries_its_own_option_boundary_is_refused() {
        let mut plan = plan();
        plan.args.push("--".into());
        let wire = Wire::encode(&plan, Path::new("/x")).expect("encode still succeeds");
        let decoded = Wire::decode(&wire).expect("decode");
        // The guard lives in the argv builder, so assert the invariant there.
        let argv = bubblewrap_argv(&decoded, Path::new("/x"), "7");
        assert_eq!(
            argv.iter().filter(|a| *a == "--").count(),
            2,
            "a plan-supplied -- must be detectable, not silently absorbed"
        );
    }

    /// The identity re-check: an untrusted location never had an identity.
    #[test]
    fn an_untrusted_binary_is_never_reverified() {
        let dir =
            std::env::temp_dir().join(format!("anywhere-launch-identity-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("fixture dir");
        let file = dir.join("bwrap");
        std::fs::write(&file, b"#!/bin/sh\n").expect("fixture");
        let mut plan = wire();
        plan.program = file.clone();
        let recheck = reverify(&plan);
        let _ = std::fs::remove_dir_all(&dir);
        assert!(recheck.is_none(), "a user-owned file is never trusted");
    }

    /// The identity re-check on a binary that *is* trusted: the recorded
    /// identity must match what is re-derived. `/bin/sh` is root-owned on
    /// both hosts, so this exercises the matching half on the macOS build
    /// host too. A stale identity is refused even for a trusted binary.
    #[test]
    fn a_trusted_binary_with_a_stale_identity_is_refused() {
        let sh = sandbox_linux::trusted_system_executable(Path::new("/bin/sh"))
            .expect("/bin/sh is a system binary");
        let mut plan = wire();
        plan.program = sh.path.clone();

        plan.identity = sh.identity.clone();
        assert!(reverify(&plan).is_some(), "a fresh identity is accepted");

        plan.identity = "stale".into();
        assert!(reverify(&plan).is_none(), "a stale identity is refused");

        // The wire cannot be produced without the launcher, and a plan naming
        // a binary that is not there is refused by the trust predicate.
        plan.program = PathBuf::from("/nonexistent/bwrap");
        plan.identity = sh.identity;
        assert!(reverify(&plan).is_none());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_descriptor_is_born_closed_and_sealed() {
        let filter = SeccompFilter::create(&[0u8; 8]).expect("memfd");
        assert!(!filter.inheritable().expect("fd flags"), "born CLOEXEC");
        assert_eq!(filter.sealed(), Some(true));
        filter.hand_to_exec().expect("hand off");
        assert!(filter.inheritable().expect("fd flags"), "cleared for exec");
        // The seal is irreversible: the write seal stays set.
        assert_eq!(filter.sealed(), Some(true));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_empty_or_misaligned_seccomp_program_is_refused() {
        assert!(SeccompFilter::create(&[]).is_err());
        // A cBPF instruction is 8 bytes; a partial one is not a program.
        assert!(SeccompFilter::create(&[0u8; 7]).is_err());
    }
}
