//! DV-31: expiry during a PTY bootstrap write leaves the child without authority.
//! The PTY user-side path rule that guards every terminal launch.

use std::{
    cell::Cell,
    os::fd::{AsFd, BorrowedFd},
};

use super::*;

struct RetryCommit {
    writer: io::PipeWriter,
    blocked_once: bool,
}

impl AsFd for RetryCommit {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.writer.as_fd()
    }
}

impl Write for RetryCommit {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes == b"}\n" && !self.blocked_once {
            self.blocked_once = true;
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.writer.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

#[test]
fn committed_bootstrap_can_be_read_while_a_writer_is_still_open() {
    let bootstrap = Bootstrap {
        target: Target::Command("printf 'first\nsecond'".into()),
        env: BTreeMap::new(),
    };
    let encoded = serde_json::to_vec(&bootstrap).unwrap();
    let (reader, mut writer) = io::pipe().unwrap();
    let inherited_writer = writer.try_clone().unwrap();
    send_bootstrap(
        &mut writer, &encoded, Instant::now() + Duration::from_secs(30), &|| Ok(()), &|| false,
    ).map_err(|fault| fault.code_and_detail()).unwrap();
    drop(writer);
    // Report an attempted read past the frame immediately, without waiting for a timeout.
    job::nonblocking(&reader).unwrap();
    let decoded = read_bootstrap(io::BufReader::new(reader)).unwrap();
    drop(inherited_writer);
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), encoded);
}

#[test]
fn terminal_launcher_withholds_commit_when_admission_expires_during_write_retry() {
    let bootstrap = Bootstrap {
        target: Target::Command("printf fixture".into()),
        env: BTreeMap::new(),
    };
    let encoded = serde_json::to_vec(&bootstrap).unwrap();
    let (mut reader, writer) = io::pipe().unwrap();
    let mut input = RetryCommit {
        writer,
        blocked_once: false,
    };
    let checks = Cell::new(0);
    let result = send_bootstrap(
        &mut input,
        &encoded,
        Instant::now() + Duration::from_secs(30),
        &|| {
            checks.set(checks.get() + 1);
            if checks.get() == 1 {
                Ok(())
            } else {
                Err(Fault::rejected(
                    "ADMISSION_TIME_UNCERTAIN",
                    "Fixture admission expired",
                ))
            }
        },
        &|| false,
    );
    assert_eq!(result.err().unwrap().error.code, "ADMISSION_TIME_UNCERTAIN");
    assert!(input.blocked_once);
    assert_eq!(checks.get(), 2);
    drop(input);
    let mut received = Vec::new();
    reader.read_to_end(&mut received).unwrap();
    assert_eq!(received, &encoded[..encoded.len() - 1]);
    assert!(read_bootstrap(received.as_slice()).is_err());
}

// `open_slave` answers in two stages that must not be confused:
//
//   1. the lexical pre-check `is_pty_slave_path`, which touches nothing;
//   2. the open, then `isatty` on the opened object.
//
// Both a refused pre-check and a non-terminal object end as `InvalidInput`, so
// one error kind cannot tell them apart. The tests below therefore ask each
// stage its own question: the pre-check is read from `is_pty_slave_path`
// directly, and `open_slave` is used only to confirm what the second stage
// adds. This keeps "the rule admits this name" separate from "this name is a
// usable terminal", which are different facts.

fn admitted_by_rule(path: &str) -> bool {
    is_pty_slave_path(Path::new(path))
}

// The second stage's own answer: the name passed the pre-check, the object was
// opened, and it is not a terminal.
#[cfg(target_os = "macos")]
fn refused_by_open(path: &str) -> bool {
    matches!(
        open_slave(Path::new(path)),
        Err(error) if error.kind() == io::ErrorKind::InvalidInput
    )
}

// Names the rule must refuse, on either host: a relative form, traversal that
// leaves the host's PTY directory, a different directory, and a path with no
// parent at all. Each is refused by the pre-check alone, before any open.
#[test]
fn pty_user_side_rule_refuses_what_is_not_under_the_hosts_pty_directory() {
    for path in [
        "ttys001",
        "/dev/ttys001/../ttys002",
        "/dev/../dev/ttys001",
        "/private/dev/ttys001",
        "/tmp/ttys001",
        "",
        "/",
        "//",
        "/dev/",
    ] {
        assert!(
            !admitted_by_rule(path),
            "{path} must be refused by the pre-check before any open"
        );
    }
    #[cfg(target_os = "linux")]
    for path in [
        "/dev/ttys001",
        "/dev/pts",
        "/dev/pts/",
        "/dev/ptmx",
        "/dev/null",
        "/dev/tty",
    ] {
        assert!(
            !admitted_by_rule(path),
            "{path} is not a devpts PTY user side"
        );
    }
}

// Darwin's rule is exactly "the parent is `/dev`". `Path::parent` is lexical
// and drops `.` components and repeated separators, and the rule looks at
// nothing else, so every name one level under `/dev` has always been admitted
// by the pre-check: the real entry, its alternative spellings, and other
// device files alike. Anything deeper, or `/dev` itself, is not. This states
// existing behaviour; it is not new, and it does not narrow any legal path.
#[cfg(target_os = "macos")]
#[test]
fn darwin_pre_check_admits_exactly_the_names_directly_under_dev() {
    for path in [
        "/dev/ttys987654",
        "/dev/./ttys001",
        "/dev//ttys001",
        "/dev/pts",
        "/dev/null",
        "/dev/ptmx",
        "/dev/tty",
    ] {
        assert!(
            admitted_by_rule(path),
            "{path} is directly under /dev and the pre-check admits it, as before"
        );
    }
    for path in [
        "/dev/pts/0",
        "/dev/ptmx/0",
        "/dev/pts/./0",
        "/dev/pts//0",
        "/dev",
        "/dev/.",
    ] {
        assert!(!admitted_by_rule(path), "{path} is not directly under /dev");
    }
}

// Linux matches the path text `/dev/pts/` followed by the pty number in the
// spelling `ptsname` produces: `0`, or a run of ASCII digits with no leading
// zero. The rule is compared against the whole path text rather than a
// normalising `Path` accessor, so `.` and doubled separators are not
// silently accepted, and a number with a leading zero is refused rather than
// treated as the same entry. The helper only ever receives the kernel's own
// canonical name, so admitting any other spelling would weaken a check that
// guards every terminal launch.
#[cfg(target_os = "linux")]
#[test]
fn linux_pre_check_admits_exactly_the_ptsname_spelling() {
    for path in ["/dev/pts/0", "/dev/pts/1", "/dev/pts/10", "/dev/pts/987654"] {
        assert!(
            admitted_by_rule(path),
            "{path} is the devpts spelling and the pre-check admits it"
        );
    }
    for path in [
        "/dev/pts",
        "/dev/pts/",
        "/dev/pts/ptmx",
        "/dev/pts/0x1",
        "/dev/pts/-1",
        "/dev/pts/ 1",
        "/dev/pts/1/x",
        "/dev/pts/../pts/1",
        "/dev/pts/./0",
        "/dev/pts//0",
        "/dev/./pts/0",
        "/dev/pts/00",
        "/dev/pts/01",
        "/dev/pts/007",
    ] {
        assert!(
            !admitted_by_rule(path),
            "{path} is not the exact devpts spelling"
        );
    }
}

// The pre-check only decides the directory. Whether the opened object is a
// terminal is the second stage's answer: a character device in the same
// directory that is not a terminal passes the pre-check, is opened, and is
// then refused. That is what keeps a non-PTY device from becoming a terminal.
// `/dev/null` exists on every Darwin host and is never a terminal.
#[cfg(target_os = "macos")]
#[test]
fn darwin_pre_check_passes_the_name_on_and_isatty_refuses_a_non_terminal() {
    const NON_TERMINAL: &str = "/dev/null";
    assert!(admitted_by_rule(NON_TERMINAL), "the pre-check admits the name");
    assert!(
        refused_by_open(NON_TERMINAL),
        "{NON_TERMINAL} is not a terminal and must be refused after the open"
    );
}
