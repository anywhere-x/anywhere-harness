//! The one narrow exit fact the shared Shell, process log and PTY consume.
//!
//! `Job` reads a child's ending once and turns it into this type immediately,
//! so `std::process::ExitStatus` never leaves `job.rs`. A consumer that holds
//! an `ExitFact` has everything it reports: whether the process succeeded, the
//! code the public frames show, and the signal that ended it, if any.
//!
//! # Why not keep `ExitStatus`
//!
//! `ExitStatus` cannot cross to Windows: `ExitStatusExt::signal` does not exist
//! there (verified against the target: `no method named signal`), and its
//! signal value on POSIX means nothing on Windows. The two facts are therefore
//! kept apart — a portable exit code and, on POSIX only, the signal — and this
//! type is the single place they are read.
//!
//! # Why there is one shape, not "exited" and "stopped" variants
//!
//! Whether the device stopped the process is not a property of how it ended.
//! It is a fact the caller already holds from its stop call, and every owner
//! that needs it (the process registry's `EndState`, the terminal's `End`)
//! already records it. Repeating it here would make two variants that are
//! identical for every consumer, so this type does not carry it.

use std::process::ExitStatus;

/// What the device observed about how a process ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ExitFact {
    /// The status the process returned, when it returned one. A process ended
    /// by a signal has none.
    code: Option<i32>,
    /// The POSIX signal that ended the process, when one did. Always `None` on
    /// Windows.
    signal: Option<i32>,
}

impl ExitFact {
    /// Whether the process ended by returning a success status. A process
    /// ended by a signal did not succeed, so this is `false` for it.
    pub(super) fn success(self) -> bool {
        self.code == Some(0)
    }

    /// The code the public frames show as `exit_code`.
    ///
    /// For a process that returned a status this is that status. For a process
    /// ended by a POSIX signal it is `128 + signal`, the number the shipped
    /// POSIX frames have always carried and existing callers assert on (a
    /// stopped command shows `137`). It is one decision here, not a fold
    /// repeated in each consumer.
    pub(super) fn shown_code(self) -> Option<i32> {
        self.code.or_else(|| self.signal.map(|signal| 128 + signal))
    }

    /// The POSIX signal that ended the process, when one did. This is the
    /// evidence a caller checks to confirm a kill landed; it is never turned
    /// back into an exit code.
    pub(super) fn signal(self) -> Option<i32> {
        self.signal
    }
}

/// Turn a `std::process::ExitStatus` into the shared fact.
///
/// This is the only place the platform extension is used, so no consumer
/// reaches for `ExitStatusExt` and no consumer can fold a signal into a code
/// by accident.
pub(super) fn of_status(status: ExitStatus) -> ExitFact {
    let code = status.code();
    #[cfg(unix)]
    let signal = {
        use std::os::unix::process::ExitStatusExt;
        status.signal()
    };
    #[cfg(not(unix))]
    let signal = None;
    ExitFact { code, signal }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_returned_status_has_a_code_and_no_signal() {
        let fact = ExitFact {
            code: Some(7),
            signal: None,
        };
        assert!(!fact.success());
        assert_eq!(fact.signal(), None);
        assert_eq!(fact.shown_code(), Some(7));
    }

    #[test]
    fn a_success_status_is_success() {
        let fact = ExitFact {
            code: Some(0),
            signal: None,
        };
        assert!(fact.success());
        assert_eq!(fact.shown_code(), Some(0));
    }

    #[test]
    fn a_signaled_process_has_no_code_and_keeps_its_signal() {
        let fact = ExitFact {
            code: None,
            signal: Some(9),
        };
        assert!(!fact.success(), "a signaled process did not succeed");
        assert_eq!(fact.signal(), Some(9));
        // The shipped POSIX frames have always shown 137 here.
        assert_eq!(fact.shown_code(), Some(137));
    }
}
