//! How a background process ended, and the three field sets every binding
//! answers with once it has.
//!
//! The POSIX owner (`process.rs`) and the Windows owner (`windows_process.rs`)
//! keep the same records and must answer `process.status`, `process.wait` and
//! `process.terminate` with the same shapes and the same texts; a caller
//! cannot tell from a frame which host answered. The *fact* — ended or not,
//! why, when, and the code the public frames show — is therefore declared
//! once here, and each owner only supplies the values its own launch measured.
//!
//! Nothing here is a platform API: a `SystemTime` and an `Instant`, and the
//! contract's own labels. The two owners differ only in where the values come
//! from (a POSIX log path and its own clock, or a Windows record's), never in
//! how they are written down.

use std::{
    time::{Instant, SystemTime},
    time::UNIX_EPOCH,
};

use serde_json::{Value, json};

#[derive(Clone, Copy)]
pub(super) struct End {
    pub(super) state: EndState,
    pub(super) code: Option<i32>,
    pub(super) observed: Option<(SystemTime, Instant)>,
    pub(super) retired: Instant,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum EndState {
    Exited,
    Stopped,
    Lost,
}

impl EndState {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Exited => "exited",
            Self::Stopped => "stopped",
            Self::Lost => "lost",
        }
    }
}

impl End {
    pub(super) fn terminated(self) -> bool {
        self.state == EndState::Stopped
    }

    pub(super) fn timing(self, launched: Instant) -> (Option<f64>, Option<f64>) {
        self.observed.map_or((None, None), |(wall, clock)| {
            (
                Some(epoch_seconds(wall)),
                Some(clock.saturating_duration_since(launched).as_secs_f64() * 1000.0),
            )
        })
    }
}

/// `process.status`: the facts `process.wait` reports, plus the state label
/// and the output cursor. `output` is `(base_offset, next_offset,
/// log_complete)`.
pub(super) fn status_fields(
    id: &str,
    end: Option<End>,
    log_path: &str,
    started_at: f64,
    timing: (Option<f64>, Option<f64>),
    output: (u64, u64, bool),
) -> Value {
    let mut result = wait_fields(id, end, log_path, started_at, timing);
    result["state"] = json!(end.map_or("running", |end| end.state.label()));
    result["base_offset"] = json!(output.0);
    result["next_offset"] = json!(output.1);
    result["log_complete"] = json!(output.2);
    result
}

/// `process.wait`: the exit facts and the launch's own wall/clock timing.
pub(super) fn wait_fields(
    id: &str,
    end: Option<End>,
    log_path: &str,
    started_at: f64,
    timing: (Option<f64>, Option<f64>),
) -> Value {
    json!({"process_id":id, "exit_code":end.and_then(|end| end.code),
        "terminated":end.is_some_and(End::terminated), "log_path":log_path,
        "started_at":started_at,"finished_at":timing.0,"duration_ms":timing.1})
}

/// `process.terminate`: the stop's own outcome — `stopped` for a stop THIS
/// call asked for, `already_ended` for a process that had ended before it,
/// and `stopping` while the ending is still to be observed.
pub(super) fn termination_fields(id: &str, end: Option<End>, requested: bool) -> Value {
    let status = match end.map(|end| end.state) {
        Some(EndState::Stopped) if requested => "stopped",
        Some(EndState::Exited | EndState::Stopped) => "already_ended",
        Some(EndState::Lost) | None => "stopping",
    };
    json!({"process_id":id,"status":status,"exit_code":end.and_then(|end| end.code),
        "terminated":end.is_some_and(End::terminated)})
}

/// The one cancellation check both owners run before a blocking read: a
/// cancelled observation is `DEVICE_UNAVAILABLE`.
pub(super) fn check_observation(cancelled: &dyn Fn() -> bool) -> Result<(), super::Fault> {
    if cancelled() {
        return Err(super::Fault::rejected(
            "DEVICE_UNAVAILABLE",
            "Local process observation was cancelled",
        ));
    }
    Ok(())
}

/// A log cursor past the end of the output: `INVALID_ARGUMENT`.
pub(super) fn invalid_cursor() -> super::Fault {
    super::files::invalid("Local process log cursor exceeds output")
}

/// A `process_id` this owner does not know: `PROCESS_NOT_FOUND`, with the text
/// every host gives.
pub(super) fn not_found() -> super::Fault {
    super::Fault::rejected("PROCESS_NOT_FOUND", "Local process was not found")
}

/// `SystemTime` as fractional seconds since the epoch; a pre-epoch time is a
/// negative offset. The one conversion both owners print `started_at` with.
pub(super) fn epoch_seconds(time: SystemTime) -> f64 {
    time.duration_since(UNIX_EPOCH).map_or_else(
        |error| -error.duration().as_secs_f64(),
        |time| time.as_secs_f64(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn end(state: EndState) -> Option<End> {
        Some(End {
            state,
            code: None,
            observed: None,
            retired: Instant::now(),
        })
    }

    #[test]
    fn a_stopped_process_reads_stopped_only_when_this_call_asked_for_it() {
        assert_eq!(termination_fields("p", end(EndState::Stopped), true)["status"], "stopped");
        assert_eq!(termination_fields("p", end(EndState::Stopped), false)["status"], "already_ended");
        assert_eq!(termination_fields("p", end(EndState::Exited), true)["status"], "already_ended");
        assert_eq!(termination_fields("p", end(EndState::Lost), true)["status"], "stopping");
        assert_eq!(termination_fields("p", None, true)["status"], "stopping");
    }

    #[test]
    fn only_a_stopped_process_reports_terminated() {
        assert_eq!(termination_fields("p", end(EndState::Stopped), true)["terminated"], true);
        assert_eq!(termination_fields("p", end(EndState::Exited), true)["terminated"], false);
        assert_eq!(termination_fields("p", end(EndState::Lost), true)["terminated"], false);
    }

    #[test]
    fn status_is_running_until_one_end_is_recorded() {
        let status = status_fields("p", None, "/log", 1.0, (None, None), (0, 0, false));
        assert_eq!(status["state"], "running");
        assert_eq!(status["process_id"], "p");
        assert_eq!(status["log_complete"], false);
        let ended = status_fields(
            "p",
            end(EndState::Exited),
            "/log",
            1.0,
            (Some(2.0), Some(1000.0)),
            (0, 8, true),
        );
        assert_eq!(ended["state"], "exited");
        assert_eq!(ended["base_offset"], 0);
        assert_eq!(ended["next_offset"], 8);
        assert_eq!(ended["log_complete"], true);
        assert_eq!(ended["log_path"], "/log");
        assert_eq!(ended["started_at"], 1.0);
        assert_eq!(ended["finished_at"], 2.0);
        assert_eq!(ended["duration_ms"], 1000.0);
    }

    #[test]
    fn a_pre_epoch_wall_time_is_reported_as_a_negative_offset() {
        assert!(epoch_seconds(UNIX_EPOCH) == 0.0);
        assert!(epoch_seconds(UNIX_EPOCH - std::time::Duration::from_secs(2)) < 0.0);
    }
}