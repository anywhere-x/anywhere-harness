//! DE-05 local-clock conversion for requests that carry an original deadline.

use std::time::Duration;

use tokio::time::Instant;

use super::{Failure, expired};

pub(super) const MAX_TICK_MS: u64 = 9_007_199_254_740_991;
const RATE_MIN: u128 = 999;
const RATE_MAX: u128 = 1001;

pub(crate) struct OwnerClock {
    pub(super) connection_id: String,
    pub(super) elapsed_ms: u64,
    pub(super) received_at: Instant,
}

/// The caller's original cutoff and the observation from its pinned connection.
/// A same-node call uses only `at`.
#[derive(Clone, Copy)]
pub(crate) struct SendDeadline<'a> {
    pub(crate) at: Instant,
    pub(crate) owner_clock: Option<&'a OwnerClock>,
}

impl OwnerClock {
    pub(super) fn send_before(&self, connection: &str, at: Instant) -> Result<u64, Failure> {
        if self.connection_id != connection {
            return Err(Failure::refused("RUNTIME_INSTANCE_MISMATCH"));
        }
        let span = at.checked_duration_since(self.received_at).ok_or_else(expired)?;
        // The caller has already bounded `at` by the current reply budget. This
        // span includes the sample's age. The sample predates its receipt, so
        // rounding down and allowing for clock drift can only shorten the window.
        let span_ms = span.as_millis() * RATE_MIN / RATE_MAX;
        if span_ms == 0 {
            return Err(expired());
        }
        u64::try_from(span_ms)
            .ok()
            .and_then(|span| self.elapsed_ms.checked_add(span))
            .filter(|tick| *tick <= MAX_TICK_MS)
            .ok_or_else(unverifiable)
    }
}

pub(super) fn tick(epoch: Instant, now: Instant) -> Option<u64> {
    let elapsed = now.checked_duration_since(epoch)?.as_millis();
    u64::try_from(elapsed).ok().filter(|ms| *ms <= MAX_TICK_MS)
}

pub(super) fn cutoff(
    epoch: Instant,
    send_before_ms: u64,
    now: Instant,
) -> Result<Instant, Failure> {
    // Checking the origin also rejects a clock observation before this connection.
    let current = tick(epoch, now).ok_or_else(unverifiable)?;
    if current >= send_before_ms {
        return Err(expired());
    }
    epoch
        .checked_add(Duration::from_millis(send_before_ms))
        .ok_or_else(unverifiable)
}

pub(super) fn unverifiable() -> Failure {
    Failure::refused("ADMISSION_TIME_UNCERTAIN")
}

#[cfg(test)]
mod tests {
    use super::*;

    // @proves DE-05
    #[test]
    fn converts_only_the_original_window_and_refuses_at_the_owner_cutoff() {
        let owner_epoch = Instant::now();
        let caller_received = owner_epoch + Duration::from_secs(100);
        let sample = OwnerClock {
            connection_id: "connection".into(),
            elapsed_ms: 300,
            received_at: caller_received,
        };
        let at = caller_received + Duration::from_millis(1_001);
        let tick = sample.send_before("connection", at).unwrap();
        assert_eq!(tick, 1_299);
        let owner_at = owner_epoch + Duration::from_millis(tick);
        assert_eq!(cutoff(owner_epoch, tick, owner_at - Duration::from_nanos(1)), Ok(owner_at));
        assert_eq!(cutoff(owner_epoch, tick, owner_at).unwrap_err().code, "REQUEST_EXPIRED");
        assert_eq!(sample.send_before("connection", caller_received).unwrap_err().code, "REQUEST_EXPIRED");
        assert_eq!(sample.send_before("replacement", at).unwrap_err().code, "RUNTIME_INSTANCE_MISMATCH");
    }

    // @proves DE-05
    #[test]
    fn a_recent_dispatch_window_is_valid_with_an_older_same_connection_sample() {
        let owner_epoch = Instant::now();
        let caller_received = owner_epoch + Duration::from_secs(10);
        let sample = OwnerClock {
            connection_id: "connection".into(),
            elapsed_ms: 10_000,
            received_at: caller_received,
        };
        let now = caller_received + Duration::from_secs(65);
        let at = now + Duration::from_secs(3);
        let reply_by = now + Duration::from_secs(60);
        let deadlines = super::super::Deadlines::new(reply_by, Some(at));
        let tick = sample.send_before("connection", deadlines.send_by).unwrap();
        assert_eq!(tick, 77_864);
        let owner_at = cutoff(owner_epoch, tick, now).unwrap();
        assert!(owner_at > now);
        assert!(owner_at <= at);
    }
}
