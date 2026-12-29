//! DV-31: the Device's RFC3339 labels belong to its monotonic clock domain.

use std::time::{Duration, Instant};

pub(super) fn valid_timestamp(input: &str) -> bool {
    Timestamp::parse(input).is_some()
}

use serde::Deserialize;

use super::http::identifier;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Sample {
    domain: String,
    pub(super) clock_id: String,
    pub(super) sample_id: String,
    runtime_instance_id: String,
    probe_request_id: String,
    device_sent_at: String,
    sample_expires_at: String,
    precision_ms: u64,
    max_rate_error_ppm: u64,
    default_admission_horizon_ms: u64,
    max_admission_horizon_ms: u64,
}

pub(super) struct Clock {
    pub(super) clock_id: String,
    pub(super) sample_id: String,
    pub(super) deadline: String,
    observed_since: Instant,
    horizon_ms: f64,
    /// Test-only: extra elapsed milliseconds attributed to this sample, so a
    /// binding can be observed in the state a long execution reaches on its own
    /// without waiting out the real admission window. Never compiled into a
    /// production build, and never written outside `#[cfg(test)]`.
    #[cfg(test)]
    aged_ms: std::sync::atomic::AtomicU64,
}

impl Sample {
    pub(super) fn verify(self, instance: &str, probe: &str, started: Instant) -> Option<Clock> {
        if self.domain != "device_runtime_monotonic"
            || !identifier(&self.clock_id)
            || !identifier(&self.sample_id)
            || self.runtime_instance_id != instance
            || self.probe_request_id != probe
            || self.precision_ms != 1
            || self.max_rate_error_ppm != 1_000
            || self.default_admission_horizon_ms != 30_000
            || self.max_admission_horizon_ms != 300_000
        {
            return None;
        }
        let sample = Timestamp::parse(&self.device_sent_at)?;
        let expiry = Timestamp::parse(&self.sample_expires_at)?;
        let deadline = sample.advance(30)?;
        if deadline >= expiry {
            return None;
        }
        let clock = Clock {
            clock_id: self.clock_id,
            sample_id: self.sample_id,
            deadline: deadline.to_utc()?,
            observed_since: started,
            horizon_ms: 30_000.0 - f64::from(sample.nanos % 1_000_000) / 1_000_000.0,
            #[cfg(test)]
            aged_ms: std::sync::atomic::AtomicU64::new(0),
        };
        clock.admissible().then_some(clock)
    }
}

/// How much of a sample's life a transfer leaves unused before moving to a
/// fresh one. A transfer sends request after request on one sample, and the
/// Device's clock -- not the engine's -- decides when that sample expires; it
/// may run ahead of the engine's estimate. A chunk sent in the last moment of
/// a sample reaches the Device just past its deadline. So a transfer stops
/// using a sample while it still has time for one more round trip and the
/// Device's drift, instead of at the last millisecond the engine can vouch
/// for. A single request keeps the full horizon: it is sent once, and its
/// refusal costs one retry, where a transfer's would cost the whole copy.
pub(super) const TRANSFER_SAMPLE_MARGIN: Duration = Duration::from_millis(750);

impl Clock {
    pub(super) fn admissible(&self) -> bool {
        // RTT plus elapsed since the probe response is elapsed since probe start.
        // The ppm adjustment and precision allowance bound the Device-domain time.
        let elapsed_ms = self.observed_since.elapsed().as_secs_f64() * 1_000.0;
        #[cfg(test)]
        let elapsed_ms =
            elapsed_ms + self.aged_ms.load(std::sync::atomic::Ordering::Acquire) as f64;
        elapsed_ms * (1001.0 / 999.0) + 1.0 < self.horizon_ms
    }

    /// Whether a transfer may start one more request on this sample: the
    /// same estimate as `admissible`, with `TRANSFER_SAMPLE_MARGIN` of the
    /// horizon held back for the round trip the request still has to make.
    pub(super) fn admissible_for_transfer(&self) -> bool {
        // RTT plus elapsed since the probe response is elapsed since probe start.
        let elapsed_ms = self.observed_since.elapsed().as_secs_f64() * 1_000.0;
        #[cfg(test)]
        let elapsed_ms =
            elapsed_ms + self.aged_ms.load(std::sync::atomic::Ordering::Acquire) as f64;
        elapsed_ms * (1001.0 / 999.0) + 1.0
            < self.horizon_ms - TRANSFER_SAMPLE_MARGIN.as_secs_f64() * 1_000.0
    }

    /// Test-only: attribute enough extra elapsed time to this sample that its
    /// own verdict flips to inadmissible. `clock_id`, `sample_id` and
    /// `deadline` keep the facts the Device verified, so the expired clock is
    /// still recognisably the sample that was bound and a refresh is still a
    /// visibly different sample. Production code cannot reach this: the counter
    /// does not exist outside `#[cfg(test)]`, and `Sample::verify` only returns
    /// clocks it just found admissible.
    /// Test-only: attribute `ms` extra elapsed time to this sample, so a
    /// binding can be observed at a chosen age without waiting. Production
    /// code cannot reach this: the counter does not exist outside
    /// `#[cfg(test)]`.
    #[cfg(test)]
    pub(super) fn age_for_test(&self, ms: u64) {
        self.aged_ms.store(ms, std::sync::atomic::Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn expire_for_test(&self) {
        // Enough to cross the horizon from any elapsed time, and idempotent.
        self.aged_ms.store(
            self.horizon_ms.ceil() as u64 + 1_000,
            std::sync::atomic::Ordering::Release,
        );
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Timestamp {
    /// Seconds since the beginning of Gregorian year 1, adjusted to UTC.
    seconds: i64,
    nanos: u32,
}

impl Timestamp {
    fn parse(raw: &str) -> Option<Self> {
        if !(20..=40).contains(&raw.len()) || !raw.is_ascii() {
            return None;
        }
        let b = raw.as_bytes();
        if b[4] != b'-'
            || b[7] != b'-'
            || !matches!(b[10], b'T' | b't')
            || b[13] != b':'
            || b[16] != b':'
        {
            return None;
        }
        let year = decimal(&raw[..4])?;
        let month = decimal(&raw[5..7])?;
        let day = decimal(&raw[8..10])?;
        let hour = decimal(&raw[11..13])?;
        let minute = decimal(&raw[14..16])?;
        let second = decimal(&raw[17..19])?;
        if year == 0
            || !(1..=12).contains(&month)
            || !(1..=month_days(year, month)).contains(&day)
            || hour > 23
            || minute > 59
            || second > 59
        {
            return None;
        }
        let mut zone = &raw[19..];
        let mut nanos = 0;
        if let Some(fraction) = zone.strip_prefix('.') {
            let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
            if digits == 0 {
                return None;
            }
            let precision = digits.min(9);
            nanos = decimal(&fraction[..precision])? as u32 * 10_u32.pow(9 - precision as u32);
            zone = &fraction[digits..];
        }
        let offset = match zone.as_bytes() {
            [b'Z' | b'z'] => 0,
            [sign @ (b'+' | b'-'), _, _, b':', _, _] => {
                let hours = decimal(&zone[1..3])?;
                let minutes = decimal(&zone[4..6])?;
                if hours > 23 || minutes > 59 {
                    return None;
                }
                let magnitude = hours * 3600 + minutes * 60;
                if *sign == b'-' { -magnitude } else { magnitude }
            }
            _ => return None,
        };
        let days =
            year_start(year) + (1..month).map(|month| month_days(year, month)).sum::<i64>() + day
                - 1;
        Some(Self {
            seconds: days * 86_400 + hour * 3600 + minute * 60 + second - offset,
            nanos,
        })
    }

    fn advance(self, seconds: i64) -> Option<Self> {
        Some(Self {
            seconds: self.seconds.checked_add(seconds)?,
            ..self
        })
    }

    fn to_utc(self) -> Option<String> {
        let days = self.seconds.div_euclid(86_400);
        if !(0..year_start(10_000)).contains(&days) {
            return None;
        }
        let mut year = days / 366 + 1;
        while year_start(year + 1) <= days {
            year += 1;
        }
        let mut day = days - year_start(year);
        let mut month = 1;
        while day >= month_days(year, month) {
            day -= month_days(year, month);
            month += 1;
        }
        let day = day + 1;
        let seconds = self.seconds.rem_euclid(86_400);
        let hour = seconds / 3600;
        let minute = seconds / 60 % 60;
        let second = seconds % 60;
        // Truncating sub-millisecond precision only shortens the admission window.
        let millis = self.nanos / 1_000_000;
        Some(format!(
            "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z"
        ))
    }
}

fn decimal(raw: &str) -> Option<i64> {
    (!raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()))
        .then(|| raw.parse().ok())
        .flatten()
}

fn year_start(year: i64) -> i64 {
    let years = year - 1;
    365 * years + years / 4 - years / 100 + years / 400
}

fn month_days(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

#[cfg(test)]
mod tests {
    use super::Timestamp;

    #[test]
    fn device_clock_uses_reported_time_across_zone_year_and_leap_day() {
        for (input, expected) in [
            ("2032-02-29T23:59:50.123456Z", "2032-03-01T00:00:20.123Z"),
            ("2030-12-31T18:59:52-05:00", "2031-01-01T00:00:22.000Z"),
            ("2031-01-01T00:00:00+00:30", "2030-12-31T23:30:30.000Z"),
        ] {
            assert_eq!(
                Timestamp::parse(input)
                    .and_then(|label| label.advance(30))
                    .and_then(Timestamp::to_utc)
                    .as_deref(),
                Some(expected)
            );
        }
        assert!(Timestamp::parse("2031-02-29T10:00:00+00:00").is_none());
        assert!(Timestamp::parse("2032-02-29T10:00:00+00:0x").is_none());
    }
}
