use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use serde::Serialize;
use sha2::Sha256;

use super::{StartupError, wire::Envelope};
use crate::local_ipc::Fault;

const DEFAULT_HORIZON_MS: u64 = 30_000;
const MAX_HORIZON_MS: u64 = 300_000;
const SAMPLE_LIFETIME_MS: u64 = 330_000;
const SIGNED_BYTES: usize = 24;
const SAMPLE_BYTES: usize = SIGNED_BYTES + 32;

pub(super) struct Clock {
    start: Instant,
    anchor_ms: u64,
    id: String,
    key: [u8; 32],
}

#[derive(Serialize)]
pub(super) struct Sample<'a> {
    domain: &'static str,
    clock_id: &'a str,
    sample_id: String,
    runtime_instance_id: &'a str,
    probe_request_id: &'a str,
    device_sent_at: String,
    sample_expires_at: String,
    precision_ms: u64,
    max_rate_error_ppm: u64,
    default_admission_horizon_ms: u64,
    max_admission_horizon_ms: u64,
}

impl Clock {
    pub(super) fn new() -> Result<Self, StartupError> {
        let mut nonce = [0; 16];
        let mut key = [0; 32];
        getrandom::fill(&mut nonce).map_err(|_| StartupError::Random)?;
        getrandom::fill(&mut key).map_err(|_| StartupError::Random)?;
        let anchor_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|time| u64::try_from(time.as_millis()).ok())
            .ok_or(StartupError::Clock)?;
        Ok(Self {
            start: Instant::now(),
            anchor_ms,
            id: format!("{:032x}", u128::from_be_bytes(nonce)),
            key,
        })
    }

    pub(super) fn verify(&self, request: &Envelope, subject: &str) -> Result<(), Fault> {
        let (Some(clock), Some(sample), Some(deadline)) = (
            &request.admission_clock_id,
            &request.admission_sample_id,
            &request.admission_deadline_at,
        ) else {
            return Err(unverifiable());
        };
        if clock != &self.id {
            return Err(unverifiable());
        }
        let mut signed = [0; SAMPLE_BYTES];
        if URL_SAFE_NO_PAD.decode_slice(sample, &mut signed).ok() != Some(SAMPLE_BYTES) {
            return Err(unverifiable());
        }
        let (sample, signature) = signed.split_at(SIGNED_BYTES);
        self.mac(subject, sample)
            .verify_slice(signature)
            .map_err(|_| unverifiable())?;
        let issued = u64::from_be_bytes(sample[..8].try_into().expect("fixed size sample"));
        let now = self.now();
        if issued > now || now - issued >= SAMPLE_LIFETIME_MS {
            return Err(unverifiable());
        }
        let deadline = parse_time(deadline).ok_or_else(unverifiable)?;
        if deadline <= issued || deadline - issued > MAX_HORIZON_MS {
            return Err(Fault::rejected(
                "INVALID_ARGUMENT",
                "Device admission deadline exceeds its bounds",
            ));
        }
        if now.saturating_sub(1) >= deadline {
            return Err(Fault::rejected(
                "REQUEST_EXPIRED",
                "Device admission deadline expired",
            ));
        }
        if now.saturating_add(1) >= deadline {
            return Err(Fault::rejected(
                "ADMISSION_TIME_UNCERTAIN",
                "Device admission deadline cannot be established",
            ));
        }
        Ok(())
    }

    fn now(&self) -> u64 {
        self.anchor_ms
            .saturating_add(self.start.elapsed().as_millis() as u64)
    }

    fn mac(&self, subject: &str, data: &[u8]) -> Hmac<Sha256> {
        let mut mac = Hmac::new_from_slice(&self.key).expect("HMAC accepts 32-byte keys");
        // Domain separation for this key: a MAC made here cannot be replayed as one made for any
        // other purpose with the same key. Signed and verified by this one function, so the label
        // is this process's own and travels on no wire; it names the purpose, never a version.
        mac.update(b"device-admission\0");
        mac.update(&(subject.len() as u64).to_be_bytes());
        mac.update(subject.as_bytes());
        mac.update(data);
        mac
    }

    pub(super) fn issue<'a>(
        &'a self,
        subject: &str,
        runtime: &'a str,
        probe_request_id: &'a str,
    ) -> Result<Sample<'a>, Fault> {
        let now = self.now();
        let unavailable = || {
            Fault::rejected(
                "DEVICE_UNAVAILABLE",
                "Device admission sample is unavailable",
            )
        };
        let mut data = [0; SAMPLE_BYTES];
        data[..8].copy_from_slice(&now.to_be_bytes());
        getrandom::fill(&mut data[8..SIGNED_BYTES]).map_err(|_| unavailable())?;
        let signature = self
            .mac(subject, &data[..SIGNED_BYTES])
            .finalize()
            .into_bytes();
        data[SIGNED_BYTES..].copy_from_slice(&signature);
        let label = |time| {
            UNIX_EPOCH
                .checked_add(Duration::from_millis(time))
                .and_then(|stamp| crate::local_ipc::timestamp(stamp).ok())
                .ok_or_else(unavailable)
        };
        Ok(Sample {
            domain: "device_runtime_monotonic",
            clock_id: &self.id,
            sample_id: URL_SAFE_NO_PAD.encode(data),
            runtime_instance_id: runtime,
            probe_request_id,
            device_sent_at: label(now)?,
            sample_expires_at: label(
                now.checked_add(SAMPLE_LIFETIME_MS)
                    .ok_or_else(unavailable)?,
            )?,
            precision_ms: 1,
            max_rate_error_ppm: 1000,
            default_admission_horizon_ms: DEFAULT_HORIZON_MS,
            max_admission_horizon_ms: MAX_HORIZON_MS,
        })
    }
}

/// The admission deadline a caller fixes for a request, given the Device's
/// own `device_sent_at` from a capabilities receipt: that instant plus
/// `horizon_ms`. It is what `makeAdmissionFields` produces on the SDK side,
/// written with the Device's own clock label parser and formatter so an
/// integration test never carries a second copy of either.
///
/// `None` when the label is not one this Device wrote or the horizon is
/// outside the contract's bounds.
///
/// It lives with the clock because it is the clock's own arithmetic, and each
/// host that builds a listener re-exports it under the listener's name
/// (`http::admission_deadline`), so a test reaches it the same way on every
/// host.
#[doc(hidden)]
pub fn admission_deadline(device_sent_at: &str, horizon_ms: u64) -> Option<String> {
    let sent = parse_time(device_sent_at)?;
    if horizon_ms == 0 || horizon_ms > 300_000 {
        return None;
    }
    crate::local_ipc::timestamp(UNIX_EPOCH + Duration::from_millis(sent + horizon_ms)).ok()
}

fn unverifiable() -> Fault {
    Fault::rejected(
        "ADMISSION_CLOCK_UNVERIFIABLE",
        "Device admission sample cannot be verified",
    )
}

/// Parse a RFC 3339 label into milliseconds. Round sub-millisecond input
/// down so it cannot extend the admission deadline.
pub(super) fn parse_time(value: &str) -> Option<u64> {
    let bytes = value.as_bytes();
    if !(20..=40).contains(&bytes.len())
        || !bytes.is_ascii()
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let year = digits(&bytes[..4])?;
    let month = digits(&bytes[5..7])?;
    let day = digits(&bytes[8..10])?;
    let hour = digits(&bytes[11..13])?;
    let minute = digits(&bytes[14..16])?;
    let second = digits(&bytes[17..19])?;
    let months = [
        31,
        if leap(year) { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    let month = usize::try_from(month.checked_sub(1)?).ok()?;
    if year < 1970
        || !(1..=*months.get(month)?).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    let mut zone = &bytes[19..];
    let mut fraction_ms = 0;
    if let Some(fraction) = zone.strip_prefix(b".") {
        let count = fraction
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        if count == 0 {
            return None;
        }
        let millis = count.min(3);
        fraction_ms = digits(&fraction[..millis])? * 10_u64.pow((3 - millis) as u32);
        zone = &fraction[count..];
    }
    let offset = match zone {
        [b'Z' | b'z'] => 0,
        [sign @ (b'+' | b'-'), a, b, b':', c, d] => {
            let hours = digits(&[*a, *b])?;
            let minutes = digits(&[*c, *d])?;
            if hours > 23 || minutes > 59 {
                return None;
            }
            let offset = (hours * 3600 + minutes * 60) as i64;
            if *sign == b'+' { offset } else { -offset }
        }
        _ => return None,
    };
    let days = (year - 1970) * 365 + leaps_through(year - 1) - leaps_through(1969)
        + months[..month].iter().sum::<u64>()
        + day
        - 1;
    let local_seconds = days * 86_400 + hour * 3600 + minute * 60 + second;
    let utc_seconds = local_seconds.checked_add_signed(-offset)?;
    Some(utc_seconds * 1000 + fraction_ms)
}

fn digits(bytes: &[u8]) -> Option<u64> {
    bytes.iter().try_fold(0, |value, byte| {
        byte.is_ascii_digit()
            .then(|| value * 10 + u64::from(byte - b'0'))
    })
}

fn leap(year: u64) -> bool {
    year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400))
}

fn leaps_through(year: u64) -> u64 {
    year / 4 - year / 100 + year / 400
}
