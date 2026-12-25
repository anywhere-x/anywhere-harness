use crate::message_bus::{BusError, Cursor};

/// The record nonce fences reuse of a Redis ID after deletion or in another stream.
pub(super) struct RedisPosition {
    millis: u64,
    sequence: u64,
    nonce: u128,
}

impl RedisPosition {
    pub(super) fn parse(cursor: &Cursor) -> Option<Self> {
        let (millis, rest) = cursor.as_str().strip_prefix('r')?.split_once('.')?;
        let (sequence, nonce) = rest.split_once('.')?;
        Some(Self {
            millis: hex(millis, 16)? as u64,
            sequence: hex(sequence, 16)? as u64,
            nonce: hex(nonce, 32)?,
        })
    }

    pub(super) fn cursor(id: &str, nonce: &str) -> Result<Cursor, BusError> {
        let Some((millis, sequence)) = id.split_once('-') else {
            return Err(BusError::Unavailable);
        };
        let millis = millis.parse::<u64>().map_err(|_| BusError::Unavailable)?;
        let sequence = sequence.parse::<u64>().map_err(|_| BusError::Unavailable)?;
        let nonce = hex(nonce, 32).ok_or(BusError::Unavailable)?;
        Cursor::new(&format!("r{millis:016x}.{sequence:016x}.{nonce:032x}"))
            .ok_or(BusError::Unavailable)
    }

    pub(super) fn redis_args(&self) -> (String, String) {
        (
            format!("{}-{}", self.millis, self.sequence),
            format!("{:032x}", self.nonce),
        )
    }
}

fn hex(value: &str, len: usize) -> Option<u128> {
    if value.len() != len || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    u128::from_str_radix(value, 16).ok()
}
