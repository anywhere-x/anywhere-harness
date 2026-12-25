use std::io::{self, Write};

use hyper::body::Bytes;
use serde::Serialize;

// Kept in sync with agent-stream.schema.json by the contract test.
pub(super) const MAX_FRAME_BYTES: usize = 16_777_216;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Terminal {
    StreamUnavailable,
    SlowConsumer,
    TimelineReset,
    FrameTooLarge,
    AccessRevoked,
    ProtocolError,
    StorageCorrupted,
    JournalFormatUnsupported,
}

impl Terminal {
    fn reason(self) -> &'static str {
        match self {
            Self::StreamUnavailable => "stream_unavailable",
            Self::SlowConsumer => "slow_consumer",
            Self::TimelineReset => "timeline_reset",
            Self::FrameTooLarge => "frame_too_large",
            Self::AccessRevoked => "access_revoked",
            Self::ProtocolError => "protocol_error",
            Self::StorageCorrupted => "storage_corrupted",
            Self::JournalFormatUnsupported => "journal_format_unsupported",
        }
    }

    pub(super) fn session_frame(self) -> Bytes {
        match self {
            Self::TimelineReset => reset("history_changed"),
            Self::SlowConsumer | Self::FrameTooLarge => reset("history_gap"),
            Self::AccessRevoked | Self::ProtocolError | Self::StorageCorrupted
            | Self::JournalFormatUnsupported | Self::StreamUnavailable => {
                session_frame("closed", None, &serde_json::json!({"reason": self.reason()}))
                    .expect("closed is a bounded frame")
            }
        }
    }
}

pub(super) fn reset(reason: &'static str) -> Bytes {
    session_frame("reset", None, &serde_json::json!({"reason": reason}))
        .expect("reset is a bounded frame")
}

pub(super) fn session_frame(
    event: &'static str,
    cursor: Option<&str>,
    data: &impl Serialize,
) -> Result<Bytes, Terminal> {
    // `data` is a typed struct, so its keys go on the wire in declaration
    // order. The JSON value is the contract; consumers parse it as a value and
    // must not rely on key order (see `session_feed::PreviewItem`).
    let mut frame = FrameBuffer(Vec::with_capacity(512));
    let too_large = |_| Terminal::FrameTooLarge;
    if let Some(cursor) = cursor {
        writeln!(frame, "id: {cursor}").map_err(too_large)?;
    }
    write!(frame, "event: {event}\ndata: ").map_err(too_large)?;
    serde_json::to_writer(&mut frame, data).map_err(|error| {
        if error.is_io() {
            Terminal::FrameTooLarge
        } else {
            Terminal::ProtocolError
        }
    })?;
    frame.write_all(b"\n\n").map_err(too_large)?;
    Ok(frame.0.into())
}

struct FrameBuffer(Vec<u8>);

impl Write for FrameBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_FRAME_BYTES - self.0.len() {
            return Err(io::Error::other("observation frame exceeds its budget"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
