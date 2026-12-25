//! Stage exactly one bounded WS message before switching to the admitted limits.

use std::io::Cursor;

use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_tungstenite::tungstenite::protocol::frame::{FrameHeader, coding::OpCode};

use super::wire::HELLO_BYTES;

#[derive(Clone, Copy)]
pub(super) enum Error {
    Closed,
    Policy,
    TooBig,
}

/// Tungstenite's Tokio wrapper cannot change codec limits after allocation.
/// Read exact frame boundaries before giving the message to its hello decoder.
/// This leaves a later close or ping in the upgraded stream across the transition.
pub(super) async fn read_message(stream: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>, Error> {
    let mut data = Vec::new();
    let mut remaining = HELLO_BYTES;
    loop {
        let mut header = [0; 14];
        read(stream, &mut header[..2]).await?;
        let length_bytes = match header[1] & 127 {
            126 => 2,
            127 => 8,
            _ => 0,
        };
        let mask_bytes = if header[1] & 128 != 0 { 4 } else { 0 };
        let header_len = 2 + length_bytes + mask_bytes;
        read(stream, &mut header[2..header_len]).await?;
        let (frame, length) = FrameHeader::parse(&mut Cursor::new(&header[..header_len]))
            .map_err(|_| Error::Policy)?
            .ok_or(Error::Policy)?;
        if matches!(frame.opcode, OpCode::Control(_)) {
            // The first application message is dedicated to authentication. There
            // is no heartbeat traffic until the broker has accepted it.
            return Err(Error::Policy);
        }
        let length = usize::try_from(length).map_err(|_| Error::TooBig)?;
        remaining = remaining.checked_sub(length).ok_or(Error::TooBig)?;
        let wire_size = data.len() + header_len + length;
        if wire_size > 2 * HELLO_BYTES + 14 {
            return Err(Error::TooBig);
        }
        data.extend_from_slice(&header[..header_len]);
        let start = data.len();
        data.resize(wire_size, 0);
        read(stream, &mut data[start..wire_size]).await?;
        if frame.is_final {
            return Ok(data);
        }
    }
}

async fn read(stream: &mut (impl AsyncRead + Unpin), out: &mut [u8]) -> Result<(), Error> {
    stream
        .read_exact(out)
        .await
        .map(|_| ())
        .map_err(|_| Error::Closed)
}
