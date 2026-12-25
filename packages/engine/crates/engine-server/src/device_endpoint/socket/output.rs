use std::{
    future::poll_fn,
    io::{self, IoSlice},
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
};

use tokio::{io::AsyncWrite, time::Instant};
use tokio_tungstenite::tungstenite::protocol::frame::{
    FrameHeader,
    coding::{Data, OpCode},
};

#[derive(Default)]
enum Stage {
    #[default]
    Queued,
    Detached,
    Sent,
}

/// Serializes the first nonblocking write poll with caller detachment.
#[derive(Clone, Default)]
pub(super) struct SendState(Arc<Mutex<Stage>>);

impl SendState {
    pub(super) fn detach(&self) -> bool {
        let Ok(mut stage) = self.0.lock() else {
            return true;
        };
        match *stage {
            Stage::Queued => {
                *stage = Stage::Detached;
                false
            }
            Stage::Detached => false,
            Stage::Sent => true,
        }
    }
}

pub(super) enum FirstWrite {
    Accepted(usize),
    Recheck,
    Detached,
    TimedOut,
    Closed,
}

/// The socket actor sends one complete server text frame at a time. Keeping
/// this frame out of the codec's output queue makes zero-byte refusal final.
pub(super) struct Frame<'a> {
    header: [u8; 10],
    header_len: usize,
    body: &'a [u8],
}

impl<'a> Frame<'a> {
    pub(super) fn new(text: &'a str) -> Option<Self> {
        let mut header = [0; 10];
        let mut remaining = header.as_mut_slice();
        FrameHeader {
            opcode: OpCode::Data(Data::Text),
            ..FrameHeader::default()
        }
        .format(text.len() as u64, &mut remaining)
        .ok()?;
        let header_len = 10 - remaining.len();
        Some(Self {
            header,
            header_len,
            body: text.as_bytes(),
        })
    }

    pub(super) async fn first_write(
        &self,
        stream: &mut (impl AsyncWrite + Unpin),
        state: &SendState,
        deadline: Instant,
    ) -> FirstWrite {
        let mut blocked = false;
        poll_fn(|cx| {
            if blocked {
                // The transport registered its waker. Obtain fresh authority
                // after it wakes us and before trying to write again.
                return Poll::Ready(FirstWrite::Recheck);
            }
            let Ok(mut stage) = state.0.lock() else {
                return Poll::Ready(FirstWrite::Closed);
            };
            if !matches!(*stage, Stage::Queued) {
                return Poll::Ready(FirstWrite::Detached);
            }
            if Instant::now() >= deadline {
                return Poll::Ready(FirstWrite::TimedOut);
            }
            let data = [
                IoSlice::new(&self.header[..self.header_len]),
                IoSlice::new(self.body),
            ];
            match Pin::new(&mut *stream).poll_write_vectored(cx, &data) {
                Poll::Ready(Ok(0) | Err(_)) => Poll::Ready(FirstWrite::Closed),
                Poll::Ready(Ok(count)) => {
                    *stage = Stage::Sent;
                    Poll::Ready(FirstWrite::Accepted(count))
                }
                Poll::Pending => {
                    blocked = true;
                    Poll::Pending
                }
            }
        })
        .await
    }

    pub(super) async fn finish(
        &self,
        stream: &mut (impl AsyncWrite + Unpin),
        accepted: usize,
        deadline: Instant,
    ) -> io::Result<()> {
        let mut offset = accepted;
        poll_fn(|cx| loop {
            // Multiple ready writes can run in one poll of the deadline timer.
            if Instant::now() >= deadline {
                return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
            }
            let bytes = if offset < self.header_len {
                &self.header[offset..self.header_len]
            } else {
                &self.body[offset - self.header_len..]
            };
            let stream = Pin::new(&mut *stream);
            if bytes.is_empty() {
                return stream.poll_flush(cx);
            }
            let count = std::task::ready!(stream.poll_write(cx, bytes))?;
            if count == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            offset += count;
        })
        .await
    }
}
