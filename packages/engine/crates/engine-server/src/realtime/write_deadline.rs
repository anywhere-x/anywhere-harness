use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use hyper::rt::{Read, ReadBufCursor, Write};
use tokio::time::{Sleep, sleep};

pub(super) const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// Bound writes at the socket. A Body timer alone cannot wake a Hyper connection whose
/// socket is blocked and which therefore stops polling the Body.
pub(crate) struct WriteDeadlineIo<I> {
    inner: I,
    pending: Option<Pin<Box<Sleep>>>,
}

impl<I> WriteDeadlineIo<I> {
    pub(crate) fn new(inner: I) -> Self {
        Self {
            inner,
            pending: None,
        }
    }
}

impl<I: Read + Unpin> Read for WriteDeadlineIo<I> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<I: Write + Unpin> WriteDeadlineIo<I> {
    fn poll_write_operation<T>(
        &mut self,
        cx: &mut Context<'_>,
        op: impl FnOnce(Pin<&mut I>, &mut Context<'_>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if self
            .pending
            .as_mut()
            .is_some_and(|timer| timer.as_mut().poll(cx).is_ready())
        {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "HTTP socket write deadline expired",
            )));
        }
        let result = op(Pin::new(&mut self.inner), cx);
        if result.is_pending() && self.pending.is_none() {
            let mut timer = Box::pin(sleep(WRITE_TIMEOUT));
            // Register for the deadline wake even if the socket never wakes us again.
            let _ = timer.as_mut().poll(cx);
            self.pending = Some(timer);
        }
        result
    }
}

impl<I: Write + Unpin> Write for WriteDeadlineIo<I> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut()
            .poll_write_operation(cx, |inner, cx| inner.poll_write(cx, buf))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_mut()
            .poll_write_operation(cx, |inner, cx| inner.poll_write_vectored(cx, bufs))
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let result = this.poll_write_operation(cx, |inner, cx| inner.poll_flush(cx));
        if matches!(result, Poll::Ready(Ok(()))) {
            this.pending = None;
        }
        result
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;

    use tokio::time::{Instant, timeout};

    use super::*;

    struct Socket {
        blocked: bool,
    }

    impl Write for Socket {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.blocked {
                Poll::Pending
            } else {
                Poll::Ready(Ok(bytes.len()))
            }
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    // @proves SV-03
    #[tokio::test]
    async fn stalled_socket_is_woken_by_the_deadline_and_a_successful_flush_resets_it() {
        let mut io = WriteDeadlineIo::new(Socket { blocked: true });
        assert!(io.pending.is_none());
        poll_fn(|cx| {
            assert!(Pin::new(&mut io).poll_write(cx, b"fixture").is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(io.pending.is_some());
        io.inner.blocked = false;
        poll_fn(|cx| Pin::new(&mut io).poll_write(cx, b"fixture"))
            .await
            .unwrap();
        assert!(io.pending.is_some());
        poll_fn(|cx| Pin::new(&mut io).poll_flush(cx))
            .await
            .unwrap();
        assert!(io.pending.is_none());

        io.inner.blocked = true;
        poll_fn(|cx| {
            assert!(Pin::new(&mut io).poll_write(cx, b"fixture").is_pending());
            Poll::Ready(())
        })
        .await;
        io.pending
            .as_mut()
            .unwrap()
            .as_mut()
            .reset(Instant::now() + Duration::from_millis(5));
        let result = timeout(
            Duration::from_secs(1),
            poll_fn(|cx| Pin::new(&mut io).poll_write(cx, b"fixture")),
        )
        .await
        .unwrap();
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
    }
}
