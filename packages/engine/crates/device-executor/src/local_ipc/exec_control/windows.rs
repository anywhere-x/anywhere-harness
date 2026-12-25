use std::{
    collections::VecDeque,
    io,
    sync::{Condvar, Mutex},
    time::{Duration, Instant},
};

use super::{Fault, files};

const RETAINED_BYTES: usize = 1024 * 1024;
const POLL: Duration = Duration::from_millis(20);

#[derive(Default)]
pub(in crate::local_ipc) struct ForegroundOutput {
    window: Mutex<Window>,
    changed: Condvar,
}

#[derive(Default)]
struct Window {
    ended: bool,
    next: u64,
    bytes: VecDeque<u8>,
}

impl ForegroundOutput {
    pub(in crate::local_ipc) fn append(&self, bytes: &[u8]) -> io::Result<()> {
        let mut window = self.window.lock().unwrap();
        if window.ended {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        window.next = window.next.checked_add(bytes.len() as u64).ok_or(io::ErrorKind::FileTooLarge)?;
        let bytes = &bytes[bytes.len().saturating_sub(RETAINED_BYTES)..];
        let excess = (window.bytes.len() + bytes.len()).saturating_sub(RETAINED_BYTES);
        window.bytes.drain(..excess);
        window.bytes.extend(bytes);
        self.changed.notify_all();
        Ok(())
    }

    pub(super) fn retire(&self) {
        let mut window = self.window.lock().unwrap();
        window.ended = true;
        window.bytes.clear();
        self.changed.notify_all();
    }

    pub(super) fn read(&self, offset: u64, max_bytes: usize, deadline: Instant,
        cancelled: &dyn Fn() -> bool) -> Result<Option<(u64, Vec<u8>)>, Fault> {
        let mut window = self.window.lock().unwrap();
        loop {
            if window.ended || cancelled() {
                return Ok(None);
            }
            if offset > window.next {
                return Err(files::invalid("Invalid Device output cursor"));
            }
            let now = Instant::now();
            if window.next > offset || now >= deadline {
                let oldest = window.next - window.bytes.len() as u64;
                let base = offset.max(oldest);
                let bytes = window.bytes.iter().skip((base - oldest) as usize).take(max_bytes).copied().collect();
                return Ok(Some((base, bytes)));
            }
            window = self.changed.wait_timeout(window, (deadline - now).min(POLL)).unwrap().0;
        }
    }
}
