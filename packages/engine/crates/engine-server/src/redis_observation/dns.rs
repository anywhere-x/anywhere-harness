use std::{
    io::Read,
    net::{IpAddr, SocketAddr},
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant as StdInstant},
};

use tokio::{
    sync::Semaphore,
    task::spawn_blocking,
    time::{Instant, timeout_at},
};

use crate::message_bus::BusError;

use super::connection::ConnectionPermit;

#[cfg(all(test, unix))]
mod tests;

const MAX_RESOLVERS: usize = 8;
const MAX_ADDRESSES: usize = 8;
const MAX_RESULT_BYTES: u64 = 8192;
const POLL_INTERVAL: Duration = Duration::from_millis(10);

pub(super) struct Resolver {
    slots: Arc<Semaphore>,
    #[cfg(all(test, unix))]
    lookup_override: std::sync::Mutex<Option<Lookup>>,
}

#[cfg(all(test, unix))]
type Lookup =
    Box<dyn FnOnce(&str, u16, StdInstant, &AtomicBool) -> Result<Vec<SocketAddr>, BusError> + Send>;

impl Resolver {
    pub(super) fn new() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(MAX_RESOLVERS)),
            #[cfg(all(test, unix))]
            lookup_override: std::sync::Mutex::new(None),
        }
    }

    #[cfg(all(test, unix))]
    pub(super) fn set_lookup_override(&self, lookup: Lookup) {
        self.lookup_override.lock().unwrap().replace(lookup);
    }

    pub(super) async fn resolve(
        &self,
        host: &str,
        port: u16,
        deadline: Instant,
        connection_permit: &Arc<ConnectionPermit>,
    ) -> Result<Vec<SocketAddr>, BusError> {
        #[cfg(all(test, unix))]
        {
            let lookup = self.lookup_override.lock().unwrap().take();
            if let Some(lookup) = lookup {
                return self
                    .resolve_with(host, port, deadline, connection_permit, lookup)
                    .await;
            }
        }
        self.resolve_with(host, port, deadline, connection_permit, lookup)
            .await
    }

    async fn resolve_with(
        &self,
        host: &str,
        port: u16,
        deadline: Instant,
        connection_permit: &Arc<ConnectionPermit>,
        lookup: impl FnOnce(&str, u16, StdInstant, &AtomicBool) -> Result<Vec<SocketAddr>, BusError>
        + Send
        + 'static,
    ) -> Result<Vec<SocketAddr>, BusError> {
        if let Ok(address) = host.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(address, port)]);
        }
        if host.is_empty()
            || host.len() > 253
            || host.starts_with('-')
            || !host
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-._".contains(&byte))
        {
            return Err(BusError::Unavailable);
        }
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| BusError::Unavailable)?;
        let cancel = Cancellation(Arc::new(AtomicBool::new(false)));
        let worker_cancel = cancel.0.clone();
        let host = host.to_owned();
        let connection_permit = connection_permit.clone();
        let worker = spawn_blocking(move || {
            // Cancellation can return the caller before the child has been reaped.
            let _permits = (permit, connection_permit);
            lookup(&host, port, deadline.into_std(), &worker_cancel)
        });
        let result = timeout_at(deadline, worker)
            .await
            .map_err(|_| BusError::Unavailable)?;
        result.map_err(|_| BusError::Unavailable)?
    }
}

struct Cancellation(Arc<AtomicBool>);

impl Drop for Cancellation {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

fn lookup(
    host: &str,
    port: u16,
    deadline: StdInstant,
    cancelled: &AtomicBool,
) -> Result<Vec<SocketAddr>, BusError> {
    let resolver = if cfg!(target_os = "macos") {
        (
            "/usr/bin/dscacheutil",
            ["-q", "host", "-a", "name"].as_slice(),
        )
    } else if cfg!(target_os = "linux") {
        ("/usr/bin/getent", ["ahosts"].as_slice())
    } else {
        return Err(BusError::Unavailable);
    };
    let mut command = Command::new(resolver.0);
    command.args(resolver.1).arg(host);
    lookup_command(command, port, deadline, cancelled)
}

pub(super) fn lookup_command(
    mut command: Command,
    port: u16,
    deadline: StdInstant,
    cancelled: &AtomicBool,
) -> Result<Vec<SocketAddr>, BusError> {
    if cancelled.load(Ordering::Relaxed) || StdInstant::now() >= deadline {
        return Err(BusError::Unavailable);
    }
    let mut child = command
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| BusError::Unavailable)?;
    loop {
        let remaining = deadline.saturating_duration_since(StdInstant::now());
        if remaining.is_zero() || cancelled.load(Ordering::Relaxed) {
            let _ = child.kill();
            let _ = child.wait();
            return Err(BusError::Unavailable);
        }
        match child.try_wait() {
            Ok(Some(status)) if status.success() => break,
            Ok(Some(_)) => return Err(BusError::Unavailable),
            Ok(None) => thread::sleep(remaining.min(POLL_INTERVAL)),
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(BusError::Unavailable);
            }
        }
    }
    let mut output = String::new();
    child
        .stdout
        .take()
        .ok_or(BusError::Unavailable)?
        .take(MAX_RESULT_BYTES)
        .read_to_string(&mut output)
        .map_err(|_| BusError::Unavailable)?;
    let mut addresses = Vec::new();
    for value in output
        .split_whitespace()
        .filter_map(|part| part.parse::<IpAddr>().ok())
    {
        let address = SocketAddr::new(value, port);
        if !addresses.contains(&address) {
            addresses.push(address);
            if addresses.len() == MAX_ADDRESSES {
                break;
            }
        }
    }
    if addresses.is_empty() {
        return Err(BusError::Unavailable);
    }
    Ok(addresses)
}
