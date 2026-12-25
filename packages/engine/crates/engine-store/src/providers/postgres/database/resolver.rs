use std::{io, net::{IpAddr, SocketAddr}, process::Stdio, sync::Arc};

use tokio::{
    io::AsyncReadExt,
    process::Command,
    sync::{OwnedSemaphorePermit, oneshot},
    time::{Instant, timeout_at},
};

const MAX_OUTPUT: u64 = 64 * 1024;
const MAX_ADDRESSES: usize = 64;

pub(super) async fn resolve(
    host: &str,
    port: u16,
    deadline: Instant,
    slot: Option<Arc<OwnedSemaphorePermit>>,
) -> io::Result<Vec<SocketAddr>> {
    if host.is_empty() || host.starts_with('-')
        || !host.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"-._".contains(&byte))
    {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid PostgreSQL host"));
    }
    let mut command = if cfg!(target_os = "macos") {
        let mut command = Command::new("/usr/bin/dscacheutil");
        command.args(["-q", "host", "-a", "name", host]);
        command
    } else {
        let mut command = Command::new("/usr/bin/getent");
        command.args(["ahosts", host]);
        command
    };
    let output = lookup(&mut command, deadline, slot).await?;
    let mut addresses = Vec::new();
    for line in output.lines() {
        let address = if cfg!(target_os = "macos") {
            line.strip_prefix("ip_address: ").or_else(|| line.strip_prefix("ipv6_address: "))
        } else {
            line.split_whitespace().next()
        };
        if let Some(ip) = address.and_then(|value| value.trim().parse::<IpAddr>().ok()) {
            let address = SocketAddr::new(ip, port);
            if !addresses.contains(&address) {
                addresses.push(address);
            }
            if addresses.len() == MAX_ADDRESSES {
                break;
            }
        }
    }
    if addresses.is_empty() {
        return Err(io::Error::new(io::ErrorKind::NotFound, "PostgreSQL host has no usable address"));
    }
    Ok(addresses)
}

async fn lookup(
    command: &mut Command,
    deadline: Instant,
    slot: Option<Arc<OwnedSemaphorePermit>>,
) -> io::Result<String> {
    if Instant::now() >= deadline {
        return Err(super::expired_deadline());
    }
    let mut child = command.env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdout = child.stdout.take().expect("resolver stdout is piped").take(MAX_OUTPUT + 1);
    let (alive, mut cancelled) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        let _slot = slot;
        let read = async {
            let mut output = String::new();
            stdout.read_to_string(&mut output).await?;
            if output.len() as u64 > MAX_OUTPUT {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "PostgreSQL resolver output exceeds its limit"));
            }
            if !child.wait().await?.success() {
                return Err(io::Error::new(io::ErrorKind::NotFound, "PostgreSQL host lookup failed"));
            }
            Ok(output)
        };
        let result = tokio::select! {
            biased;
            _ = &mut cancelled => Err(io::Error::new(io::ErrorKind::Interrupted, "PostgreSQL lookup cancelled")),
            result = timeout_at(deadline, read) => result.unwrap_or_else(|_| Err(super::expired_deadline())),
        };
        if result.is_err() {
            let _ = child.start_kill();
            let _ = child.wait().await;
        }
        result
    });
    let result = task.await.map_err(io::Error::other)?;
    drop(alive);
    result
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::{path::Path, time::Duration};
    use tokio::sync::Semaphore;

    async fn child_pid(path: &Path) -> u32 {
        timeout_at(Instant::now() + Duration::from_secs(5), async {
            loop {
                if let Ok(raw) = std::fs::read_to_string(path)
                    && let Ok(pid) = raw.trim().parse::<u32>()
                {
                    return pid;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("lookup subprocess should start")
    }

    async fn assert_reaped(pid: u32) {
        let status = Command::new("/bin/kill").args(["-0", &pid.to_string()])
            .stderr(Stdio::null()).status().await.unwrap();
        assert!(!status.success(), "resolver should already be reaped");
    }

    fn delayed_lookup(path: &Path) -> Command {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "echo $$ > \"$1\"; exec /bin/sleep 30", "resolver-fixture"]).arg(path);
        command
    }

    // @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
    #[tokio::test]
    async fn cancellation_reaps_lookup_before_releasing_its_slot() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("pid");
        let slots = Arc::new(Semaphore::new(1));
        let permit = Arc::new(slots.clone().acquire_owned().await.unwrap());
        let mut command = delayed_lookup(&path);
        let task = tokio::spawn(async move {
            lookup(&mut command, Instant::now() + Duration::from_secs(20), Some(permit)).await
        });
        let pid = child_pid(&path).await;
        assert!(slots.clone().try_acquire_owned().is_err());
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let _recovered_slot = timeout_at(Instant::now() + Duration::from_secs(5), slots.acquire())
            .await.unwrap().unwrap();
        assert_reaped(pid).await;
    }

    #[tokio::test]
    async fn deadline_reaps_lookup_and_preserves_timeout_error() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("pid");
        let mut command = delayed_lookup(&path);
        let task = tokio::spawn(async move {
            lookup(&mut command, Instant::now() + Duration::from_secs(2), None).await
        });
        let pid = child_pid(&path).await;
        assert_eq!(task.await.unwrap().unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_reaped(pid).await;
    }
}
