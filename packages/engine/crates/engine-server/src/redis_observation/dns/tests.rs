use std::{fs, sync::mpsc};

use tokio::{
    sync::oneshot,
    time::{sleep, timeout},
};

use super::*;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn dns_failure_and_deadline_reclaim_the_resolver_for_the_next_request() {
    let resolver = Resolver::new();
    let connections = Arc::new(Semaphore::new(1));
    let lane = Arc::new(Semaphore::new(1));
    let permit = Arc::new(ConnectionPermit::new(
        connections.try_acquire_owned().unwrap(),
        lane.try_acquire_owned().unwrap(),
    ));
    for (script, budget) in [
        ("exit 1", TEST_TIMEOUT),
        ("exec /bin/sleep 300", Duration::from_millis(250)),
    ] {
        let result = resolver
            .resolve_with(
                "fixture.invalid",
                6379,
                Instant::now() + budget,
                &permit,
                move |_, port, deadline, cancelled| {
                    let mut command = Command::new("/bin/sh");
                    command.args(["-c", script]);
                    lookup_command(command, port, deadline, cancelled)
                },
            )
            .await;
        assert_eq!(result, Err(BusError::Unavailable));
        let all_slots = resolver
            .slots
            .clone()
            .acquire_many_owned(MAX_RESOLVERS as u32);
        drop(timeout(TEST_TIMEOUT, all_slots).await.unwrap().unwrap());
    }

    let addresses = resolver
        .resolve_with(
            "fixture.invalid",
            6379,
            Instant::now() + TEST_TIMEOUT,
            &permit,
            |_, port, deadline, cancelled| {
                let mut command = Command::new("/bin/sh");
                command.args(["-c", "printf '127.0.0.1\\n'"]);
                lookup_command(command, port, deadline, cancelled)
            },
        )
        .await
        .unwrap();
    assert_eq!(addresses, ["127.0.0.1:6379".parse::<SocketAddr>().unwrap()]);
}

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn cancelled_dns_keeps_both_slots_until_the_worker_reaps_the_child() {
    let resolver = Arc::new(Resolver::new());
    let connections = Arc::new(Semaphore::new(1));
    let lane = Arc::new(Semaphore::new(1));
    let permit = Arc::new(ConnectionPermit::new(
        connections.clone().try_acquire_owned().unwrap(),
        lane.clone().try_acquire_owned().unwrap(),
    ));
    let fixture = tempfile::tempdir().unwrap();
    let started_path = fixture.path().join("started");
    let worker_path = started_path.clone();
    let (finished, reaped) = oneshot::channel();
    let (release, finish_cleanup) = mpsc::channel();
    let worker_resolver = resolver.clone();
    let request = tokio::spawn(async move {
        worker_resolver.resolve_with("fixture.invalid", 6379, Instant::now() + TEST_TIMEOUT, &permit,
            move |_, port, deadline, cancelled| {
                let mut command = Command::new("/bin/sh");
                command.args(["-c", r#"printf '%s %s\n' "$$" "${REDIS_DNS_FIXTURE_CANARY-unset}" > "$1"; exec /bin/sleep 300"#, "dns-fixture"])
                    .arg(worker_path)
                    .env("REDIS_DNS_FIXTURE_CANARY", "private-fixture-value");
                let outcome = lookup_command(command, port, deadline, cancelled);
                finished.send(()).unwrap();
                finish_cleanup.recv_timeout(TEST_TIMEOUT).unwrap();
                outcome
            },
        ).await
    });
    let pid = timeout(TEST_TIMEOUT, async {
        loop {
            if let Ok(s) = fs::read_to_string(&started_path)
                && let Some(line) = s.strip_suffix('\n')
            {
                let (pid, environment) = line.split_once(' ').unwrap();
                assert_eq!(environment, "unset");
                break pid.parse::<u32>().unwrap();
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    timeout(TEST_TIMEOUT, reaped).await.unwrap().unwrap();
    let process = Command::new("/bin/kill")
        .args(["-0", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert!(
        !process.success(),
        "the resolver's real process must be gone"
    );
    assert_eq!(connections.available_permits(), 0);
    assert_eq!(lane.available_permits(), 0);
    assert_eq!(resolver.slots.available_permits(), MAX_RESOLVERS - 1);

    release.send(()).unwrap();
    let permit = timeout(TEST_TIMEOUT, connections.acquire_owned())
        .await
        .unwrap()
        .unwrap();
    let lane = timeout(TEST_TIMEOUT, lane.acquire_owned())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resolver.slots.available_permits(), MAX_RESOLVERS);
    let addresses = resolver
        .resolve(
            "127.0.0.1",
            6379,
            Instant::now() + TEST_TIMEOUT,
            &Arc::new(ConnectionPermit::new(permit, lane)),
        )
        .await
        .unwrap();
    assert_eq!(addresses, ["127.0.0.1:6379".parse::<SocketAddr>().unwrap()]);
}
