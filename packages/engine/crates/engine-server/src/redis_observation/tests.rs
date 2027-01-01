use std::{
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    time::Duration,
};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(not(unix))]
use tokio::io::AsyncWriteExt;

use rusqlite::{Connection as Sql, params};
use tempfile::TempDir;
use tokio::time::{Instant, sleep, timeout};

use super::*;

mod batch;
mod retirement;

const TARGET: Target<'_> = Target {
    product_id: "product",
    session_id: "session",
    agent_id: "agent",
};
const OTHER: Target<'_> = Target {
    product_id: "product",
    session_id: "session",
    agent_id: "other",
};
const DEADLINE: Duration = Duration::from_secs(5);
// How many ports a Windows server is started on before one whose bind keeps being refused is
// reported. Each start takes a fresh reservation, so a run of losses this long is a port held
// for good, not a parallel fixture letting one go.
#[cfg(not(unix))]
const START_ATTEMPTS: u8 = 5;

/// What a server that exited before it answered PING said, on either stream.
struct Exited {
    status: ExitStatus,
    said: String,
}

impl Exited {
    /// The failure it always was: the server's own words, so one that exits at once says why.
    fn report(self, binary: &Path) -> ! {
        panic!(
            "isolated Redis at {} exited {} before PING{}{}",
            binary.display(),
            self.status,
            if self.said.is_empty() { "" } else { ":\n" },
            self.said
        );
    }
}

/// Whether what an exited server said is the system refusing it its port because another
/// process took it: `EADDRINUSE` as the Cygwin build prints it, or `WSAEADDRINUSE` in Winsock's
/// own words.
#[cfg(not(unix))]
fn port_taken(said: &str) -> bool {
    let said = said.to_ascii_lowercase();
    said.contains("address already in use") || said.contains("only one usage of each socket address")
}

/// A loopback port that was free a moment ago.
#[cfg(not(unix))]
fn reserve_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// The Redis the tests are told to run, by absolute path.
fn redis_server() -> PathBuf {
    let binary = PathBuf::from(
        std::env::var_os("ENGINE_TEST_REDIS_SERVER")
            .expect("set ENGINE_TEST_REDIS_SERVER or run these tests through npm test"),
    );
    assert!(
        binary.is_absolute(),
        "Redis test binary must be an absolute path"
    );
    binary
}

pub(crate) struct IsolatedRedis {
    process: Child,
    _data: TempDir,
    client: redis::Client,
}

impl IsolatedRedis {
    pub(crate) async fn start() -> Self {
        Self::start_with_probe().await.0
    }

    async fn start_with_probe() -> (Self, RedisObservation) {
        let binary = redis_server();
        // macOS has a short Unix socket path limit. The random directory is mode 0700.
        #[cfg(unix)]
        {
            let mut server = Self::command(&binary);
            let (data, address) = {
                let data = tempfile::Builder::new()
                    .prefix("engine-observe-")
                    .permissions(std::fs::Permissions::from_mode(0o700))
                    .tempdir_in("/tmp")
                    .unwrap();
                assert_eq!(
                    data.path().metadata().unwrap().permissions().mode() & 0o077,
                    0
                );
                let socket = data.path().join("redis.sock");
                server
                    .current_dir(data.path())
                    .args(["--port", "0", "--unixsocket"])
                    .arg(&socket)
                    .args(["--unixsocketperm", "700"]);
                (data, redis::ConnectionAddr::Unix(socket))
            };
            let mut fixture = Self::spawned(&binary, data, address, server.spawn());
            match fixture.accepts_ping(Instant::now() + DEADLINE).await {
                Ok(ping) => (fixture, ping),
                Err(exit) => exit.report(&binary),
            }
        }
        // Windows has no Unix socket: the server listens on a loopback port instead, reserved
        // by binding it and letting go. That leaves the port free to be taken before this server
        // binds it, and under the parallel suite, where every fixture binds port 0, one is: the
        // server exits at once with the system's "address already in use". Such an exit, and no
        // other, starts the server again on a fresh reservation, at most START_ATTEMPTS times and
        // within the one deadline. The working directory holds nothing (no snapshot, no
        // append-only file); Winsock reads the system directory out of SystemRoot. What it prints
        // is kept, so a server that exits says why; warnings and worse only, because nobody reads
        // the pipe while it runs.
        #[cfg(not(unix))]
        {
            Self::start_on_a_loopback_port(&binary, reserve_port).await
        }
    }

    /// The server's command before the address it listens on.
    fn command(binary: &Path) -> Command {
        let mut server = Command::new(binary);
        server
            .env_clear()
            .args(["--save", "", "--appendonly", "no"])
            .args(["--protected-mode", "yes", "--daemonize", "no"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        server
    }

    /// The fixture for a server `spawned` to listen on `address`, working in `data`.
    fn spawned(
        binary: &Path,
        data: TempDir,
        address: redis::ConnectionAddr,
        spawned: std::io::Result<Child>,
    ) -> Self {
        let process = spawned.unwrap_or_else(|error| {
            panic!(
                "could not start isolated Redis at {}: {error}",
                binary.display()
            )
        });
        let info = redis::ConnectionInfo {
            addr: address,
            redis: redis::RedisConnectionInfo::default(),
        };
        Self {
            process,
            _data: data,
            client: redis::Client::open(info).unwrap(),
        }
    }

    /// The probe, once the server has answered PING; `Err` is what a server that exited first
    /// said, read to the end of both pipes.
    async fn accepts_ping(&mut self, deadline: Instant) -> Result<RedisObservation, Exited> {
        let ping = self.bus();
        loop {
            if let Some(status) = self.process.try_wait().unwrap() {
                use std::io::Read;
                let mut said = String::new();
                if let Some(printed) = self.process.stdout.as_mut() {
                    let _ = printed.read_to_string(&mut said);
                }
                if let Some(printed) = self.process.stderr.as_mut() {
                    let _ = printed.read_to_string(&mut said);
                }
                return Err(Exited { status, said });
            }
            if ping.ready().await.unwrap() {
                return Ok(ping);
            }
            assert!(
                Instant::now() < deadline,
                "isolated Redis did not accept PING"
            );
            sleep(Duration::from_millis(10)).await;
        }
    }

    /// Starts the server on a port from each call of `reserve` until one is its own, as the
    /// Windows branch of [`Self::start_with_probe`] says.
    #[cfg(not(unix))]
    async fn start_on_a_loopback_port(
        binary: &Path,
        mut reserve: impl FnMut() -> u16,
    ) -> (Self, RedisObservation) {
        let deadline = Instant::now() + DEADLINE;
        for attempt in 1..=START_ATTEMPTS {
            let data = tempfile::Builder::new()
                .prefix("engine-observe-")
                .tempdir()
                .unwrap();
            let port = reserve();
            let mut server = Self::command(binary);
            server
                .current_dir(data.path())
                .env("SystemRoot", std::env::var_os("SystemRoot").unwrap_or_default())
                .args(["--port", &port.to_string()])
                .args(["--bind", "127.0.0.1"])
                .args(["--loglevel", "warning"])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let address = redis::ConnectionAddr::Tcp("127.0.0.1".to_owned(), port);
            let mut fixture = Self::spawned(binary, data, address, server.spawn());
            match fixture.accepts_ping(deadline).await {
                Ok(ping) => return (fixture, ping),
                Err(exit) if attempt < START_ATTEMPTS && port_taken(&exit.said) => continue,
                Err(exit) => exit.report(binary),
            }
        }
        unreachable!("the last start either returns or reports")
    }

    pub(crate) fn bus(&self) -> RedisObservation {
        self.bus_at(0, "test-deployment")
    }

    pub(crate) fn bus_at(&self, db: i64, namespace: &str) -> RedisObservation {
        let mut info = self.client.get_connection_info().clone();
        info.redis.db = db;
        RedisObservation::new(redis::Client::open(info).unwrap(), namespace).unwrap()
    }
}

impl Drop for IsolatedRedis {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

pub(crate) async fn inspect<T: redis::FromRedisValue>(bus: &RedisObservation, command: redis::Cmd) -> T {
    bus.0
        .connection
        .run(Lane::Probe, Request::Command(command))
        .await
        .unwrap()
}

async fn len(bus: &RedisObservation, target: Target<'_>) -> u64 {
    let keys = Keys::new(&bus.0.scope, target).unwrap();
    let mut command = redis::cmd("XLEN");
    command.arg(keys.stream);
    inspect(bus, command).await
}

async fn count_leases(bus: &RedisObservation, target: Target<'_>) -> u64 {
    let keys = Keys::new(&bus.0.scope, target).unwrap();
    let mut command = redis::cmd("ZCARD");
    command.arg(keys.leases);
    inspect(bus, command).await
}

async fn expected_stream_bytes(bus: &RedisObservation, target: Target<'_>, kind: &str) -> u64 {
    let keys = Keys::new(&bus.0.scope, target).unwrap();
    let mut command = redis::cmd("XRANGE");
    command.arg(keys.stream).arg("-").arg("+");
    let rows: Vec<(String, Vec<String>)> = inspect(bus, command).await;
    rows.iter()
        .filter(|(_, fields)| fields.get(3).is_some_and(|value| value == kind))
        .flat_map(|(_, fields)| fields.iter())
        .map(|field| field.len() as u64)
        .sum()
}

async fn wait_leases(bus: &RedisObservation, expected: u64) {
    timeout(DEADLINE, async {
        while count_leases(bus, TARGET).await != expected {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("lease set did not reach expected size");
}

async fn docs(bus: &dyn MessageBus, target: Target<'_>, revision: i64) -> PublishOutcome {
    bus.publish_observation(target, ObservationEvent::Docs { revision })
        .await
        .unwrap()
}

async fn expect_docs(reader: &mut dyn ObservationReader, after: &Cursor, expected: i64) -> Cursor {
    match reader.next(after).await.unwrap() {
        ObservationRead::Event {
            cursor,
            event: ObservationRecord::Docs { revision },
        } => {
            assert_eq!(revision, expected);
            cursor
        }
        _ => panic!("expected a docs event"),
    }
}

// A port another process holds, as one that took it between its reservation and the server's
// bind holds it, costs a start and nothing else: the next reservation is asked for, and the
// fixture that comes up is the server on that port.
#[cfg(not(unix))]
#[tokio::test]
async fn a_taken_port_costs_a_start_and_the_server_comes_up_on_the_next_reservation() {
    let taker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let taken = taker.local_addr().unwrap().port();
    tokio::spawn(async move {
        // Answered as a server that is not the fixture's, so the probe is not kept waiting.
        while let Ok((mut socket, _)) = taker.accept().await {
            let _ = socket.write_all(b"-ERR another server\r\n").await;
        }
    });
    let mut starts = 0;
    let (fixture, ping) = IsolatedRedis::start_on_a_loopback_port(&redis_server(), || {
        starts += 1;
        if starts <= 2 { taken } else { reserve_port() }
    })
    .await;
    // Three when nothing else takes the fresh port; one more start for each time something does.
    assert!((3..=i32::from(START_ATTEMPTS)).contains(&starts), "starts: {starts}");
    assert!(ping.ready().await.unwrap());
    assert_ne!(
        fixture.client.get_connection_info().addr,
        redis::ConnectionAddr::Tcp("127.0.0.1".to_owned(), taken)
    );
}

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn observer_keeps_receiving_after_the_ordinary_command_budget() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let observer = fixture.bus();
    let mut subscription = observer.subscribe(TARGET).await.unwrap();
    let command_budget = connection::COMMAND_BUDGET;
    let started = Instant::now();
    let next_publication = async {
        tokio::time::sleep_until(started + command_budget).await;
        assert!(observer.ready().await.unwrap());
        assert_eq!(docs(&writer, TARGET, 10).await, PublishOutcome::Published);
    };
    let receive = async {
        expect_docs(&mut *subscription.reader, &subscription.start, 10).await;
    };
    timeout(DEADLINE, async { tokio::join!(next_publication, receive) })
        .await
        .unwrap();
    subscription.reader.close().await.unwrap();
}

pub(crate) async fn command_calls(bus: &RedisObservation, name: &str) -> u64 {
    let mut command = redis::cmd("INFO");
    command.arg("commandstats");
    let info: String = inspect(bus, command).await;
    let prefix = format!("cmdstat_{name}:calls=");
    info.lines().find_map(|line| line.strip_prefix(&prefix)
        .and_then(|fields| fields.split(',').next()?.parse().ok())).unwrap_or(0)
}

async fn redis_input_bytes(bus: &RedisObservation) -> u64 {
    let mut command = redis::cmd("INFO");
    command.arg("stats");
    let info: String = inspect(bus, command).await;
    info.lines()
        .find_map(|line| line.strip_prefix("total_net_input_bytes:"))
        .expect("Redis reports received bytes")
        .trim()
        .parse()
        .unwrap()
}

#[tokio::test]
async fn idle_readers_share_target_wakes_and_renew_without_reading_the_stream() {
    let fixture = IsolatedRedis::start().await;
    let observer = fixture.bus();
    let writer = fixture.bus();
    let _hints = observer.subscribe_hints().await.unwrap(); // Also waits for wake SUBSCRIBE.
    let (mut first, start) = observer.open(TARGET).await.unwrap();
    let (mut second, second_start) = observer.open(TARGET).await.unwrap();
    let (mut quiet, quiet_start) = observer.open(OTHER).await.unwrap();
    let mut command = redis::cmd("CLIENT");
    command.arg("LIST").arg("TYPE").arg("PUBSUB");
    assert_eq!(inspect::<String>(&writer, command).await.lines().count(), 1);

    // These waits deliberately measure quiet periods longer than the old 250 ms poll.
    let before = command_calls(&writer, "xrange").await;
    let before_zscore = command_calls(&writer, "zscore").await;
    let before_exists = command_calls(&writer, "exists").await;
    assert!(timeout(Duration::from_millis(650), async {
        tokio::join!(first.next(&start), second.next(&second_start), quiet.next(&quiet_start))
    }).await.is_err());
    assert_eq!(command_calls(&writer, "xrange").await - before, 3, "one inclusive range per opener");
    assert_eq!(command_calls(&writer, "zscore").await - before_zscore, 0,
        "idle reader validation uses the expiring lease key, not a sorted-set score lookup");
    assert_eq!(command_calls(&writer, "exists").await - before_exists, 3,
        "one expiring lease-key check per opener");
    assert!(!first.read_needed && !second.read_needed && !quiet.read_needed);

    let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
    let mut score = redis::cmd("ZSCORE");
    score.arg(&keys.leases).arg(&first.lease.id);
    let old_score: f64 = inspect(&writer, score.clone()).await;
    first.due_for_renewal();
    assert!(timeout(Duration::from_millis(100), first.next(&start)).await.is_err());
    assert!(inspect::<f64>(&writer, score).await > old_score);
    assert_eq!(command_calls(&writer, "xrange").await - before, 3);

    assert_eq!(docs(&writer, TARGET, 42).await, PublishOutcome::Published);
    timeout(Duration::from_secs(2), async {
        tokio::join!(expect_docs(&mut first, &start, 42), expect_docs(&mut second, &second_start, 42))
    }).await.expect("both readers woke before the fallback");
    assert!(!quiet.wake.as_ref().unwrap().receiver.has_changed().unwrap());
    quiet.close().await.unwrap();
    assert!(quiet.wake.is_none());
}

#[tokio::test]
async fn due_renewal_is_folded_into_the_reader_read() {
    let fixture = IsolatedRedis::start().await;
    let observer = fixture.bus();
    let (mut reader, start) = observer.open(TARGET).await.unwrap();
    reader.due_for_renewal();
    let before_scripts = command_calls(&observer, "evalsha").await;
    let before_zadd = command_calls(&observer, "zadd").await;
    assert!(timeout(Duration::from_millis(100), reader.next(&start)).await.is_err());
    assert_eq!(command_calls(&observer, "evalsha").await - before_scripts, 1,
        "a due lease and its stream read share one Redis script");
    assert_eq!(command_calls(&observer, "zadd").await - before_zadd, 1,
        "the merged read still renews the sorted-set lease");
}

#[tokio::test]
async fn reconnect_rechecks_the_existing_position_and_fallback_covers_a_lost_notice() {
    let fixture = IsolatedRedis::start().await;
    let observer = fixture.bus();
    let writer = fixture.bus();
    let mut hints = observer.subscribe_hints().await.unwrap();
    let (mut reader, start) = observer.open(TARGET).await.unwrap();
    assert!(timeout(Duration::from_millis(100), reader.next(&start)).await.is_err());
    assert!(!reader.read_needed);

    let mut kill = redis::cmd("CLIENT");
    kill.arg("KILL").arg("TYPE").arg("PUBSUB");
    assert_eq!(inspect::<u64>(&writer, kill).await, 1);
    assert!(matches!(timeout(DEADLINE, hints.next()).await.unwrap(), Err(BusError::Unavailable)));
    let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
    // Write a valid Stream record without PUBLISH, so only reconnect can wake this reader
    // before its fallback deadline.
    let mut append = redis::cmd("XADD");
    append.arg(&keys.stream).arg("*").arg("nonce").arg(nonce())
        .arg("kind").arg("docs").arg("rev").arg(27);
    let _: String = inspect(&writer, append).await;
    let after = timeout(Duration::from_secs(2), expect_docs(&mut reader, &start, 27))
        .await.expect("reconnect calibrated the retained cursor");
    assert_eq!(count_leases(&writer, TARGET).await, 1);

    assert!(timeout(Duration::from_millis(100), reader.next(&after)).await.is_err());
    let mut silent_refresh = redis::cmd("HSET");
    silent_refresh.arg(&keys.versions).arg("refresh").arg(nonce());
    let _: u64 = inspect(&writer, silent_refresh).await;
    assert!(matches!(timeout(DEADLINE, reader.next(&after)).await.unwrap().unwrap(), ObservationRead::CheckStore));
}

// @scenario redis-failure-isolation@fb9a8b47d45be6d3
#[tokio::test]
async fn gates_publications_on_exact_target_and_last_reader() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let observer = fixture.bus();
    assert_eq!(docs(&writer, TARGET, 10).await, PublishOutcome::Skipped);
    assert_eq!(len(&writer, TARGET).await, 0);
    assert_eq!(writer.stats(), PublicationStats::default());

    let mut first = observer.subscribe(TARGET).await.unwrap();
    assert_eq!(len(&writer, TARGET).await, 1); // Invisible position anchor.
    assert_eq!(docs(&writer, OTHER, 11).await, PublishOutcome::Skipped);
    assert_eq!(docs(&writer, TARGET, 10).await, PublishOutcome::Published);
    assert_eq!(docs(&writer, TARGET, 9).await, PublishOutcome::Skipped);
    assert_eq!(docs(&writer, TARGET, 11).await, PublishOutcome::Published);
    let after = expect_docs(&mut *first.reader, &first.start, 11).await;
    assert_eq!(len(&writer, OTHER).await, 0);
    assert_eq!(len(&writer, TARGET).await, 3);
    assert_eq!(writer.stats().docs.count, 2);
    assert_eq!(
        writer.stats().docs.bytes,
        expected_stream_bytes(&writer, TARGET, "docs").await
    );
    assert_eq!(writer.stats().live, ChannelStats::default());
    assert_eq!(writer.stats().hints, ChannelStats::default());

    let mut second = observer
        .subscribe(TARGET)
        .await
        .unwrap();
    assert_eq!(second.start, after);
    drop(first);
    wait_leases(&writer, 1).await;
    assert_eq!(docs(&writer, TARGET, 12).await, PublishOutcome::Published);
    expect_docs(&mut *second.reader, &after, 12).await;
    second.reader.close().await.unwrap();
    assert_eq!(count_leases(&writer, TARGET).await, 0);
    assert_eq!(len(&writer, TARGET).await, 0);
    assert_eq!(docs(&writer, TARGET, 13).await, PublishOutcome::Skipped);
    assert_eq!(writer.stats().docs.count, 3);
    let mut restarted = observer.subscribe(TARGET).await.unwrap();
    assert!(matches!(restarted.reader.next(&after).await.unwrap(), ObservationRead::RetentionLost));
}

#[tokio::test]
async fn expired_reader_cannot_rejoin_even_with_another_active_reader() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let mut expired_bus = fixture.bus();
    Arc::get_mut(&mut expired_bus.0).unwrap().lease_duration = Duration::from_millis(250);
    let mut expired = expired_bus.subscribe(TARGET).await.unwrap();
    let survivor = writer.subscribe(TARGET).await.unwrap();
    let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
    // Observe the Redis clock and lease scores without removing either lease.
    timeout(DEADLINE, async {
        loop {
            let mut command = redis::cmd("EVAL");
            command
                .arg("local t = redis.call('TIME'); local ms = t[1] * 1000 + math.floor(t[2] / 1000); return redis.call('ZCOUNT', KEYS[1], '-inf', ms)")
                .arg(1)
                .arg(&keys.leases);
            if inspect::<u64>(&writer, command).await == 1 {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the short lease expired while the other lease was still active");
    assert!(matches!(
        expired.reader.next(&expired.start).await.unwrap(),
        ObservationRead::Closed
    ));
    assert_eq!(docs(&writer, TARGET, 2).await, PublishOutcome::Published);
    drop(survivor);
    wait_leases(&writer, 0).await;
    assert_eq!(docs(&writer, TARGET, 3).await, PublishOutcome::Skipped);
    assert_eq!(len(&writer, TARGET).await, 0);

    let abandoned = expired_bus.subscribe(TARGET).await.unwrap();
    assert_eq!(docs(&writer, TARGET, 3).await, PublishOutcome::Published);
    // No subsequent request is needed to remove the stream after process loss.
    wait_leases(&writer, 0).await;
    assert_eq!(len(&writer, TARGET).await, 0);
    assert_eq!(docs(&writer, TARGET, 4).await, PublishOutcome::Skipped);
    drop(abandoned);
}

// @scenario redis-failure-isolation@fb9a8b47d45be6d3
#[tokio::test]
async fn opening_snapshot_precedes_hints_and_sql_recovers_an_unpublished_terminal_commit() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let observer = fixture.bus();
    let sql_root = tempfile::tempdir().unwrap();
    let db = sql_root.path().join("durable.sqlite");
    let sql = Sql::open(&db).unwrap();
    sql.execute_batch(
        "CREATE TABLE run (revision INTEGER, outcome TEXT); INSERT INTO run VALUES (1, NULL)",
    )
    .unwrap();

    let mut reader = observer.subscribe(TARGET).await.unwrap();
    assert_eq!(sql_snapshot(&db), (1, None));
    sql.execute("UPDATE run SET revision = 2", []).unwrap();
    assert_eq!(docs(&writer, TARGET, 2).await, PublishOutcome::Published);
    let after = expect_docs(&mut *reader.reader, &reader.start, 2).await;
    assert_eq!(sql_snapshot(&db), (2, None));

    // Lose the last after-commit notification altogether. SV-03's independent
    // watermark checks can see the durable end even while this cursor is idle.
    sql.execute(
        "UPDATE run SET revision = 3, outcome = ?1",
        params!["user_stopped"],
    )
    .unwrap();
    drop(sql);
    assert!(matches!(
        reader.reader.next(&after).await.unwrap(),
        ObservationRead::Idle
    ));
    for _ in 0..2 {
        assert_eq!(sql_snapshot(&db), (3, Some("user_stopped".into())));
    }
    assert!(matches!(
        reader.reader.next(&after).await.unwrap(),
        ObservationRead::Idle
    ));
    assert_eq!(writer.stats().docs.count, 1);
    assert_eq!(len(&writer, TARGET).await, 2);
    drop(reader);
    wait_leases(&writer, 0).await;
    assert_eq!(sql_snapshot(&db), (3, Some("user_stopped".into())));
}

// @scenario redis-failure-isolation@fb9a8b47d45be6d3
#[tokio::test]
async fn empty_live_activation_uses_one_redis_round_trip() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let challenge = writer.prepare_live(TARGET).await.unwrap();

    let before = command_calls(&writer, "evalsha").await;
    let binding = writer.activate_live(TARGET, &challenge, "writer").await.unwrap();
    let calls = command_calls(&writer, "evalsha").await - before;

    let (stored, live) = writer.stop_snapshot(TARGET).await.unwrap().unwrap();
    assert!(stored == binding);
    assert_eq!(live.rev, 0);
    assert!(live.items.is_empty());
    assert_eq!(len(&writer, TARGET).await, 0);
    assert_eq!(writer.stats(), PublicationStats::default());
    eprintln!("empty live activation used {calls} Redis script calls");
    assert_eq!(calls, 1);
}

#[tokio::test]
async fn replacing_a_populated_live_binding_keeps_the_ordered_removal() {
    use crate::message_bus::live::{
        LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation,
    };

    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let successor = fixture.bus();
    let first_challenge = writer.prepare_live(TARGET).await.unwrap();
    let first = writer.activate_live(TARGET, &first_challenge, "writer").await.unwrap();
    let mut watch = successor.subscribe(TARGET).await.unwrap();
    let item = LiveItem {
        key: "old-item".into(),
        run_id: "run".into(),
        step: 1,
        started_at: 1.0,
        details: LiveKind::Compaction { label: "compacting".into() },
    };
    assert_eq!(
        writer.publish_observation(TARGET, ObservationEvent::Live(LiveMutation {
            binding: first.clone(),
            run_id: item.run_id.clone(),
            step: Some(item.step),
            operation: LiveChange::Apply(LiveOperation::Put { item: item.clone() }),
        })).await.unwrap(),
        PublishOutcome::Published,
    );
    let ObservationRead::Event { cursor, event: ObservationRecord::Live(put) } =
        timeout(DEADLINE, watch.reader.next(&watch.start)).await.unwrap().unwrap()
    else { panic!("expected the original Put"); };
    assert_eq!(put.rev, 1);
    assert!(matches!(put.operation, LiveOperation::Put { item: stored } if stored == item));

    assert!(matches!(
        successor.activate_live(TARGET, &first_challenge, "stale-writer").await,
        Err(BusError::LiveUnavailable),
    ));
    let (still_active, unchanged) = writer.stop_snapshot(TARGET).await.unwrap().unwrap();
    assert!(still_active == first);
    assert_eq!(unchanged.rev, 1);
    assert!(unchanged.items.get(&item.key) == Some(&item));

    let challenge = successor.prepare_live(TARGET).await.unwrap();
    let before = command_calls(&writer, "evalsha").await;
    let binding = successor.activate_live(TARGET, &challenge, "successor").await.unwrap();
    assert_eq!(command_calls(&writer, "evalsha").await - before, 2);
    let ObservationRead::Event { event: ObservationRecord::Live(removal), .. } =
        timeout(DEADLINE, watch.reader.next(&cursor)).await.unwrap().unwrap()
    else { panic!("expected the successor's removal"); };
    assert_eq!(removal.rev, 2);
    assert!(matches!(removal.operation, LiveOperation::Remove { keys } if keys == [item.key]));
    let (active, snapshot) = successor.stop_snapshot(TARGET).await.unwrap().unwrap();
    assert!(active == binding);
    assert_eq!(snapshot.rev, 2);
    assert!(snapshot.items.is_empty());
    watch.reader.close().await.unwrap();
}

#[tokio::test]
async fn live_document_survives_without_publication_and_retires_only_its_run() {
    use crate::message_bus::live::{
        LiveBinding, LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation,
    };

    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let observer = fixture.bus();
    let challenge = writer.prepare_live(TARGET).await.unwrap();
    let binding = writer
        .activate_live(TARGET, &challenge, "writer-one")
        .await
        .unwrap();
    assert!(
        writer
            .activate_live(TARGET, &challenge, "stale-writer")
            .await
            .is_err()
    );
    let put = |binding: &LiveBinding, key: &str, step| {
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: "run-1".into(),
            step: Some(step),
            operation: LiveChange::Apply(LiveOperation::Put {
                item: LiveItem {
                    key: key.into(),
                    run_id: "run-1".into(),
                    step,
                    started_at: 1.0,
                    details: LiveKind::Compaction {
                        label: "compact".into(),
                    },
                },
            }),
        })
    };
    assert_eq!(
        writer
            .publish_observation(TARGET, put(&binding, "item-1", 1))
            .await
            .unwrap(),
        PublishOutcome::Skipped
    );
    assert_eq!(len(&writer, TARGET).await, 0);
    assert_eq!(writer.stats(), PublicationStats::default());

    let mut reader = observer.subscribe(TARGET).await.unwrap();
    let snapshot = observer.observation_snapshot(TARGET).await.unwrap();
    assert_eq!(snapshot.rev, 1);
    assert!(snapshot.items.contains_key("item-1"));
    assert_eq!(docs(&writer, TARGET, 10).await, PublishOutcome::Published);
    assert_eq!(docs(&writer, TARGET, 11).await, PublishOutcome::Published);
    assert_eq!(
        writer
            .publish_observation(TARGET, put(&binding, "item-2", 2))
            .await
            .unwrap(),
        PublishOutcome::Published
    );
    assert_eq!(docs(&writer, TARGET, 12).await, PublishOutcome::Published);
    let after = expect_docs(&mut *reader.reader, &reader.start, 11).await;
    let after = match reader.reader.next(&after).await.unwrap() {
        ObservationRead::Event {
            cursor,
            event: ObservationRecord::Live(event),
        } => {
            assert_eq!(event.rev, 2);
            match event.operation {
                LiveOperation::Put { item } => assert_eq!(item.key, "item-2"),
                _ => panic!("expected live put"),
            }
            cursor
        }
        _ => panic!("expected live record before the next docs batch"),
    };
    expect_docs(&mut *reader.reader, &after, 12).await;
    assert_eq!(writer.stats().docs.count, 3);
    assert_eq!(writer.stats().live.count, 1);
    assert_eq!(
        writer.stats().live.bytes,
        expected_stream_bytes(&writer, TARGET, "live").await
    );
    assert_eq!(
        writer.stats().docs.bytes,
        expected_stream_bytes(&writer, TARGET, "docs").await
    );

    drop(reader);
    wait_leases(&writer, 0).await;
    for run_id in ["stale-run", "run-1"] {
        let retire = LiveMutation {
            binding: binding.clone(),
            run_id: run_id.into(),
            step: None,
            operation: LiveChange::RetireRun {
                run_id: run_id.into(),
            },
        };
        assert_eq!(
            writer
                .publish_observation(TARGET, ObservationEvent::Live(retire))
                .await
                .unwrap(),
            PublishOutcome::Skipped
        );
        let snapshot = observer.observation_snapshot(TARGET).await.unwrap();
        if run_id == "run-1" {
            assert_eq!(snapshot.rev, 3);
            assert!(snapshot.items.is_empty());
        } else {
            assert_eq!(snapshot.rev, 2);
            assert_eq!(snapshot.items.len(), 2);
        }
    }
    assert_eq!(len(&writer, TARGET).await, 0);
    assert_eq!(writer.stats().live.count, 1);
    assert!(writer.live_binding(TARGET).await.unwrap().is_none());
    assert!(
        writer
            .publish_observation(TARGET, put(&binding, "late-put", 3))
            .await
            .is_err()
    );
    assert!(
        observer
            .observation_snapshot(TARGET)
            .await
            .unwrap()
            .items
            .is_empty()
    );

    // A first reader can see a revision that never appeared in a Redis stream.
    // After the empty progress key expires, the retained stream still owns that revision.
    let mut reopening = observer.subscribe(TARGET).await.unwrap();
    assert_eq!(observer.observation_snapshot(TARGET).await.unwrap().rev, 3);
    let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
    let mut expire = redis::cmd("PEXPIRE");
    expire.arg(keys.progress).arg(0);
    assert_eq!(inspect::<u64>(&writer, expire).await, 1);
    assert_eq!(observer.observation_snapshot(TARGET).await.unwrap().rev, 3);

    let challenge = writer.prepare_live(TARGET).await.unwrap();
    let new_binding = writer
        .activate_live(TARGET, &challenge, "writer-two")
        .await
        .unwrap();
    assert_eq!(
        writer
            .publish_observation(TARGET, put(&new_binding, "new-item", 4))
            .await
            .unwrap(),
        PublishOutcome::Published
    );
    match reopening.reader.next(&reopening.start).await.unwrap() {
        ObservationRead::Event {
            event: ObservationRecord::Live(event),
            ..
        } => assert_eq!(event.rev, 4),
        _ => panic!("expected live revision after empty state expired"),
    }
}

// @proves MB-08 SV-13
#[tokio::test]
async fn mcp_prepare_without_a_valid_watch_never_appends_redis_frames() {
    use crate::message_bus::live::{
        LiveChange, LiveIdentity, LiveItem, LiveKind, LiveMutation, LiveOperation,
    };

    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let challenge = writer.prepare_live(TARGET).await.unwrap();
    let binding = writer
        .activate_live(TARGET, &challenge, "mcp-writer")
        .await
        .unwrap();
    let item = LiveItem {
        key: "live:run:mcp:gated".into(),
        run_id: "run".into(),
        step: 0,
        started_at: 1.0,
        details: LiveKind::McpPrepare {
            name: "gated".into(),
        },
    };
    let emit = |operation| {
        writer.publish_observation(
            TARGET,
            ObservationEvent::Live(LiveMutation {
                binding: binding.clone(),
                run_id: item.run_id.clone(),
                step: Some(item.step),
                operation,
            }),
        )
    };
    // An active observer for another agent does not authorize frames for the target.
    let mut other = writer.subscribe(OTHER).await.unwrap();
    assert_eq!(
        emit(LiveChange::Apply(LiveOperation::Put { item: item.clone() }))
            .await
            .unwrap(),
        PublishOutcome::Skipped
    );
    assert_eq!(len(&writer, TARGET).await, 0);
    assert!(
        writer
            .observation_snapshot(TARGET)
            .await
            .unwrap()
            .items
            .contains_key(&item.key)
    );
    let mut observer = writer.subscribe(TARGET).await.unwrap();
    observer.reader.close().await.unwrap();
    assert_eq!(
        emit(LiveChange::RetireItems {
            identities: vec![LiveIdentity::from(&item)]
        })
        .await
        .unwrap(),
        PublishOutcome::Skipped
    );
    assert_eq!(len(&writer, TARGET).await, 0);
    assert_eq!(writer.stats(), PublicationStats::default());
    assert!(
        writer
            .observation_snapshot(TARGET)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    other.reader.close().await.unwrap();
}

#[tokio::test]
async fn live_put_sends_a_single_item_to_redis_with_or_without_an_observer() {
    use crate::message_bus::live::{
        LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation, LiveStats,
    };

    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let observer = fixture.bus();
    let challenge = writer.prepare_live(TARGET).await.unwrap();
    let binding = writer.activate_live(TARGET, &challenge, "writer").await.unwrap();
    let item = LiveItem {
        key: "item-1".into(),
        run_id: "run".into(),
        step: 1,
        started_at: 1.2345678901234567,
        details: LiveKind::Text {
            attempt: 1,
            text: "quote \" slash \\ newline\n 雪\u{2028}".repeat(2_048),
            stats: LiveStats {
                first_token_ms: Some(17),
                output_tokens: 100,
                tokens_per_s: Some(2.75),
                estimated: false,
            },
        },
    };
    let put = |item: LiveItem| ObservationEvent::Live(LiveMutation {
        binding: binding.clone(),
        run_id: item.run_id.clone(),
        step: Some(item.step),
        operation: LiveChange::Apply(LiveOperation::Put { item }),
    });
    let item_bytes = serde_json::to_vec(&item).unwrap().len() as u64;

    let housekeeping = ["time", "zremrangebyscore", "zcard", "del", "persist", "hset"];
    let mut counts = Vec::new();
    for name in housekeeping { counts.push(command_calls(&writer, name).await); }
    let publishes = command_calls(&writer, "publish").await;
    let scripts = command_calls(&writer, "evalsha").await;
    let before = redis_input_bytes(&writer).await;
    assert_eq!(writer.publish_observation(TARGET, put(item.clone())).await.unwrap(), PublishOutcome::Skipped);
    let unwatched_bytes = redis_input_bytes(&writer).await - before;
    let unwatched_scripts = command_calls(&writer, "evalsha").await - scripts;
    let mut deltas = Vec::new();
    for (name, before) in housekeeping.into_iter().zip(counts) {
        deltas.push(command_calls(&writer, name).await - before);
    }
    assert_eq!(deltas, [0, 0, 0, 0, 0, 1], "unwatched put: {housekeeping:?}");
    assert_eq!(command_calls(&writer, "publish").await, publishes);
    assert_eq!(len(&writer, TARGET).await, 0);
    assert_eq!(writer.stats(), PublicationStats::default());

    let mut watch = observer.subscribe(TARGET).await.unwrap();
    let opening = observer.observation_snapshot(TARGET).await.unwrap();
    assert_eq!(opening.rev, 1);
    assert!(opening.items.get(&item.key) == Some(&item));

    let second = LiveItem { key: "item-2".into(), ..item };
    let scripts = command_calls(&writer, "evalsha").await;
    let before = redis_input_bytes(&writer).await;
    assert_eq!(writer.publish_observation(TARGET, put(second.clone())).await.unwrap(), PublishOutcome::Published);
    let watched_bytes = redis_input_bytes(&writer).await - before;
    let watched_scripts = command_calls(&writer, "evalsha").await - scripts;
    let ObservationRead::Event { event: ObservationRecord::Live(event), .. } =
        timeout(DEADLINE, watch.reader.next(&watch.start)).await.unwrap().unwrap()
    else { panic!("expected a live event"); };
    assert_eq!(event.rev, 2);
    assert!(matches!(event.operation, LiveOperation::Put { item } if item == second));
    let snapshot = observer.observation_snapshot(TARGET).await.unwrap();
    assert_eq!(snapshot.rev, 2);
    assert_eq!(snapshot.items.len(), 2);
    assert!(snapshot.items.get(&second.key) == Some(&second));

    let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
    let mut stream = redis::cmd("XRANGE");
    stream.arg(keys.stream).arg("-").arg("+");
    let rows: Vec<(String, Vec<String>)> = inspect(&writer, stream).await;
    let payload = rows.iter().flat_map(|(_, fields)| fields.chunks_exact(2))
        .find(|pair| pair[0] == "payload").expect("retained Put payload");
    let expected = serde_json::to_string(&LiveOperation::Put { item: second }).unwrap();
    assert!(payload[1] == expected, "Redis retains the exact typed operation JSON");
    watch.reader.close().await.unwrap();

    // Includes Redis requests, RESP framing and the INFO sample itself.
    let budget = item_bytes + 2_048;
    eprintln!("live Put input bytes: item={item_bytes}, unwatched={unwatched_bytes}, watched={watched_bytes}");
    assert!(unwatched_bytes <= budget && watched_bytes <= budget,
        "expected one item within {budget} bytes, unwatched={unwatched_bytes}, watched={watched_bytes}");
    eprintln!("new live Put Redis calls: unwatched={unwatched_scripts}, watched={watched_scripts}");
    assert_eq!((unwatched_scripts, watched_scripts), (1, 1),
        "a new Put should check and commit in a single Redis call");
}

#[tokio::test]
async fn live_insert_preserves_existing_item_checks_and_fences_a_stale_commit() {
    use crate::message_bus::live::{
        LiveBinding, LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation,
    };

    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let other = fixture.bus();
    let challenge = writer.prepare_live(TARGET).await.unwrap();
    let binding = writer.activate_live(TARGET, &challenge, "writer").await.unwrap();
    let item = LiveItem {
        key: "same-key".into(),
        run_id: "run".into(),
        step: 1,
        started_at: 1.0,
        details: LiveKind::Compaction { label: "first".into() },
    };
    let put = |binding: &LiveBinding, item: LiveItem| ObservationEvent::Live(LiveMutation {
        binding: binding.clone(),
        run_id: item.run_id.clone(),
        step: Some(item.step),
        operation: LiveChange::Apply(LiveOperation::Put { item }),
    });
    assert_eq!(writer.publish_observation(TARGET, put(&binding, item.clone())).await.unwrap(), PublishOutcome::Skipped);
    let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
    let mut get = redis::cmd("HGET");
    get.arg(&keys.progress).arg("etag");
    let old_etag: String = inspect(&writer, get).await;

    let first = LiveItem { key: "another-key".into(), ..item.clone() };
    let second = LiveItem { key: "third-key".into(), ..item.clone() };
    let (left, right) = tokio::join!(
        writer.publish_observation(TARGET, put(&binding, first)),
        other.publish_observation(TARGET, put(&binding, second)),
    );
    assert_eq!(left.unwrap(), PublishOutcome::Skipped);
    assert_eq!(right.unwrap(), PublishOutcome::Skipped);

    // Simulate a writer that read the old etag before those atomic inserts.
    let member = directory::member(TARGET, &item.run_id).unwrap();
    let mut stale = keys.request("live_items_commit");
    stale.arg(old_etag).arg(nonce()).arg(&binding.incarnation).arg(&binding.version).arg(&binding.owner)
        .arg(2).arg(nonce()).arg(RETAINED_OBSERVATIONS).arg(MAX_RETAINED_BYTES)
        .arg(r#"{"op":"remove","keys":["same-key"]}"#).arg(member).arg(0).arg(0)
        .arg("remove").arg(&item.key);
    assert_eq!(writer.execute(stale).await.unwrap(), ["conflict"]);

    let calls = command_calls(&writer, "evalsha").await;
    assert_eq!(writer.publish_observation(TARGET, put(&binding, item.clone())).await.unwrap(), PublishOutcome::Skipped);
    assert_eq!(command_calls(&writer, "evalsha").await - calls, 1, "equal Put uses the returned item");
    let wrong_run = LiveItem { run_id: "other-run".into(), ..item.clone() };
    assert!(matches!(other.publish_observation(TARGET, put(&binding, wrong_run)).await, Err(BusError::LiveUnavailable)));
    let replacement = LiveItem { details: LiveKind::Compaction { label: "updated".into() }, ..item };
    let calls = command_calls(&writer, "evalsha").await;
    assert_eq!(writer.publish_observation(TARGET, put(&binding, replacement.clone())).await.unwrap(), PublishOutcome::Skipped);
    assert_eq!(command_calls(&writer, "evalsha").await - calls, 2, "changed Put uses the original CAS");
    let snapshot = other.observation_snapshot(TARGET).await.unwrap();
    assert_eq!(snapshot.rev, 4);
    assert_eq!(snapshot.items.len(), 3);
    assert!(snapshot.items.get(&replacement.key) == Some(&replacement));
    assert_eq!(len(&writer, TARGET).await, 0);

    let challenge = other.prepare_live(TARGET).await.unwrap();
    let current = other.activate_live(TARGET, &challenge, "replacement").await.unwrap();
    let after = other.observation_snapshot(TARGET).await.unwrap();
    assert!(matches!(writer.publish_observation(TARGET, put(&binding, replacement)).await, Err(BusError::LiveUnavailable)));
    assert!(other.live_binding(TARGET).await.unwrap().is_some_and(|binding| binding == current));
    let snapshot = other.observation_snapshot(TARGET).await.unwrap();
    assert_eq!(snapshot.rev, after.rev);
    assert!(snapshot.items.is_empty());
}

#[tokio::test]
async fn live_insert_reports_capacity_without_advancing_the_document() {
    use crate::message_bus::live::{self, LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation};

    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let challenge = writer.prepare_live(TARGET).await.unwrap();
    let binding = writer.activate_live(TARGET, &challenge, "writer").await.unwrap();
    let put = |slot| ObservationEvent::Live(LiveMutation {
        binding: binding.clone(),
        run_id: "run".into(),
        step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Put {
            item: LiveItem {
                key: format!("item-{slot}"),
                run_id: "run".into(),
                step: 1,
                started_at: 1.0,
                details: LiveKind::Compaction { label: "compacting".into() },
            },
        }),
    });
    for slot in 0..live::MAX_ITEMS {
        assert_eq!(writer.publish_observation(TARGET, put(slot)).await.unwrap(), PublishOutcome::Skipped);
    }
    assert!(matches!(writer.publish_observation(TARGET, put(live::MAX_ITEMS)).await, Err(BusError::AtCapacity)));
    let snapshot = writer.observation_snapshot(TARGET).await.unwrap();
    assert_eq!(snapshot.rev, live::MAX_ITEMS as u64);
    assert_eq!(snapshot.items.len(), live::MAX_ITEMS);
    assert_eq!(len(&writer, TARGET).await, 0);
}

#[tokio::test]
async fn live_insert_uses_the_exact_byte_limit_when_the_revision_reserve_does_not_fit() {
    use crate::message_bus::live::{
        self, LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation, LiveStats,
    };

    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let challenge = writer.prepare_live(TARGET).await.unwrap();
    let binding = writer.activate_live(TARGET, &challenge, "writer").await.unwrap();
    let item = |key: &str, text| LiveItem {
        key: key.into(),
        run_id: "run".into(),
        step: 1,
        started_at: 1.0,
        details: LiveKind::Text {
            attempt: 1,
            text,
            stats: LiveStats {
                first_token_ms: None,
                output_tokens: 0,
                tokens_per_s: None,
                estimated: false,
            },
        },
    };
    let put = |item| ObservationEvent::Live(LiveMutation {
        binding: binding.clone(),
        run_id: "run".into(),
        step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Put { item }),
    });
    let first = item("first", "a".repeat(live::MAX_LIVE_DOCUMENT_BYTES / 2));
    let base = live::document_bytes(
        2, 2, live::entry_bytes(&first).unwrap() + live::entry_bytes(&item("second", String::new())).unwrap(),
    );
    let text_bytes = live::MAX_LIVE_DOCUMENT_BYTES - base;
    assert_eq!(writer.publish_observation(TARGET, put(first)).await.unwrap(), PublishOutcome::Skipped);
    let too_large = put(item("second", "b".repeat(text_bytes + 1)));
    assert!(matches!(writer.publish_observation(TARGET, too_large).await, Err(BusError::AtCapacity)));
    assert_eq!(writer.observation_snapshot(TARGET).await.unwrap().rev, 1);

    let exact = item("second", "b".repeat(text_bytes));
    assert_eq!(writer.publish_observation(TARGET, put(exact.clone())).await.unwrap(), PublishOutcome::Skipped);
    let snapshot = writer.observation_snapshot(TARGET).await.unwrap();
    assert_eq!(snapshot.rev, 2);
    assert_eq!(snapshot.items.len(), 2);
    assert!(snapshot.items.get(&exact.key) == Some(&exact));
    assert_eq!(len(&writer, TARGET).await, 0);
}

#[tokio::test]
async fn stream_caps_records_and_bytes_and_reports_an_expired_position() {
    use crate::message_bus::live::{
        LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation, LiveStats,
    };

    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let observer = fixture.bus();
    let mut old = observer.subscribe(TARGET).await.unwrap();
    for revision in 1..=RETAINED_OBSERVATIONS as i64 {
        assert_eq!(
            docs(&writer, TARGET, revision).await,
            PublishOutcome::Published
        );
    }
    assert_eq!(len(&writer, TARGET).await, RETAINED_OBSERVATIONS as u64);
    assert!(matches!(
        old.reader.next(&old.start).await.unwrap(),
        ObservationRead::RetentionLost
    ));
    let mut current = observer.subscribe(TARGET).await.unwrap();

    let challenge = writer.prepare_live(TARGET).await.unwrap();
    let binding = writer
        .activate_live(TARGET, &challenge, "bounded-writer")
        .await
        .unwrap();
    let put = |text| {
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: "run".into(),
            step: Some(1),
            operation: LiveChange::Apply(LiveOperation::Put {
                item: LiveItem {
                    key: "item".into(),
                    run_id: "run".into(),
                    step: 1,
                    started_at: 1.25,
                    details: LiveKind::Text {
                        attempt: 1,
                        text,
                        stats: LiveStats {
                            first_token_ms: Some(20),
                            output_tokens: 100,
                            tokens_per_s: Some(2.75),
                            estimated: false,
                        },
                    },
                },
            }),
        })
    };
    let payload_bytes = crate::message_bus::live::MAX_LIVE_DOCUMENT_BYTES * 3 / 4;
    assert_eq!(
        writer
            .publish_observation(TARGET, put("a".repeat(payload_bytes)))
            .await
            .unwrap(),
        PublishOutcome::Published
    );
    let position = match current.reader.next(&current.start).await.unwrap() {
        ObservationRead::Event {
            cursor,
            event: ObservationRecord::Live(event),
        } => {
            assert_eq!(event.rev, 1);
            cursor
        }
        _ => panic!("expected the first retained live operation"),
    };
    let until_trimmed = MAX_RETAINED_BYTES / payload_bytes + 1;
    for index in 1..until_trimmed {
        let text = if index % 2 == 0 { "a" } else { "b" };
        assert_eq!(
            writer
                .publish_observation(TARGET, put(text.repeat(payload_bytes)))
                .await
                .unwrap(),
            PublishOutcome::Published
        );
    }
    assert!(len(&writer, TARGET).await < until_trimmed as u64);
    assert!(matches!(
        current.reader.next(&position).await.unwrap(),
        ObservationRead::RetentionLost
    ));
    assert_eq!(
        observer.observation_snapshot(TARGET).await.unwrap().rev,
        until_trimmed as u64
    );
    assert!(expected_stream_bytes(&writer, TARGET, "live").await <= MAX_RETAINED_BYTES as u64);
}

fn sql_snapshot(path: &Path) -> (i64, Option<String>) {
    let mut sql = Sql::open(path).unwrap();
    let tx = sql.transaction().unwrap();
    tx.query_row("SELECT revision, outcome FROM run", [], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })
    .unwrap()
}

#[tokio::test]
async fn observations_and_run_hints_are_isolated_by_database_and_namespace() {
    let fixture = IsolatedRedis::start().await;
    let first = fixture.bus_at(0, "shared-name");
    let other_database = fixture.bus_at(1, "shared-name");
    let other_namespace = fixture.bus_at(0, "other-name");
    let mut database_watch = other_database.subscribe(TARGET).await.unwrap();
    let mut namespace_watch = other_namespace.subscribe(TARGET).await.unwrap();
    assert_eq!(docs(&first, TARGET, 10).await, PublishOutcome::Skipped);
    assert_eq!(len(&first, TARGET).await, 0);
    assert_eq!(
        docs(&other_database, TARGET, 20).await,
        PublishOutcome::Published
    );
    assert_eq!(
        docs(&other_namespace, TARGET, 30).await,
        PublishOutcome::Published
    );
    expect_docs(&mut *database_watch.reader, &database_watch.start, 20).await;
    expect_docs(&mut *namespace_watch.reader, &namespace_watch.start, 30).await;

    let buses = [&first, &other_database, &other_namespace];
    let mut readers = Vec::new();
    for bus in buses {
        readers.push(bus.subscribe_hints().await.unwrap());
    }
    // Redis preserves publication order. A leak would be the first message
    // to one of the other readers, ahead of its own in-scope marker.
    for (bus, label) in buses.into_iter().zip(["first", "database", "namespace"]) {
        assert_eq!(
            bus.publish_hint(Hint::Wake {
                product_id: "product".into(),
                session_id: "s".into(),
                agent_id: label.into()
            })
            .await
            .unwrap(),
            PublishOutcome::Published
        );
    }
    for (mut reader, label) in readers.into_iter().zip(["first", "database", "namespace"]) {
        match timeout(DEADLINE, reader.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            Hint::Wake {
                product_id,
                agent_id,
                ..
            } => {
                assert_eq!(
                    product_id, "product",
                    "the product survives the Redis round trip"
                );
                assert_eq!(agent_id, label);
            }
            _ => panic!("expected a scope-local wake hint"),
        }
    }
}

async fn blocked_clients(bus: &RedisObservation, count: usize) -> Vec<u64> {
    timeout(DEADLINE, async {
        loop {
            let mut command = redis::cmd("CLIENT");
            command.arg("LIST");
            let list: String = inspect(bus, command).await;
            let ids: Vec<u64> = list
                .lines()
                .filter(|line| line.contains(" cmd=blpop "))
                .filter_map(|line| {
                    line.split_whitespace()
                        .next()?
                        .strip_prefix("id=")?
                        .parse()
                        .ok()
                })
                .collect();
            if ids.len() == count {
                return ids;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("expected blocked Redis connection count")
}

fn block_command(
    bus: RedisObservation,
    lane: Lane,
) -> tokio::task::JoinHandle<Result<Vec<String>, BusError>> {
    tokio::spawn(async move {
        let mut command = redis::cmd("BLPOP");
        command.arg("fixture-only-empty-list").arg(0);
        bus.0.connection.run(lane, Request::Command(command)).await
    })
}

fn block_read(bus: RedisObservation) -> tokio::task::JoinHandle<Result<Vec<String>, BusError>> {
    block_command(bus, Lane::Read)
}

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn full_redis_factory_rejects_new_work_without_waiting() {
    use std::{
        future::Future,
        task::{Context, Poll, Waker},
    };

    let fixture = IsolatedRedis::start().await;
    let bus = fixture.bus();
    let inspector = fixture.bus();
    let _hints = bus.subscribe_hints().await.unwrap();
    let occupied = [
        Lane::Read,
        Lane::Read,
        Lane::Read,
        Lane::Publish,
        Lane::Lease,
        Lane::Control,
        Lane::Probe,
    ]
    .map(|lane| block_command(bus.clone(), lane));
    blocked_clients(&inspector, occupied.len()).await;
    let mut list = redis::cmd("CLIENT");
    list.arg("LIST");
    let clients: String = inspect(&inspector, list).await;
    assert_eq!(clients.lines().count(), 9, "eight sockets plus inspector");

    let mut request = std::pin::pin!(
        bus.0
            .connection
            .run::<String>(Lane::Read, Request::Command(redis::cmd("PING")),)
    );
    assert!(matches!(
        request
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Err(BusError::AtCapacity))
    ));
    assert!(occupied.iter().all(|call| !call.is_finished()));

    bus.close();
    for call in occupied {
        assert_eq!(
            timeout(DEADLINE, call).await.unwrap().unwrap(),
            Err(BusError::Unavailable)
        );
    }
}

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn observation_lanes_reuse_an_idle_connection_without_taking_the_probe() {
    let (_fixture, bus) = IsolatedRedis::start_with_probe().await;
    let mut command = redis::cmd("CLIENT");
    command.arg("ID");
    let id = |lane| {
        bus.0
            .connection
            .run::<u64>(lane, Request::Command(command.clone()))
    };
    let probe = id(Lane::Probe).await.unwrap();
    let read = id(Lane::Read).await.unwrap();
    assert_ne!(read, probe);
    assert_eq!(id(Lane::Publish).await.unwrap(), read);
    assert_eq!(id(Lane::Lease).await.unwrap(), read);
    assert_eq!(id(Lane::Probe).await.unwrap(), probe);
}

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn saturated_reads_can_borrow_an_idle_observation_socket() {
    let fixture = IsolatedRedis::start().await;
    let bus = fixture.bus();
    let inspector = fixture.bus();
    let occupied = [(); 3].map(|_| block_read(bus.clone()));
    blocked_clients(&inspector, occupied.len()).await;

    let mut command = redis::cmd("CLIENT");
    command.arg("ID");
    let connection = &bus.0.connection;
    let idle: u64 = connection
        .run(Lane::Publish, Request::Command(command.clone()))
        .await
        .unwrap();
    let borrowed = timeout(
        Duration::from_secs(1),
        connection.run::<u64>(Lane::Read, Request::Command(command)),
    )
    .await
    .expect("an idle observation socket is available")
    .unwrap();
    assert_eq!(borrowed, idle);
    assert!(occupied.iter().all(|call| !call.is_finished()));

    bus.close();
    for call in occupied {
        assert_eq!(call.await.unwrap(), Err(BusError::Unavailable));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_observers_open_and_read_within_the_command_budget() {
    let fixture = IsolatedRedis::start().await;
    let bus = fixture.bus();
    let mut observers = tokio::task::JoinSet::new();
    let ready = std::sync::Arc::new(tokio::sync::Barrier::new(120));
    for index in 0..120 {
        let bus = bus.clone();
        let ready = ready.clone();
        observers.spawn(async move {
            let session = format!("session-{index}");
            let target = Target {
                session_id: &session,
                ..TARGET
            };
            ready.wait().await;
            let mut subscription = bus
                .subscribe(target)
                .await
                .expect("register observer");
            bus.observation_snapshot(target)
                .await
                .expect("read opening snapshot");
            assert!(matches!(
                subscription
                    .reader
                    .next(&subscription.start)
                    .await
                    .expect("read initial position"),
                ObservationRead::Idle
            ));
        });
    }
    while let Some(result) = observers.join_next().await {
        result.unwrap();
    }
}

#[tokio::test]
async fn observation_contention_leaves_time_for_queued_work() {
    let fixture = IsolatedRedis::start().await;
    let bus = fixture.bus();
    let inspector = fixture.bus();
    let occupied = [
        Lane::Read,
        Lane::Read,
        Lane::Read,
        Lane::Publish,
        Lane::Lease,
    ]
    .map(|lane| block_command(bus.clone(), lane));
    blocked_clients(&inspector, occupied.len()).await;

    // Use an idle reserved connection while the observation pool is busy.
    assert!(bus.ready().await.unwrap());
    let queued = bus
        .0
        .connection
        .run::<String>(Lane::Lease, Request::Command(redis::cmd("PING")));
    let mut queued = std::pin::pin!(queued);
    assert!(
        std::future::poll_fn(|context| {
            use std::future::Future;
            std::task::Poll::Ready(queued.as_mut().poll(context).is_pending())
        })
        .await
    );

    let mut release = redis::cmd("LPUSH");
    release
        .arg("fixture-only-empty-list")
        .arg("ready")
        .arg("ready")
        .arg("ready")
        .arg("ready")
        .arg("ready");
    let _: u64 = inspect(&inspector, release).await;
    assert_eq!(queued.await.unwrap(), "PONG");
    for call in occupied {
        assert!(call.await.unwrap().is_ok());
    }
}

// @scenario redis-failure-isolation@fb9a8b47d45be6d3
// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn control_and_probes_bypass_saturated_reads_and_timeout_releases_sockets() {
    let (_fixture, bus) = IsolatedRedis::start_with_probe().await;
    let mut command = redis::cmd("CLIENT");
    command.arg("ID");
    let startup_probe_id: u64 = inspect(&bus, command).await;
    let _observation = bus.subscribe(TARGET).await.unwrap();
    assert_eq!(docs(&bus, TARGET, 1).await, PublishOutcome::Published);
    let mut hints = bus.subscribe_hints().await.unwrap();
    let began = Instant::now();
    let stalled: Vec<_> = (0..3).map(|_| block_read(bus.clone())).collect();
    blocked_clients(&bus, 3).await;

    assert_eq!(
        bus.publish_hint(Hint::Wake {
            product_id: "product".into(),
            session_id: "s".into(),
            agent_id: "a".into()
        })
        .await
        .unwrap(),
        PublishOutcome::Published
    );
    assert!(matches!(
        timeout(DEADLINE, hints.next()).await.unwrap().unwrap(),
        Some(Hint::Wake { .. })
    ));
    assert!(bus.ready().await.unwrap());
    assert!(stalled.iter().all(|call| !call.is_finished()));
    let mut pipeline = redis::pipe();
    pipeline.cmd("CLIENT").arg("ID").cmd("CLIENT").arg("LIST");
    let (probe_id, client_list): (u64, String) = bus
        .0
        .connection
        .run(Lane::Probe, Request::Pipeline(pipeline))
        .await
        .unwrap();
    assert_eq!(probe_id, startup_probe_id);
    assert_eq!(
        client_list.lines().count(),
        6,
        "three reads and three dedicated sockets"
    );

    for call in stalled {
        assert_eq!(call.await.unwrap(), Err(BusError::Unavailable));
    }
    assert!(began.elapsed() < connection::COMMAND_BUDGET + Duration::from_secs(1));
    blocked_clients(&bus, 0).await;
    let ping: String = bus
        .0
        .connection
        .run(Lane::Read, Request::Command(redis::cmd("PING")))
        .await
        .unwrap();
    assert_eq!(ping, "PONG");
}

// @scenario redis-failure-isolation@fb9a8b47d45be6d3
#[tokio::test]
async fn isolated_redis_disconnect_is_reported_and_the_slot_can_reconnect() {
    let fixture = IsolatedRedis::start().await;
    let bus = fixture.bus();
    let blocked = block_read(bus.clone());
    let ids = blocked_clients(&bus, 1).await;
    let mut kill = redis::cmd("CLIENT");
    kill.arg("KILL").arg("ID").arg(ids[0]);
    assert_eq!(inspect::<u64>(&bus, kill).await, 1);
    assert_eq!(
        timeout(DEADLINE, blocked).await.unwrap().unwrap(),
        Err(BusError::Unavailable)
    );
    blocked_clients(&bus, 0).await;
    let ping: String = bus
        .0
        .connection
        .run(Lane::Read, Request::Command(redis::cmd("PING")))
        .await
        .unwrap();
    assert_eq!(ping, "PONG");
}

#[tokio::test]
async fn cross_node_run_hints_have_separate_capacity_and_do_not_create_observation_records() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let receiver = fixture.bus();
    let mut hints = receiver.subscribe_hints().await.unwrap();
    assert!(matches!(
        receiver.subscribe_hints().await,
        Err(BusError::AtCapacity)
    ));
    let stopped = Hint::Stopped {
        product_id: "product".into(),
        session_id: TARGET.session_id.into(),
        agent_id: TARGET.agent_id.into(),
        run_id: Some("run-1".into()),
        delivery_id: Some("delivery-1".into()),
    };
    let expected = serde_json::json!({
        "kind": "stopped",
        "product_id": "product",
        "session_id": TARGET.session_id,
        "agent_id": TARGET.agent_id,
        "run_id": "run-1",
        "delivery_id": "delivery-1",
    });
    assert_eq!(
        writer.publish_hint(stopped).await.unwrap(),
        PublishOutcome::Published
    );
    let hint = timeout(DEADLINE, hints.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(serde_json::to_value(&hint).unwrap(), expected);
    assert_eq!(len(&writer, TARGET).await, 0);
    assert_eq!(writer.stats().docs.count, 0);
    assert_eq!(writer.stats().live.count, 0);
    assert_eq!(writer.stats().hints.count, 1);
    receiver.close();
    assert!(hints.next().await.unwrap().is_none());
}

#[tokio::test]
async fn redis_observations_isolate_products_with_same_local_ids() {
    let fixture = IsolatedRedis::start().await;
    crate::message_bus::tests::isolates_same_local_ids(&fixture.bus()).await;
}

// @proves SV-03 SV-13
// @scenario event-pipe-cursor-recovery@fc2436095399003f
// @scenario terminal-live-retirement-recovery@440640bd37b091d7
/// S3 (A-round): a Redis reader whose position the stream had trimmed hit `cursor_expired`
/// on its renewal. That was reported as an unavailable transport, so the connection was
/// closed as a generic failure instead of recovering through the catch-up path, and recovery
/// needed a second lease that the observer cap refuses.
/// Renewal now renews the lease whatever became of the position and only reports the trim,
/// and relocation captures the current tail under the reader's existing lease, so it never
/// takes another slot and works at the cap. An unknown lease is still refused.
#[tokio::test]
async fn a_trimmed_redis_reader_renews_and_relocates_under_its_own_lease() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let observer = fixture.bus();

    // Fill every observer slot: one watched reader plus the rest on other sessions.
    let (mut reader, start) = observer.open(TARGET).await.unwrap();
    let mut fillers = Vec::new();
    for index in 1..MAX_OBSERVERS {
        let session = index.to_string();
        fillers.push(
            observer
                .open(Target { session_id: &session, ..TARGET })
                .await
                .unwrap(),
        );
    }
    wait_leases(&observer, 1).await;
    // Every observer permit is now taken: a new lease is refused.
    assert!(matches!(
        observer.open(TARGET).await,
        Err(BusError::AtCapacity)
    ));

    // Trim the reader's position out of the retained window.
    for revision in 1..=RETAINED_OBSERVATIONS as i64 {
        assert_eq!(docs(&writer, TARGET, revision).await, PublishOutcome::Published);
    }
    assert!(matches!(
        reader.next(&start).await.unwrap(),
        ObservationRead::RetentionLost
    ));

    // Renewal with a trimmed position keeps the lease. It used to fail as unavailable.
    let leases = count_leases(&observer, TARGET).await;
    assert_eq!(leases, 1);
    let lease_id = reader.lease.id.clone();
    reader.due_for_renewal();
    reader.ack(&start).await.expect("a trimmed position is not a transport failure");
    let mut command = redis::cmd("ZSCORE");
    command.arg(Keys::new(&observer.0.scope, TARGET).unwrap().leases).arg(&lease_id);
    let renewed: Option<f64> = inspect(&observer, command).await;
    assert!(renewed.is_some_and(|score| score > 0.0), "the lease was renewed");
    // The trim is still reported on the next read, so the stream takes its catch-up path.
    assert!(matches!(
        reader.next(&start).await.unwrap(),
        ObservationRead::RetentionLost
    ));

    // Relocation captures the tail under the same lease, at the cap, without a new slot.
    let relocated = reader
        .reanchor()
        .await
        .unwrap()
        .expect("relocate under the existing lease");
    assert_eq!(count_leases(&observer, TARGET).await, leases, "no second lease");
    assert_ne!(relocated, start);
    // Records appended after the relocation are delivered through the same reader.
    assert_eq!(docs(&writer, TARGET, RETAINED_OBSERVATIONS as i64 + 1).await, PublishOutcome::Published);
    let ObservationRead::Event { cursor, event } = reader.next(&relocated).await.unwrap() else {
        panic!("the record after relocation is delivered")
    };
    assert!(matches!(event, ObservationRecord::Docs { revision } if revision == RETAINED_OBSERVATIONS as i64 + 1));
    assert_ne!(cursor, relocated, "the reader advanced past the delivered record");

    // A released lease cannot be resurrected by relocation: it must register anew.
    reader.close().await.unwrap();
    wait_leases(&observer, 0).await;
    assert!(reader.reanchor().await.unwrap().is_none());
    drop(fillers);
}

/// The capacity guard still applies to a reader that has no lease yet. Relocation is the
/// only path that bypasses it, and only for a lease that already exists.
#[tokio::test]
async fn relocation_never_admits_a_reader_without_a_lease() {
    let fixture = IsolatedRedis::start().await;
    let bus = fixture.bus();
    let (mut reader, _) = bus.open(TARGET).await.unwrap();
    let id = reader.lease.id.clone();
    // Remove the lease behind the reader's back, as expiry would.
    let keys = Keys::new(&bus.0.scope, TARGET).unwrap();
    let mut command = redis::cmd("ZREM");
    command.arg(keys.leases).arg(&id);
    let _: u64 = inspect(&bus, command).await;
    assert!(reader.reanchor().await.unwrap().is_none(), "no lease, no relocation");
    assert_eq!(count_leases(&bus, TARGET).await, 0);
}

#[test]
fn observation_requests_send_only_the_redis_keys_they_access() {
    // Inspect the encoded EVALSHA that reaches the connection. All keys must
    // stay explicit so a cluster can check the hash slot before running Lua.
    #[derive(Default)]
    struct Wire(Vec<u8>);
    impl redis::ConnectionLike for Wire {
        fn req_packed_command(&mut self, command: &[u8]) -> redis::RedisResult<redis::Value> {
            self.0 = command.to_vec();
            Ok(redis::Value::Nil)
        }
        fn req_packed_commands(&mut self, _: &[u8], _: usize, _: usize) -> redis::RedisResult<Vec<redis::Value>> {
            unreachable!()
        }
        fn get_db(&self) -> i64 { 0 }
        fn check_connection(&mut self) -> bool { true }
        fn is_open(&self) -> bool { true }
    }
    let keys = Keys::new("test", TARGET).unwrap();
    let mut wire = Wire::default();
    for (action, count) in [
        ("has_watch", 1), ("live_fence", 1), ("live_load_items", 2), ("live_binding", 2),
        ("live_load", 2), ("live_prepare", 2), ("live_step", 3), ("read", 3), ("renew", 3), ("release", 3),
        ("refresh", 3), ("docs", 3), ("docs_batch", 3), ("process_directory", 3),
        ("subscribe", 4), ("reanchor", 4), ("live_items_commit", 5), ("live_commit", 5),
        ("live_activate", 5), ("live_retire_empty", 3),
    ] {
        keys.request(action).invoke::<()>(&mut wire).unwrap();
        let redis::Value::Array(args) = redis::parse_redis_value(&wire.0).unwrap() else { panic!() };
        assert_eq!(redis::from_redis_value::<usize>(&args[2]).unwrap(), count, "{action}");
        assert_eq!(args.len(), count + 4, "{action}");
    }
    for (action, count) in [
        ("read", 4), ("renew", 4), ("release", 4), ("subscribe", 5), ("reanchor", 5),
    ] {
        keys.request_with_lease(action, "lease-id").invoke::<()>(&mut wire).unwrap();
        let redis::Value::Array(args) = redis::parse_redis_value(&wire.0).unwrap() else { panic!() };
        assert_eq!(redis::from_redis_value::<usize>(&args[2]).unwrap(), count, "{action} with lease key");
        assert_eq!(args.len(), count + 4, "{action} with lease key");
    }
}

#[tokio::test]
async fn a_stream_tail_observed_with_an_event_needs_no_empty_follow_up_read() {
    let fixture = IsolatedRedis::start().await;
    let observer = fixture.bus();
    let writer = fixture.bus();
    let _hints = observer.subscribe_hints().await.unwrap();
    let (mut reader, start) = observer.open(TARGET).await.unwrap();
    assert_eq!(docs(&writer, TARGET, 41).await, PublishOutcome::Published);
    timeout(DEADLINE, reader.wake.as_mut().unwrap().receiver.changed()).await.unwrap().unwrap();
    let cursor = expect_docs(&mut reader, &start, 41).await;
    let before = command_calls(&writer, "xrange").await;
    // Measure a quiet interval following a delivered event, including renewal.
    reader.due_for_renewal();
    let renewals = command_calls(&writer, "zadd").await;
    assert!(timeout(Duration::from_millis(250), reader.next(&cursor)).await.is_err());
    assert_eq!(command_calls(&writer, "zadd").await, renewals + 1);
    assert_eq!(command_calls(&writer, "xrange").await, before);
    assert_eq!(docs(&writer, TARGET, 42).await, PublishOutcome::Published);
    timeout(DEADLINE, expect_docs(&mut reader, &cursor, 42)).await.unwrap();
    assert_eq!(command_calls(&writer, "xrange").await - before, 1);
}

#[tokio::test]
async fn a_burst_after_the_tail_fetches_one_page_without_losing_the_wake_on_cancel() {
    let fixture = IsolatedRedis::start().await;
    let observer = fixture.bus();
    let writer = fixture.bus();
    let _hints = observer.subscribe_hints().await.unwrap();
    let (mut reader, start) = observer.open(TARGET).await.unwrap();
    assert_eq!(docs(&writer, TARGET, 1).await, PublishOutcome::Published);
    timeout(DEADLINE, reader.wake.as_mut().unwrap().receiver.changed()).await.unwrap().unwrap();
    let cursor = expect_docs(&mut reader, &start, 1).await;
    let before = command_calls(&writer, "xrange").await;
    assert_eq!(docs(&writer, TARGET, 2).await, PublishOutcome::Published);
    timeout(DEADLINE, reader.wake.as_mut().unwrap().receiver.changed()).await.unwrap().unwrap();
    // Freeze only the reader's collection window. No Redis request has been issued yet.
    tokio::time::pause();
    reader.note_tail(&cursor);
    reader.read_needed = true;
    {
        let mut next = reader.next(&cursor);
        assert!(next.as_mut().poll(&mut std::task::Context::from_waker(std::task::Waker::noop())).is_pending());
    }
    tokio::time::resume();
    assert_eq!(docs(&writer, TARGET, 3).await, PublishOutcome::Published);
    timeout(DEADLINE, expect_docs(&mut reader, &cursor, 3)).await.unwrap();
    assert_eq!(command_calls(&writer, "xrange").await - before, 1);
}
