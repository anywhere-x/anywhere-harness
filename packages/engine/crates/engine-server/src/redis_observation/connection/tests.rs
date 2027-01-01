use std::{
    future::Future,
    task::{Context, Waker},
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

use super::*;
use crate::message_bus::MessageBus;
use crate::redis_observation::RedisObservation;
use crate::redis_observation::tests::IsolatedRedis;
// The resolver child below is a POSIX process tree, and the resolver itself is macOS/Linux only.
#[cfg(unix)]
use std::{process::Command, task::Poll};
#[cfg(unix)]
use crate::redis_observation::dns::lookup_command;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

async fn accept(listener: &TcpListener) -> TcpStream {
    timeout(TEST_TIMEOUT, listener.accept())
        .await
        .unwrap()
        .unwrap()
        .0
}

async fn read_through(stream: &mut TcpStream, expected: &[u8]) {
    timeout(TEST_TIMEOUT, async {
        let mut input = Vec::new();
        while !input.ends_with(expected) {
            input.push(stream.read_u8().await.unwrap());
            assert!(input.len() < 512);
        }
    })
    .await
    .unwrap();
}

async fn fixture() -> (TcpListener, RedisObservation) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = redis::Client::open(format!("redis://{address}/")).unwrap();
    (
        listener,
        RedisObservation::new(client, "resource-fixture").unwrap(),
    )
}

async fn read_setinfo(stream: &mut TcpStream) {
    read_through(stream, b"LIB-VER\r\n").await;
    // The second SETINFO's final argument declares the library version.
    read_through(stream, b"\r\n").await;
    read_through(stream, b"\r\n").await;
}

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
// The resolver child is a POSIX process tree (`/bin/sh` into `sleep`, reaped and checked with
// `/bin/kill`), and the resolver itself is macOS/Linux only; see `dns::lookup`.
#[cfg(unix)]
#[tokio::test]
async fn close_cancels_dns_before_any_redis_socket_is_opened() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let client = redis::Client::open(format!("redis://fixture.invalid:{port}/")).unwrap();
    let bus = RedisObservation::new(client, "resource-fixture").unwrap();
    let directory = tempfile::tempdir().unwrap();
    let started = directory.path().join("started");
    let worker_path = started.clone();
    let (done, reaped) = tokio::sync::oneshot::channel();
    let connection = &bus.0.connection;
    connection
        .resolver
        .set_lookup_override(Box::new(move |_, port, deadline, cancelled| {
            let mut command = Command::new("/bin/sh");
            command
                .args([
                    "-c",
                    r#"printf '%s\n' "$$" > "$1"; exec /bin/sleep 300"#,
                    "dns-fixture",
                ])
                .arg(worker_path);
            let result = lookup_command(command, port, deadline, cancelled);
            done.send(()).unwrap();
            result
        }));
    let mut request = bus.ready();
    assert!(
        request
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    let pid = timeout(TEST_TIMEOUT, async {
        loop {
            if let Ok(contents) = std::fs::read_to_string(&started)
                && let Some(pid) = contents.strip_suffix('\n')
            {
                break pid.parse::<u32>().unwrap();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        connection.capacity.available_permits(),
        CONNECTION_SLOTS - 1
    );
    bus.close();
    assert!(matches!(
        request
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Ok(false))
    ));
    timeout(TEST_TIMEOUT, reaped).await.unwrap().unwrap();
    let process = Command::new("/bin/kill")
        .args(["-0", &pid.to_string()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(!process.success(), "the resolver child must be reaped");
    assert!(!bus.ready().await.unwrap());
    let mut retry = std::pin::pin!(listener.accept());
    assert!(
        retry
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
}

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn close_reclaims_tcp_connected_before_the_redis_handshake() {
    let (listener, bus) = fixture().await;
    let mut request = bus.ready();
    assert!(
        request
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    let mut peer = accept(&listener).await;

    // The kernel accepted the TCP connection, and the request has not resumed
    // to send a Redis handshake or publish the socket to any other borrower.
    bus.close();
    assert!(!request.await.unwrap());
    let mut received = Vec::new();
    assert_eq!(
        timeout(TEST_TIMEOUT, peer.read_to_end(&mut received))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(!bus.ready().await.unwrap());
}

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn close_invalidates_the_in_flight_redis_handshake() {
    let (listener, bus) = fixture().await;
    let requester = bus.clone();
    let request = tokio::spawn(async move { requester.ready().await.unwrap() });
    let mut peer = accept(&listener).await;
    read_setinfo(&mut peer).await;

    // Close while a real handshake is waiting for the two SETINFO replies.
    bus.close();
    let _ = peer.write_all(b"+OK\r\n+OK\r\n").await;
    assert!(!timeout(TEST_TIMEOUT, request).await.unwrap().unwrap());
    let mut remainder = Vec::new();
    let closed = timeout(TEST_TIMEOUT, peer.read_to_end(&mut remainder))
        .await
        .unwrap();
    assert!(match closed {
        Ok(_) => true,
        Err(error) => error.kind() == std::io::ErrorKind::ConnectionReset,
    });
    assert!(
        remainder.is_empty(),
        "the invalidated socket must not carry PING"
    );
    assert!(!bus.ready().await.unwrap());
}

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn close_reclaims_the_hint_socket_without_polling_its_reader() {
    let fixture = IsolatedRedis::start().await;
    let bus = fixture.bus();
    let mut reader = bus.subscribe_hints().await.unwrap();
    let observer = fixture.bus();
    let subscriptions = || async {
        let mut command = redis::cmd("CLIENT");
        command.arg("LIST").arg("TYPE").arg("PUBSUB");
        observer
            .0
            .connection
            .run::<String>(Lane::Probe, Request::Command(command))
            .await
            .unwrap()
    };
    assert_eq!(subscriptions().await.lines().count(), 1);

    bus.close();
    timeout(TEST_TIMEOUT, async {
        while !subscriptions().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(reader.next().await.unwrap().is_none());
}

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn close_reclaims_idle_redis_sockets_while_the_bus_is_referenced() {
    let (listener, bus) = fixture().await;
    let requester = bus.clone();
    let request = tokio::spawn(async move { requester.ready().await.unwrap() });
    let mut peer = accept(&listener).await;
    read_setinfo(&mut peer).await;
    peer.write_all(b"+OK\r\n+OK\r\n").await.unwrap();
    read_through(&mut peer, b"$4\r\nPING\r\n").await;
    peer.write_all(b"+PONG\r\n").await.unwrap();
    assert!(timeout(TEST_TIMEOUT, request).await.unwrap().unwrap());

    bus.close();
    let mut remainder = Vec::new();
    timeout(TEST_TIMEOUT, peer.read_to_end(&mut remainder))
        .await
        .unwrap()
        .unwrap();
    assert!(remainder.is_empty());
    assert!(!bus.ready().await.unwrap());
}

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn split_reply_uses_the_original_command_deadline() {
    let (listener, bus) = fixture().await;
    let requester = bus.clone();
    let started = Instant::now();
    let request = tokio::spawn(async move { requester.ready().await.unwrap() });
    let mut peer = accept(&listener).await;
    read_setinfo(&mut peer).await;
    peer.write_all(b"+OK\r\n+OK\r\n").await.unwrap();
    read_through(&mut peer, b"$4\r\nPING\r\n").await;

    peer.write_all(b"+PO").await.unwrap();
    tokio::time::sleep_until(started + Duration::from_millis(1_200)).await;
    peer.write_all(b"NG\r").await.unwrap();
    assert!(
        !request.is_finished(),
        "the reply is incomplete before the deadline"
    );

    // The final newline never arrives. A fresh budget after the second fragment
    // would extend the request to at least 3.2 seconds instead of two seconds.
    let ready = tokio::time::timeout_at(started + Duration::from_millis(2_700), request)
        .await
        .unwrap()
        .unwrap();
    assert!(!ready);
    assert!(started.elapsed() >= COMMAND_BUDGET);
    assert_eq!(
        timeout(TEST_TIMEOUT, peer.read_u8())
            .await
            .unwrap()
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}

// @scenario redis-resource-capacity-budget@7788a7fa588d832a
#[tokio::test]
async fn independent_scripts_share_a_round_trip_and_cancel_without_shifting_replies() {
    let (listener, bus) = fixture().await;
    let call = |marker: &'static str| {
        let client = bus.clone();
        tokio::spawn(async move {
            let script = redis::Script::new("return ARGV[1]");
            client.0.connection.run::<String>(Lane::Publish, Request::Script(script.arg(marker))).await
        })
    };
    let first = call("first");
    let mut peer = accept(&listener).await;
    read_setinfo(&mut peer).await;
    peer.write_all(b"+OK\r\n+OK\r\n").await.unwrap();
    read_through(&mut peer, b"first\r\n").await;
    let second = call("second");
    // Neither call has a reply yet. The second command must already be on this socket.
    read_through(&mut peer, b"second\r\n").await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    peer.write_all(b"+first\r\n+second\r\n").await.unwrap();
    assert_eq!(second.await.unwrap().unwrap(), "second");
    // A cancelled borrower prevents the socket from reentering the idle pool.
    assert_eq!(timeout(TEST_TIMEOUT, peer.read_u8()).await.unwrap().unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof);
}
