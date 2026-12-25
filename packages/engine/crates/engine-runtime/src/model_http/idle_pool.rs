//! PV-12. Production keeps idle sockets for 4s. These tests use the same 4:5
//! ratio against a server keep-alive of 5s, scaled to 200ms and 250ms.
//! Sleeping is the idle interval itself.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use anywhere_engine_core::{Message, UserMessage};
use tokio::time::sleep;

use super::{FailureKind, ResponsesClient, ResponsesConfig};

const CLIENT_IDLE: Duration = Duration::from_millis(200);
const SERVER_CLOSE: Duration = Duration::from_millis(250);
const AFTER_BOTH: Duration = Duration::from_millis(400);
const BOUND: Duration = Duration::from_secs(2);

fn completed_event() -> String {
    let payload = r#"{"type":"response.completed","response":{"status":"completed"}}"#;
    format!("event: response.completed\r\ndata: {payload}\r\n\r\n")
}

fn reply(body: &str, keep_alive: bool) -> String {
    let connection = if keep_alive { "keep-alive" } else { "close" };
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: {connection}\r\n\r\n{body}",
        body.len()
    )
}

fn prepare(socket: &TcpStream) {
    socket.set_nonblocking(false).unwrap();
    socket.set_read_timeout(Some(BOUND)).unwrap();
    socket.set_write_timeout(Some(BOUND)).unwrap();
}

fn read_request_line(socket: &mut TcpStream) -> String {
    let mut input = BufReader::new(socket);
    let mut line = String::new();
    input.read_line(&mut line).unwrap();
    let mut content_length = 0usize;
    loop {
        let mut header = String::new();
        input.read_line(&mut header).unwrap();
        if header == "\r\n" || header == "\n" {
            break;
        }
        let (name, value) = header.split_once(':').unwrap();
        if name.eq_ignore_ascii_case("content-length") {
            content_length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; content_length];
    input.read_exact(&mut body).unwrap();
    line
}

fn user(text: &str) -> Message {
    Message::User(UserMessage {
        content: text.into(),
        ..UserMessage::default()
    })
}

fn config(addr: std::net::SocketAddr) -> ResponsesConfig {
    ResponsesConfig::new(format!("http://{addr}/v1"), "idle-pool", BOUND, BOUND)
}

async fn call(
    client: &ResponsesClient,
    config: &ResponsesConfig,
    text: &str,
) -> Result<(), FailureKind> {
    client
        .call(config, &[user(text)], &[], &[], |_| {})
        .await
        .map(|_| ())
        .map_err(|failure| failure.kind)
}

// @scenario model-idle-connection-cap@dcb0a2da4e93b2ce
// @proves PV-12
#[tokio::test]
async fn idle_past_four_fifths_opens_a_new_connection_after_the_server_closes() {
    let (addr_tx, addr_rx) = mpsc::channel();
    let (second_tx, second_rx) = mpsc::channel();
    thread::spawn(move || {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        addr_tx.send(listener.local_addr().unwrap()).unwrap();
        let (mut socket, _) = listener.accept().unwrap();
        prepare(&socket);
        let _ = read_request_line(&mut socket);
        let body = completed_event();
        socket.write_all(reply(&body, true).as_bytes()).unwrap();
        thread::sleep(SERVER_CLOSE);
        let _ = socket.shutdown(Shutdown::Both);
        drop(socket);
        let (mut socket, _) = listener.accept().unwrap();
        prepare(&socket);
        let line = read_request_line(&mut socket);
        socket.write_all(reply(&body, false).as_bytes()).unwrap();
        let _ = second_tx.send(line);
    });
    let addr = addr_rx.recv().unwrap();
    let client = ResponsesClient::with_pool_idle_timeout(Some(CLIENT_IDLE)).unwrap();
    let model = config(addr);
    call(&client, &model, "first").await.unwrap();
    sleep(AFTER_BOTH).await;
    call(&client, &model, "second")
        .await
        .expect("expired idle socket must not be reused");
    let line = second_rx.recv_timeout(BOUND).unwrap();
    assert!(line.starts_with("POST /v1/responses "), "{line}");
}

// @scenario model-idle-connection-cap@dcb0a2da4e93b2ce
// @proves PV-12
#[tokio::test]
async fn back_to_back_calls_reuse_one_connection() {
    let (addr_tx, addr_rx) = mpsc::channel();
    let (count_tx, count_rx) = mpsc::channel();
    thread::spawn(move || {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        addr_tx.send(listener.local_addr().unwrap()).unwrap();
        let (mut socket, _) = listener.accept().unwrap();
        prepare(&socket);
        let mut reads = 0u8;
        for keep_alive in [true, false] {
            let line = read_request_line(&mut socket);
            assert!(line.starts_with("POST /v1/responses "), "{line}");
            reads += 1;
            let body = completed_event();
            socket
                .write_all(reply(&body, keep_alive).as_bytes())
                .unwrap();
        }
        listener.set_nonblocking(true).unwrap();
        let extra = listener.accept().is_ok();
        let _ = count_tx.send((reads, extra));
    });
    let addr = addr_rx.recv().unwrap();
    let client = ResponsesClient::with_pool_idle_timeout(Some(CLIENT_IDLE)).unwrap();
    let model = config(addr);
    call(&client, &model, "first").await.unwrap();
    call(&client, &model, "second").await.unwrap();
    let (reads, extra) = count_rx.recv_timeout(BOUND).unwrap();
    assert_eq!((reads, extra), (2, false));
}

/// Same wait as the capped client, with no idle limit. The follow-up is still
/// written on the original socket. Closing that socket after the bytes arrive
/// fails the call and does not open another one.
// @proves PV-12
#[tokio::test]
async fn without_an_idle_cap_the_follow_up_stays_on_the_closed_connection() {
    let (addr_tx, addr_rx) = mpsc::channel();
    let (count_tx, count_rx) = mpsc::channel();
    thread::spawn(move || {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        addr_tx.send(listener.local_addr().unwrap()).unwrap();
        let (mut socket, _) = listener.accept().unwrap();
        prepare(&socket);
        let mut reads = 0u8;
        let _ = read_request_line(&mut socket);
        reads += 1;
        let body = completed_event();
        socket.write_all(reply(&body, true).as_bytes()).unwrap();
        let _ = read_request_line(&mut socket);
        reads += 1;
        let _ = socket.shutdown(Shutdown::Both);
        drop(socket);
        listener.set_nonblocking(true).unwrap();
        let extra = listener.accept().is_ok();
        let _ = count_tx.send((reads, extra));
    });
    let addr = addr_rx.recv().unwrap();
    let client = ResponsesClient::with_pool_idle_timeout(None).unwrap();
    let model = config(addr);
    call(&client, &model, "first").await.unwrap();
    sleep(AFTER_BOTH).await;
    let kind = call(&client, &model, "second")
        .await
        .expect_err("without an idle cap the follow-up still uses the original socket");
    assert_eq!(kind, FailureKind::Network);
    assert_eq!(count_rx.recv_timeout(BOUND).unwrap(), (2, false));
}

// @scenario model-idle-connection-cap@dcb0a2da4e93b2ce
// @proves PV-12
#[tokio::test]
async fn a_delivered_request_is_not_sent_again_when_the_server_closes() {
    let (addr_tx, addr_rx) = mpsc::channel();
    let (count_tx, count_rx) = mpsc::channel();
    thread::spawn(move || {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        addr_tx.send(listener.local_addr().unwrap()).unwrap();
        let (mut socket, _) = listener.accept().unwrap();
        prepare(&socket);
        let mut reads = 0u8;
        let _ = read_request_line(&mut socket);
        reads += 1;
        let body = completed_event();
        socket.write_all(reply(&body, true).as_bytes()).unwrap();
        let _ = read_request_line(&mut socket);
        reads += 1;
        let _ = socket.shutdown(Shutdown::Both);
        drop(socket);
        listener.set_nonblocking(true).unwrap();
        let started = std::time::Instant::now();
        while started.elapsed() < Duration::from_millis(300) {
            match listener.accept() {
                Ok(_) => {
                    reads += 1;
                    break;
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => thread::yield_now(),
                Err(err) => panic!("{err}"),
            }
        }
        let _ = count_tx.send(reads);
    });
    let addr = addr_rx.recv().unwrap();
    let client = ResponsesClient::with_pool_idle_timeout(Some(CLIENT_IDLE)).unwrap();
    let model = config(addr);
    call(&client, &model, "first").await.unwrap();
    let kind = call(&client, &model, "second")
        .await
        .expect_err("a delivered request must not be retried into success");
    assert_eq!(kind, FailureKind::Network);
    assert_eq!(count_rx.recv_timeout(BOUND).unwrap(), 2);
}

#[test]
fn production_idle_cap_is_four_seconds() {
    assert_eq!(super::POOL_IDLE_TIMEOUT, Duration::from_secs(4));
}
