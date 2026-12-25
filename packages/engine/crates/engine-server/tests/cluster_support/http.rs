use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    time::{Duration, Instant},
};

use serde_json::Value;

const HTTP_BUDGET: Duration = Duration::from_secs(5);
const MAX_BODY: usize = 512 * 1024;

pub(super) fn request(
    address: SocketAddr,
    method: &str,
    path: &str,
    jwt: Option<&str>,
    body: Option<&Value>,
    expected: u16,
) -> Value {
    let mut response = Response::open(address, method, path, jwt, body);
    let mut bytes = Vec::new();
    if response
        .headers
        .get("transfer-encoding")
        .is_some_and(|value| value == "chunked")
    {
        while response.chunk(&mut bytes, path) {}
    } else {
        response
            .socket
            .take((MAX_BODY + 1) as u64)
            .read_to_end(&mut bytes)
            .unwrap();
        assert!(bytes.len() <= MAX_BODY);
    }
    if let Some(jwt) = jwt {
        assert!(
            !bytes
                .windows(jwt.len())
                .any(|window| window == jwt.as_bytes()),
            "HTTP response echoed credentials"
        );
    }
    let value: Value = serde_json::from_slice(&bytes).expect("bounded HTTP JSON response");
    let error = value["error"].as_str().filter(|code| {
        matches!(
            *code,
            "NOT_FOUND"
                | "UNAUTHORIZED"
                | "DEVICE_UNAVAILABLE"
                | "INVALID_CONFIG"
                | "INVALID_ARGUMENT"
                | "STORAGE_CORRUPTED"
                | "AGENT_NOT_FOUND"
                | "REQUEST_CONFLICT"
                | "RUN_NOT_FOUND"
                | "MODEL_CONFIG_REQUIRED"
                | "FORBIDDEN"
        )
    });
    assert_eq!(
        response.status, expected,
        "{method} {path} (public error code {error:?})"
    );
    value
}

pub(super) fn ready(address: SocketAddr) -> (u16, Value) {
    let response = Response::open(address, "GET", "/readyz", None, None);
    let status = response.status;
    assert!(matches!(status, 200 | 503), "ready returned {status}");
    let mut bytes = Vec::new();
    response
        .socket
        .take((MAX_BODY + 1) as u64)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() <= MAX_BODY);
    (
        status,
        serde_json::from_slice(&bytes).expect("readiness JSON"),
    )
}

struct Response {
    socket: BufReader<TcpStream>,
    status: u16,
    headers: HashMap<String, String>,
}

impl Response {
    fn open(
        address: SocketAddr,
        method: &str,
        path: &str,
        jwt: Option<&str>,
        body: Option<&Value>,
    ) -> Self {
        let mut socket = TcpStream::connect_timeout(&address, HTTP_BUDGET).unwrap();
        socket.set_read_timeout(Some(HTTP_BUDGET)).unwrap();
        socket.set_write_timeout(Some(HTTP_BUDGET)).unwrap();
        let data = body.map_or_else(Vec::new, |value| serde_json::to_vec(value).unwrap());
        write!(socket, "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n", data.len()).unwrap();
        if let Some(jwt) = jwt {
            write!(socket, "Authorization: Bearer {jwt}\r\n").unwrap();
        }
        socket.write_all(b"\r\n").unwrap();
        socket.write_all(&data).unwrap();
        let mut socket = BufReader::new(socket);
        let status = line(&mut socket, path)
            .split_ascii_whitespace()
            .nth(1)
            .expect("HTTP status line")
            .parse()
            .expect("HTTP status number");
        let mut headers = HashMap::new();
        loop {
            let header = line(&mut socket, path);
            if header == "\r\n" {
                break;
            }
            let (name, value) = header.split_once(':').expect("HTTP header");
            assert!(headers.len() < 64, "too many response headers");
            headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        }
        Self {
            socket,
            status,
            headers,
        }
    }

    fn chunk(&mut self, bytes: &mut Vec<u8>, stage: &str) -> bool {
        let header = line(&mut self.socket, stage);
        let length = usize::from_str_radix(header.trim_end(), 16).expect("HTTP chunk size");
        if length == 0 {
            return false;
        }
        assert!(
            length <= MAX_BODY - bytes.len(),
            "HTTP payload exceeds fixture bound"
        );
        let previous = bytes.len();
        bytes.resize(previous + length, 0);
        self.socket
            .read_exact(&mut bytes[previous..])
            .unwrap_or_else(|error| panic!("reading HTTP chunk for {stage}: {error}"));
        assert_eq!(line(&mut self.socket, stage), "\r\n");
        true
    }
}

fn line(socket: &mut impl BufRead, stage: &str) -> String {
    let mut line = String::new();
    socket
        .take(8192)
        .read_line(&mut line)
        .unwrap_or_else(|error| panic!("reading HTTP line for {stage}: {error}"));
    assert!(line.ends_with("\r\n"), "incomplete HTTP line for {stage}");
    line
}

pub(super) struct Stream {
    response: Response,
    pending: Vec<u8>,
}

impl Stream {
    pub(super) fn open(address: SocketAddr, jwt: &str, session: &str, cursor: &str) -> (Self, Value) {
        let mut stream = Self::subscribe(address, "/sessions/updates/subscribe", jwt, session, cursor);
        let deadline = Instant::now() + HTTP_BUDGET;
        let (event, preview) = stream.event(deadline, "opening preview");
        assert_eq!(event, "live_snapshot");
        assert!(preview["items"].is_array());
        (stream, preview)
    }

    pub(super) fn subscribe(
        address: SocketAddr,
        path: &str,
        jwt: &str,
        session: &str,
        cursor: &str,
    ) -> Self {
        let response = Response::open(
            address,
            "POST",
            path,
            Some(jwt),
            Some(&serde_json::json!({
                "session_id": session, "observation_cursor": cursor,
            })),
        );
        assert_eq!(response.status, 200, "POST {path}");
        assert_eq!(response.headers["content-type"], "text/event-stream");
        assert_eq!(response.headers["transfer-encoding"], "chunked");
        Self {
            response,
            pending: Vec::new(),
        }
    }

    pub(super) fn until_committed(&mut self, matches: impl Fn(&Value) -> bool) -> Value {
        self.until_update("expected committed update", |event, data| {
            event == "update" && matches(data)
        })
    }

    pub(super) fn until_update(
        &mut self,
        stage: &str,
        mut matches: impl FnMut(&str, &Value) -> bool,
    ) -> Value {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let (event, data) = self.next_update(deadline, stage);
            if matches(&event, &data) {
                return data;
            }
        }
    }

    pub(super) fn next_update(&mut self, deadline: Instant, stage: &str) -> (String, Value) {
        let (event, data) = self.event(deadline, stage);
        assert_ne!(
            event, "reset",
            "open SSE stream terminated before {stage}"
        );
        (event, data)
    }

    fn event(&mut self, deadline: Instant, stage: &str) -> (String, Value) {
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "SSE deadline waiting for {stage}");
            if let Some(end) = self.pending.windows(2).position(|pair| pair == b"\n\n") {
                let frame = self.pending.drain(..end + 2).collect::<Vec<_>>();
                let frame = std::str::from_utf8(&frame).expect("UTF-8 SSE frame");
                if frame.starts_with(':') {
                    continue;
                }
                let kind = frame
                    .lines()
                    .find_map(|line| line.strip_prefix("event: "))
                    .expect("SSE event kind");
                let data = frame
                    .lines()
                    .find_map(|line| line.strip_prefix("data: "))
                    .expect("SSE frame data");
                assert_eq!(
                    frame.lines().any(|line| line.starts_with("id: ")),
                    kind == "update"
                );
                return (
                    kind.to_owned(),
                    serde_json::from_str(data).expect("SSE JSON data"),
                );
            }
            self.response
                .socket
                .get_ref()
                .set_read_timeout(Some(remaining))
                .unwrap();
            assert!(
                self.response.chunk(&mut self.pending, stage),
                "SSE ended before {stage}"
            );
        }
    }
}
