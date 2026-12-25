use std::{net::Ipv4Addr, num::NonZeroU64, time::Duration};

use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

use super::runtime::{
    model_http::ResponsesClient,
    model_port::ModelPolicy,
    run_state::{EffectiveConfig, RunIdentity},
};

pub(super) const LIMIT: Duration = Duration::from_secs(15);

pub(super) async fn fixture(
    retries: u64,
) -> (TcpListener, ModelPolicy, EffectiveConfig, RunIdentity) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let config = EffectiveConfig {
        source_seq: NonZeroU64::new(1).unwrap(),
        value: json!({"model":{
            "provider":"openai-responses", "id":"product-model-id", "name":"summary-fixture",
            "base_url":format!("http://{}/v1", listener.local_addr().unwrap()), "max_retries":retries
        }})
        .as_object().unwrap().clone().into(),
    };
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
    let run = RunIdentity {
        product_id: "fixture".to_owned(),
        session_id: "session".into(),
        agent_id: "agent".into(),
        run_id: "run".into(),
    };
    (listener, policy, config, run)
}

pub(super) async fn receive(listener: &TcpListener) -> (TcpStream, Value) {
    receive_at(listener, "/v1/responses").await
}

pub(super) async fn receive_at(listener: &TcpListener, path: &str) -> (TcpStream, Value) {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut reader = BufReader::new(&mut stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    assert_eq!(line, format!("POST {path} HTTP/1.1\r\n"));
    let mut length = None;
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = Some(value.trim().parse().unwrap());
        }
    }
    let mut body = vec![0; length.unwrap()];
    reader.read_exact(&mut body).await.unwrap();
    (stream, serde_json::from_slice(&body).unwrap())
}

pub(super) async fn reply(mut stream: TcpStream, status: &str, headers: &str, body: &str) {
    let response = format!(
        "HTTP/1.1 {status}\r\n{headers}Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await.unwrap();
}
