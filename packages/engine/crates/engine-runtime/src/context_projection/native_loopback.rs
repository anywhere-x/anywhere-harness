use std::{collections::BTreeMap, time::Duration};

use anywhere_engine_core::{Message, UserMessage};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    time::timeout,
};

use crate::model_http::{
    ModelProtocol, ResponsesClient, ResponsesConfig, media::Media, native::NativeExchange,
    request::NativePath,
};

use super::{native_entry_tokens, public_request, token_distribution, token_note};

const BUDGET: Duration = Duration::from_secs(5);

async fn exchange(listener: &TcpListener, output: Value) -> Value {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut reader = BufReader::new(&mut socket);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    assert_eq!(line, "POST /v1/responses HTTP/1.1\r\n");
    let mut length = None;
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((key, value)) = line.split_once(':')
            && key.eq_ignore_ascii_case("content-length")
        {
            length = Some(value.trim().parse::<usize>().unwrap());
        }
    }
    let mut body = vec![0; length.expect("request with a body")];
    reader.read_exact(&mut body).await.unwrap();
    let frame = format!(
        "event: response.completed\ndata: {}\n\n",
        json!({"response":{"status":"completed", "output":output}}),
    );
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        frame.len(),
        frame,
    );
    socket.write_all(response.as_bytes()).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

fn rendered_message() -> Value {
    json!({"type":"message", "role":"assistant", "status":"completed",
        "content":[{"type":"output_text", "text":"fixture reply", "annotations":[]}]})
}

async fn continued_request(cipher: String) -> Value {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = ResponsesConfig::new(
        format!("http://{}/v1", listener.local_addr().unwrap()),
        "fixture",
        BUDGET,
        BUDGET,
    );
    let worker = tokio::spawn(async move {
        let first_request = exchange(
            &listener,
            json!([
                {"type":"reasoning", "id":"fixture-reasoning", "summary":[{"type":"summary_text", "text":"summary"}], "encrypted_content":cipher},
                rendered_message(),
            ]),
        )
        .await;
        assert!(first_request["input"].as_array().unwrap().iter().all(|item| item["type"] != "reasoning"));
        exchange(&listener, json!([rendered_message()])).await
    });
    let client = ResponsesClient::new().unwrap();
    let first = [Message::User(UserMessage { content: "fixture".into(), ..UserMessage::default() })];
    let protocol = ModelProtocol::OpenAiResponses;
    let reply = client
        .call_protocol(
            protocol, &config, &first, &[], &[], |_| {}, None,
            &NativeExchange { collect: true, ..NativeExchange::default() },
            Media::load(&config, &first, None).await,
        )
        .await
        .unwrap();
    let second = [Message::Assistant(reply.message)];
    let continuation = reply.continuation.unwrap();
    client
        .call_protocol(
            protocol, &config, &second, &[], &[], |_| {}, None,
            &NativeExchange {
                collect: true,
                histories: BTreeMap::from([(std::ptr::from_ref(&second[0]).addr(), &continuation)]),
            },
            Media::load(&config, &second, None).await,
        )
        .await
        .unwrap();
    worker.await.unwrap()
}

// @proves PV-08
#[tokio::test]
async fn outbound_reasoning_ciphertext_is_preserved_but_does_not_change_the_estimate() {
    timeout(BUDGET, async {
        let mut estimates = Vec::new();
        for bytes in [12, 4096] {
            let cipher = "x".repeat(bytes);
            let body = continued_request(cipher.clone()).await;
            let native = &body["input"][0];
            assert_eq!(native["encrypted_content"], cipher);
            let protocol = ModelProtocol::OpenAiResponses;
            let (estimate, unknown) = native_entry_tokens(protocol, NativePath::Input(0), native);
            assert!(unknown);
            assert!(token_note(unknown, false).contains("unknown"));
            estimates.push(estimate);
            let distribution = token_distribution(Some(123), [0, 0, 0, 0, estimate, 0], unknown);
            assert_eq!(distribution["total_estimated"], 123);
            assert_eq!(distribution["complete"], false);
            let preview = public_request(protocol, body.as_object().unwrap());
            assert!(preview["input"][0].get("encrypted_content").is_none());
            assert_eq!(preview["input"][0]["summary"][0]["text"], "summary");
        }
        assert_eq!(estimates[0], estimates[1]);
    })
    .await
    .unwrap();
}
