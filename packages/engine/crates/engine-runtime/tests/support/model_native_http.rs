use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

const LIMIT: Duration = Duration::from_secs(10);
pub(super) const RESPONSES: &str = "openai-responses";
const ANTHROPIC: &str = "anthropic-messages";
pub(super) const PROTOCOLS: [(&str, &str); 2] = [(RESPONSES, "/v1/responses"), (ANTHROPIC, "/v1/messages")];

pub(super) fn serve(
    provider: &'static str,
    path: &'static str,
    tool_name: &'static str,
    turns: &'static [Option<&'static str>],
) -> (String, JoinHandle<Vec<Value>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let worker = thread::spawn(move || {
        turns.iter().map(|origin| {
            let deadline = Instant::now() + LIMIT;
            let mut connection = loop {
                match listener.accept() {
                    Ok((connection, _)) => break connection,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "HTTP request did not arrive");
                        thread::park_timeout(Duration::from_millis(5));
                    }
                    Err(error) => panic!("fixture accept failed: {error}"),
                }
            };
            connection.set_nonblocking(false).unwrap();
            connection.set_read_timeout(Some(LIMIT)).unwrap();
            connection.set_write_timeout(Some(LIMIT)).unwrap();
            let request = read_request(&mut connection, path);
            let stream = reply(provider, *origin, tool_name);
            write!(connection, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{stream}", stream.len()).unwrap();
            request
        }).collect()
    });
    (base, worker)
}

fn read_request(socket: &mut TcpStream, path: &str) -> Value {
    let mut input = BufReader::new(socket);
    let mut line = String::new();
    input.read_line(&mut line).unwrap();
    assert_eq!(line, format!("POST {path} HTTP/1.1\r\n"));
    let mut length = None;
    loop {
        line.clear();
        assert_ne!(input.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        if name.eq_ignore_ascii_case("content-length") {
            length = Some(value.trim().parse().unwrap());
        }
    }
    let mut body = vec![0; length.unwrap()];
    input.read_exact(&mut body).unwrap();
    serde_json::from_slice(&body).unwrap()
}

fn sse(event: &str, value: Value) -> String {
    format!("event: {event}\ndata: {value}\n\n")
}

fn reply(provider: &str, origin: Option<&str>, tool_name: &str) -> String {
    let body = if origin.is_some() {
        "calling fixture"
    } else {
        "finished fixture"
    };
    if provider == RESPONSES {
        let mut output = vec![
            json!({"type":"message","id":format!("message-{}",origin.unwrap_or("tail")),
            "role":"assistant","status":"completed","content":[{"type":"output_text","text":body,"annotations":[]}]}),
        ];
        if let Some(origin) = origin {
            let mut reasoning =
                json!({"type":"reasoning","id":format!("reason-{origin}"),"summary":[]});
            if origin != "unsigned" {
                reasoning["encrypted_content"] = json!(format!("ciphertext-fixture-{origin}"));
            }
            output.insert(0, reasoning);
            output.push(
                json!({"type":"function_call","id":format!("call-item-{origin}"),
                "call_id":"same-call","name":tool_name,"arguments":"{}","status":"completed"}),
            );
            output.push(
                json!({"type":"reasoning","id":format!("unfinished-{origin}"),"status":"incomplete",
                "summary":[],"encrypted_content":"ciphertext-fixture-unfinished"}),
            );
            if origin == "truncated" {
                return sse(
                    "response.incomplete",
                    json!({"response":{
                        "status":"incomplete", "incomplete_details":{"reason":"max_output_tokens"}, "output":output
                    }}),
                );
            }
            if origin == "a-repeat" {
                // Some resumed streams rely on item.done and omit output from the terminal.
                let items: String = output
                    .into_iter()
                    .enumerate()
                    .map(|(index, item)| {
                        sse(
                            "response.output_item.done",
                            json!({"output_index":index,"item":item}),
                        )
                    })
                    .collect();
                return items
                    + &sse(
                        "response.completed",
                        json!({"response":{"status":"completed"}}),
                    );
            }
        }
        return sse(
            "response.completed",
            json!({"response":{"status":"completed","output":output}}),
        );
    }
    let mut result = sse("message_start", json!({"message":{}}));
    if let Some(origin) = origin {
        result += &sse(
            "content_block_start",
            json!({"index":0,"content_block":{"type":"thinking","thinking":""}}),
        );
        result += &sse(
            "content_block_delta",
            json!({"index":0,"delta":{"type":"thinking_delta","thinking":"visible thought"}}),
        );
        if origin != "unsigned" {
            result += &sse(
                "content_block_delta",
                json!({"index":0,"delta":{"type":"signature_delta","signature":format!("signature-fixture-{origin}")}}),
            );
        }
        result += &sse("content_block_stop", json!({"index":0}));
    }
    result += &sse(
        "content_block_start",
        json!({"index":1,"content_block":{"type":"text","text":body}}),
    );
    result += &sse("content_block_stop", json!({"index":1}));
    if origin.is_some() {
        result += &sse(
            "content_block_start",
            json!({"index":2,"content_block":{
                "type":"tool_use","id":"same-call","name":tool_name,"input":{}
            }}),
        );
        result += &sse("content_block_stop", json!({"index":2}));
    }
    let reason = match origin {
        Some("truncated") => "max_tokens",
        Some(_) => "tool_use",
        None => "end_turn",
    };
    result += &sse("message_delta", json!({"delta":{"stop_reason":reason}}));
    result + &sse("message_stop", json!({}))
}

pub(super) fn assert_no_native(request: &Value) {
    let rendered = request.to_string();
    for marker in [
        "ciphertext-fixture-",
        "signature-fixture-",
        "call-item-",
        "message-a-",
        "message-b-",
        "message-truncated",
        "message-unsigned",
    ] {
        assert!(!rendered.contains(marker));
    }
}

pub(super) fn assert_tool_pair(provider: &str, request: &Value, id: &str) {
    if provider == RESPONSES {
        let items = request["input"].as_array().unwrap();
        let index = items
            .iter()
            .position(|item| item["type"] == "function_call" && item["call_id"] == id)
            .unwrap();
        assert_eq!(items[index + 1]["type"], "function_call_output");
        assert_eq!(items[index + 1]["call_id"], id);
    } else {
        let messages = request["messages"].as_array().unwrap();
        let index = messages
            .iter()
            .position(|message| {
                message["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|item| item["type"] == "tool_use" && item["id"] == id)
            })
            .unwrap();
        assert_eq!(messages[index + 1]["content"][0]["type"], "tool_result");
        assert_eq!(messages[index + 1]["content"][0]["tool_use_id"], id);
    }
}

pub(super) fn assert_native(provider: &str, request: &Value, origin: &str, call: &str) {
    assert_tool_pair(provider, request, call);
    if provider == RESPONSES {
        let items = request["input"].as_array().unwrap();
        let index = items
            .iter()
            .position(|item| item["id"] == format!("reason-{origin}"))
            .expect("replayed encrypted item");
        assert_eq!(items[index]["type"], "reasoning");
        assert_eq!(items[index]["summary"], json!([]));
        assert_eq!(
            items[index]["encrypted_content"],
            format!("ciphertext-fixture-{origin}")
        );
        assert_eq!(items[index + 1]["id"], format!("message-{origin}"));
        assert_eq!(items[index + 2]["call_id"], call);
        if call == "same-call" {
            assert_eq!(items[index + 2]["id"], format!("call-item-{origin}"));
        } else {
            assert!(items[index + 2].get("id").is_none());
        }
    } else {
        let blocks = request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|message| message["content"].as_array())
            .find(|blocks| blocks[0]["signature"] == format!("signature-fixture-{origin}"))
            .expect("replayed signed block");
        assert_eq!(blocks[0]["type"], "thinking");
        assert_eq!(blocks[0]["thinking"], "visible thought");
        assert_eq!(blocks[1]["type"], "text");
        assert_eq!(blocks[2]["type"], "tool_use");
        assert_eq!(blocks[2]["id"], call);
    }
}
