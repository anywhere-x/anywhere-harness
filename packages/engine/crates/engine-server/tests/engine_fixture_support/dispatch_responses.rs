//! Scripted Responses HTTP peer shared by the single-node and cluster dispatch fixtures.

use std::{convert::Infallible, time::Duration};

use http_body_util::{BodyExt, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    Request, Response,
    body::{Bytes, Frame, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc, task::JoinSet, time::timeout};

use super::BUDGET;

pub(super) struct Responses {
    pub(super) url: String,
    turns: mpsc::Receiver<Turn>,
    _server: JoinSet<()>,
}

pub(super) struct Turn {
    pub(super) request: Value,
    pub(super) reply: mpsc::Sender<String>,
}

impl Responses {
    pub(super) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let (sender, turns) = mpsc::channel(8);
        let mut server = JoinSet::new();
        server.spawn(async move {
            let mut requests = JoinSet::new();
            loop {
                tokio::select! {
                    socket = listener.accept() => {
                        let (socket, _) = socket.unwrap();
                        let sender = sender.clone();
                        requests.spawn(async move {
                            let result = http1::Builder::new().keep_alive(false).serve_connection(
                                TokioIo::new(socket), service_fn(move |request| capture(request, sender.clone())),
                            ).await;
                            // Stopping a Run may close its HTTP connection while the
                            // fixture is deliberately withholding the response.
                            if let Err(error) = result {
                                assert!(error.is_incomplete_message(), "Responses mock HTTP: {error}");
                            }
                        });
                    }
                    complete = requests.join_next(), if !requests.is_empty() => {
                        complete.unwrap().unwrap();
                    }
                }
            }
        });
        Self {
            url,
            turns,
            _server: server,
        }
    }

    pub(super) fn model(&self, id: &str, name: &str) -> Value {
        json!({"id":id,"provider":"openai-responses","name":name,"base_url":self.url,"timeout_s":60,"max_retries":0})
    }

    pub(super) async fn next(&mut self) -> Turn {
        self.next_with_timeout(BUDGET).await
    }

    pub(super) async fn next_with_timeout(&mut self, deadline: Duration) -> Turn {
        timeout(deadline, self.turns.recv())
            .await
            .expect("Responses request")
            .expect("live mock")
    }
}

async fn capture(
    request: Request<Incoming>,
    sender: mpsc::Sender<Turn>,
) -> Result<Response<UnsyncBoxBody<Bytes, Infallible>>, Infallible> {
    assert_eq!(request.uri().path(), "/v1/responses");
    let body = request.into_body().collect().await.unwrap().to_bytes();
    let (reply, events) = mpsc::channel(4);
    sender
        .send(Turn {
            request: serde_json::from_slice(&body).unwrap(),
            reply,
        })
        .await
        .unwrap();
    let events = futures_util::stream::unfold(events, |mut events| async move {
        let data = events.recv().await?;
        Some((Ok(Frame::data(Bytes::from(data))), events))
    });
    Ok(Response::builder()
        .header("content-type", "text/event-stream")
        .body(StreamBody::new(events).boxed_unsync())
        .unwrap())
}

impl Turn {
    pub(super) fn dispatch(self, call: &str, args: &Value) {
        self.tool(call, "DispatchSubagent", args);
    }

    pub(super) fn tool(self, call: &str, name: &str, args: &Value) {
        self.raw_tool(call, name, &args.to_string());
    }

    pub(super) fn raw_tool(self, call: &str, name: &str, args: &str) {
        self.respond(event(
            "response.output_item.done",
            json!({"output_index":0,"item":{
                "type":"function_call","call_id":call,"name":name,"arguments":args,
            }}),
        ));
    }

    pub(super) fn finish(self, text: &str) {
        self.respond(event("response.output_text.delta", json!({"delta":text})));
    }

    pub(super) fn respond(self, mut data: String) {
        data.push_str(&event(
            "response.completed",
            json!({"response":{"status":"completed"}}),
        ));
        self.reply.try_send(data).unwrap();
    }

    #[allow(dead_code)]
    pub(super) fn text_prefix(&self, text: &str) {
        self.reply.try_send(event("response.output_text.delta", json!({"delta":text}))).unwrap();
    }
}

pub(super) fn event(kind: &str, mut payload: Value) -> String {
    payload["type"] = json!(kind);
    format!("event: {kind}\ndata: {payload}\n\n")
}
