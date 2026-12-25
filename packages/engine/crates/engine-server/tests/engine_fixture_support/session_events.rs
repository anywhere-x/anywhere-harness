use std::time::{Duration, Instant};

use reqwest::{Client, Response};
use serde_json::{Value, json};
use tokio::time::timeout;

pub(super) struct SessionEvents {
    pub(super) response: Response,
    buffer: Vec<u8>,
    budget: Duration,
}

impl SessionEvents {
    pub(super) async fn subscribe(
        client: &Client,
        base_url: &str,
        token: &str,
        session: &str,
        cursor: &Value,
        budget: Duration,
    ) -> Self {
        Self::subscribe_request(
            client, base_url, token,
            json!({"session_id":session, "observation_cursor":cursor}), budget,
        ).await
    }

    pub(super) async fn subscribe_request(
        client: &Client,
        base_url: &str,
        token: &str,
        request: Value,
        budget: Duration,
    ) -> Self {
        Self::subscribe_path(client, base_url, "/sessions/updates/subscribe", token, request, budget).await
    }

    pub(super) async fn subscribe_path(
        client: &Client,
        base_url: &str,
        path: &str,
        token: &str,
        request: Value,
        budget: Duration,
    ) -> Self {
        let response = timeout(
            budget,
            client
                .post(format!("{base_url}{path}"))
                .bearer_auth(token)
                .json(&request)
                .send(),
        )
        .await
        .expect("subscription response within the test budget")
        .unwrap()
        .error_for_status()
        .unwrap();
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        Self { response, buffer: Vec::new(), budget }
    }

    #[allow(dead_code)]
    pub(super) async fn assert_initial_heartbeat(&mut self) {
        let frame = timeout(self.budget, self.next_frame()).await.expect("initial SSE frame");
        assert_eq!(frame, b": keep-alive\n\n");
    }

    async fn next_frame(&mut self) -> Vec<u8> {
        loop {
            if let Some(end) = self.buffer.windows(2).position(|pair| pair == b"\n\n") {
                return self.buffer.drain(..end + 2).collect();
            }
            let chunk = self.response.chunk().await.unwrap().expect("SSE frame before EOF");
            self.buffer.extend_from_slice(&chunk);
        }
    }

    pub(super) async fn until(
        &mut self,
        matches: impl FnMut(&str, &Value) -> bool,
    ) -> (Option<String>, Value) {
        let (cursor, data, _, _) = self.until_measured(matches).await;
        (cursor, data)
    }

    pub(super) async fn until_measured(
        &mut self,
        mut matches: impl FnMut(&str, &Value) -> bool,
    ) -> (Option<String>, Value, usize, Duration) {
        timeout(self.budget, async {
            loop {
                let frame = self.next_frame().await;
                let frame = std::str::from_utf8(&frame).unwrap();
                if frame.starts_with(':') {
                    continue;
                }
                let event = frame.lines().find_map(|line| line.strip_prefix("event: ")).unwrap();
                let body = frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
                let decode_started = Instant::now();
                let data: Value = serde_json::from_str(body).unwrap();
                let decode_elapsed = decode_started.elapsed();
                if matches(event, &data) {
                    let id = frame.lines().find_map(|line| line.strip_prefix("id: ")).map(str::to_owned);
                    return (id, data, body.len(), decode_elapsed);
                }
                assert_ne!(event, "reset", "unexpected reset: {data}");
            }
        }).await.expect("expected SSE frame within the test budget")
    }
}
