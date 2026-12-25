//! Deliver committed session idle events to configured product callbacks.

use std::{sync::Arc, time::Duration};

use anywhere_engine_store::store::NotifyConfigStore;
use reqwest::Client;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{sync::{mpsc, watch}, task::{JoinHandle, JoinSet}};

use crate::{
    bus_publication::SessionIdle,
    pre_compact::{IdleHook, flat_hook_client, idle_hooks},
    process_log::ProcessLog,
    secrets::SecretCodec,
    shutdown,
};

pub(crate) const RETRY_INTERVAL: Duration = Duration::from_secs(1);
const MAX_ACTIVE_IDLE_EVENTS: usize = 16;

pub(crate) fn start_session_idle<S: NotifyConfigStore + Clone + 'static>(
    store: S,
    secrets: Arc<SecretCodec>,
    log: Option<Arc<ProcessLog>>,
    mut pending: mpsc::Receiver<SessionIdle>,
    mut stopping: watch::Receiver<bool>,
    retry_interval: Duration,
) -> Result<JoinHandle<()>, &'static str> {
    let client = flat_hook_client()?;
    Ok(tokio::spawn(async move {
        let mut active = JoinSet::new();
        let mut closed = false;
        loop {
            if closed && active.is_empty() {
                break;
            }
            tokio::select! {
                biased;
                () = shutdown::wait(&mut stopping) => break,
                outcome = active.join_next(), if !active.is_empty() => {
                    if outcome.is_some_and(|result| result.is_err()) {
                        eprintln!("session_idle delivery task stopped unexpectedly");
                    }
                }
                event = pending.recv(), if !closed && active.len() < MAX_ACTIVE_IDLE_EVENTS => {
                    if let Some(event) = event {
                        let (store, secrets, client, log) =
                            (store.clone(), secrets.clone(), client.clone(), log.clone());
                        active.spawn(async move {
                            deliver_session_idle(&store, &secrets, &client, log, event, retry_interval).await;
                        });
                    } else {
                        closed = true;
                    }
                }
            }
        }
        active.shutdown().await;
    }))
}

async fn deliver_session_idle(
    store: &impl NotifyConfigStore,
    secrets: &SecretCodec,
    client: &Client,
    log: Option<Arc<ProcessLog>>,
    event: SessionIdle,
    retry_interval: Duration,
) {
    let event_id = event.event_id();
    if let Some(log) = log {
        let diagnostic = format!("session_idle commit={event_id}");
        let _ = tokio::task::spawn_blocking(move || log.mirror(&diagnostic)).await;
    }
    let config = match store.notify_session_config(&event.product_id, &event.session_id).await {
        Ok(Some(config)) => config,
        Ok(None) => return,
        Err(_) => {
            eprintln!("session_idle commit={event_id} could not load callback configuration");
            return;
        }
    };
    for hook in idle_hooks(&config) {
        let identity = json!([event_id, hook.id]).to_string();
        let delivery_id = format!("{:x}", Sha256::digest(identity));
        let payload = json!({
            "event": "session_idle",
            "event_id": event_id,
            "session_id": event.session_id,
            "delivery_id": delivery_id,
            "payload": {"activity": "idle"},
        });
        if !post_session_idle(client, secrets, &hook, &payload, retry_interval).await {
            eprintln!("session_idle delivery={delivery_id} failed");
        }
    }
}

async fn post_session_idle(
    client: &Client, secrets: &SecretCodec, hook: &IdleHook, payload: &Value,
    retry_interval: Duration,
) -> bool {
    for attempt in 0..=hook.max_retries {
        if attempt != 0 {
            tokio::time::sleep(retry_interval).await;
        }
        let Ok(request) = hook.http.request(client, secrets) else {
            return false;
        };
        let response = request.timeout(hook.timeout).json(payload).send().await;
        match response {
            Ok(response) if response.status().is_success() => return true,
            Ok(response) if !response.status().is_server_error()
                && !matches!(response.status().as_u16(), 408 | 429) => return false,
            _ => {}
        }
    }
    false
}

#[cfg(test)]
mod tests;
