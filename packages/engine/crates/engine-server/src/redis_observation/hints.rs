//! MB-01/02/07: advisory run hints. The Store still decides what work is legal.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Once},
    time::Duration,
};

use redis::{AsyncConnectionConfig, PushInfo, PushKind};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, watch};

use crate::message_bus::{BusError, BusFuture, HINT_CAPACITY, Hint, HintReader, PublishOutcome};

use super::{
    MAX_ID_BYTES, RedisObservation,
    connection::{Connection, Lane, Request},
};

const MAX_HINT_BYTES: usize = MAX_ID_BYTES * 4 * 6 + 256;
const RECONNECT_DELAY: Duration = Duration::from_millis(500);

/// Both kinds of advisory notification share the node's single Pub/Sub socket.
/// The watch channels collapse any number of pending notifications for one target.
pub(super) struct Notifications {
    start: Once,
    link: watch::Sender<Option<bool>>,
    hints: broadcast::Sender<Hint>,
    hint_slot: Arc<Semaphore>,
    targets: Mutex<HashMap<String, watch::Sender<()>>>,
}

impl Notifications {
    pub(super) fn new() -> Self {
        Self {
            start: Once::new(),
            link: watch::channel(None).0,
            hints: broadcast::channel(HINT_CAPACITY).0,
            hint_slot: Arc::new(Semaphore::new(1)),
            targets: Mutex::new(HashMap::new()),
        }
    }

    pub(super) fn watch_target(self: &Arc<Self>, stream: &str) -> TargetWake {
        let receiver = self
            .targets
            .lock()
            .expect("notification targets")
            .entry(stream.to_owned())
            .or_insert_with(|| watch::channel(()).0)
            .subscribe();
        TargetWake {
            hub: self.clone(),
            stream: stream.to_owned(),
            receiver,
        }
    }

    async fn listen(
        self: Arc<Self>,
        connection: Arc<Connection>,
        hint_channel: String,
        observations: String,
        mut stopping: watch::Receiver<bool>,
    ) {
        loop {
            let hub = self.clone();
            let hint = hint_channel.clone();
            let wake = observations.clone();
            let config = AsyncConnectionConfig::new().set_push_sender(move |push: PushInfo| {
                if push.kind == PushKind::Message
                    && let [
                        redis::Value::BulkString(channel),
                        redis::Value::BulkString(payload),
                    ] = push.data.as_slice()
                {
                    if channel == wake.as_bytes()
                        && let Ok(stream) = std::str::from_utf8(payload)
                        && let Some(target) = hub
                            .targets
                            .lock()
                            .expect("notification targets")
                            .get(stream)
                    {
                        target.send_replace(());
                    } else if channel == hint.as_bytes()
                        && payload.len() <= MAX_HINT_BYTES
                        && let Ok(hint) = serde_json::from_slice::<Hint>(payload)
                        && valid_hint(&hint)
                    {
                        let _ = hub.hints.send(hint);
                    }
                }
                Ok::<_, redis::aio::SendError>(())
            });
            if let Ok(mut socket) = connection
                .subscribe(&[&hint_channel, &observations], config)
                .await
            {
                // The stream may have advanced before SUBSCRIBE completed. Recheck the
                // exact prior position, including its nonce, under every current lease.
                for target in self.targets.lock().expect("notification targets").values() {
                    target.send_replace(());
                }
                self.link.send_replace(Some(true));
                tokio::select! {
                    biased;
                    _ = closed(&mut stopping) => return,
                    _ = socket.wait_disconnect() => {},
                }
            }
            self.link.send_replace(Some(false));
            tokio::select! {
                biased;
                _ = closed(&mut stopping) => return,
                _ = tokio::time::sleep(RECONNECT_DELAY) => {},
            }
        }
    }
}

pub(super) struct TargetWake {
    hub: Arc<Notifications>,
    stream: String,
    pub(super) receiver: watch::Receiver<()>,
}

impl Drop for TargetWake {
    fn drop(&mut self) {
        let mut targets = self.hub.targets.lock().expect("notification targets");
        if targets
            .get(&self.stream)
            .is_some_and(|target| target.receiver_count() == 1)
        {
            targets.remove(&self.stream);
        }
    }
}

impl RedisObservation {
    fn hint_channel(&self) -> String {
        format!("ao:v1:{{{}}}:run-hints", self.0.scope)
    }

    pub(super) fn start_listener(&self) {
        self.0.notifications.start.call_once(|| {
            tokio::spawn(self.0.notifications.clone().listen(
                self.0.connection.clone(),
                self.hint_channel(),
                format!("ao:v1:{{{}}}:observation", self.0.scope),
                self.0.stopping.subscribe(),
            ));
        });
    }

    pub(super) async fn open_hint_reader(&self) -> Result<Box<dyn HintReader>, BusError> {
        self.ensure_open()?;
        let hub = &self.0.notifications;
        let permit = hub
            .hint_slot
            .clone()
            .try_acquire_owned()
            .map_err(|_| BusError::AtCapacity)?;
        let receiver = hub.hints.subscribe();
        let mut stopping = self.0.stopping.subscribe();
        let mut link = hub.link.subscribe();
        self.start_listener();
        let connected = tokio::select! {
            biased;
            _ = closed(&mut stopping) => return Err(BusError::Unavailable),
            state = link.wait_for(Option::is_some) => *state.map_err(|_| BusError::Unavailable)?,
        };
        if connected != Some(true) {
            return Err(BusError::Unavailable);
        }
        Ok(Box::new(RedisHintReader {
            permit: Some(permit),
            receiver,
            link,
            stopping,
        }))
    }

    pub(super) async fn send_hint(&self, hint: Hint) -> Result<PublishOutcome, BusError> {
        self.ensure_open()?;
        if !valid_hint(&hint) {
            return Ok(PublishOutcome::Dropped);
        }
        let payload = serde_json::to_vec(&hint).map_err(|_| BusError::Unavailable)?;
        if payload.len() > MAX_HINT_BYTES {
            return Ok(PublishOutcome::Dropped);
        }
        let mut command = redis::cmd("PUBLISH");
        command.arg(self.hint_channel()).arg(payload.as_slice());
        let sent: Result<u64, _> = self
            .0
            .connection
            .run(Lane::Control, Request::Command(command))
            .await;
        if sent.is_err() {
            self.record(super::Channel::Hints, None);
            return Ok(PublishOutcome::Dropped);
        }
        self.record(super::Channel::Hints, Some(payload.len() as u64));
        Ok(PublishOutcome::Published)
    }
}

pub(super) async fn closed(receiver: &mut watch::Receiver<bool>) {
    let _ = receiver.wait_for(|closed| *closed).await;
}

struct RedisHintReader {
    permit: Option<OwnedSemaphorePermit>,
    receiver: broadcast::Receiver<Hint>,
    link: watch::Receiver<Option<bool>>,
    stopping: watch::Receiver<bool>,
}

impl HintReader for RedisHintReader {
    fn next(&mut self) -> BusFuture<'_, Option<Hint>> {
        Box::pin(async move {
            if self.permit.is_none() {
                return Ok(None);
            }
            loop {
                tokio::select! {
                    biased;
                    _ = closed(&mut self.stopping) => {
                        self.permit.take();
                        return Ok(None);
                    },
                    _ = self.link.changed() => {
                        self.permit.take();
                        return Err(BusError::Unavailable);
                    },
                    hint = self.receiver.recv() => match hint {
                        Ok(hint) => return Ok(Some(hint)),
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => return Err(BusError::Unavailable),
                    },
                }
            }
        })
    }
}

fn valid_hint(hint: &Hint) -> bool {
    let valid = |id: &str| !id.is_empty() && id.len() <= MAX_ID_BYTES;
    match hint {
        Hint::Wake {
            product_id,
            session_id,
            agent_id,
        } => valid(product_id) && valid(session_id) && valid(agent_id),
        Hint::Stopped {
            product_id,
            session_id,
            agent_id,
            run_id,
            delivery_id,
        } => {
            valid(product_id)
                && valid(session_id)
                && valid(agent_id)
                && run_id.as_deref().is_none_or(valid)
                && delivery_id.as_deref().is_none_or(valid)
        }
    }
}
