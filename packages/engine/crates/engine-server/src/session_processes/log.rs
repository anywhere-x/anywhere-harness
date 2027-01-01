//! DO-13: observe one startup without owning its process or settlement.

use anywhere_engine_store::store::process_reads::ProcessLogSource;
use http_body_util::StreamBody;
use hyper::{
    body::{Bytes, Frame},
    header,
};
use tokio::sync::watch;

use crate::{
    device_tools::{DeviceTools, LOG_BYTES, LOG_SAFE_OFFSET, ProcessChunk},
    identity::AuthPrincipal,
    secrets::{SecretCodec, redaction::OutputRedactor},
};
use std::{convert::Infallible, sync::Arc};

use super::*;

const HEARTBEAT: Duration = Duration::from_secs(15);
const BATCH_BUDGET: Duration = Duration::from_secs(4);
const LONG_POLL: Duration = Duration::from_millis(2000);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LogRequest {
    session_id: String,
    agent_id: String,
    process_id: String,
    #[serde(default, deserialize_with = "present_call")]
    call_id: Option<String>,
    #[serde(default)]
    offset: u64,
}

pub(super) async fn open<S: EngineStore>(
    state: &AppState<S>,
    principal: AuthPrincipal,
    request: LogRequest,
) -> Result<Response<ResponseBody>, Error> {
    let selection = Selection {
        session_id: request.session_id,
        agent_id: request.agent_id,
        process_id: request.process_id,
        call_id: request.call_id,
    };
    let product = principal.product_source();
    let key = selection.key(product.product_id)?;
    if request.offset > LOG_SAFE_OFFSET {
        return Err(Error::invalid());
    }
    let auth = ObserveAuthorization::Request(product);
    let source = lookup(&state.store, auth, &key, selection.call_id.as_deref()).await?;
    if source.log_path.is_none()
        && (source.handle_replaced
            || source.identity.stable_device_id.is_none()
            || source.identity.runtime_instance_id.is_none())
    {
        return Err(Error::ProcessLogUnavailable);
    }
    let redactor = source.config.as_ref().map(|config| {
        OutputRedactor::from_config(&config.value, &|envelope| {
            state.secrets.open_string(envelope).ok().map(zeroize::Zeroizing::new)
        })
    }).unwrap_or_else(|| OutputRedactor::from_values(Vec::new()));
    let stream = LogStream {
        store: state.store.clone(),
        tools: state.device_tools.clone(),
        secrets: state.secrets.clone(),
        shutdown: state.shutdown.clone(),
        principal,
        key,
        call_id: source.identity.call_id.clone(),
        source,
        cursor: Cursor::new(request.offset, redactor),
        mode: Mode::Undecided,
        ended: false,
        done: false,
        heartbeat: Instant::now() + HEARTBEAT,
    };
    let events = stream::unfold(stream, |mut stream| async move {
        let frame = stream.next().await?;
        Some((Ok::<_, Infallible>(Frame::data(frame)), stream))
    });
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(StreamBody::new(events).boxed_unsync())
        .expect("static log response headers"))
}

async fn lookup(
    store: &impl EngineStore,
    auth: ObserveAuthorization<'_>,
    key: &BackgroundProcessKey,
    call_id: Option<&str>,
) -> Result<ProcessLogSource, Error> {
    // A Store read that does not answer is the Engine's own fault (A-2), not a
    // Device the product should go and check.
    match timeout(AUTH_BUDGET, store.process_log_source(auth, key, call_id)).await {
        Ok(result) => result?,
        Err(_) => return Err(Error::StoreTimeout),
    }
    .ok_or_else(|| Error::ProcessNotFound)
}

enum Mode {
    Undecided,
    Original,
    Snapshot(Vec<u8>),
}

struct LogStream<S> {
    store: S,
    tools: DeviceTools,
    secrets: Arc<SecretCodec>,
    shutdown: watch::Receiver<bool>,
    principal: AuthPrincipal,
    key: BackgroundProcessKey,
    call_id: String,
    source: ProcessLogSource,
    cursor: Cursor,
    mode: Mode,
    ended: bool,
    done: bool,
    heartbeat: Instant,
}

impl<S: EngineStore> LogStream<S> {
    fn authorization(&self) -> ObserveAuthorization<'_> {
        ObserveAuthorization::Established(ObservationSource::from_authenticated(
            self.principal.product_source(),
        ))
    }

    async fn select(&self) -> Result<ProcessLogSource, Error> {
        let now = lookup(
            &self.store,
            self.authorization(),
            &self.key,
            Some(&self.call_id),
        )
        .await?;
        if now.identity != self.source.identity
            || now.workspace_id != self.source.workspace_id
            || now.log_path != self.source.log_path
        {
            return Err(Error::ProcessLogUnavailable);
        }
        let config = now
            .config
            .as_ref()
            .ok_or_else(|| Error::DeviceNotFound)?;
        let product = self.principal.product_source();
        if config.provenance.product_id != product.product_id
            || config.provenance.product_auth_version != product.product_auth_version
            || config.provenance.product_key_version != product.product_key_version
        {
            return Err(Error::Unauthorized);
        }
        Ok(now)
    }

    async fn next(&mut self) -> Option<Bytes> {
        while !self.done && !*self.shutdown.borrow() {
            if self.ended {
                let checked = verify(&self.store, self.authorization(), &self.key).await;
                self.done = true;
                return Some(match checked {
                    Ok(()) => event("end", json!({"reason":"exited"})),
                    Err(error) => error_frame(error),
                });
            }
            if Instant::now() >= self.heartbeat {
                if let Err(error) = verify(&self.store, self.authorization(), &self.key).await {
                    self.done = true;
                    return Some(error_frame(error));
                }
                self.heartbeat = Instant::now() + HEARTBEAT;
                return Some(Bytes::from_static(b": ping\n\n"));
            }
            let mut shutdown = self.shutdown.clone();
            let step = tokio::select! {
                biased;
                _ = shutdown.changed() => return None,
                result = timeout(BATCH_BUDGET, self.chunk()) => result,
            };
            let step = match step {
                Ok(Ok(step)) => step,
                Ok(Err(error)) => {
                    self.done = true;
                    if error.device_disconnected() {
                        // If authority was lost while waiting, declare that before any Device fact.
                        return Some(
                            match verify(&self.store, self.authorization(), &self.key).await {
                                Ok(()) => event("end", json!({"reason":"device_unreachable"})),
                                Err(error) => error_frame(error),
                            },
                        );
                    }
                    return Some(error_frame(error));
                }
                Err(_) => {
                    self.done = true;
                    return Some(
                        match verify(&self.store, self.authorization(), &self.key).await {
                            // The Device did not answer within the batch budget.
                            Ok(()) => error_frame(Error::Device(ProcessError::new("DEVICE_UNAVAILABLE"))),
                            Err(error) => error_frame(error),
                        },
                    );
                }
            };
            let chunk = match step {
                Step::Original(chunk) => {
                    self.mode = Mode::Original;
                    chunk
                }
                Step::File(chunk) => chunk,
                Step::NewSnapshot(bytes) => {
                    self.mode = Mode::Snapshot(bytes);
                    continue;
                }
            };
            let file = matches!(self.mode, Mode::Snapshot(_));
            self.ended = chunk.exited;
            if let Some(frame) = self.cursor.append(chunk, file) {
                return Some(frame);
            }
        }
        None
    }

    async fn chunk(&self) -> Result<Step, Error> {
        let found = self.select().await?;
        let config = found
            .config
            .as_ref()
            .ok_or_else(|| Error::DeviceNotFound)?;
        let current = || -> PortFuture<'_, bool> {
            Box::pin(async { !*self.shutdown.borrow() && self.check_route(&found).await.is_ok() })
        };
        let device = self
            .tools
            .connect_session_process(
                &found.identity,
                found.workspace_id.as_deref(),
                config,
                &self.secrets,
                &current,
            )
            .await?;
        if let Mode::Snapshot(snapshot) = &self.mode {
            let path = found
                .log_path
                .as_deref()
                .ok_or_else(|| Error::ProcessLogUnavailable)?;
            let result = device
                .authorize_snapshot(&found.identity, &current, path)
                .await;
            self.check_route(&found).await?;
            result?;
            let offset = self.cursor.device_offset as usize;
            let end = (offset + LOG_BYTES as usize).min(snapshot.len());
            return Ok(Step::File(ProcessChunk {
                base: offset as u64,
                next: end as u64,
                bytes: snapshot[offset..end].to_vec(),
                exited: end == snapshot.len(),
            }));
        }
        if !found.handle_replaced && device.original_runtime(&found.identity) {
            let wait = if matches!(self.mode, Mode::Undecided) {
                0
            } else {
                self.heartbeat
                    .saturating_duration_since(Instant::now())
                    .min(LONG_POLL)
                    .as_millis() as u64
            };
            let result = device
                .log(&found.identity, &current, self.cursor.device_offset, wait)
                .await;
            self.check_route(&found).await?;
            match result {
                Ok(chunk) => return Ok(Step::Original(chunk)),
                Err(error) if error.verified_absence => (),
                Err(error) => return Err(error.into()),
            }
        }
        if self.cursor.device_offset != 0 || matches!(self.mode, Mode::Original) {
            return Err(Error::ProcessLogUnavailable);
        }
        let path = found
            .log_path
            .as_deref()
            .ok_or_else(|| Error::ProcessLogUnavailable)?;
        let result = device.file_snapshot(&found.identity, &current, path).await;
        self.check_route(&found).await?;
        Ok(Step::NewSnapshot(result?))
    }

    async fn check_route(&self, before: &ProcessLogSource) -> Result<(), Error> {
        let now = self.select().await?;
        if before.handle_replaced != now.handle_replaced
            || before
                .config
                .as_ref()
                .zip(now.config.as_ref())
                .is_none_or(|(before, after)| !same_config(before, after))
        {
            return Err(Error::ProcessLogUnavailable);
        }
        Ok(())
    }
}

enum Step {
    Original(ProcessChunk),
    File(ProcessChunk),
    NewSnapshot(Vec<u8>),
}

fn error_frame(error: Error) -> Bytes {
    let code = if error.code() == "AUTHORIZATION_REVOKED" {
        "UNAUTHORIZED"
    } else {
        error.code()
    };
    let detail = error.detail();
    event("error", json!({"code":code,"detail":detail}))
}

fn event(name: &str, payload: Value) -> Bytes {
    Bytes::from(format!("event: {name}\ndata: {payload}\n\n"))
}

struct Cursor {
    device_offset: u64,
    pending_utf8: Vec<u8>,
    redactor: OutputRedactor,
}

impl Cursor {
    fn new(offset: u64, redactor: OutputRedactor) -> Self {
        Self {
            device_offset: offset,
            pending_utf8: Vec::new(),
            redactor,
        }
    }

    fn append(&mut self, chunk: ProcessChunk, file: bool) -> Option<Bytes> {
        let gap = chunk.base > self.device_offset;
        if gap {
            self.pending_utf8.clear();
        }
        let base = chunk.base - self.pending_utf8.len() as u64;
        self.pending_utf8.extend(chunk.bytes);
        self.device_offset = chunk.next;
        let mut complete = if chunk.exited {
            self.pending_utf8.len()
        } else {
            complete_prefix(&self.pending_utf8)
        };
        // CF-29: hold back a trailing window so a declared secret straddling a chunk boundary
        // is never emitted in half, and back the cut out of any secret that crosses it. The
        // raw device offsets stay truthful; only the displayed text is redacted.
        if !self.redactor.is_empty() {
            if !chunk.exited {
                complete = complete.min(self.pending_utf8.len().saturating_sub(self.redactor.max_len().saturating_sub(1)));
            }
            complete = self.redactor.cut_back(&self.pending_utf8, complete);
        }
        if complete == 0 && !gap {
            return None;
        }
        let pending = self.pending_utf8.split_off(complete);
        let text = String::from_utf8_lossy(&self.pending_utf8);
        let text = if self.redactor.is_empty() { text.into_owned() } else { self.redactor.text(&text) };
        let mut payload = json!({"data":text,"base_offset":base,"next_offset":self.device_offset - pending.len() as u64});
        self.pending_utf8 = pending;
        if file {
            payload["mode"] = json!("file_snapshot");
        }
        Some(event("log", payload))
    }
}

fn complete_prefix(bytes: &[u8]) -> usize {
    let mut offset = 0;
    while let Err(error) = std::str::from_utf8(&bytes[offset..]) {
        offset += error.valid_up_to();
        match error.error_len() {
            None => return offset,
            Some(invalid) => offset += invalid,
        }
    }
    bytes.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_completes_split_utf8_and_preserves_an_empty_gap() {
        let chunk = |base, next, bytes: &[u8], exited| ProcessChunk {
            base,
            next,
            bytes: bytes.to_vec(),
            exited,
        };
        let mut cursor = Cursor::new(4, OutputRedactor::from_values(Vec::new()));
        assert_eq!(cursor.append(chunk(4, 5, b"\xc3", false), false), None);
        assert_eq!(
            cursor.append(chunk(5, 7, b"\xa9b", false), false).unwrap(),
            event("log", json!({"data":"éb","base_offset":4,"next_offset":7}))
        );
        assert_eq!(cursor.append(chunk(7, 8, b"\xc3", false), false), None);
        assert_eq!(
            cursor.append(chunk(16, 16, b"", true), false).unwrap(),
            event("log", json!({"data":"","base_offset":16,"next_offset":16}))
        );
    }

    // @proves CF-29
    #[test]
    fn cursor_redacts_a_declared_secret_and_never_emits_it_across_chunks() {
        let secret = "s3cr3t-value";
        let redactor = OutputRedactor::from_values(vec![zeroize::Zeroizing::new(secret.to_owned())]);
        let chunk = |base, next, bytes: &[u8], exited| ProcessChunk {
            base, next, bytes: bytes.to_vec(), exited,
        };
        let mut cursor = Cursor::new(0, redactor);
        let mut shown = String::new();
        // Feed the secret split across several chunks; collect every emitted frame's text.
        let pieces: Vec<&[u8]> = vec![b"head s3cr", b"3t-va", b"lue tail"];
        let mut offset = 0u64;
        for piece in pieces {
            let next = offset + piece.len() as u64;
            if let Some(frame) = cursor.append(chunk(offset, next, piece, false), false) {
                shown.push_str(&frame_text(&frame));
            }
            offset = next;
        }
        if let Some(frame) = cursor.append(chunk(offset, offset, b"", true), false) {
            shown.push_str(&frame_text(&frame));
        }
        assert!(!shown.contains(secret), "the secret reached the log stream: {shown:?}");
        assert!(shown.contains("[redacted]"), "the secret was replaced: {shown:?}");
        assert!(shown.contains("head ") && shown.contains(" tail"), "ordinary text kept: {shown:?}");
    }

    fn frame_text(frame: &Bytes) -> String {
        let text = std::str::from_utf8(frame).unwrap();
        let data = text.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
        let value: Value = serde_json::from_str(data).unwrap();
        value["data"].as_str().unwrap().to_owned()
    }
}
