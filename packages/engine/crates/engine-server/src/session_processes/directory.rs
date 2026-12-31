use std::{convert::Infallible, time::Duration};

use anywhere_engine_store::store::{
    ProductSource, StoreError,
    observe::{ObservationSource, ObserveAuthorization, ObserveError},
    process_reads::{
        ProcessDirectoryEntry, ProcessDirectoryPage, ProcessDirectoryRead, ProcessDirectoryResult,
        ProcessRecord,
    },
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::stream;
use http_body_util::{BodyExt, StreamBody};
use hyper::{Response, body::{Bytes, Frame}, header};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{sync::watch, time::{Instant, timeout, timeout_at}};

use crate::{
    AppState, engine_store::EngineStore, http::routes::ResponseBody, identity::AuthPrincipal,
    message_bus::{Cursor, ObservationRead, ObservationReader, ObservationRecord, SharedMessageBus},
    shutdown,
};

use super::{Error, apply_status, directory_target, refresh_statuses};

const RECHECK_INTERVAL: Duration = Duration::from_secs(4);
const READ_BUDGET: Duration = Duration::from_secs(1);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    session_id: String,
    before: Option<String>,
    observation_cursor: Option<String>,
}

#[derive(Serialize)]
struct Entry {
    #[serde(flatten)]
    record: ProcessRecord,
    revision: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct UpdatesRequest {
    session_id: String,
    observation_cursor: String,
}

pub(super) async fn open<S: EngineStore>(
    state: &AppState<S>,
    principal: AuthPrincipal,
    request: UpdatesRequest,
) -> Result<Response<ResponseBody>, Error> {
    let product = principal.product_source();
    let scope = scope(product.product_id, &request.session_id);
    let ("process-observe", generation, after) =
        parse_cursor(&scope, &request.observation_cursor).ok_or_else(Error::invalid)?
    else { return Err(Error::invalid()); };
    if after < generation {
        return Err(Error::invalid());
    }
    let auth = ObserveAuthorization::Request(product);
    // A Store read that does not answer is the Engine's own fault (A-2), not a
    // Device the product should go and check.
    match timeout(READ_BUDGET, state.store.process_directory(auth, &request.session_id, ProcessDirectoryRead::Position)).await {
        Ok(result) => result?,
        Err(_) => return Err(Error::StoreTimeout),
    };
    let subscription = timeout(
        READ_BUDGET,
        state.bus.subscribe(directory_target(product.product_id, &request.session_id)),
    ).await.map_err(|_| Error::StoreTimeout)?
        .map_err(|_| Error::StoreTimeout)?;
    // Recheck after subscribing to cover commits during admission.
    let connection = DirectoryStream {
        store: state.store.clone(),
        bus: state.bus.clone(),
        principal,
        session_id: request.session_id,
        scope,
        generation,
        after,
        reader: subscription.reader,
        transport: subscription.start,
        stopping: state.shutdown.clone(),
        check_now: true,
        finished: false,
    };
    let events = stream::unfold(connection, |mut connection| async move {
        let frame = connection.next().await?;
        if connection.finished {
            let _ = timeout(READ_BUDGET, connection.reader.close()).await;
        }
        Some((Ok::<_, Infallible>(Frame::data(frame)), connection))
    });
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-store")
        .body(StreamBody::new(events).boxed_unsync())
        .expect("static directory response headers"))
}

struct DirectoryStream<S> {
    store: S,
    bus: SharedMessageBus,
    principal: AuthPrincipal,
    session_id: String,
    scope: String,
    generation: i64,
    after: i64,
    reader: Box<dyn ObservationReader>,
    transport: Cursor,
    stopping: watch::Receiver<bool>,
    check_now: bool,
    finished: bool,
}

impl<S: EngineStore> DirectoryStream<S> {
    async fn next(&mut self) -> Option<Bytes> {
        if self.finished {
            return None;
        }
        if *self.stopping.borrow() {
            return Some(self.close("engine_unavailable"));
        }
        if !self.check_now {
            let deadline = Instant::now() + RECHECK_INTERVAL;
            loop {
                let notice = tokio::select! {
                    biased;
                    () = shutdown::wait(&mut self.stopping) => return Some(self.close("engine_unavailable")),
                    notice = timeout_at(deadline, self.reader.next(&self.transport)) => notice,
                };
                match notice {
                    Ok(Ok(ObservationRead::Idle)) if Instant::now() < deadline => continue,
                    Ok(Ok(ObservationRead::Event { cursor: position, event })) => {
                        self.transport = position;
                        if let ObservationRecord::ProcessDirectory(batch) = event {
                            if batch.generation == self.generation && batch.revision <= self.after {
                                continue;
                            }
                            if batch.generation == self.generation
                                && self.after.checked_add(1) == Some(batch.revision)
                            {
                                let current = self.read_directory(ProcessDirectoryRead::Position).await;
                                match current {
                                    Ok(ProcessDirectoryResult::Position(position))
                                        if position.generation == batch.generation
                                            && position.revision >= batch.revision =>
                                    {
                                        self.after = batch.revision;
                                        return Some(frame("changes", &json!({
                                            "entries": batch.entries,
                                            "observation_cursor": cursor(&self.scope, "process-observe", self.generation, self.after),
                                        })));
                                    }
                                    Ok(_) => {}
                                    Err(reason) => return Some(self.close(reason)),
                                }
                            }
                        }
                    }
                    Ok(Ok(ObservationRead::RetentionLost)) => {
                        // SV-03: relocate inside the existing subscription first. It already
                        // holds an observer slot, so this works at the observer cap, where a
                        // fresh subscription would be refused and close a healthy stream.
                        match timeout(READ_BUDGET, self.reader.reanchor()).await {
                            Ok(Ok(Some(position))) => self.transport = position,
                            _ => {
                                let target = directory_target(
                                    self.principal.product_source().product_id,
                                    &self.session_id,
                                );
                                let Ok(Ok(subscription)) =
                                    timeout(READ_BUDGET, self.bus.subscribe(target)).await
                                else {
                                    return Some(self.close("engine_unavailable"));
                                };
                                self.reader = subscription.reader;
                                self.transport = subscription.start;
                            }
                        }
                    }
                    Ok(Ok(ObservationRead::Closed)) | Ok(Err(_)) => {
                        return Some(self.close("engine_unavailable"));
                    }
                    _ => {}
                }
                break;
            }
        }
        self.check_now = false;
        let read = ProcessDirectoryRead::Changes { generation: self.generation, after: self.after };
        Some(match self.read_directory(read).await {
            Ok(ProcessDirectoryResult::Changes { position, entries }) => {
                self.after = position.revision;
                if entries.is_empty() {
                    Bytes::from_static(b": keep-alive\n\n")
                } else {
                    frame("changes", &json!({
                        "entries": entries.into_iter().map(Entry::from).collect::<Vec<_>>(),
                        "observation_cursor": cursor(&self.scope, "process-observe", self.generation, self.after),
                    }))
                }
            }
            Ok(ProcessDirectoryResult::Reset) => {
                self.finished = true;
                frame("reset", &json!({"reason": "directory_changed"}))
            }
            Err(reason) => self.close(reason),
            Ok(_) => self.close("engine_unavailable"),
        })
    }

    async fn read_directory(&mut self, read: ProcessDirectoryRead) -> Result<ProcessDirectoryResult, &'static str> {
        let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(
            self.principal.product_source(),
        ));
        match timeout(READ_BUDGET, self.store.process_directory(auth, &self.session_id, read)).await {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(ObserveError::Store(StoreError::UnverifiedProduct))) => Err("authorization_revoked"),
            Ok(Err(ObserveError::Store(StoreError::AgentNotFound | StoreError::SessionArchived))) => Err("session_unavailable"),
            _ => Err("engine_unavailable"),
        }
    }

    fn close(&mut self, reason: &'static str) -> Bytes {
        self.finished = true;
        frame("closed", &json!({"reason": reason}))
    }
}

fn frame(event: &str, data: &Value) -> Bytes {
    Bytes::from(format!("event: {event}\ndata: {data}\n\n"))
}

impl From<ProcessDirectoryEntry> for Entry {
    fn from(entry: ProcessDirectoryEntry) -> Self {
        Self { record: entry.record, revision: entry.revision }
    }
}

pub(super) async fn read(
    state: &AppState<impl EngineStore>,
    product: ProductSource<'_>,
    request: Request,
) -> Result<Value, Error> {
    let Request { session_id, before, observation_cursor } = request;
    let scope = scope(product.product_id, &session_id);
    let read = match (before, observation_cursor) {
        (None, None) => ProcessDirectoryRead::Open,
        (Some(cursor), None) => {
            let (kind, generation, before) = parse_cursor(&scope, &cursor).ok_or_else(Error::invalid)?;
            let registered = match kind {
                "process-current" => true,
                "process-history" => false,
                _ => return Err(Error::invalid()),
            };
            ProcessDirectoryRead::Page { generation, registered, before }
        }
        (None, Some(cursor)) => {
            let ("process-observe", generation, after) =
                parse_cursor(&scope, &cursor).ok_or_else(Error::invalid)?
            else { return Err(Error::invalid()); };
            ProcessDirectoryRead::Changes { generation, after }
        }
        (Some(_), Some(_)) => return Err(Error::invalid()),
    };
    let result = state.store.process_directory(
        ObserveAuthorization::Request(product), &session_id, read,
    ).await?;
    Ok(match result {
        ProcessDirectoryResult::Open { position, registered, history } => json!({
            "registered": page(state, product, &scope, position.generation, true, registered).await,
            "history": page(state, product, &scope, position.generation, false, history).await,
            "observation_cursor": cursor(&scope, "process-observe", position.generation, position.revision),
        }),
        ProcessDirectoryResult::Page(value) => {
            let ProcessDirectoryRead::Page { generation, registered, .. } = read else {
                return Err(Error::UnexpectedResult);
            };
            json!({"page": page(state, product, &scope, generation, registered, value).await})
        }
        ProcessDirectoryResult::Changes { position, entries } => json!({
            "entries": entries.into_iter().map(Entry::from).collect::<Vec<_>>(),
            "observation_cursor": cursor(&scope, "process-observe", position.generation, position.revision),
        }),
        ProcessDirectoryResult::Reset => json!({"reset": {"reason": "directory_changed"}}),
        ProcessDirectoryResult::Position(_) | ProcessDirectoryResult::Batch(_) => {
            return Err(Error::UnexpectedResult);
        }
    })
}

async fn page(
    state: &AppState<impl EngineStore>,
    product: ProductSource<'_>,
    scope: &str,
    generation: i64,
    registered: bool,
    page: ProcessDirectoryPage,
) -> Value {
    let ProcessDirectoryPage { entries, before } = page;
    let (mut records, registrations): (Vec<_>, Vec<_>) = entries.into_iter().map(|entry| {
        let ProcessDirectoryEntry { record, revision, registration, .. } = entry;
        (Entry { record, revision }, registration)
    }).unzip();
    if registered {
        let eligible = registrations.iter().enumerate().filter_map(|(index, registration)| {
            registration.as_ref().map(|value| (index, value))
        }).collect();
        refresh_statuses(state, product, eligible, |index, running, timing| {
            apply_status(&mut records[index].record, running, timing);
        }).await;
    }
    let kind = if registered { "process-current" } else { "process-history" };
    json!({"entries": records, "before": before.map(|position| cursor(scope, kind, generation, position))})
}

fn cursor(scope: &str, kind: &str, generation: i64, position: i64) -> String {
    format!("{kind}.{scope}.{generation}.{position}")
}

fn scope(product_id: &str, session_id: &str) -> String {
    URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&(product_id, session_id)).expect("cursor scope is two strings"),
    )
}

fn parse_cursor<'a>(scope: &str, raw: &'a str) -> Option<(&'a str, i64, i64)> {
    let mut parts = raw.split('.');
    let kind = parts.next()?;
    if parts.next()? != scope {
        return None;
    }
    let generation = parts.next()?.parse::<i64>().ok()?;
    let position = parts.next()?.parse::<i64>().ok()?;
    (generation >= 0 && position >= 0 && parts.next().is_none()).then_some((kind, generation, position))
}
