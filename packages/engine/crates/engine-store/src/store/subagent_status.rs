//! BL-24..28: bounded reads of the owned child's committed work and current Todo.

mod records;
pub(crate) mod sql;

use std::{
    future::Future,
    task::{Context, Poll, Waker},
};

use serde_json::{Map, Value};

use super::{
    ConfigProvenanceScope, LeaseToken, StoreError,
    observe::{TimelineCoordinate, TimelineKind},
    subagent_directory::{DirectoryAgent, subagent_budget},
    valid_identifier,
};
use sql::{Cards, Snapshot};

pub trait SubagentStatusStore: Send + Sync {
    fn subagent_status(
        &self,
        caller: ConfigProvenanceScope<'_>,
        child: &str,
        access: StatusAccess,
    ) -> impl Future<Output = Result<StatusRead, StatusError>> + Send;
}

pub enum StatusAccess {
    Check,
    Dispatch {
        lease: LeaseToken,
        query: StatusQuery,
    },
}

impl StatusAccess {
    pub(crate) fn lease(&self) -> Option<&LeaseToken> {
        match self {
            Self::Check => None,
            Self::Dispatch { lease, .. } => Some(lease),
        }
    }

    pub(crate) fn validate(
        &self,
        caller: ConfigProvenanceScope<'_>,
        child: &str,
    ) -> Result<(), StatusError> {
        if child == caller.agent_id || !valid_identifier(child) {
            return Err(StoreError::AgentNotFound.into());
        }
        Ok(())
    }
}

pub enum StatusQuery {
    Summary {
        run: Option<String>,
    },
    History {
        run: Option<String>,
        window: Option<HistoryWindow>,
    },
    Item {
        run: Option<String>,
        key: String,
    },
}

#[derive(Clone, Copy)]
pub struct HistoryWindow {
    pub run_card: TimelineCoordinate,
    pub upper: TimelineCoordinate,
    pub after: TimelineCoordinate,
    pub revision: i64,
}

#[derive(Debug)]
pub enum StatusError {
    Store(StoreError),
    RunNotFound,
    ItemNotFound,
    CursorExpired,
}

impl From<StoreError> for StatusError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

pub enum StatusRead {
    Checked,
    Page(Box<StatusPage>),
}

pub struct StatusPage {
    pub agent: DirectoryAgent,
    pub revision: i64,
    pub reset_revision: i64,
    pub data: StatusData,
}

pub enum StatusData {
    Summary {
        run: Option<Record>,
        recent: Vec<Record>,
        report: Option<Record>,
    },
    History {
        run: Option<Record>,
        previous_run: Option<String>,
        window: Option<HistoryWindow>,
        records: Vec<Record>,
    },
    Item(Record),
}

pub struct Record {
    pub key: String,
    pub coordinate: TimelineCoordinate,
    pub run: String,
    pub kind: TimelineKind,
    pub step: Option<i64>,
    pub revision: i64,
    pub last_seq: i64,
    pub occurred_at: f64,
    /// These fields still require model-tool redaction and allowlisting.
    pub fields: Map<String, Value>,
}

pub(crate) async fn read(
    snapshot: &mut impl Snapshot,
    agent: DirectoryAgent,
    revision: i64,
    reset_revision: i64,
    query: StatusQuery,
) -> Result<StatusRead, StatusError> {
    if revision < 0 || !(0..=revision).contains(&reset_revision) {
        return Err(StoreError::InconsistentState.into());
    }
    let data = match query {
        StatusQuery::Summary { run } => {
            let run = selected_run(snapshot, agent.run_id.as_deref(), run.as_deref()).await?;
            let (recent, report) = if let Some(card) = &run {
                let recent = snapshot.cards(Cards::Recent(&card.run)).await?;
                let reports = snapshot.cards(Cards::Report(&card.run)).await?;
                let mut records =
                    records::complete(snapshot, recent, revision, false, true).await?;
                records.reverse();
                let report = records::complete(snapshot, reports, revision, false, false)
                    .await?
                    .pop();
                (records, report)
            } else {
                (Vec::new(), None)
            };
            let run =
                records::complete(snapshot, run.into_iter().collect(), revision, false, false)
                    .await?
                    .pop();
            StatusData::Summary {
                run,
                recent,
                report,
            }
        }
        StatusQuery::History { run, window } => {
            let card = selected_run(snapshot, agent.run_id.as_deref(), run.as_deref())
                .await
                .map_err(|error| match error {
                    StatusError::RunNotFound if window.is_some() => StatusError::CursorExpired,
                    error => error,
                })?;
            let Some(card) = card else {
                return Ok(StatusRead::Page(Box::new(StatusPage {
                    agent,
                    revision,
                    reset_revision,
                    data: StatusData::History {
                        run: None,
                        previous_run: None,
                        window: None,
                        records: Vec::new(),
                    },
                })));
            };
            let coordinate = card.coordinate;
            let run = &card.run;
            let upper = if let Some(window) = window {
                if window.run_card != coordinate
                    || window.revision > revision
                    || window.revision < reset_revision
                    || card.revision > window.revision
                    || snapshot
                        .cards(Cards::At(run, window.upper))
                        .await?
                        .is_empty()
                    || !snapshot
                        .cards(Cards::Changed(run, window.upper, window.revision))
                        .await?
                        .is_empty()
                {
                    return Err(StatusError::CursorExpired);
                }
                window.upper
            } else {
                snapshot
                    .cards(Cards::Upper(run))
                    .await?
                    .last()
                    .map_or(coordinate, |card| card.coordinate)
            };
            let previous_run = snapshot
                .cards(Cards::Previous(coordinate))
                .await?
                .pop()
                .map(|card| card.run);
            let after = window.map_or(coordinate, |window| window.after);
            let mut rows = snapshot.cards(Cards::Range(run, after, upper)).await?;
            if window.is_none() {
                rows.insert(0, card.clone());
                rows.truncate(subagent_budget("history_items") + 1);
            }
            let records = records::complete(snapshot, rows, revision, false, false).await?;
            let run = records::complete(snapshot, vec![card], revision, false, false)
                .await?
                .pop();
            let window = HistoryWindow {
                run_card: coordinate,
                upper,
                after,
                revision: window.map_or(revision, |window| window.revision),
            };
            StatusData::History {
                run,
                previous_run,
                window: Some(window),
                records,
            }
        }
        StatusQuery::Item { run, key } => {
            // entry_key is unique within the child. Never default an item read to the latest Run.
            let card = snapshot
                .cards(Cards::Key(&key))
                .await?
                .pop()
                .filter(|card| {
                    !card.run.is_empty() && run.as_ref().is_none_or(|run| *run == card.run)
                })
                .ok_or(StatusError::ItemNotFound)?;
            let item = records::complete(snapshot, vec![card], revision, true, false)
                .await?
                .pop()
                .ok_or(StoreError::InconsistentState)?;
            StatusData::Item(item)
        }
    };
    Ok(StatusRead::Page(Box::new(StatusPage {
        agent,
        revision,
        reset_revision,
        data,
    })))
}

async fn selected_run(
    snapshot: &mut impl Snapshot,
    latest: Option<&str>,
    requested: Option<&str>,
) -> Result<Option<sql::Card>, StatusError> {
    let Some(run) = requested.or(latest) else {
        return Ok(None);
    };
    let card = snapshot
        .cards(Cards::Key(run))
        .await?
        .pop()
        .filter(|card| card.kind == TimelineKind::Run && card.run == run);
    match card {
        Some(card) => Ok(Some(card)),
        None if requested.is_some() => Err(StatusError::RunNotFound),
        None => Err(StoreError::InconsistentState.into()),
    }
}

/// SQLite executes every query synchronously on its existing observation worker.
/// Its adapter only returns Ready futures, so polling the shared read cannot suspend.
pub(crate) fn read_sync<T>(
    read: impl Future<Output = Result<T, StatusError>>,
) -> Result<T, StatusError> {
    match std::pin::pin!(read).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => Err(StoreError::InconsistentState.into()),
    }
}
