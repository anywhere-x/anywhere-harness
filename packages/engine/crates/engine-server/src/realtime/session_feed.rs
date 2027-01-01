use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, LazyLock, Mutex, OnceLock},
};

use hyper::body::Bytes;
use serde::Serialize;
use serde_json::Value;

use crate::message_bus::{
    Cursor, LiveEvent, LiveSnapshot,
    live::{AppendField, LiveItem, LiveKind, LiveOperation, LivePatch, LiveStats, apply_operation},
};

use super::{
    SessionCursor,
    wire::{self, Terminal},
};

pub(super) struct SessionFeed {
    pub(super) cursor: SessionCursor,
    pub(super) snapshot: Value,
    pub(super) pending: Option<Bytes>,
    preview: LiveSnapshot,
    scope: Arc<str>,
}

impl SessionFeed {
    pub(super) fn new(cursor: SessionCursor) -> Self {
        let scope = Arc::from(cursor.at(0));
        Self {
            cursor,
            snapshot: Value::Null,
            pending: None,
            preview: LiveSnapshot::default(),
            scope,
        }
    }

    pub(super) fn update(&self, revision: i64, data: &Value) -> Result<Bytes, Terminal> {
        wire::session_frame("update", Some(&self.cursor.at(revision)), data)
    }

    pub(super) fn open_preview(
        &mut self,
        agent_id: &str,
        preview: LiveSnapshot,
        version: Option<String>,
    ) -> Result<Bytes, Terminal> {
        let encode = || {
            let items = preview
                .items
                .values()
                .map(|item| PreviewItem::new(agent_id, item))
                .collect::<Result<Vec<_>, _>>()?;
            wire::session_frame("live_snapshot", None, &PreviewSnapshot { items })
        };
        let frame = match version {
            Some(version) => cached_frame(
                (self.scope.clone(), FrameVersion::Snapshot(version)),
                encode,
            )?,
            None => encode()?,
        };
        self.preview = preview;
        Ok(frame)
    }

    pub(super) fn live(
        &mut self,
        agent_id: &str,
        position: &Cursor,
        event: LiveEvent,
    ) -> Result<Option<Bytes>, Terminal> {
        // Apply even on cache hits. Each subscriber owns its reconstruction and detects
        // missing operations independently before it can use the shared encoding.
        let operation = apply_operation(&mut self.preview.items, |_| true, event.operation)
            .map_err(|_| Terminal::SlowConsumer)?;
        let version = (
            self.scope.clone(),
            FrameVersion::Event(position.as_str().to_owned()),
        );
        match operation {
            Some(LiveOperation::Remove { keys }) => cached_frame(version, || {
                wire::session_frame("live_remove", None, &PreviewRemove { item_ids: &keys })
            })
            .map(Some),
            Some(LiveOperation::Put { item }) => cached_frame(version, || {
                let frame = PreviewEvent {
                    agent_id,
                    rev: event.rev,
                    op: PreviewOp::Put {
                        item: PreviewItem::new(agent_id, &item)?,
                    },
                };
                wire::session_frame("live", None, &frame)
            })
            .map(Some),
            Some(LiveOperation::Append {
                key,
                field,
                offset,
                text,
                stats,
            }) => {
                // The head the producer declares as dropped (SV-13: 0, the engine trims
                // nothing), forwarded so the consumer's `offset = dropped + length` check
                // has the one number it needs.
                let dropped = match self.preview.items.get(&key) {
                    Some(LiveItem {
                        details: LiveKind::ToolOutput { dropped, .. },
                        ..
                    }) => Some(*dropped),
                    _ => None,
                };
                cached_frame(version, || {
                    let frame = PreviewEvent {
                        agent_id,
                        rev: event.rev,
                        op: PreviewOp::Append {
                            key: &key,
                            field,
                            offset,
                            text: &text,
                            stats: stats.as_ref(),
                            dropped,
                        },
                    };
                    wire::session_frame("live", None, &frame)
                })
                .map(Some)
            }
            Some(LiveOperation::Patch { key, set }) => cached_frame(version, || {
                let frame = PreviewEvent {
                    agent_id,
                    rev: event.rev,
                    op: PreviewOp::Patch {
                        key: &key,
                        set: &set,
                    },
                };
                wire::session_frame("live", None, &frame)
            })
            .map(Some),
            None => Ok(None),
        }
    }
}

/// The incremental `live` frame: one operation with the revision after applying it.
#[derive(Serialize)]
struct PreviewEvent<'a> {
    agent_id: &'a str,
    rev: u64,
    op: PreviewOp<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum PreviewOp<'a> {
    Put {
        item: PreviewItem<'a>,
    },
    Append {
        key: &'a str,
        field: AppendField,
        offset: u64,
        text: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        stats: Option<&'a LiveStats>,
        #[serde(skip_serializing_if = "Option::is_none")]
        dropped: Option<u64>,
    },
    Patch {
        key: &'a str,
        set: &'a LivePatch,
    },
}

#[derive(Serialize)]
struct PreviewSnapshot<'a> {
    items: Vec<PreviewItem<'a>>,
}

#[derive(Serialize)]
struct PreviewRemove<'a> {
    item_ids: &'a [String],
}

/// One preview item as it goes on the wire.
///
/// The frames are produced from typed structs rather than from a
/// `serde_json::Value`, so a frame's **key order is the struct's declaration
/// order**, not the alphabetical order a `Value` (a `BTreeMap`) used to emit.
/// The *values* are identical and that is the contract: consumers parse an
/// SSE `data:` line as a JSON value and read fields by name, and must not
/// depend on key order or compare raw frame bytes. `wire::session_frame` is
/// where the struct is serialized.
#[derive(Serialize)]
struct PreviewItem<'a> {
    item_id: &'a str,
    agent_id: &'a str,
    run_id: &'a str,
    step: u64,
    started_at: f64,
    #[serde(flatten)]
    details: PreviewKind<'a>,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum PreviewKind<'a> {
    AssistantText {
        attempt: u64,
        text: &'a str,
        stats: &'a LiveStats,
    },
    Thinking {
        attempt: u64,
        text: &'a str,
        stats: &'a LiveStats,
        #[serde(skip_serializing_if = "Option::is_none")]
        ended_at: Option<f64>,
    },
    ToolCall {
        call_id: &'a str,
        name: &'a str,
        index: u64,
        arguments: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        title: Option<&'a str>,
    },
    ToolOutput {
        call_id: &'a str,
        text: &'a str,
        dropped: u64,
    },
    ModelAttempt {
        attempt: u64,
    },
    ModelRetryWait {
        attempt: u64,
        remaining_s: u64,
    },
    McpPrepare {
        name: &'a str,
    },
    Compaction {
        label: &'a str,
    },
    ToolProgress {
        call_id: &'a str,
        percent: u8,
        #[serde(skip_serializing_if = "Option::is_none")]
        label: Option<&'a str>,
    },
}

impl<'a> PreviewItem<'a> {
    fn new(agent_id: &'a str, item: &'a LiveItem) -> Result<Self, Terminal> {
        let details = match &item.details {
            LiveKind::Text {
                attempt,
                text,
                stats,
            } => PreviewKind::AssistantText {
                attempt: *attempt,
                text,
                stats,
            },
            LiveKind::Thinking {
                attempt,
                text,
                stats,
                ended_at,
            } => PreviewKind::Thinking {
                attempt: *attempt,
                text,
                stats,
                ended_at: *ended_at,
            },
            LiveKind::ToolCall {
                call_id,
                name,
                index,
                arguments,
                title,
            } => PreviewKind::ToolCall {
                call_id,
                name,
                index: *index,
                arguments,
                title: title.as_deref(),
            },
            LiveKind::ToolOutput {
                call_id,
                text,
                dropped,
            } => PreviewKind::ToolOutput {
                call_id,
                text,
                dropped: *dropped,
            },
            LiveKind::ModelAttempt { attempt } => PreviewKind::ModelAttempt { attempt: *attempt },
            LiveKind::ModelRetryWait {
                attempt,
                remaining_s,
            } => PreviewKind::ModelRetryWait {
                attempt: *attempt,
                remaining_s: *remaining_s,
            },
            LiveKind::McpPrepare { name } => PreviewKind::McpPrepare { name },
            LiveKind::Compaction { label } => PreviewKind::Compaction { label },
            LiveKind::ToolProgress {
                call_id,
                percent,
                label,
            } => PreviewKind::ToolProgress {
                call_id,
                percent: *percent,
                label: label.as_deref(),
            },
            LiveKind::ModelToolEvidence { .. } => return Err(Terminal::ProtocolError),
        };
        Ok(Self {
            item_id: &item.key,
            agent_id,
            run_id: &item.run_id,
            step: item.step,
            started_at: item.started_at,
            details,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum FrameVersion {
    Snapshot(String),
    Event(String),
}

type FrameKey = (Arc<str>, FrameVersion);
type EncodedFrame = Arc<OnceLock<Result<Bytes, Terminal>>>;
const FRAME_CACHE_BYTES: usize = 32 * 1024 * 1024;
const FRAME_CACHE_ENTRIES: usize = 512;

#[derive(Default)]
struct FrameCache {
    frames: HashMap<FrameKey, EncodedFrame>,
    encoded: VecDeque<(FrameKey, usize)>,
    bytes: usize,
}

static FRAMES: LazyLock<Mutex<FrameCache>> = LazyLock::new(|| Mutex::new(FrameCache::default()));

fn cached_frame(
    key: FrameKey,
    encode: impl FnOnce() -> Result<Bytes, Terminal>,
) -> Result<Bytes, Terminal> {
    let entry = FRAMES
        .lock()
        .expect("preview frame cache")
        .frames
        .entry(key.clone())
        .or_default()
        .clone();
    entry
        .get_or_init(|| {
            let result = encode();
            let bytes = result.as_ref().map_or(0, Bytes::len);
            let mut cache = FRAMES.lock().expect("preview frame cache");
            cache.bytes += bytes;
            cache.encoded.push_back((key, bytes));
            while cache.bytes > FRAME_CACHE_BYTES || cache.encoded.len() > FRAME_CACHE_ENTRIES {
                let (key, bytes) = cache.encoded.pop_front().expect("nonempty cache");
                cache.frames.remove(&key);
                cache.bytes -= bytes;
            }
            result
        })
        .clone()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::message_bus::live::AppendField;
    use anywhere_engine_store::store::observe::ObservationWatermark;

    // @proves SV-13
    // @scenario live-incremental-frames@8a6246f9ed87b1ce
    #[test]
    fn shares_snapshot_and_cumulative_preview_encoding_with_eight_subscribers() {
        let agent = "encoding-agent";
        let raw = SessionCursor::encode(
            "encoding-product",
            "encoding-session",
            agent,
            ObservationWatermark {
                revision: 0,
                timeline_reset_rev: 0,
            },
        );
        let mut feeds = (0..8)
            .map(|_| {
                SessionFeed::new(
                    SessionCursor::parse(&raw, "encoding-product", "encoding-session", agent)
                        .unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let text = "a".repeat(64 * 1024);
        let item = LiveItem {
            key: "text".into(),
            run_id: "fixture".into(),
            step: 1,
            started_at: 1.5,
            details: LiveKind::Text {
                attempt: 1,
                text,
                stats: LiveStats {
                    first_token_ms: Some(10),
                    output_tokens: 1,
                    tokens_per_s: None,
                    estimated: true,
                },
            },
        };
        let snapshot = LiveSnapshot {
            rev: 1,
            items: [(item.key.clone(), item)].into(),
        };
        let snapshot_frames = feeds
            .iter_mut()
            .map(|feed| {
                feed.open_preview(agent, snapshot.clone(), Some("encoding-snapshot-1".into()))
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let position = Cursor::new("encoding-event-2").unwrap();
        let event = LiveEvent {
            rev: 2,
            operation: LiveOperation::Append {
                key: "text".into(),
                field: AppendField::Text,
                offset: 64 * 1024,
                text: "文\n".into(),
                stats: None,
            },
        };
        let event_frames = feeds
            .iter_mut()
            .map(|feed| feed.live(agent, &position, event.clone()).unwrap().unwrap())
            .collect::<Vec<_>>();
        fn legacy(agent: &str, item: &LiveItem) -> Value {
            let mut value = serde_json::to_value(item).unwrap();
            let fields = value.as_object_mut().unwrap();
            fields.remove("key");
            fields.insert("item_id".into(), serde_json::json!(item.key));
            fields.insert("agent_id".into(), serde_json::json!(agent));
            fields.insert("kind".into(), serde_json::json!("assistant_text"));
            value
        }
        fn payload(frame: &Bytes) -> Value {
            let line = std::str::from_utf8(frame).unwrap().lines().nth(1).unwrap();
            serde_json::from_str(line.strip_prefix("data: ").unwrap()).unwrap()
        }
        let old_snapshot = wire::session_frame(
            "live_snapshot",
            None,
            &serde_json::json!({"items":[legacy(agent, &snapshot.items["text"])]}),
        )
        .unwrap();
        // The snapshot stays a full document; the live event is the incremental
        // append itself now, not a re-read of the whole entry.
        let expected_event = wire::session_frame(
            "live",
            None,
            &serde_json::json!({"agent_id": agent, "rev": 2, "op": {"append": {
                "key": "text", "field": "text", "offset": 64 * 1024, "text": "文\n"}}}),
        )
        .unwrap();
        assert_eq!(payload(&snapshot_frames[0]), payload(&old_snapshot));
        assert!(snapshot_frames.iter().all(|bytes| bytes.as_ptr() == snapshot_frames[0].as_ptr()));
        assert_eq!(
            old_snapshot.len() * snapshot_frames.len(),
            snapshot_frames.iter().map(Bytes::len).sum::<usize>()
        );
        assert_eq!(payload(&event_frames[0]), payload(&expected_event));
        assert!(event_frames.iter().all(|bytes| bytes.as_ptr() == event_frames[0].as_ptr()));
        assert_eq!(
            expected_event.len() * event_frames.len(),
            event_frames.iter().map(Bytes::len).sum::<usize>()
        );
        // The incremental event is smaller than the whole entry it grows.
        assert!(event_frames[0].len() < snapshot_frames[0].len());
        let calls = AtomicUsize::new(0);
        for _ in 0..8 {
            cached_frame(
                (
                    Arc::from(raw.as_str()),
                    FrameVersion::Event("encoding-counter".into()),
                ),
                || {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Ok(Bytes::from_static(b"counter"))
                },
            )
            .unwrap();
        }
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }
}
