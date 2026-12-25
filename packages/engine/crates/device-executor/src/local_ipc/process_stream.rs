//! Process follow cursors borrow native log storage. Cancelling a cursor
//! does not change the process owner or touch the physical child.

use std::{collections::HashMap, sync::Mutex};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use super::{Chunk, End, Fault, LogParams, Lookup, invalid_cursor, not_found};
use crate::local_ipc::observation_lane::Wake;

const EVENT_BYTES: usize = 16 * 1024;

#[derive(Default)]
pub(in crate::local_ipc) struct Streams(Mutex<HashMap<String, Cursor>>);

struct Cursor {
    id: String,
    owner: String,
    target: Lookup,
    offset: u64,
    max_bytes: usize,
    seq: u64,
}

impl Streams {
    pub(super) fn open(&self, owner: &str, log: LogParams, target: Lookup) -> Result<Value, Fault> {
        let (base, next) = match &target {
            Lookup::Live(shared) => {
                let view = shared.lock();
                (view.output.base(), view.output.next())
            }
            Lookup::Archived(record) => {
                record.archive.verify().map_err(|_| not_found())?;
                (record.archive.base(record.next), record.next)
            }
        };
        if log.offset > next {
            return Err(invalid_cursor());
        }
        let mut streams = self.0.lock().unwrap();
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| unavailable())?;
        let id = format!("proc-observation-{:032x}", u128::from_be_bytes(nonce));
        if streams.contains_key(&id) {
            return Err(unavailable());
        }
        streams.insert(id.clone(), Cursor {
            id: id.clone(), owner: owner.to_owned(), target, offset: log.offset,
            max_bytes: log.max_bytes.min(EVENT_BYTES), seq: 0,
        });
        Ok(json!({"mode":"follow", "process_id":log.process_id, "stream_id":id,
            "base_offset":base.max(log.offset), "next_offset":next}))
    }

    pub(in crate::local_ipc) fn next(&self, id: &str, owner: &str, wake: Option<&Wake>) -> Option<Result<Option<Value>, Fault>> {
        let mut streams = self.0.lock().unwrap();
        let cursor = streams.get_mut(id).filter(|cursor| cursor.owner == owner)?;
        match cursor.read(wake) {
            Ok(Some(event)) => {
                if event["kind"] == "end" {
                    streams.remove(id);
                }
                Some(Ok(Some(event)))
            }
            Ok(None) => Some(Ok(None)),
            Err(fault) => {
                streams.remove(id);
                Some(Err(fault))
            }
        }
    }

    pub(in crate::local_ipc) fn cancel(&self, id: &str, owner: &str) -> Option<Value> {
        let mut streams = self.0.lock().unwrap();
        streams.get(id).filter(|cursor| cursor.owner == owner)?;
        streams.remove(id);
        Some(json!({"stream_id":id,"observation":"cancelled","resource_effect":"none"}))
    }

    pub(in crate::local_ipc) fn clear(&self) {
        self.0.lock().unwrap().clear();
    }
}

impl Cursor {
    fn read(&mut self, wake: Option<&Wake>) -> Result<Option<Value>, Fault> {
        let (chunk, end) = match &self.target {
            Lookup::Live(shared) => {
                let mut view = shared.lock();
                let chunk = view.output.read(self.offset, self.max_bytes);
                // Arm the demand under the output lock. A publication then
                // either precedes this sample or wakes this exact demand.
                if chunk.base == self.offset && chunk.bytes.is_empty() && view.end.is_none()
                    && let Some(wake) = wake
                {
                    view.stream_waiters.insert(self.id.clone(), wake.clone());
                } else {
                    view.stream_waiters.remove(&self.id);
                }
                (chunk, view.end)
            }
            Lookup::Archived(record) => {
                let chunk = record.archive.read(self.offset, self.max_bytes, record.next)
                    .map_err(|_| not_found())?;
                (chunk, Some(record.result))
            }
        };
        Ok(self.event(chunk, end))
    }

    fn event(&mut self, chunk: Chunk, end: Option<End>) -> Option<Value> {
        let seq = (self.seq + 1).to_string();
        let id = &self.id;
        let event = if self.offset < chunk.base {
            self.offset = chunk.base;
            json!({"stream_id":id,"seq":seq,"kind":"gap","base_offset":chunk.base,"next_offset":chunk.base})
        } else if !chunk.bytes.is_empty() {
            self.offset = chunk.next();
            json!({"stream_id":id,"seq":seq,"kind":"data","base_offset":chunk.base,
                "next_offset":self.offset,"data_b64":STANDARD.encode(chunk.bytes)})
        } else {
            let end = end?;
            json!({"stream_id":id,"seq":seq,"kind":"end","state":end.state.label(),"exit_code":end.code})
        };
        self.seq += 1;
        Some(event)
    }
}

impl Drop for Cursor {
    fn drop(&mut self) {
        if let Lookup::Live(shared) = &self.target {
            shared.lock().stream_waiters.remove(&self.id);
        }
    }
}

fn unavailable() -> Fault {
    Fault::rejected("DEVICE_UNAVAILABLE", "Process observation identity is unavailable")
}
