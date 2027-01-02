//! One internal-format `background_process` delivery carrying the wake flag,
//! for the shared three-provider contract that a Run started by a machine
//! delivery (D-07) reads and intakes before any product input has declared a
//! configuration. Its source key, request id and origin come from the
//! producer's own message type (`InternalInboxMessage::background_process`),
//! written the way `internal_inbox::put` stores a row: empty configuration and
//! principal, the serialized origin, and the internal format (1).

use anywhere_engine_store::store::{
    BackgroundProcessNotice, BackgroundProcessOutcome, BackgroundProcessTiming,
    InternalInboxMessage,
};

pub const TITLE: &str = "Normal completion";
pub const BODY: &str = "device message";

pub struct MachineDelivery {
    pub source_key: String,
    pub origin: String,
}

impl MachineDelivery {
    /// A completed process notice for `call_id`, carrying the wake flag.
    pub fn completed(call_id: &str) -> Self {
        let message = InternalInboxMessage::background_process(BackgroundProcessNotice {
            process_id: "synthetic-process",
            device_id: "actual-device",
            call_id,
            outcome: BackgroundProcessOutcome::Completed,
            title: TITLE,
            body: BODY,
            wake: true,
            timing: BackgroundProcessTiming {
                started_at: Some(3.0),
                finished_at: Some(4.0),
                duration_ms: Some(1234.0),
            },
            runtime_ended: None,
        })
        .unwrap();
        let origin = serde_json::to_value(message.origin()).unwrap();
        Self {
            source_key: message.source_key().to_owned(),
            origin: origin.to_string(),
        }
    }
}
