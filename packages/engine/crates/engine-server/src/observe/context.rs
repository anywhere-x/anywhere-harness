use std::io::{self, Write};

use anywhere_engine_runtime::context_projection::{self, ContextProjectionError, ProjectionTools, ToolOrigin};
use anywhere_engine_store::store::{
    ProductSource, StoreError,
    observe::{ObserveError, ObserveStore, ObserveTarget},
};
use hyper::body::Bytes;
use tokio::{sync::Semaphore, task::spawn_blocking};

const PROJECTION_SLOTS: usize = 4;
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
static PROJECTIONS: Semaphore = Semaphore::const_new(PROJECTION_SLOTS);

pub(super) async fn read(
    store: &impl ObserveStore,
    product: ProductSource<'_>,
    target: ObserveTarget<'_>,
) -> Result<Bytes, ObserveError> {
    let reservation = PROJECTIONS
        .try_acquire()
        .map_err(|_| StoreError::AtCapacity)?;
    // Context debugging is a diagnostic of what the model really receives: it
    // serves the captured entries and the exact native request as they are, not
    // their public copies. CF-30 redaction applies to the user-facing surfaces
    // (timeline, history, live deltas), never to this read.
    let snapshot = store.context_with_wire(product, target).await?;
    let (session_id, agent_id) = (target.session_id.to_owned(), target.agent_id.to_owned());
    spawn_blocking(move || {
        let _reservation = reservation;
        let projection = if let Some((definitions, builtin_count)) = super::usage::declarations(&snapshot) {
            let mut origins = vec![Some(ToolOrigin::Builtin); builtin_count];
            origins.resize(definitions.len(), Some(ToolOrigin::Mcp));
            let tools = ProjectionTools { definitions: &definitions, origins: &origins };
            context_projection::project(&snapshot, tools).map_err(|error| match error {
                ContextProjectionError::InvalidInput => ObserveError::Store(StoreError::InconsistentState),
                ContextProjectionError::TooLarge => ObserveError::ContextTooLarge,
            })?
        } else {
            None
        };
        let status = if projection.is_some() {
            "available"
        } else if snapshot.wire_unavailable() || snapshot.wire_source().is_some() {
            "projection_unavailable"
        } else {
            "no_effective_config"
        };
        let mut response = snapshot.into_json(&session_id, &agent_id, false);
        response["projection_status"] = status.into();
        if let Some(projection) = projection {
            response["system_messages"] = projection.system_messages;
            response["wire"] = projection.wire;
        }
        // Encode the whole success body under the same reservation. Send it only
        // when it fits, so a successful background export is always complete.
        let mut body = ResponseBuffer(Vec::with_capacity(4096));
        serde_json::to_writer(&mut body, &response).map_err(|error| {
            if error.is_io() {
                ObserveError::ContextTooLarge
            } else {
                ObserveError::Store(StoreError::InconsistentState)
            }
        })?;
        Ok(body.0.into())
    })
    .await
    .map_err(|_| ObserveError::Store(StoreError::ConnectionLost))?
}

struct ResponseBuffer(Vec<u8>);

impl Write for ResponseBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let len = self.0.len();
        if bytes.len() > MAX_RESPONSE_BYTES - len {
            return Err(io::Error::other("context JSON exceeds its response budget"));
        }
        let capacity = self.0.capacity();
        if len + bytes.len() > capacity {
            let next = (capacity * 2).max(len + bytes.len()).min(MAX_RESPONSE_BYTES);
            self.0.reserve_exact(next - len);
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
