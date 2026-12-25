//! Redis transport for the Store's complete committed document batch.

use anywhere_engine_store::store::observe::docs::DocsBatch;

use crate::message_bus::{BusError, PublishOutcome, RETAINED_OBSERVATIONS, Target};

use super::{Channel, Keys, MAX_RETAINED_BYTES, RedisObservation, nonce};

impl RedisObservation {
    pub(super) async fn publish_docs_batch(
        &self,
        target: Target<'_>,
        batch: &DocsBatch,
    ) -> Result<PublishOutcome, BusError> {
        let scope = batch.scope();
        if !target.matches_docs(scope) {
            return Ok(PublishOutcome::Dropped);
        }
        let bytes = match batch.encode() {
            Ok(bytes) => bytes,
            Err(_) => return Ok(PublishOutcome::Dropped),
        };
        let keys = Keys::new(&self.0.scope, target)?;
        let mut command = keys.request("docs_batch");
        command
            .arg(batch.coverage().to_rev)
            .arg(nonce())
            .arg(RETAINED_OBSERVATIONS)
            .arg(MAX_RETAINED_BYTES)
            .arg(bytes.as_slice());
        self.publication_result(Channel::Docs, self.execute(command).await)
    }
}

pub(super) fn decode_batch(revision: i64, payload: &str) -> Option<DocsBatch> {
    let batch = DocsBatch::decode(payload.as_bytes()).ok()?;
    (batch.coverage().to_rev == revision).then_some(batch)
}
