//! Product archive operations (SK-07). The Store owns authorization and every mutation.

use anywhere_engine_runtime::run_state::RunIdentity;
use anywhere_engine_store::store::{
    ArchiveError, ArchiveSession, ArchiveStore, ArchiveTarget, ArchivedSession, StoreError,
};
use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
};
use serde::Deserialize;
use serde_json::json;

use crate::{
    AppState, engine_store::EngineStore, http::routes::json_response,
    maintenance::background_process::BackgroundProcessCancellation,
    message_bus::Hint,
};

#[derive(Clone, Copy)]
pub(crate) struct ArchivePolicy {
    pub(crate) retention_seconds: f64,
    pub(crate) allow_delete: bool,
}

pub(crate) async fn handle<S: EngineStore + ArchiveStore>(
    state: &AppState<S>,
    policy: ArchivePolicy,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    // errors.md (`ENGINE_UNAVAILABLE`): refused for a drain only after product
    // authentication, like every ordinary product route, so bad credentials still
    // hear UNAUTHORIZED and the refusal names the Engine, never the Device (N-12, N-15).
    let principal = match crate::http::routes::admit_product(&state.store, request.headers(), &state.shutdown).await {
        Ok(principal) => principal,
        Err(refusal) => return refusal,
    };
    let product = principal.product_source();
    let (parts, body) = request.into_parts();
    let bytes = match body.collect().await {
        Ok(body) => body.to_bytes(),
        Err(_) => return crate::sessions::create_error(
            StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid lifecycle request",
        ),
    };
    handle_current(state, policy, product, parts.uri.path(), &bytes).await
}

async fn handle_current(
    state: &AppState<impl EngineStore>,
    policy: ArchivePolicy,
    product: anywhere_engine_store::store::ProductSource<'_>,
    path: &str,
    bytes: &[u8],
) -> Response<Full<Bytes>> {
    use crate::sessions::create_error;

    let body = if path == "/sessions/archive" {
        serde_json::from_slice::<CurrentArchiveBody>(bytes)
            .map(|body| (body.session_id, body.request_id, body.close_active))
    } else {
        serde_json::from_slice::<LifecycleBody>(bytes)
            .map(|body| (body.session_id, body.request_id, false))
    };
    let Ok((session_id, request_id, close_active)) = body else {
        return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid lifecycle request");
    };
    if request_id.trim().is_empty() || request_id.contains('\0') {
        return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid request identifier");
    }
    let target = ArchiveTarget { product, session_id: &session_id };
    let result = match path {
        "/sessions/archive" => {
            let request = ArchiveSession {
                target,
                retention_seconds: policy.retention_seconds,
                close_active,
                holder: state.scheduler.holder(),
            };
            let committed = state.store.archive_current(request, &request_id).await;
            finish_archive(state, target, committed).map(|_| "archived")
        }
        "/sessions/restore" => state.store.restore_current(target, &request_id).await.map(|_| "restored"),
        "/sessions/delete" => state.store.delete_current(target, policy.allow_delete).await.map(|_| "deleted"),
        _ => unreachable!("current lifecycle route is checked by the caller"),
    };
    match result {
        Ok(status) => json_response(StatusCode::OK, &json!({
            "session_id": session_id, "request_id": request_id, "status": status,
        })),
        Err(ArchiveError::CurrentBlocked { activity, pending_block_count, queued_input_count }) =>
            json_response(StatusCode::BAD_REQUEST, &json!({
                "error": {
                    "code": "ARCHIVE_BLOCKED", "message": "The session still has work",
                    "details": {"activity": activity, "pending_block_count": pending_block_count,
                        "queued_input_count": queued_input_count}
                }
            })),
        Err(error) => {
            let (status, code, message) = match error {
                ArchiveError::SessionNotFound | ArchiveError::Store(StoreError::Forbidden) =>
                    (StatusCode::BAD_REQUEST, "SESSION_NOT_FOUND", "Session is unavailable"),
                ArchiveError::SessionNotArchived =>
                    (StatusCode::BAD_REQUEST, "SESSION_NOT_ARCHIVED", "Session has not been archived"),
                ArchiveError::DeleteDisabled =>
                    (StatusCode::FORBIDDEN, "ARCHIVE_DELETE_DISABLED", "Deployment forbids deleting archived content"),
                ArchiveError::Store(StoreError::RequestConflict) =>
                    (StatusCode::CONFLICT, "REQUEST_CONFLICT", "The archive request identifier already has different content"),
                ArchiveError::Store(StoreError::InvalidIdentity) | ArchiveError::InvalidRetention =>
                    (StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid lifecycle request"),
                ArchiveError::Store(StoreError::UnverifiedProduct) =>
                    (StatusCode::UNAUTHORIZED, "UNAUTHORIZED", "Product authorization is no longer current"),
                _ => (StatusCode::SERVICE_UNAVAILABLE, "ENGINE_UNAVAILABLE", "Archive storage is unavailable"),
            };
            create_error(status, code, message)
        }
    }
}

fn cancel_archived_process_waiters(
    cancellation: &BackgroundProcessCancellation,
    committed: Result<ArchivedSession, ArchiveError>,
) -> Result<ArchivedSession, ArchiveError> {
    let receipt = committed?;
    if !receipt.abandoned_processes.is_empty() {
        cancellation.cancel(&receipt.abandoned_processes);
    }
    Ok(receipt)
}

fn finish_archive(
    state: &AppState<impl EngineStore>,
    target: ArchiveTarget<'_>,
    committed: Result<ArchivedSession, ArchiveError>,
) -> Result<ArchivedSession, ArchiveError> {
    let mut receipt = cancel_archived_process_waiters(&state.background_process_cancellation, committed)?;
    state.publications.process_directory_changed(target.product.product_id, target.session_id, None);
    for stopped in receipt.stopped.drain(..) {
        let run = RunIdentity {
            product_id: target.product.product_id.to_owned(),
            session_id: target.session_id.to_owned(),
            agent_id: stopped.agent_id,
            run_id: stopped.run_id,
        };
        state.publications.hint(Hint::Stopped {
            product_id: run.product_id.clone(),
            session_id: run.session_id.clone(),
            agent_id: run.agent_id.clone(),
            run_id: Some(run.run_id.clone()),
            delivery_id: None,
        });
        state.retirements.request(run);
    }
    Ok(receipt)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CurrentArchiveBody {
    session_id: String,
    request_id: String,
    #[serde(default)]
    close_active: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LifecycleBody {
    session_id: String,
    request_id: String,
}

#[cfg(test)]
mod tests {
    use std::{future::pending, num::NonZeroU16, time::Duration};

    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::{
            CreateSessionWithBackground, CreationBackground, NewSession, ProductSource, SessionAdmission,
            background_process::{BackgroundProcess, BackgroundProcessKey, BackgroundProcessStore},
        },
    };
    use tokio::{sync::mpsc, time::timeout};

    use super::*;
    use crate::maintenance::background_process::{
        AuthenticatedDevice, BackgroundProcesses, ObservationUnavailable, Observe, ProcessDevice,
        ProcessReceipt, ProcessRequest, RpcSlot,
    };

    struct PendingDevice {
        started: mpsc::UnboundedSender<String>,
        cancelled: mpsc::UnboundedSender<String>,
    }

    struct InFlight(String, mpsc::UnboundedSender<String>);

    impl Drop for InFlight {
        fn drop(&mut self) {
            let _ = self.1.send(std::mem::take(&mut self.0));
        }
    }

    impl ProcessDevice for PendingDevice {
        async fn request(
            &self,
            registered: &BackgroundProcess,
            _binding: Option<&AuthenticatedDevice>,
            request: ProcessRequest,
            _slot: RpcSlot,
        ) -> Result<ProcessReceipt, ObservationUnavailable> {
            assert_eq!(request, ProcessRequest::Status);
            let call_id = registered.identity.call_id.clone();
            let _in_flight = InFlight(call_id.clone(), self.cancelled.clone());
            self.started.send(call_id).unwrap();
            pending().await
        }
    }

    // @proves AR-15 BP-05 BP-11
    #[tokio::test]
    async fn archive_cancels_only_the_committed_registration() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("archive-process.db");
        let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('product', 'fixture', 'fixture', '2026-01-01');",
        ).unwrap();
        let product = ProductSource {
            product_id: "product", product_auth_version: 1, product_key_version: 1, expires_at: f64::MAX,
        };
        let SessionAdmission::Created(session_id) = store.create_session_current(
            NewSession {
                product, request_id: "archive", main_agent_id: "main", metadata: None,
            },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("fixture must create a session") };
        db.execute(
            "INSERT INTO background_process (session_id, agent_id, process_id, call_id, device_id,
                 stable_device_id, runtime_instance_id, workspace_id, note, registered_at, product_id)
             VALUES (?1, 'main', 'proc', 'previous-call', 'device', 'stable', 'previous-runtime',
                     'workspace', 'fixture', 1.0, ?2)",
            [&session_id, product.product_id],
        ).unwrap();
        let key = BackgroundProcessKey {
            product_id: product.product_id.to_owned(),
            session_id: session_id.clone(), agent_id: "main".into(), process_id: "proc".into(),
        };
        let previous = store.background_process(&key).await.unwrap().unwrap();
        let (started, mut started_rx) = mpsc::unbounded_channel();
        let (cancelled, mut cancelled_rx) = mpsc::unbounded_channel();
        let manager = BackgroundProcesses::new(store.clone(), PendingDevice { started, cancelled }, |_, _| {});
        let cancellation = manager.cancellation();
        let budget = Duration::from_secs(3);
        assert_eq!(manager.observe(previous), Observe::Started);
        assert_eq!(timeout(budget, started_rx.recv()).await.unwrap().as_deref(), Some("previous-call"));

        db.execute(
            "UPDATE background_process SET call_id = 'current-call', runtime_instance_id = 'current-runtime'
             WHERE session_id = ?1 AND agent_id = 'main' AND process_id = 'proc'",
            [&session_id],
        ).unwrap();
        let current = store.background_process(&key).await.unwrap().unwrap();
        assert_eq!(manager.observe(current.clone()), Observe::Started);
        assert_eq!(timeout(budget, started_rx.recv()).await.unwrap().as_deref(), Some("current-call"));

        let request = ArchiveSession {
            target: ArchiveTarget { product, session_id: &session_id },
            retention_seconds: 120.0, close_active: true, holder: "archiver",
        };
        db.execute_batch(
            "CREATE TRIGGER refuse_pack BEFORE INSERT ON archive_block
             BEGIN SELECT RAISE(ABORT, 'fixture pack failure'); END;",
        ).unwrap();
        let committed = store.archive_current(request, "archive-processes").await;
        assert!(cancel_archived_process_waiters(&cancellation, committed).is_err());
        assert_eq!(store.background_process(&key).await.unwrap(), Some(current.clone()));
        assert_eq!(manager.observe(current.clone()), Observe::AlreadyObserving);
        assert!(cancelled_rx.try_recv().is_err());
        db.execute_batch("DROP TRIGGER refuse_pack").unwrap();

        let committed = store.archive_current(request, "archive-processes").await;
        let receipt = cancel_archived_process_waiters(&cancellation, committed).unwrap();
        assert_eq!(receipt.abandoned_processes, [current.identity]);
        assert!(store.background_process(&key).await.unwrap().is_none());
        assert_eq!(timeout(budget, cancelled_rx.recv()).await.unwrap().as_deref(), Some("current-call"));
        let committed = store.archive_current(request, "archive-processes").await;
        let retry = cancel_archived_process_waiters(&cancellation, committed).unwrap();
        assert!(retry.abandoned_processes.is_empty());
        assert!(cancelled_rx.try_recv().is_err());
        manager.close();
        timeout(budget, manager.drained()).await.unwrap();
        assert_eq!(cancelled_rx.try_recv().unwrap(), "previous-call");
    }

    #[test]
    fn archive_requires_strict_present_values() {
        let default = serde_json::from_str::<CurrentArchiveBody>(
            r#"{"session_id":"s","request_id":"archive-1"}"#,
        ).unwrap();
        assert!(!default.close_active);
        let requested = serde_json::from_str::<CurrentArchiveBody>(
            r#"{"session_id":"s","request_id":"archive-2","close_active":true}"#,
        ).unwrap();
        assert!(requested.close_active);
        for body in [
            r#"{"session_id":"s"}"#,
            r#"{"session_id":"s","request_id":"archive-1","close_active":null}"#,
            r#"{"session_id":"s","request_id":"archive-1","close_active":"true"}"#,
            r#"{"session_id":"s","request_id":"archive-1","retention_s":1}"#,
            r#"{"session_id":"s","request_id":"archive-1","agent_id":"child"}"#,
        ] {
            assert!(serde_json::from_str::<CurrentArchiveBody>(body).is_err());
        }
    }
}
