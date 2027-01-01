// @scenario compact-submission-burst@06a09ed92b220ebd
// @proves N-14

use std::{
    future::{Future, poll_fn},
    num::NonZeroU16,
    pin::{Pin, pin},
    sync::{Arc, mpsc},
    task::Poll,
    time::Duration,
};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{CreateSessionWithBackground, CreationBackground, ScheduledAdmissionStore},
};
use http_body_util::BodyExt;
use hyper::StatusCode;
use rusqlite::Connection;
use serde_json::{Value, json};
use tokio::{
    sync::{Semaphore, oneshot, watch},
    task::JoinHandle,
    time::{Instant, timeout},
};

use super::{SecretPreparation, SessionError};
use anywhere_engine_store::store::{
    MessageAdmission, NewSession, PreparedUserMessage, ProductSource, SessionAdmission,
};

const COMPACT: usize = 64 * 1024;
const LARGE: usize = COMPACT + 1;
const WATCHDOG: Duration = Duration::from_secs(30);
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "secret-preparation-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

struct Occupied {
    release: mpsc::Sender<()>,
    request: JoinHandle<Result<(), SessionError>>,
}

async fn occupy(
    preparation: &Arc<SecretPreparation>,
    active: &Arc<Semaphore>,
    stopping: &watch::Receiver<bool>,
) -> Vec<Occupied> {
    let mut occupied = Vec::new();
    for _ in 0..8 {
        let preparation = preparation.clone();
        let active = active.clone();
        let stopping = stopping.clone();
        let (started, running) = oneshot::channel();
        let (release, finished) = mpsc::channel();
        let request = tokio::spawn(async move {
            preparation
                .run(&active, &stopping, LARGE, move || {
                    started.send(()).unwrap();
                    let _ = finished.recv();
                    Ok(())
                })
                .await
        });
        occupied.push(Occupied { release, request });
        timeout(WATCHDOG, running).await.unwrap().unwrap();
    }
    occupied
}

async fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

fn observed_work() -> (oneshot::Receiver<()>, impl FnOnce() -> Result<(), SessionError>) {
    let (started, running) = oneshot::channel();
    (running, move || {
        started.send(()).unwrap();
        Ok(())
    })
}

async fn assert_unavailable(result: Result<(), SessionError>, mut running: oneshot::Receiver<()>) {
    assert_eq!(running.try_recv(), Err(oneshot::error::TryRecvError::Closed));
    let response = result.unwrap_err().into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    // A saturated, closing or expired preparation slot is the Engine being
    // unavailable, never a Device to go and check (A11-MINOR-2).
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({
            "error": "ENGINE_UNAVAILABLE",
            "detail": "Session storage or execution is unavailable"
        }),
    );
}

#[tokio::test]
async fn ninth_message_waits_then_enters_durable_inbox() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("inbox.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(2).unwrap())
        .await
        .unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute(
        "INSERT INTO products (id,name,public_key_pem,created_at) VALUES (?1,?1,'fixture','fixture')",
        [PRODUCT.product_id],
    )
    .unwrap();
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "create",
                main_agent_id: "m",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("isolated fixture session")
    };
    let inbox_count = || {
        db.query_row(
            "SELECT count(*) FROM inbox WHERE session_id = ?1 AND request_id = 'ninth'",
            [&session],
            |row| row.get::<_, u32>(0),
        )
        .unwrap()
    };

    let (_stop, stopping) = watch::channel(false);
    let active = Arc::new(Semaphore::new(8));
    let preparation = Arc::new(SecretPreparation::new(256));
    let mut occupied = occupy(&preparation, &active, &stopping).await;
    let first = occupied.pop().unwrap();
    first.request.abort();
    assert!(first.request.await.unwrap_err().is_cancelled());

    let mut ninth = pin!(async {
        let config = preparation
            .run(&active, &stopping, LARGE, || Ok(json!({"label": "fixture"})))
            .await?;
        let result = store
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &session,
                agent_id: "m",
                request_id: "ninth",
                body: "hello",
                title: None,
                config: &pending_config(config.as_object().unwrap()),
                metadata: None,
            })
            .await?;
        Ok::<_, SessionError>(result.1.admission)
    });
    assert_eq!(active.available_permits(), 0);
    assert!(
        poll_once(ninth.as_mut()).await.is_pending(),
        "the ninth request must wait while all eight closures are active"
    );
    assert_eq!(inbox_count(), 0);
    first.release.send(()).unwrap();
    let receipt = timeout(WATCHDOG, ninth).await.unwrap().unwrap();
    assert!(matches!(receipt, MessageAdmission::Delivered(_)));
    assert_eq!(inbox_count(), 1);
}

#[tokio::test]
async fn shutdown_rejects_a_waiter_before_its_closure_can_start() {
    let (stop, stopping) = watch::channel(false);
    let active = Arc::new(Semaphore::new(8));
    let preparation = Arc::new(SecretPreparation::new(256));
    let occupied = occupy(&preparation, &active, &stopping).await;
    let (running, work) = observed_work();
    let mut ninth = pin!(preparation.run(&active, &stopping, LARGE, work));
    assert!(poll_once(ninth.as_mut()).await.is_pending());
    stop.send_replace(true);
    let Poll::Ready(result) = poll_once(ninth.as_mut()).await else {
        panic!("shutdown must wake the waiter without waiting for a running closure or the deadline")
    };
    assert_unavailable(result, running).await;
    assert_eq!(active.available_permits(), 0);
    for running in occupied {
        running.release.send(()).unwrap();
        running.request.await.unwrap().unwrap();
    }
    let (running, work) = observed_work();
    assert_unavailable(preparation.run(&active, &stopping, LARGE, work).await, running).await;
}

#[tokio::test]
async fn queue_bounds_the_burst_and_returns_a_cancelled_waiters_place() {
    let (_stop, stopping) = watch::channel(false);
    let active = Arc::new(Semaphore::new(8));
    let preparation = Arc::new(SecretPreparation::new(256));
    let _occupied = occupy(&preparation, &active, &stopping).await;
    let new_waiter = || Box::pin(preparation.run(&active, &stopping, LARGE, || Ok(())));
    let mut waiting = Vec::new();
    for _ in 0..128 {
        let mut waiter = new_waiter();
        assert!(poll_once(waiter.as_mut()).await.is_pending());
        waiting.push(waiter);
    }
    let (running, work) = observed_work();
    let mut overflow = pin!(preparation.run(&active, &stopping, LARGE, work));
    let Poll::Ready(result) = poll_once(overflow.as_mut()).await else {
        panic!("a full queue must reject immediately")
    };
    assert_unavailable(result, running).await;

    drop(waiting.pop().unwrap());
    let mut replacement = new_waiter();
    assert!(poll_once(replacement.as_mut()).await.is_pending());
}

// @proves EW-01
#[tokio::test]
async fn compact_submissions_can_wait_for_one_node_burst() {
    let (_stop, stopping) = watch::channel(false);
    let active = Arc::new(Semaphore::new(0));
    let preparation = SecretPreparation::new(256);
    let mut pending = Vec::new();
    for index in 0..256 {
        let mut waiter = Box::pin(preparation.run(&active, &stopping, COMPACT, || Ok(())));
        assert!(poll_once(waiter.as_mut()).await.is_pending(), "rejected waiter {index}");
        pending.push(waiter);
    }
    let (running, work) = observed_work();
    let mut overflow = pin!(preparation.run(&active, &stopping, COMPACT, work));
    let Poll::Ready(result) = poll_once(overflow.as_mut()).await else {
        panic!("overflow must be rejected before work starts")
    };
    assert_unavailable(result, running).await;
    drop(pending.pop().unwrap());
    let mut replacement = pin!(preparation.run(&active, &stopping, COMPACT, || Ok(())));
    assert!(poll_once(replacement.as_mut()).await.is_pending());
}

#[tokio::test]
async fn a_waiter_expires_without_starting_its_closure() {
    let (_stop, stopping) = watch::channel(false);
    let active = Arc::new(Semaphore::new(8));
    let preparation = Arc::new(SecretPreparation::new(256));
    let _occupied = occupy(&preparation, &active, &stopping).await;
    let (running, work) = observed_work();
    let started = Instant::now();
    let result = timeout(WATCHDOG, preparation.run(&active, &stopping, COMPACT, work))
        .await
        .expect("the acquisition deadline must end the wait without a released slot");
    assert!(started.elapsed() >= Duration::from_secs(2));
    assert_unavailable(result, running).await;
}

use pending_fixture_config::pending_config;

#[path = "../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
