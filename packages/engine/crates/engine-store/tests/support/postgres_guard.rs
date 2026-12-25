use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anywhere_engine_store::store::{
    LeaseStore, ReplayReceipt, RunCommitOutcome, RunCommitStore, RunIntakeStore,
    RunWriteGuard, StoreError,
};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_scalar::query_scalar,
};
use sqlx_postgres::PgConnection;
use tokio::time::{sleep, timeout};

use super::{AGENT, RUN, count, isolated, load, model_batch, request, version};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_guard_cancels_new_facts_after_the_database_locks() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        load(&fixture.peer, session, "first").await;
        let lease = fixture
            .worker
            .acquire_lease(session, AGENT, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;

        let worker = fixture.worker.clone();
        let (id, credential) = (session.clone(), lease.clone());
        let cancelled = cancel_during_lock_wait(
            &mut fixture.inspect,
            &fixture.worker_name,
            "SELECT 1 FROM inbox FOR UPDATE",
            move |guard| async move {
                worker
                    .open_run_guarded(&id, AGENT, RUN, &credential, guard)
                    .await
            },
        )
        .await;
        assert!(matches!(cancelled, Err(StoreError::WriteCancelled)));
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM journal").await,
            1
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM inbox_receipt").await,
            1
        );
        fixture
            .worker
            .open_run(session, AGENT, RUN, &lease)
            .await
            .unwrap()
            .unwrap();

        load(&fixture.peer, session, "second").await;
        let worker = fixture.worker.clone();
        let (id, credential) = (session.clone(), lease.clone());
        let cancelled = cancel_during_lock_wait(
            &mut fixture.inspect,
            &fixture.worker_name,
            "SELECT 1 FROM inbox FOR UPDATE",
            move |guard| async move {
                worker
                    .intake_step_guarded(&id, AGENT, RUN, &credential, guard)
                    .await
            },
        )
        .await;
        assert!(matches!(cancelled, Err(StoreError::WriteCancelled)));
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM journal").await,
            3
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM inbox_receipt").await,
            1
        );
        let consumed = fixture
            .worker
            .intake_step(session, AGENT, RUN, &lease)
            .await
            .unwrap();
        let before_model = consumed.version;
        assert_eq!(consumed.messages[0]["content"], "second");

        let worker = fixture.worker.clone();
        let (id, credential) = (session.clone(), lease.clone());
        let cancelled = cancel_during_lock_wait(
            &mut fixture.inspect,
            &fixture.worker_name,
            "SELECT 1 FROM lease FOR UPDATE",
            move |guard| async move {
                worker
                    .commit_run_guarded(
                        request(&id, &credential, before_model, &model_batch()),
                        guard,
                    )
                    .await
            },
        )
        .await;
        assert!(matches!(cancelled, Err(StoreError::WriteCancelled)));
        assert_eq!(
            count(
                &mut fixture.inspect,
                "SELECT count(*) FROM journal WHERE type = 'step.started'"
            )
            .await,
            0
        );
        let batch = model_batch();
        let model = request(session, &lease, before_model, &batch);
        assert_eq!(
            fixture.worker.confirm_run_commit(model).await.unwrap(),
            None
        );
        let saved = version(fixture.worker.commit_run(model).await.unwrap());
        assert_eq!(
            fixture
                .peer
                .confirm_run_commit(model)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(saved)
        );
        let guard = RunWriteGuard::new(|| Err(StoreError::WriteCancelled));
        let RunCommitOutcome::AlreadyCommitted {
            receipt: ReplayReceipt {
                version: replayed, ..
            },
        } = fixture.peer.commit_run_guarded(model, guard).await.unwrap()
        else {
            panic!("the same batch replays exactly")
        };
        assert_eq!(replayed, saved);
    })
    .await;
}

async fn cancel_during_lock_wait<T, F>(
    observer: &mut PgConnection,
    worker_name: &str,
    lock_sql: &str,
    operation: impl FnOnce(RunWriteGuard) -> F,
) -> Result<T, StoreError>
where
    T: Send + 'static,
    F: Future<Output = Result<T, StoreError>> + Send + 'static,
{
    let checks = Arc::new(AtomicUsize::new(0));
    let cancelled = Arc::new(AtomicBool::new(false));
    let guard = RunWriteGuard::new({
        let checks = checks.clone();
        let cancelled = cancelled.clone();
        move || {
            checks.fetch_add(1, Ordering::Relaxed);
            if cancelled.load(Ordering::SeqCst) {
                Err(StoreError::WriteCancelled)
            } else {
                Ok(())
            }
        }
    });
    let mut lock = observer.begin().await.unwrap();
    query(lock_sql).fetch_one(&mut *lock).await.unwrap();
    let waiting = tokio::spawn(operation(guard));
    timeout(Duration::from_secs(5), async {
        loop {
            query("SELECT pg_catalog.pg_stat_clear_snapshot()")
                .execute(&mut *lock)
                .await
                .unwrap();
            let blocked: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
                     WHERE application_name = $1 AND wait_event_type = 'Lock')",
            )
            .bind(worker_name)
            .fetch_one(&mut *lock)
            .await
            .unwrap();
            if blocked {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("run writer must wait for the database row lock");
    assert_eq!(checks.load(Ordering::Relaxed), 0);
    cancelled.store(true, Ordering::SeqCst);
    lock.commit().await.unwrap();
    let outcome = waiting.await.unwrap();
    assert_eq!(checks.load(Ordering::Relaxed), 1);
    outcome
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_classifies_sqlstate_and_commit_stage_without_replaying() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        load(&fixture.peer, session, "first").await;
        let lease = fixture
            .worker
            .acquire_lease(session, AGENT, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = fixture
            .worker
            .open_run(session, AGENT, RUN, &lease)
            .await
            .unwrap()
            .unwrap();
        let before = opened.snapshot.version;
        let rows = model_batch();
        let commit = request(session, &lease, before, &rows);
        fixture
            .inspect
            .execute(
                "CREATE FUNCTION fail_run() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN RAISE EXCEPTION 'fixture fault' USING ERRCODE = TG_ARGV[0]; END $$;
             CREATE TRIGGER fail_model BEFORE INSERT ON journal FOR EACH ROW
             WHEN (NEW.type = 'model.call') EXECUTE FUNCTION fail_run('40001');",
            )
            .await
            .unwrap();
        assert!(matches!(
            fixture.worker.commit_run(commit).await,
            Err(StoreError::Retryable(_))
        ));
        assert_eq!(fixture.peer.confirm_run_commit(commit).await.unwrap(), None);
        fixture
            .inspect
            .execute(
                "DROP TRIGGER fail_model ON journal;
             CREATE CONSTRAINT TRIGGER fail_commit AFTER INSERT ON journal
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
             WHEN (NEW.type = 'model.call') EXECUTE FUNCTION fail_run('40003');",
            )
            .await
            .unwrap();
        assert!(matches!(
            fixture.worker.commit_run(commit).await,
            Err(StoreError::CommitUnknown(_))
        ));
        assert_eq!(fixture.peer.confirm_run_commit(commit).await.unwrap(), None);
        assert_eq!(
            count(
                &mut fixture.inspect,
                "SELECT count(*) FROM journal WHERE type = 'step.started'"
            )
            .await,
            0
        );
        fixture
            .inspect
            .execute("DROP TRIGGER fail_commit ON journal")
            .await
            .unwrap();
        let saved = version(fixture.worker.commit_run(commit).await.unwrap());
        assert_eq!(
            fixture
                .peer
                .confirm_run_commit(commit)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(saved)
        );
    })
    .await;
}
