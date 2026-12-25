use anywhere_engine_store::store::{
    ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground, CreationBackground,
    LeaseStore, MAX_USER_IMAGE_BYTES, MAX_USER_IMAGE_COUNT, MAX_USER_IMAGE_TOTAL_BYTES,
    MessageAdmission, NewSession, NormalizedImage, PreparedUserMessage, ReceiptVersions,
    RunIntakeStore, ScheduledAdmission, ScheduledAdmissionStore, SessionAdmission, StoreError,
    observe::{DebugJournalStore, JournalWindow, ObserveAuthorization, ObserveStore, ObserveTarget},
};
use rusqlite::Connection;
use serde_json::json;
#[cfg(feature = "database-contract-tests")]
use sqlx_core::raw_sql::raw_sql;
#[cfg(feature = "database-contract-tests")]
use sqlx_mysql::MySqlConnection;
#[cfg(feature = "database-contract-tests")]
use sqlx_postgres::PgConnection;

use super::PRODUCT;

pub(super) enum Fixture {
    Sqlite(Connection),
    #[cfg(feature = "database-contract-tests")]
    Postgres(PgConnection),
    #[cfg(feature = "database-contract-tests")]
    Mysql(MySqlConnection),
}

impl Fixture {
    async fn fail_projection(&mut self, fail: bool) {
        match self {
            Self::Sqlite(connection) => connection
                .execute_batch(if fail {
                    "CREATE TRIGGER fail_image_projection BEFORE UPDATE OF inbox_rev ON view_agent
                     BEGIN SELECT RAISE(ABORT, 'injected projection failure'); END;"
                } else {
                    "DROP TRIGGER fail_image_projection"
                })
                .unwrap(),
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(connection) => {
                raw_sql(if fail {
                    "CREATE FUNCTION fail_image_projection() RETURNS trigger LANGUAGE plpgsql AS $$
                     BEGIN RAISE EXCEPTION 'injected projection failure'; END;
                     $$;
                     CREATE TRIGGER fail_image_projection BEFORE UPDATE OF inbox_rev ON view_agent
                     FOR EACH ROW EXECUTE FUNCTION fail_image_projection();"
                } else {
                    "DROP TRIGGER fail_image_projection ON view_agent"
                })
                .execute(connection)
                .await
                .unwrap();
            }
            #[cfg(feature = "database-contract-tests")]
            Self::Mysql(connection) => {
                raw_sql(if fail {
                    "CREATE TRIGGER fail_image_projection BEFORE UPDATE ON view_agent
                     FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'injected projection failure'"
                } else {
                    "DROP TRIGGER fail_image_projection"
                })
                .execute(connection)
                .await
                .unwrap();
            }
        }
    }
}

pub(super) async fn image_contract<S>(first: &S, second: &S, mut fixture: Fixture)
where
    S: CreateSessionWithBackground
        + ArchiveStore
        + ScheduledAdmissionStore
        + RunIntakeStore
        + LeaseStore
        + ObserveStore + DebugJournalStore,
{
    let SessionAdmission::Created(session_id) = first
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "contract-image-session",
                main_agent_id: "m",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("the image fixture must create its own session");
    };
    let target = ObserveTarget {
        session_id: &session_id,
        agent_id: "m",
    };
    // A complete next-generation declaration: the policy names the one
    // catalogue entry.
    let config = json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    });
    let request = PreparedUserMessage {
        product: PRODUCT,
        session_id: &session_id,
        // The public entry addresses the session; the main agent is located
        // inside the write transaction.
        agent_id: "",
        request_id: "Image-Request",
        body: "test image attachments",
        title: None,
        config: config.as_object().unwrap(),
        metadata: None,
    };
    let images = vec![
        fixture_image(0, "image/png", "png", MAX_USER_IMAGE_BYTES, Some(20)),
        fixture_image(1, "image/gif", "gif", MAX_USER_IMAGE_BYTES, None),
        fixture_image(
            2,
            "image/jpeg",
            "jpg",
            MAX_USER_IMAGE_TOTAL_BYTES - MAX_USER_IMAGE_BYTES * 2,
            None,
        ),
    ];

    let mut too_large = images.clone();
    too_large[0].size += 1;
    let mut too_much = images.clone();
    too_much[2].size += 1;
    let too_many: Vec<_> = (0..=MAX_USER_IMAGE_COUNT)
        .map(|index| fixture_image(index, "image/webp", "webp", 1, None))
        .collect();
    let bad_mime = [fixture_image(0, "image/svg+xml", "svg", 1, None)];
    for invalid in [&too_large[..], &too_much, &too_many, &bad_mime] {
        assert!(matches!(
            first
                .submit_pending_message_with_images(request, invalid)
                .await,
            Err(StoreError::InvalidIdentity)
        ));
    }
    fixture.fail_projection(true).await;
    let failure = first.submit_pending_message_with_images(request, &images).await;
    fixture.fail_projection(false).await;
    assert!(matches!(failure, Err(StoreError::Backend(_))), "{failure:?}");
    assert!(
        second
            .timeline_changes(ObserveAuthorization::Request(PRODUCT), target, None)
            .await
            .unwrap()
            .inbox
            .items
            .is_empty()
    );

    let (left, right) = tokio::join!(
        first.submit_pending_message_with_images(request, &images),
        second.submit_pending_message_with_images(request, &images)
    );
    let (delivered, repeated) = match (left.unwrap(), right.unwrap()) {
        (
            (agent, left @ ScheduledAdmission { admission: MessageAdmission::Delivered(_), .. }),
            (_, right),
        )
        | (
            (_, right),
            (agent, left @ ScheduledAdmission { admission: MessageAdmission::Delivered(_), .. }),
        ) => {
            assert_eq!(agent, "m", "the located main agent is returned with the delivery");
            (left, right)
        }
        other => panic!("one image delivery and one retry expected, got {other:?}"),
    };
    let MessageAdmission::Delivered(receipt) = delivered.admission else {
        unreachable!();
    };
    assert_eq!(delivered.wake.unwrap().agent_id, "m");
    assert_eq!(delivered.projection, Some(ReceiptVersions { previous: 1, committed: 2 }));
    assert_eq!(
        repeated,
        ScheduledAdmission {
            admission: MessageAdmission::AlreadyDelivered(receipt),
            wake: None,
            projection: None,
        }
    );
    let pending = second
        .timeline_changes(ObserveAuthorization::Request(PRODUCT), target, None)
        .await
        .unwrap();
    assert_eq!(pending.inbox.rev, 2);
    assert_eq!(pending.inbox.items.len(), 1);
    assert_eq!(pending.inbox.items[0].attachments, images);
    assert_eq!(pending.inbox.items[0].received_at, Some(receipt.received_at));

    let mut changed = images.clone();
    // Same size and MIME, different materialized identity and path casing.
    changed[0].path.make_ascii_uppercase();
    let mut reordered = images.clone();
    reordered.swap(0, 1);
    // The request number is already queued with `images`. The same number
    // naming other references -- a changed identity, another order, fewer, or
    // none at all -- answers with the queued input's receipt, and the queued
    // input keeps exactly the references it was admitted with.
    let others = [&changed[..], &reordered, &images[..1], &[]];
    assert_keeps_first(first, request, &others, receipt).await;

    let archive_target = ArchiveTarget { product: PRODUCT, session_id: &session_id };
    first
        .archive_current(ArchiveSession {
            target: archive_target,
            close_active: true,
            retention_seconds: 300.0,
            holder: "image-node",
        }, "archive-image-admission")
        .await
        .unwrap();
    second.restore_current(archive_target, "restore-image-admission").await.unwrap();
    // The archived and restored input is still the queued one: the request
    // number still answers with its own receipt and writes nothing.
    assert_eq!(
        first.submit_pending_message_with_images(request, &images).await.unwrap().1,
        ScheduledAdmission {
            admission: MessageAdmission::AlreadyDelivered(receipt),
            wake: None,
            projection: None,
        },
    );

    let token = second
        .acquire_lease(&session_id, "m", "image-node")
        .await
        .unwrap()
        .unwrap()
        .token;
    assert!(
        second.open_run(&session_id, "m", "image-run", &token).await.unwrap().is_none(),
        "restored input must wait for a fresh request"
    );
    let trigger = PreparedUserMessage { request_id: "image-wake", body: "Continue", ..request };
    let (_, accepted) = first.submit_pending_message(trigger).await.unwrap();
    assert!(matches!(accepted.admission, MessageAdmission::Delivered(_)));
    let token = second
        .acquire_lease(&session_id, "m", "image-node")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = second
        .open_run(&session_id, "m", "image-run", &token)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(opened.snapshot.context.len(), 2);
    let message = &opened.snapshot.context[0];
    assert_eq!(message["content"], request.body);
    assert_eq!(message["timestamp"], json!(receipt.received_at));
    let mut expected = json!(images);
    for row in expected.as_array_mut().unwrap() {
        row["uri"] = json!(format!("file://test-device{}", row["path"].as_str().unwrap()));
    }
    assert_eq!(message["attachments"], expected);
    assert!(message["attachments"][0].get("data").is_none());

    let journal = first
        .journal(PRODUCT, target, JournalWindow { limit: 10, before_seq: None })
        .await
        .unwrap()
        .into_json(&session_id, "m");
    let inputs: Vec<_> = journal["items"].as_array().unwrap().iter()
        .filter(|row| row["type"] == "input.received")
        .collect();
    assert_eq!(inputs.len(), 2);
    // The product reads the input by its request number; the source key is the
    // engine's own stable identity for it, in the product-input namespace.
    let image_input = inputs
        .iter()
        .find(|row| row["source_key"].as_str().is_some_and(|key| key.starts_with("product-input:")))
        .expect("the image input is a product input");
    assert_eq!(image_input["source_key"].as_str().map(|key| key.len()), Some("product-input:".len() + 32));
    // The input has been read. Its request number is free again: the same
    // request is a NEW input, with a new inbox position and its own receipt.
    let (_, read_again) = first.submit_pending_message_with_images(request, &images).await.unwrap();
    let MessageAdmission::Delivered(again) = read_again.admission else {
        panic!("a request number whose input was read admits a new input, got {:?}", read_again.admission);
    };
    assert!(
        again.arrival > receipt.arrival,
        "the new input takes a later inbox position: {} > {}",
        again.arrival, receipt.arrival
    );
    assert!(read_again.projection.is_some(), "a new delivery advances the documents");
    // The original fact and the time it first arrived are untouched.
    assert_eq!(message["timestamp"], json!(receipt.received_at));
    assert_eq!(inputs.len(), 2);
    // The request number is queued again, now with this new input: other
    // references under the same number answer with ITS receipt.
    assert_keeps_first(second, request, &others, again).await;

    // A case-only source key change is a new request. Exactly ten references are legal.
    let new_request = PreparedUserMessage { request_id: "image-request", ..request };
    assert!(matches!(
        second.submit_pending_message_with_images(new_request, &too_many[..MAX_USER_IMAGE_COUNT])
            .await.unwrap().1.admission,
        MessageAdmission::Delivered(_)
    ));
}

fn fixture_image(
    index: usize,
    mime_type: &str,
    extension: &str,
    size: u64,
    tokens_estimated: Option<u64>,
) -> NormalizedImage {
    NormalizedImage {
        device_id: "test-device".into(),
        path: format!("/fixture/media/{index:0>64x}.{extension}"),
        mime_type: mime_type.into(),
        filename: format!("user-image-{index}.{extension}"),
        size,
        tokens_estimated,
    }
}

/// The request number is queued with one input, whose receipt is `queued`.
/// The same number naming other references answers with that receipt every
/// time, writes nothing, wakes nobody, and leaves the queued references
/// exactly as admitted.
async fn assert_keeps_first(
    store: &impl ScheduledAdmissionStore,
    request: PreparedUserMessage<'_>,
    others: &[&[NormalizedImage]],
    queued: anywhere_engine_store::store::InboxReceipt,
) {
    let expected = ScheduledAdmission {
        admission: MessageAdmission::AlreadyDelivered(queued),
        wake: None,
        projection: None,
    };
    for images in others {
        assert_eq!(
            &store.submit_pending_message_with_images(request, images).await.unwrap().1,
            &expected,
            "a queued request number keeps its first input for {:?}",
            images
        );
    }
    assert_eq!(&store.submit_pending_message(request).await.unwrap().1, &expected);
}
