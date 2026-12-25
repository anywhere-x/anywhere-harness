use anywhere_engine_store::store::{
    ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground, CreationBackground, NewSession,
    ProductSource, SessionAdmission, StoreError,
    observe::{
        ObservationSource, ObservationWatermark, ObserveAuthorization, ObserveError, ObserveStore,
        ObserveTarget,
    },
};

pub async fn assert_reset_snapshot(
    reader: &impl ObserveStore,
    auth: ObserveAuthorization<'_>,
    target: ObserveTarget<'_>,
    expected: ObservationWatermark,
) {
    let watermark = reader
        .observation_watermark_with_reset(auth, target)
        .await
        .unwrap();
    assert_eq!(watermark, expected);
    let snapshot = reader.timeline_changes(auth, target, None).await.unwrap();
    assert_eq!(snapshot.rev, expected.revision);
    assert_eq!(snapshot.timeline_reset_rev, expected.timeline_reset_rev);
    assert!(snapshot.into_docs_json().get("timeline_reset_rev").is_none());
}

pub async fn assert_archive_boundary(
    writer: &(impl CreateSessionWithBackground + ArchiveStore),
    reader: &impl ObserveStore,
    owner: ProductSource<'_>,
    other: ProductSource<'_>,
) {
    let SessionAdmission::Created(session_id) = writer
        .create_session_current(
            NewSession {
                product: owner,
                request_id: "watermark-archive-boundary",
                main_agent_id: "watermark-main",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a fresh observation fixture");
    };
    let target = ObserveTarget {
        session_id: &session_id,
        agent_id: "watermark-main",
    };
    let expired = ProductSource {
        expires_at: 0.0,
        ..owner
    };
    let established =
        ObserveAuthorization::Established(ObservationSource::from_authenticated(expired));
    let opened_rev = reader
        .observation_watermark(established, target)
        .await
        .unwrap();
    assert_reset_snapshot(
        reader,
        established,
        target,
        ObservationWatermark {
            revision: opened_rev,
            timeline_reset_rev: 0,
        },
    )
    .await;
    assert!(matches!(
        reader
            .observation_watermark(ObserveAuthorization::Request(other), target)
            .await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));
    for agent_id in [target.agent_id, "missing-agent"] {
        assert!(matches!(
            reader
                .observation_watermark(
                    ObserveAuthorization::Request(expired),
                    ObserveTarget { agent_id, ..target },
                )
                .await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
    }
    let archive_target = ArchiveTarget {
        product: owner,
        session_id: &session_id,
    };
    let archive = ArchiveSession {
        target: archive_target,
        retention_seconds: 300.0,
        close_active: false,
        holder: "watermark-fixture",
    };
    writer.archive_current(archive, "archive-watermark").await.unwrap();
    assert!(matches!(
        reader.observation_watermark(established, target).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));
    writer.restore_current(archive_target, "restore-watermark").await.unwrap();
    let restored_rev = reader
        .observation_watermark(established, target)
        .await
        .unwrap();
    assert!(restored_rev > opened_rev);
    writer.archive_current(archive, "rearchive-watermark").await.unwrap();
    writer.delete_current(archive_target, true).await.unwrap();
    assert!(matches!(
        reader.observation_watermark(established, target).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));
}
