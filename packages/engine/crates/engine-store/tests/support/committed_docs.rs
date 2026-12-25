use anywhere_engine_store::store::{
    StoreError,
    observe::{
        ObserveAuthorization, ObserveError, ObserveStore, ObserveTarget, RevisionFloor,
        docs::{CommittedDocsStore, DocsBatch, DocsCoverage, DocsDelivery, DocsScope},
    },
};
use serde_json::Value;

pub async fn assert_public_projection(
    store: &(impl ObserveStore + CommittedDocsStore),
    auth: ObserveAuthorization<'_>,
    target: ObserveTarget<'_>,
    owner: &str,
    from_rev: i64,
    min_committed_rev: i64,
    private_marker: &str,
) -> Value {
    let observed_rev = store.observation_watermark(auth, target).await.unwrap();
    let scope = DocsScope::new(target, owner);
    let batch = store
        .committed_docs(owner, target, from_rev, min_committed_rev)
        .await
        .unwrap();
    assert_eq!(batch.scope(), &scope);
    assert_eq!(batch.coverage(), DocsCoverage { from_rev, to_rev: observed_rev });
    let wire = batch.encode().unwrap();
    assert!(!std::str::from_utf8(&wire).unwrap().contains(private_marker));
    let decoded = DocsBatch::decode(&wire).unwrap();
    let DocsDelivery::Send(frame) = decoded
        .delivery_after(&scope, from_rev, observed_rev)
        .unwrap()
    else {
        panic!("the connection should be able to consume the published interval");
    };
    let frame = frame.to_json();
    let expected = store
        .timeline_changes(auth, target, Some(RevisionFloor::After(from_rev)))
        .await
        .unwrap()
        .into_docs_json();
    for key in ["agent_id", "rev", "timeline"] {
        assert_eq!(frame.get(key), expected.get(key));
    }
    for key in ["agent", "inbox"] {
        let document = &expected[key];
        if document["rev"].as_i64().unwrap() > from_rev {
            assert_eq!(&frame[key], document);
        } else {
            assert!(frame.get(key).is_none());
        }
    }
    assert!(frame.get("live").is_none());
    assert!(frame.get("scope").is_none());
    assert!(matches!(
        store.committed_docs(owner, target, from_rev, observed_rev + 1).await,
        Err(ObserveError::Store(StoreError::InconsistentState))
    ));
    frame
}
