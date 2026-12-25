// @proves AM-01 AM-02 AM-03 AM-05
// @scenario admin-management-auth-receipts@bb0a2b11b0f0f3d6

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{AdminLoginGate, AdminPasswordState, AdminProductOutcome, AdminStore, StoreError},
};

const PUBLIC_KEY: &str = "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n";

#[tokio::test]
async fn sqlite_admin_store_contract() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("admin.db");
    let store = SqliteProvider::open(&path, 4.try_into().unwrap())
        .await
        .unwrap();
    contract(&store, &store).await;
}

async fn contract(first: &impl AdminStore, second: &impl AdminStore) {
    assert!(first.admin_account().await.unwrap().is_none());
    let (a, b) = tokio::join!(
        first.admin_account_initialize("admin-first", "admin", "initial-first-verifier"),
        second.admin_account_initialize("admin-second", "admin", "initial-second-verifier"),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.id, b.id);
    assert_eq!(a.username, "admin");
    assert_eq!(a.password_hash, b.password_hash);
    assert_eq!(a.password_state, AdminPasswordState::Initial);
    assert_eq!(a.auth_version, 1);
    assert_eq!(b.auth_version, 1);

    first.admin_prelogin_create(&[1; 32], 300.0).await.unwrap();
    let (a_consumed, b_consumed) = tokio::join!(
        first.admin_prelogin_consume(&[1; 32]),
        second.admin_prelogin_consume(&[1; 32]),
    );
    assert_ne!(a_consumed.unwrap(), b_consumed.unwrap());
    first
        .admin_prelogin_create(&[2; 32], 0.000_000_001)
        .await
        .unwrap();
    assert!(!second.admin_prelogin_consume(&[2; 32]).await.unwrap());

    let (gate_a, gate_b) = tokio::join!(
        first.admin_login_begin(60.0, 1),
        second.admin_login_begin(60.0, 1)
    );
    let verified = match (gate_a.unwrap(), gate_b.unwrap()) {
        (AdminLoginGate::Allowed(account), AdminLoginGate::Limited)
        | (AdminLoginGate::Limited, AdminLoginGate::Allowed(account)) => account,
        _ => panic!("the login budget must be shared"),
    };
    let expires = first
        .admin_session_create(&[3; 32], &[4; 32], verified.auth_version, 30.0, 60.0)
        .await
        .unwrap();
    let view = second
        .admin_session_touch(&[3; 32], 40.0, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.csrf_digest, [4; 32]);
    assert_eq!(view.absolute_expires_at, expires);
    assert_eq!(view.auth_version, verified.auth_version);
    let (restored_a, restored_b) = tokio::join!(
        first.admin_session_touch(&[3; 32], 40.0, Some([9; 32])),
        second.admin_session_touch(&[3; 32], 40.0, Some([9; 32])),
    );
    for restored in [restored_a, restored_b] {
        let restored = restored.unwrap().unwrap();
        assert_eq!(restored.csrf_digest, [9; 32]);
        assert_eq!(restored.absolute_expires_at, expires);
        assert_eq!(restored.auth_version, verified.auth_version);
    }
    let restored = first.admin_session_touch(&[3; 32], 30.0, None).await.unwrap().unwrap();
    assert_eq!(restored.csrf_digest, [9; 32]);
    assert_eq!(restored.absolute_expires_at, expires);
    assert!(matches!(
        second.admin_login_begin(60.0, 1).await.unwrap(),
        AdminLoginGate::Allowed(_)
    ));

    // Two nodes both saw the same initial epoch. Only one verifier replacement
    // may commit; stale login and setup work must both lose their authority.
    let (r1, r2) = tokio::join!(
        first.admin_account_reset_initial("replacement-a", view.auth_version),
        second.admin_account_reset_initial("replacement-b", view.auth_version),
    );
    let (r1, r2) = (r1.unwrap(), r2.unwrap());
    assert_eq!(r1.auth_version, verified.auth_version + 1);
    assert_eq!(r2.auth_version, r1.auth_version);
    assert_eq!(r1.password_hash, r2.password_hash);
    assert!(
        second
            .admin_session_touch(&[3; 32], 30.0, Some([9; 32]))
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        second
            .admin_session_create(&[5; 32], &[6; 32], verified.auth_version, 30.0, 60.0)
            .await,
        Err(StoreError::Forbidden)
    ));
    assert!(matches!(
        second
            .admin_password_setup("stale-formal", view.auth_version)
            .await,
        Err(StoreError::Forbidden)
    ));

    second
        .admin_session_create(&[5; 32], &[6; 32], r1.auth_version, 30.0, 60.0)
        .await
        .unwrap();
    let (p1, p2) = tokio::join!(
        first.admin_password_setup("formal-a", r1.auth_version),
        second.admin_password_setup("formal-b", r1.auth_version),
    );
    let formal = match (p1, p2) {
        (Ok(account), Err(StoreError::Forbidden)) | (Err(StoreError::Forbidden), Ok(account)) => {
            account
        }
        _ => panic!("exactly one formal setup must commit"),
    };
    assert_eq!(formal.id, verified.id);
    assert_eq!(formal.password_state, AdminPasswordState::Formal);
    assert_eq!(formal.auth_version, r1.auth_version + 1);
    assert!(
        first
            .admin_session_touch(&[5; 32], 30.0, None)
            .await
            .unwrap()
            .is_none()
    );
    let unchanged = second
        .admin_account_reset_initial("must-not-replace-formal", formal.auth_version)
        .await
        .unwrap();
    assert_eq!(unchanged.auth_version, formal.auth_version);
    assert_eq!(unchanged.password_hash, formal.password_hash);
    first
        .admin_session_create(&[7; 32], &[8; 32], formal.auth_version, 30.0, 60.0)
        .await
        .unwrap();
    second.admin_session_revoke(&[7; 32]).await.unwrap();
    assert!(
        first
            .admin_session_touch(&[7; 32], 30.0, None)
            .await
            .unwrap()
            .is_none()
    );

    let actor = &formal.id;
    let name = "产品".repeat(100);
    let (create_a, create_b) = tokio::join!(
        first.admin_product_create(
            actor,
            "request-1",
            &name,
            "product-a",
            PUBLIC_KEY,
            "event-1"
        ),
        second.admin_product_create(
            actor,
            "request-1",
            &name,
            "product-b",
            PUBLIC_KEY,
            "event-1"
        ),
    );
    let (created, replayed) = match (create_a.unwrap(), create_b.unwrap()) {
        (AdminProductOutcome::Created(facts), AdminProductOutcome::Replayed(receipt))
        | (AdminProductOutcome::Replayed(receipt), AdminProductOutcome::Created(facts)) => {
            (facts, receipt)
        }
        _ => panic!("same intent must commit once and replay once"),
    };
    assert_eq!(created.product.public_key_pem, PUBLIC_KEY);
    assert_eq!(created.receipt.product_id, replayed.product_id);
    assert_eq!(replayed.product_auth_version, Some(1));
    assert_eq!(replayed.product_key_version, Some(1));
    assert_eq!(replayed.product_revision, Some(1));
    assert_eq!(replayed.name, name);
    assert!(matches!(
        second
            .admin_product_create(
                actor,
                "request-1",
                "different",
                "product-c",
                PUBLIC_KEY,
                "event-1"
            )
            .await
            .unwrap(),
        AdminProductOutcome::Conflict
    ));
    assert!(matches!(
        second
            .admin_product_create(
                actor,
                "request-2",
                "audit failure",
                "product-c",
                PUBLIC_KEY,
                "event-1"
            )
            .await,
        Err(StoreError::AuditUnavailable)
    ));
    assert!(
        first
            .admin_receipt(actor, "request-2")
            .await
            .unwrap()
            .is_none()
    );
    let page = first.admin_products_page(None, 10).await.unwrap();
    assert_eq!(page.len(), 1);
    let id = &page[0].product.id;
    assert_eq!(id, &replayed.product_id);
    assert!(page[0].created_at.ends_with("+00:00"));
    assert!(page[0].rotated_at.is_none());
    assert!(
        second
            .admin_products_page(Some(id), 1)
            .await
            .unwrap()
            .is_empty()
    );
    let receipt = second
        .admin_receipt(actor, "request-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.product_id, *id);
    let audit = second.admin_audit_page(None, 10).await.unwrap();
    assert_eq!(audit.len(), 1);
    assert_eq!(audit[0].event_id, "event-1");
    assert_eq!(audit[0].target_product_id.as_deref(), Some(id.as_str()));
    assert_eq!(audit[0].actual_auth_version.as_deref(), Some("1"));
    assert!(
        first
            .admin_audit_page(Some("event-1"), 1)
            .await
            .unwrap()
            .is_empty()
    );
}

#[cfg(feature = "database-contract-tests")]
#[path = "support/admin_network.rs"]
mod network;
