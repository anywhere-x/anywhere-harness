use anywhere_engine_store::store::{ProductSource, ProductStatus, ProductStore, RotateExpected, RotateOutcome};

const PRODUCT: &str = "product-rotation-fixture";
const INITIAL: &str = "-----BEGIN PUBLIC KEY-----\nZmlyc3Q=\n-----END PUBLIC KEY-----\n";
const LEFT: &str = "-----BEGIN PUBLIC KEY-----\nbGVmdA==\n-----END PUBLIC KEY-----\n";
const RIGHT: &str = "-----BEGIN PUBLIC KEY-----\ncmlnaHQ=\n-----END PUBLIC KEY-----\n";
const NEXT: &str = "-----BEGIN PUBLIC KEY-----\nbmV4dA==\n-----END PUBLIC KEY-----\n";

pub async fn assert_rotation_contract(first: &impl ProductStore, peer: &impl ProductStore) {
    use RotateOutcome::{Conflict, Executed, Replay};

    first
        .product_put(PRODUCT, "Fixture", INITIAL)
        .await
        .unwrap();
    let source = |key| ProductSource {
        product_id: PRODUCT, product_auth_version: 1, product_key_version: key,
        expires_at: 4_102_444_800.0,
    };
    let initial = RotateExpected {
        auth_version: 1,
        key_version: 1,
        revision: 1,
    };
    let (left, right) = tokio::join!(
        first.product_rotate_cas(source(1), initial, "left", LEFT),
        peer.product_rotate_cas(source(1), initial, "right", RIGHT),
    );
    let (winner, public, loser, receipt) = match (left.unwrap(), right.unwrap()) {
        (
            Executed {
                key_version: 2,
                revision: 2,
                receipt,
            },
            Conflict,
        ) => ("left", LEFT, "right", receipt),
        (
            Conflict,
            Executed {
                key_version: 2,
                revision: 2,
                receipt,
            },
        ) => ("right", RIGHT, "left", receipt),
        outcomes => panic!("expected one executed rotation and one conflict: {outcomes:?}"),
    };
    assert_eq!((receipt.key_version, receipt.revision), (2, 2));
    assert_eq!(receipt.receipt_id.len(), 32);
    assert!(receipt.rotated_at.ends_with("+00:00"));
    let updated = peer.product_get(PRODUCT).await.unwrap().unwrap();
    assert_eq!(
        updated.public_key_pem, public,
        "only the delivered key's public half can be persisted"
    );
    assert_eq!(
        (updated.product_key_version, updated.product_revision),
        (2, 2)
    );
    assert_eq!(updated.product_auth_version, 1);
    assert_eq!(updated.status, ProductStatus::Enabled);
    assert_eq!(updated.name, "Fixture");

    let current = RotateExpected {
        auth_version: 1,
        key_version: 2,
        revision: 2,
    };
    // Pause a previously authenticated request until another intent has rotated the key.
    // Even a body that accurately names the new row cannot authorize that old principal.
    assert_eq!(peer.product_rotate_cas(source(1), current, "stale-source", NEXT).await.unwrap(), Conflict);
    assert_eq!(peer.product_rotate_cas(source(1), initial, winner, NEXT).await.unwrap(), Conflict);
    let expired = ProductSource { expires_at: 1.0, ..source(2) };
    assert_eq!(peer.product_rotate_cas(expired, current, "expired-source", NEXT).await.unwrap(), Conflict);
    assert_eq!(peer.product_rotate_cas(expired, current, winner, NEXT).await.unwrap(), Conflict);
    let wrong_auth = ProductSource { product_auth_version: 2, ..source(2) };
    let matching_body = RotateExpected { auth_version: 2, ..current };
    assert_eq!(peer.product_rotate_cas(wrong_auth, matching_body, "stale-auth", NEXT).await.unwrap(), Conflict);

    // AM-03: one request number answers for exactly one declared intent. A retry that
    // presents the same expected versions the executed request declared replays its
    // receipt; the same number with a different declaration is a conflict and never
    // borrows the receipt, even under a credential that is still current.
    // Both racers declared `initial`; the winner is whichever one executed.
    let winner_expected = initial;
    assert_eq!(
        peer.product_rotate_cas(source(2), winner_expected, winner, NEXT)
            .await
            .unwrap(),
        Replay {
            receipt: receipt.clone()
        }
    );
    // The replayed reply is the original result even if the retry carries a different key.
    assert_eq!(
        peer.product_rotate_cas(source(2), winner_expected, winner, LEFT)
            .await
            .unwrap(),
        Replay {
            receipt: receipt.clone()
        }
    );
    // Same request number, different expected declaration: conflict, not replay.
    for expected in [
        initial,
        RotateExpected {
            auth_version: 1,
            key_version: 2,
            revision: 1,
        },
        RotateExpected {
            auth_version: 1,
            key_version: 1,
            revision: 2,
        },
    ] {
        if expected == winner_expected {
            continue;
        }
        assert_eq!(
            peer.product_rotate_cas(source(2), expected, winner, NEXT)
                .await
                .unwrap(),
            Conflict,
            "same request number with a different declaration ({expected:?}) must conflict"
        );
    }
    // The conflict borrowed nothing: the receipt still answers to its own declaration.
    assert_eq!(
        peer.product_rotate_cas(source(2), winner_expected, winner, NEXT)
            .await
            .unwrap(),
        Replay {
            receipt: receipt.clone()
        }
    );
    for expected in [
        initial,
        RotateExpected {
            auth_version: 1,
            key_version: 2,
            revision: 1,
        },
        RotateExpected {
            auth_version: 1,
            key_version: 1,
            revision: 2,
        },
    ] {
        assert_eq!(
            peer.product_rotate_cas(source(2), expected, loser, NEXT)
                .await
                .unwrap(),
            Conflict
        );
    }
    let retained = first.product_get(PRODUCT).await.unwrap().unwrap();
    assert_eq!(
        (retained.product_key_version, retained.product_revision),
        (2, 2)
    );
    assert_eq!(retained.public_key_pem, public);

    // The losing request ID was never recorded. Retrying with current expected
    // versions can execute it once, even if a second copy arrives concurrently.
    // The second request loses its authorization when the first advances the key.
    let (left, right) = tokio::join!(
        first.product_rotate_cas(source(2), current, loser, LEFT),
        peer.product_rotate_cas(source(2), current, loser, RIGHT),
    );
    let (public, next_receipt) = match (left.unwrap(), right.unwrap()) {
        (
            Executed {
                key_version: 3,
                revision: 3,
                receipt,
            },
            Conflict,
        ) => (LEFT, receipt),
        (
            Conflict,
            Executed {
                key_version: 3,
                revision: 3,
                receipt,
            },
        ) => (RIGHT, receipt),
        outcomes => panic!("expected one executed rotation and one conflict: {outcomes:?}"),
    };
    assert_eq!(peer.product_rotate_cas(source(3), current, loser, NEXT).await.unwrap(),
        Replay { receipt: next_receipt.clone() });
    assert_ne!(next_receipt.receipt_id, receipt.receipt_id);
    let updated = peer.product_get(PRODUCT).await.unwrap().unwrap();
    assert_eq!(
        (updated.product_key_version, updated.product_revision),
        (3, 3)
    );
    assert_eq!(updated.public_key_pem, public);
    // The winner's receipt answers only to its own declaration (`initial`): the same
    // request number naming `current` is a different intent and conflicts.
    assert_eq!(
        first
            .product_rotate_cas(source(3), current, winner, NEXT)
            .await
            .unwrap(),
        Conflict
    );
    assert_eq!(
        first
            .product_rotate_cas(source(3), winner_expected, winner, NEXT)
            .await
            .unwrap(),
        Replay { receipt }
    );
}
