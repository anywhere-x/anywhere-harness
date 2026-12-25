//! The `active-leaf` outcomes and argument rules that are pure library
//! logic, so they are checked in-process; the handshake itself, against a
//! real listener process, is `tests/http_active_leaf.rs`.

use super::active_leaf::{self, MISMATCH, Observed, Refused, UNCONFIRMED};

fn word(value: &str) -> std::ffi::OsString {
    value.into()
}

/// A well-formed line, so each refusal below breaks exactly one thing.
fn valid() -> [Option<std::ffi::OsString>; 5] {
    [
        Some(word("127.0.0.1:18443")),
        Some(word("unused-until-the-ca-is-read.pem")),
        Some(word("device.https.test")),
        Some(word("device-fixture")),
        Some(word(&"a".repeat(64))),
    ]
}

/// The two confirmed facts map to their own exit statuses, and only
/// `Differs` is the restart-worthy one.
#[test]
fn only_a_confirmed_mismatch_carries_its_own_status() {
    let seen = [7u8; 32];
    assert_eq!(Observed::Matches(seen).exit(), 0);
    assert_eq!(Observed::Differs(seen).exit(), MISMATCH);
    assert_ne!(MISMATCH, UNCONFIRMED, "a mismatch is never 'unconfirmed'");
    // The fingerprint printed is the leaf SEEN, on both facts, as 64 lower
    // case hex digits: the text the installer publishes for a leaf.
    assert_eq!(Observed::Differs(seen).fingerprint(), "07".repeat(32));
}

/// Every refusal is the same status: a caller cannot tell a wrong CA from a
/// wrong identity by exit code, and so cannot mistake one for a mismatch.
#[test]
fn every_refusal_is_unconfirmed_whatever_its_reason() {
    for reason in [
        Refused::Arguments,
        Refused::Unreachable,
        Refused::Unverified,
        Refused::WrongDevice,
    ] {
        let line = reason.to_string();
        assert!(!line.is_empty(), "{reason:?} explains itself");
        // No refusal names a path, a host, PEM material or a fingerprint.
        // (The usage line names PATH as a placeholder, not a path.)
        for hidden in [".pem", "BEGIN", "END", "https.test", "127.0.0.1"] {
            assert!(
                !line.contains(hidden),
                "{reason:?} leaked {hidden:?}: {line}"
            );
        }
        assert!(
            !line.split_whitespace().any(|token| {
                token.len() == 64 && token.bytes().all(|byte| byte.is_ascii_hexdigit())
            }),
            "{reason:?} printed a fingerprint: {line}"
        );
    }
}

/// Each argument is validated on its own, with the other four well formed.
/// Everything refused here is `Arguments`: it is a property of the command
/// line, established before any file is read or connection made.
#[test]
fn each_argument_is_required_and_checked_alone() {
    let cases: &[(&str, [Option<std::ffi::OsString>; 5])] = &[
        ("no address", [None, None, None, None, None]),
        (
            "a non-loopback address",
            [
                Some(word("203.0.113.1:443")),
                Some(word("x.pem")),
                Some(word("device.https.test")),
                Some(word("device-fixture")),
                Some(word(&"a".repeat(64))),
            ],
        ),
        (
            "an unparseable address",
            [
                Some(word("localhost:443")),
                Some(word("x.pem")),
                Some(word("device.https.test")),
                Some(word("device-fixture")),
                Some(word(&"a".repeat(64))),
            ],
        ),
        (
            "an uppercase fingerprint",
            [
                Some(word("127.0.0.1:1")),
                Some(word("x.pem")),
                Some(word("device.https.test")),
                Some(word("device-fixture")),
                Some(word(&"A".repeat(64))),
            ],
        ),
        (
            "a short fingerprint",
            [
                Some(word("127.0.0.1:1")),
                Some(word("x.pem")),
                Some(word("device.https.test")),
                Some(word("device-fixture")),
                Some(word(&"a".repeat(63))),
            ],
        ),
        (
            "an empty device id",
            [
                Some(word("127.0.0.1:1")),
                Some(word("x.pem")),
                Some(word("device.https.test")),
                Some(word("")),
                Some(word(&"a".repeat(64))),
            ],
        ),
    ];
    for (case, fields) in cases {
        let [address, ca_file, host, device_id, expected] = fields.clone();
        let refused = active_leaf::Expectation::parse(address, ca_file, host, device_id, expected)
            .err()
            .expect(case);
        assert_eq!(refused, Refused::Arguments, "{case}");
    }
    // And the well-formed line gets past the arguments to the CA file, which
    // does not exist here: still `Arguments`, but now for the file's sake.
    let [address, ca_file, host, device_id, expected] = valid();
    assert_eq!(
        active_leaf::Expectation::parse(address, ca_file, host, device_id, expected).err(),
        Some(Refused::Arguments)
    );
}
