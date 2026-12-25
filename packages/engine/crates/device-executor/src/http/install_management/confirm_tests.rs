//! `confirm-run`: the argument rules and the address rule, which are pure
//! library logic and are checked in-process. The exchange itself — a real
//! listener, the bound CA, the bearer spent over a proved leaf — is
//! `tests/http_confirm_run.rs`, against the real binary.
//!
//! Nothing here may `unwrap` or `assert_eq!` on a value that holds a record:
//! a panic message would print it. The helpers in `tests` branch without
//! formatting one.

use super::{Confirmation, dispatch};
use std::{ffi::OsString, path::PathBuf};

fn word(value: &str) -> OsString {
    value.into()
}

fn none() -> Vec<OsString> {
    Vec::new()
}

/// The state directory name the released `layout(deviceId).state` yields.
fn layout_state(device_id: &str) -> PathBuf {
    use sha2::{Digest, Sha256};
    PathBuf::from(format!(
        "anywhere-device-{:x}",
        Sha256::digest(device_id.as_bytes())
    ))
}

/// A released record with `bind_host`, parsed through the released rules.
fn record(bind_host: &str) -> super::record::IdentityRecord {
    super::record::parse(
        &serde_json::to_vec(&serde_json::json!({
            "schema": 1, "artifactDigest": "ab".repeat(32), "deviceId": "fixture-https.1:_",
            "endpointHost": "device.https.test", "port": 18443, "root": "/srv/workspace",
            "bindHost": bind_host, "token": format!("dc1_{}", "A".repeat(43))
        }))
        .expect("serializes"),
        &layout_state("fixture-https.1:_"),
    )
    .expect("the released record parses")
}

/// A well-formed line, so each refusal below breaks exactly one thing.
fn valid() -> Vec<std::ffi::OsString> {
    [
        "--state",
        "/srv/anywhere-device-fixture",
        "--device-id",
        "fixture-https.1:_",
        "--ca-sha256",
        &"a".repeat(64),
        "--expect-leaf-sha256",
        &"b".repeat(64),
        "--contract-digest",
        &"c".repeat(64),
    ]
    .map(word)
    .to_vec()
}

fn parse(args: &[std::ffi::OsString]) -> Option<Confirmation> {
    Confirmation::parse(&mut args.iter().cloned())
}

#[test]
fn a_well_formed_line_parses_with_every_field_intact() {
    let confirmation = parse(&valid()).expect("the well-formed line parses");
    assert_eq!(
        confirmation.state,
        PathBuf::from("/srv/anywhere-device-fixture")
    );
    assert_eq!(confirmation.device_id, "fixture-https.1:_");
    assert_eq!(confirmation.ca_sha256, "a".repeat(64));
    assert!(matches!(confirmation.leaf, super::ExpectedLeaf::Digest(digest) if digest == "b".repeat(64)));
    assert_eq!(confirmation.contract_digest, "c".repeat(64));
}

#[test]
fn the_disk_leaf_is_an_explicit_alternative_to_a_digest() {
    let mut args = valid();
    args.push(word("--disk-leaf"));
    assert!(parse(&args).is_none());
    args.drain(6..8);
    assert!(matches!(parse(&args).unwrap().leaf, super::ExpectedLeaf::InstalledBundle));
    args.push(word("--disk-leaf"));
    assert!(parse(&args).is_none());
}

/// Each flag is required, and a repeated flag, an unknown flag or a flag
/// without a value is refused. Nothing is read on any of these: the line is
/// refused before the installation is opened.
#[test]
fn each_flag_is_required_once_and_nothing_else_is_accepted() {
    for missing in [0usize, 2, 4, 6, 8] {
        let mut args = valid();
        args.drain(missing..missing + 2);
        assert!(
            parse(&args).is_none(),
            "a line without flag pair {missing} is refused"
        );
    }
    for case in [
        ("a repeated flag", {
            let mut args = valid();
            args.extend(["--device-id".into(), "again".into()]);
            args
        }),
        ("an unknown flag", {
            let mut args = valid();
            args.extend(["--port".into(), "18443".into()]);
            args
        }),
        ("a positional value", {
            let mut args = valid();
            args.push("stray".into());
            args
        }),
        ("a flag without a value", {
            let mut args = valid();
            args.push("--contract-digest".into());
            args
        }),
    ] {
        assert!(parse(&case.1).is_none(), "{} is refused", case.0);
    }
}

/// A relative state directory could read a directory other than the one
/// named; an uppercase, short or non-hex digest would be compared under a
/// rule it was never held to. Each is refused alone.
#[test]
fn a_relative_directory_or_a_malformed_digest_is_refused() {
    for (case, index, replacement) in [
        ("a relative state directory", 1usize, "relative/path"),
        ("an empty state directory", 1, ""),
        ("an uppercase CA digest", 5, &"A".repeat(64)),
        ("a short leaf digest", 7, &"b".repeat(63)),
        ("a long contract digest", 9, &"c".repeat(65)),
        ("a non-hex CA digest", 5, &"g".repeat(64)),
        ("a CA digest with colons", 5, &"aa:".repeat(32)),
    ] {
        let mut args = valid();
        args[index] = word(replacement);
        assert!(parse(&args).is_none(), "{case} is refused");
    }
    // The device id is compared for equality with the record, not shape-
    // checked, so a text that is not a released id still parses here; it
    // can only ever end in a refusal once the record is read.
    let mut args = valid();
    args[3] = word("not a released id");
    assert!(parse(&args).is_some());
}

/// The address comes from the record alone: the wildcard the record binds
/// decides which loopback side is used, and the port is the record's. No
/// other bind host yields an address, so a record the reader admitted on a
/// technicality still cannot steer the connection.
#[test]
fn the_loopback_address_follows_the_record_s_wildcard_and_port() {
    let v4 = record("0.0.0.0").loopback().expect("an IPv4 wildcard yields a loopback address");
    assert_eq!(v4.to_string(), "127.0.0.1:18443");
    assert!(v4.ip().is_loopback());

    let v6 = record("::").loopback().expect("an IPv6 wildcard yields a loopback address");
    assert_eq!(v6.to_string(), "[::1]:18443");
    assert!(v6.ip().is_loopback());
}

/// An unknown subcommand is the usage line and exit 2, and the usage line
/// names no path, host or material. `record` keeps its own statuses.
#[test]
fn an_unknown_subcommand_is_the_usage_line() {
    assert_eq!(
        dispatch(None, none().into_iter()),
        std::process::ExitCode::from(2u8)
    );
    assert_eq!(
        dispatch(Some(word("switch")), none().into_iter()),
        std::process::ExitCode::from(2u8)
    );
    assert_eq!(
        dispatch(Some(word("confirm-run")), none().into_iter()),
        std::process::ExitCode::from(2u8)
    );
    assert_eq!(
        dispatch(Some(word("record")), none().into_iter()),
        std::process::ExitCode::from(2u8)
    );
}
