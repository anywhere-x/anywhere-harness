//! The record reader against the released `loadRecord` and `readPrivate`,
//! rule by rule. Every expectation on this page was first observed on the
//! released implementation (Node 24.16.0) so the Rust reader admits what it
//! admits and refuses what it refuses; the tables below are those
//! observations, not this file's author's reading of a regular expression.
//!
//! `IdentityRecord` is not `Debug` on purpose, so nothing here may `unwrap`
//! or `assert_eq!` on a `Result<IdentityRecord, _>`: a panic message would
//! print the record. The two helpers below branch without formatting it.

use std::{
    fs,
    os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
};

use serde_json::json;

use super::{
    dispatch,
    record::{self, IdentityRecord, RecordError},
};

/// A well-formed released record, so every refusal below breaks exactly one
/// rule. The token is fixture material; nothing here is a real credential.
fn record_json() -> serde_json::Value {
    json!({
        "schema": 1,
        "artifactDigest": "ab".repeat(32),
        "deviceId": DEVICE_ID,
        "endpointHost": "device.https.test",
        "port": 18443,
        "root": "/srv/workspace",
        "bindHost": "0.0.0.0",
        "token": format!("dc1_{}", "A".repeat(43)),
    })
}

/// The device id of the well-formed record.
const DEVICE_ID: &str = "fixture-https.1:_";

/// The state directory name the released `layout(deviceId).state` yields.
fn layout_state(device_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(device_id.as_bytes());
    format!(
        "anywhere-device-{}",
        digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    )
}

fn parse(value: &serde_json::Value, device_id: &str) -> Result<IdentityRecord, RecordError> {
    record::parse(
        serde_json::to_vec(value)
            .expect("fixture serializes")
            .as_slice(),
        &PathBuf::from(layout_state(device_id)),
    )
}

/// The result was `Ok`: the record is handed on, never formatted.
fn accepted<T>(result: Result<T, RecordError>) -> T {
    match result {
        Ok(value) => value,
        Err(error) => panic!("a released record was refused: {error:?}"),
    }
}

/// The result was `Err(Invalid)`: nothing about the record is printed.
fn invalid<T>(result: Result<T, RecordError>, what: &str) {
    assert!(
        matches!(result, Err(RecordError::Invalid)),
        "{what} was not refused as invalid"
    );
}

/// `Err(Invalid)` for one record with a field replaced, labelled by `what`.
fn invalid_field(name: &str, replacement: serde_json::Value) {
    let mut value = record_json();
    field(&mut value, name, replacement.clone());
    invalid(
        parse(&value, DEVICE_ID),
        &format!("field {name} = {replacement}"),
    );
}

fn field(value: &mut serde_json::Value, name: &str, replacement: serde_json::Value) {
    value[name] = replacement;
}

// ---------------------------------------------------------------------------
// The eight field rules, each alone.
// ---------------------------------------------------------------------------

#[test]
fn a_released_record_parses_with_every_field_intact() {
    let record = accepted(parse(&record_json(), DEVICE_ID));
    assert_eq!(record.schema, 1);
    assert_eq!(record.artifact_digest, "ab".repeat(32));
    assert_eq!(record.device_id, DEVICE_ID);
    assert_eq!(record.endpoint_host, "device.https.test");
    assert_eq!(record.port, 18443);
    assert_eq!(record.root, PathBuf::from("/srv/workspace"));
    assert_eq!(record.bind_host, "0.0.0.0");
}

#[test]
fn a_rewritten_installation_keeps_all_private_identity_fields() {
    let original = accepted(parse(&record_json(), DEVICE_ID));
    let artifact_digest = "cd".repeat(32);
    let private_record = original.for_artifact(&artifact_digest);
    let rewritten = accepted(super::record::parse(
        &private_record,
        Path::new(&layout_state(DEVICE_ID)),
    ));
    let previous = String::from_utf8(original.for_artifact(&original.artifact_digest)).unwrap();
    let expected_bytes = previous.replacen(&original.artifact_digest, &artifact_digest, 1);
    assert!(private_record == expected_bytes.as_bytes(), "only the artifact bytes may change");
    assert!(previous.starts_with("{\"schema\":1,\"artifactDigest\":"));
    assert!(!previous.ends_with('\n'));
    let mut expected = original;
    expected.artifact_digest = artifact_digest;
    assert!(rewritten == expected, "only the artifact may change");
}

#[test]
fn schema_must_be_the_integer_one() {
    for schema in [
        json!(0),
        json!(2),
        json!(-1),
        json!("1"),
        json!(1.5),
        json!(null),
        json!(true),
    ] {
        invalid_field("schema", schema);
    }
    // A whole-valued float is the integer 1 to the released reader, as
    // `Number.isInteger(1.0)` is true; the Device JSON normalizes it the same way.
    let mut value = record_json();
    field(&mut value, "schema", json!(1.0));
    accepted(parse(&value, DEVICE_ID));
}

#[test]
fn port_must_be_an_integer_from_one_to_65535() {
    for port in [
        json!(0),
        json!(-1),
        json!(65536),
        json!(1.5),
        json!("443"),
        json!(null),
    ] {
        invalid_field("port", port);
    }
    for port in [json!(1), json!(65535), json!(443.0)] {
        let mut value = record_json();
        field(&mut value, "port", port);
        accepted(parse(&value, DEVICE_ID));
    }
}

#[test]
fn artifact_digest_is_64_lower_case_hex() {
    for digest in [
        "AB".repeat(32),
        "ab".repeat(31),
        "ab".repeat(33),
        format!("{}g", "a".repeat(63)),
        "123".to_owned(),
        String::new(),
    ] {
        invalid_field("artifactDigest", json!(digest));
    }
    invalid_field("artifactDigest", json!(42));
}

/// Observed on `/^[\w.:-]{1,128}$/` without the `u` flag.
#[test]
fn device_id_is_ascii_word_characters_dot_colon_dash() {
    for id in [
        DEVICE_ID.to_owned(),
        "dev.https-1:x_y".to_owned(),
        "0".to_owned(),
        "a".repeat(128),
    ] {
        let mut value = record_json();
        field(&mut value, "deviceId", json!(id));
        accepted(parse(&value, &id));
    }
    for id in [
        String::new(),
        "a".repeat(129),
        "a/b".to_owned(),
        "a b".to_owned(),
        "é".to_owned(),
        "中".to_owned(),
        "a\nb".to_owned(),
    ] {
        let mut value = record_json();
        field(&mut value, "deviceId", json!(id));
        invalid(parse(&value, &id), &format!("device id {id:?}"));
    }
}

/// Observed on `/^dc1_[A-Za-z0-9_-]{43}$/`.
#[test]
fn token_is_the_released_bearer_shape() {
    // 43 characters after the prefix: every permitted byte class, at length.
    for body in ["z".repeat(43), "_-".repeat(21) + "_", "0".repeat(43)] {
        let mut value = record_json();
        field(&mut value, "token", json!(format!("dc1_{body}")));
        accepted(parse(&value, DEVICE_ID));
    }
    for body in [
        "A".repeat(42),
        "A".repeat(44),
        "+".repeat(43),
        "/".repeat(43),
        "=".repeat(43),
        "é".repeat(43),
        String::new(),
    ] {
        invalid_field("token", json!(format!("dc1_{body}")));
    }
    invalid_field("token", json!(format!("dc2_{}", "A".repeat(43))));
    invalid_field("token", json!(format!("DC1_{}", "A".repeat(43))));
}

/// Observed on `isValidHost`, both branches.
#[test]
fn endpoint_host_is_an_ip_literal_or_dns_labels() {
    let accepted_hosts = [
        "127.0.0.1",
        "0.0.0.0",
        "::",
        "::1",
        "fe80::1",
        "::ffff:127.0.0.1",
        "2001:db8::1",
        "1:2:3:4:5:6:1.2.3.4",
        "fe80::1%eth0",
        "a.example",
        "a-b.c1",
        "1example",
        "xn--p1ai",
        "localhost",
        // Not addresses to net.isIP, but valid label sequences; the released
        // reader admits them through the label branch and so must this.
        "1.2.3.04",
        "01.2.3.4",
        "256.1.1.1",
        "1.2.3",
        "0x7f.1.1.1",
    ];
    for host in accepted_hosts {
        let mut value = record_json();
        field(&mut value, "endpointHost", json!(host));
        accepted(parse(&value, DEVICE_ID));
    }
    let refused_hosts = [
        "",
        "example.com.",
        "a..b",
        "-lead",
        "trail-",
        "A.example",
        "a_b.example",
        "[::1]",
        "fe80::1%",
        "fe80::1%et%h0",
        "1.2.3.4%eth0",
        "1.2.3.4:80",
        "a:b%c:d",
    ];
    for host in refused_hosts {
        invalid_field("endpointHost", json!(host));
    }
    invalid_field("endpointHost", json!(format!("{}.com", "a".repeat(64))));
    let mut value = record_json();
    field(
        &mut value,
        "endpointHost",
        json!(format!("{}.com", "a".repeat(63))),
    );
    accepted(parse(&value, DEVICE_ID));
    // The whole-name bound of 253, observed on `isValidHost`.
    let labels = |bytes: usize| {
        let mut host = String::new();
        let mut index = 0u8;
        while host.len() < bytes {
            if !host.is_empty() {
                host.push('.');
            }
            host.push((b'a' + index % 26) as char);
            index += 1;
        }
        host
    };
    invalid_field("endpointHost", json!(labels(254)));
    let mut value = record_json();
    field(&mut value, "endpointHost", json!(labels(253)));
    accepted(parse(&value, DEVICE_ID));
}

#[test]
fn bind_host_is_one_of_the_two_wildcards() {
    for bind in ["::", "0.0.0.0"] {
        let mut value = record_json();
        field(&mut value, "bindHost", json!(bind));
        accepted(parse(&value, DEVICE_ID));
    }
    for bind in ["127.0.0.1", "", "*", "0.0.0.0:443", "::1"] {
        invalid_field("bindHost", json!(bind));
    }
}

/// Observed on `path.isAbsolute`: a leading slash, anything after it.
#[test]
fn root_must_be_an_absolute_path_string() {
    for root in ["/", "/srv/workspace", "//server/share", "/with space/x"] {
        let mut value = record_json();
        field(&mut value, "root", json!(root));
        accepted(parse(&value, DEVICE_ID));
    }
    for root in ["", "srv/workspace", "~/workspace", "./x"] {
        invalid_field("root", json!(root));
    }
}

#[test]
fn a_missing_or_non_scalar_field_is_refused() {
    for name in [
        "schema",
        "artifactDigest",
        "deviceId",
        "endpointHost",
        "port",
        "root",
        "bindHost",
        "token",
    ] {
        let mut value = record_json();
        value.as_object_mut().expect("object").remove(name);
        invalid(parse(&value, DEVICE_ID), &format!("{name} missing"));
        invalid_field(name, json!(null));
        invalid_field(name, json!([1, "not a scalar"]));
    }
}

/// `loadRecord` reads its eight fields and ignores any other member.
#[test]
fn an_unknown_member_is_ignored_as_the_released_reader_ignores_it() {
    let mut value = record_json();
    field(&mut value, "futureField", json!({"anything": [1, 2, 3]}));
    let record = accepted(parse(&value, DEVICE_ID));
    assert_eq!(record.device_id, DEVICE_ID);
    // And the printed facts carry exactly the released names plus the digest.
    let facts = record.facts();
    assert_eq!(facts.len(), 8);
    for name in [
        "schema",
        "artifactDigest",
        "deviceId",
        "endpointHost",
        "port",
        "root",
        "bindHost",
        "tokenSha256",
    ] {
        assert!(facts.contains_key(name), "{name}");
    }
}

// ---------------------------------------------------------------------------
// The JSON itself.
// ---------------------------------------------------------------------------

#[test]
fn a_non_object_or_a_broken_document_is_refused() {
    let state = PathBuf::from(layout_state(DEVICE_ID));
    for bytes in [
        &b""[..],
        b"[]",
        b"null",
        b"1",
        b"{",
        b"\"string\"",
        b"{}",
        b"{\"a\":1,}",
        b"\xff\xfe",
    ] {
        assert!(
            matches!(record::parse(bytes, &state), Err(RecordError::Invalid)),
            "{bytes:?} was not refused"
        );
    }
    // A well-formed object that is not a record is refused the same way.
    assert!(matches!(
        record::parse(br#"{"schema":1}"#, &state),
        Err(RecordError::Invalid)
    ));
}

/// `strict_json` refuses a duplicate member where `JSON.parse` would keep the
/// last one. The installer writes with `JSON.stringify` and cannot produce
/// one; a file that holds a duplicate was not written by the installer.
#[test]
fn a_duplicate_member_is_refused() {
    let state = PathBuf::from(layout_state(DEVICE_ID));
    let bytes = br#"{"schema":1,"schema":1,"artifactDigest":"ab"}"#;
    assert!(matches!(
        record::parse(bytes, &state),
        Err(RecordError::Invalid)
    ));
    // A member that differs only in case is a different member, not a duplicate.
    let value = record_json();
    let mut text =
        String::from_utf8(serde_json::to_vec(&value).expect("serializes")).expect("utf8");
    text.insert_str(1, "\"Schema\":0,");
    assert!(record::parse(text.as_bytes(), &state).is_ok());
}

// ---------------------------------------------------------------------------
// The directory the record was read from.
// ---------------------------------------------------------------------------

/// The released `state !== layout(record.deviceId).state` refusal.
#[test]
fn the_record_must_belong_to_the_directory_it_was_read_from() {
    let bytes = serde_json::to_vec(&record_json()).expect("serializes");
    let elsewhere = PathBuf::from(layout_state("another-device"));
    assert!(matches!(
        record::parse(&bytes, &elsewhere),
        Err(RecordError::Invalid)
    ));
    let no_name = PathBuf::from("/");
    assert!(matches!(
        record::parse(&bytes, &no_name),
        Err(RecordError::Invalid)
    ));
    let own = PathBuf::from(layout_state(DEVICE_ID));
    assert!(record::parse(&bytes, &own).is_ok());
}

// ---------------------------------------------------------------------------
// The file, against `readPrivate`: exactly 0600, ordinary, owned, not a
// link, hard links not counted, within the bound — all on one descriptor.
// ---------------------------------------------------------------------------

struct Fixture {
    temp: tempfile::TempDir,
    state: PathBuf,
}

fn fixture(bytes: &[u8]) -> Fixture {
    let temp = tempfile::Builder::new()
        .prefix("device-mgmt-record-")
        .tempdir()
        .expect("tempdir");
    let state = temp.path().join(layout_state(DEVICE_ID));
    fs::create_dir_all(&state).expect("state dir");
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).expect("mode");
    private_file(&state.join("identity.json"), bytes);
    Fixture { temp, state }
}

fn private_file(path: &Path, bytes: &[u8]) {
    use std::io::Write;
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .expect("open")
        .write_all(bytes)
        .expect("write");
}

fn released_bytes() -> Vec<u8> {
    serde_json::to_vec(&record_json()).expect("serializes")
}

fn unreadable<T>(result: Result<T, RecordError>, what: &str) {
    assert!(
        matches!(result, Err(RecordError::Unreadable)),
        "{what} was not refused as unreadable"
    );
}

#[test]
fn a_released_file_reads_back_unchanged() {
    let f = fixture(&released_bytes());
    let record = accepted(record::read(&f.state));
    assert_eq!(record.device_id, DEVICE_ID);
    assert_eq!(record.root, PathBuf::from("/srv/workspace"));
    // Read-only: the directory holds exactly what it held.
    let mut entries: Vec<_> = fs::read_dir(&f.state)
        .expect("list")
        .map(|e| e.expect("entry").file_name())
        .collect();
    entries.sort();
    assert_eq!(entries, [std::ffi::OsString::from("identity.json")]);
}

#[test]
fn the_installation_directory_must_be_owner_private_and_not_a_link() {
    let f = fixture(&released_bytes());
    fs::set_permissions(&f.state, fs::Permissions::from_mode(0o750)).expect("mode");
    unreadable(
        record::read(&f.state),
        "a group-readable installation directory",
    );
    fs::set_permissions(&f.state, fs::Permissions::from_mode(0o700)).expect("mode");
    let relocated = f.temp.path().join("relocated");
    fs::rename(&f.state, &relocated).expect("move");
    symlink(&relocated, &f.state).expect("link");
    unreadable(
        record::read(&f.state),
        "an installation directory that is a link",
    );
}

#[test]
fn the_mode_must_be_exactly_0600() {
    for mode in [0o400, 0o700, 0o640, 0o604, 0o666, 0o1644] {
        let f = fixture(&released_bytes());
        fs::set_permissions(
            f.state.join("identity.json"),
            fs::Permissions::from_mode(mode),
        )
        .expect("mode");
        unreadable(record::read(&f.state), &format!("mode {mode:o}"));
    }
}

#[test]
fn a_link_a_directory_or_nothing_is_not_a_record_file() {
    // A symbolic link standing where the file must be.
    let f = fixture(&released_bytes());
    let real = f.temp.path().join("elsewhere.json");
    fs::rename(f.state.join("identity.json"), &real).expect("move");
    symlink(&real, f.state.join("identity.json")).expect("symlink");
    unreadable(record::read(&f.state), "a symlink");

    // A directory with the file's name.
    let f = fixture(&released_bytes());
    fs::remove_file(f.state.join("identity.json")).expect("remove");
    fs::create_dir(f.state.join("identity.json")).expect("mkdir");
    unreadable(record::read(&f.state), "a directory");

    // Nothing at all.
    let f = fixture(&released_bytes());
    fs::remove_file(f.state.join("identity.json")).expect("remove");
    unreadable(record::read(&f.state), "a missing file");

    // A missing state directory.
    let f = fixture(&released_bytes());
    unreadable(
        record::read(&f.temp.path().join("anywhere-device-absent")),
        "a missing state directory",
    );
}

/// A second name for a released record is still that record: the released
/// reader never counted hard links, and the installation's identity is its
/// inode (`dev`+`ino`), which a product binds on. Admitted, as before.
#[test]
fn a_second_hard_link_is_admitted_as_the_released_reader_admits_it() {
    let f = fixture(&released_bytes());
    fs::hard_link(
        f.state.join("identity.json"),
        f.temp.path().join("second-name"),
    )
    .expect("link");
    let record = accepted(record::read(&f.state));
    assert_eq!(record.device_id, DEVICE_ID);
}

// ---------------------------------------------------------------------------
// The descriptor, not the path: `released_private_file` directly.
// ---------------------------------------------------------------------------

fn released_private_file(path: &Path, limit: u64) -> std::io::Result<Vec<u8>> {
    super::super::credentials::released_private_file_at(rustix::fs::CWD, path, limit)
}

/// The size bound is checked on the descriptor BEFORE a byte is read, as the
/// released reader does: an oversized file is refused as a permission, not
/// as invalid data after reading. (Reading past the bound is the other
/// error, and only a file that grows after the check can produce it.)
#[test]
fn the_size_bound_is_checked_on_the_descriptor_before_reading() {
    let f = fixture(&vec![b' '; 64 * 1024 + 1]);
    let error =
        released_private_file(&f.state.join("identity.json"), 64 * 1024).expect_err("oversized");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "refused before reading, as a permission"
    );
    // Within the bound, the bytes are returned exactly.
    let f = fixture(&released_bytes());
    let bytes = released_private_file(&f.state.join("identity.json"), 64 * 1024).expect("reads");
    assert_eq!(bytes, released_bytes());
}

/// Every file rule is evaluated on the descriptor that is read. The proof
/// that it is the descriptor and not a later look at the path: a symbolic
/// link standing where the file must be. A path-based re-check follows the
/// link and sees a perfect 0600 file behind it; the descriptor-based open
/// refuses the link itself.
#[test]
fn the_rules_hold_on_the_descriptor_not_on_a_later_look_at_the_path() {
    // A perfect record, behind a symlink at the record's name.
    let f = fixture(&released_bytes());
    let real = f.temp.path().join("behind-link.json");
    fs::rename(f.state.join("identity.json"), &real).expect("move");
    symlink(&real, f.state.join("identity.json")).expect("symlink");
    // The path re-check would pass: metadata() follows the link to a 0600 file.
    let followed = fs::metadata(f.state.join("identity.json")).expect("follows the link");
    assert_eq!(
        std::os::unix::fs::PermissionsExt::mode(&followed.permissions()) & 0o777,
        0o600
    );
    // The reader refuses: NOFOLLOW is on the open, so the link is what is refused.
    unreadable(record::read(&f.state), "a symlink to a perfect record");
}

/// `private_config` and `released_private_file` are two readers on purpose.
/// Their difference is pinned here so neither drifts toward the other: the
/// generic one refuses a second name and accepts 0400; the released one
/// admits the second name and refuses 0400.
#[test]
fn the_generic_reader_and_the_released_reader_keep_their_own_rules() {
    use super::super::credentials::private_config;
    let limit = 64 * 1024;
    // A second name: refused by the generic reader, admitted by the released one.
    let f = fixture(&released_bytes());
    fs::hard_link(
        f.state.join("identity.json"),
        f.temp.path().join("second-name"),
    )
    .expect("link");
    assert!(private_config(&f.state.join("identity.json"), limit).is_err());
    assert!(released_private_file(&f.state.join("identity.json"), limit).is_ok());
    // Mode 0400: admitted by the generic reader, refused by the released one.
    let f = fixture(&released_bytes());
    fs::set_permissions(
        f.state.join("identity.json"),
        fs::Permissions::from_mode(0o400),
    )
    .expect("mode");
    assert!(private_config(&f.state.join("identity.json"), limit).is_ok());
    assert!(released_private_file(&f.state.join("identity.json"), limit).is_err());
}

#[test]
fn a_file_past_the_bound_is_unreadable_and_one_at_it_is_read() {
    let f = fixture(&vec![b' '; 64 * 1024 + 1]);
    unreadable(record::read(&f.state), "one byte past the bound");
    // Exactly at the bound: read as a file (trailing whitespace is not JSON).
    let released = released_bytes();
    let mut padded = released.clone();
    padded.resize(64 * 1024, b' ');
    let f = fixture(&padded);
    assert!(
        record::read(&f.state).is_ok(),
        "whitespace-padded JSON is the same document"
    );
}

// ---------------------------------------------------------------------------
// Both released layouts: the same record, different directories.
// ---------------------------------------------------------------------------

#[test]
fn legacy_and_data_root_records_read_the_same() {
    // Legacy: the account's store. Data-root: the installation's own store.
    // The reader is given the directory and knows nothing else; each layout's
    // record is the same eight fields in a directory named by the device id.
    for base in [
        "legacy-account-store",
        "data-root-store/.anywhere-device-runtime",
    ] {
        let temp = tempfile::Builder::new()
            .prefix("device-mgmt-layout-")
            .tempdir()
            .expect("tempdir");
        let state = temp.path().join(base).join(layout_state(DEVICE_ID));
        fs::create_dir_all(&state).expect("state dir");
        fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).expect("mode");
        private_file(&state.join("identity.json"), &released_bytes());
        let record = accepted(record::read(&state));
        assert_eq!(record.device_id, DEVICE_ID);
    }
}

// ---------------------------------------------------------------------------
// What leaves the module.
// ---------------------------------------------------------------------------

#[test]
fn the_bearer_is_never_exposed_only_its_digest() {
    let record = accepted(parse(&record_json(), DEVICE_ID));
    let digest = record.token_sha256();
    assert_eq!(digest.len(), 64);
    assert!(
        digest
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    );
    // The digest is of the released token, computed the way sha2 computes it.
    let expected = {
        use sha2::{Digest, Sha256};
        let bytes = Sha256::digest(format!("dc1_{}", "A".repeat(43)).as_bytes());
        bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
    };
    assert_eq!(digest, expected);
    let facts = serde_json::to_string(&record.facts()).expect("serializes");
    assert!(!facts.contains("dc1_"), "the bearer leaked into the facts");
    assert!(
        !facts.contains(&"A".repeat(43)),
        "the bearer body leaked into the facts"
    );
}

/// No refusal carries installation material: the two errors hold no data, and
/// the record's own type cannot be printed.
#[test]
fn a_refusal_carries_no_installation_material() {
    // The errors compare and match; there is no payload to print.
    assert_ne!(RecordError::Unreadable, RecordError::Invalid);
    assert!(matches!(RecordError::Unreadable, RecordError::Unreadable));
    // A file holding a device id and a bearer-shaped string is refused
    // without either leaving the module.
    let f = fixture(br#"{"deviceId":"secret-device","token":"dc1_leak"}"#);
    invalid(record::read(&f.state), "a partial record");
}

/// The subcommand's argument rules and exit statuses. `dispatch` writes to
/// the process stdout on success, so success itself is exercised by the
/// binary-level test; here only what prints nothing.
#[test]
fn the_subcommand_refuses_bad_arguments_and_unreadable_records_with_fixed_statuses() {
    let f = fixture(&released_bytes());
    let run = |args: &[&str]| dispatch(Some("record".into()), args.iter().map(Into::into));
    // Argument refusals: 2, and they never touch the file.
    assert_eq!(run(&[]), std::process::ExitCode::from(2u8));
    assert_eq!(run(&["--state"]), std::process::ExitCode::from(2u8));
    assert_eq!(
        run(&["--state", "relative/path"]),
        std::process::ExitCode::from(2u8)
    );
    assert_eq!(
        run(&["--state", f.state.to_str().expect("utf8"), "--extra", "x"]),
        std::process::ExitCode::from(2u8)
    );
    assert_eq!(run(&["--other"]), std::process::ExitCode::from(2u8));
    assert_eq!(
        run(&["--state", "--state", f.state.to_str().expect("utf8")]),
        std::process::ExitCode::from(2u8)
    );
    // An unreadable record: 46.
    let missing = f.temp.path().join("anywhere-device-absent");
    assert_eq!(
        run(&["--state", missing.to_str().expect("utf8")]),
        std::process::ExitCode::from(46u8)
    );
    // A refused one: 46 as well.
    let bad = fixture(b"{}");
    assert_eq!(
        run(&["--state", bad.state.to_str().expect("utf8")]),
        std::process::ExitCode::from(46u8)
    );
}
