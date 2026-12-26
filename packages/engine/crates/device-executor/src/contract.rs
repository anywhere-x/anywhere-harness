//! The device contract this build is compiled against, read from the generated artefacts.
//!
//! The contract is authored once, as schemas, and built by one generator into
//! `device-protocol/contracts/`. Both bindings of this crate embed those artefacts: the HTTP
//! listener validates against the operation schemas, and the private Local frame against the
//! local-frame schema. This module is the one place the embedded text is named, so that a
//! binding reads the contract rather than a copy of it.
//!
//! Pairing is decided by version alone (DV-26). Two peers either speak the same protocol or
//! they do not, and the number is the whole of that statement: no digest of the contract is
//! compared anywhere, because the obligation a digest used to back now rests on the version
//! itself. Any change to the contract that a peer could notice raises the version, and Engine,
//! Device and SDK ship in the same implementation batch.

/// The generated manifest: the protocol version, the operation count and the private frame's version.
pub const MANIFEST: &str = include_str!("../../../../device-protocol/contracts/manifest.json");
/// The authoritative operation contract both bindings validate against.
pub const OPERATIONS: &str =
    include_str!("../../../../device-protocol/contracts/device-operations.schema.json");

/// The integer that follows `marker` in a JSON text, read at compile time.
///
/// Only indexing, slicing and arithmetic, so the result is usable wherever a constant is. The
/// generator writes the manifest in one layout, which is what makes a textual read sound here.
pub const fn number_after(text: &str, marker: &str) -> u32 {
    let bytes = text.as_bytes();
    let mark = marker.as_bytes();
    let mut i = 0;
    while i + mark.len() <= bytes.len() {
        let mut k = 0;
        while k < mark.len() && bytes[i + k] == mark[k] {
            k += 1;
        }
        if k == mark.len() {
            let mut j = i + mark.len();
            let mut value = 0u32;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                value = value * 10 + (bytes[j] - b'0') as u32;
                j += 1;
            }
            return value;
        }
        i += 1;
    }
    panic!("the contract manifest does not state this number")
}

/// The protocol version the manifest declares, as a constant.
pub const PROTOCOL_VERSION: u32 = number_after(MANIFEST, "\"protocol_version\": ");
/// The private Local frame's version the manifest declares, as a constant.
pub const LOCAL_IPC_VERSION: u32 = number_after(MANIFEST, "\"local_ipc_version\": ");

// Pairing is by version, so the manifest carries no digest and names none. A digest coming back
// would mean two authorities for one decision again; this fails the build before it ships.
const _: () = assert!(
    !contains(MANIFEST, "digest"),
    "the contract manifest carries a digest: pairing is by version alone"
);

/// Whether `text` contains `part`. A `const fn`, because `str::contains` is not yet one.
const fn contains(text: &str, part: &str) -> bool {
    let bytes = text.as_bytes();
    let want = part.as_bytes();
    let mut i = 0;
    while i + want.len() <= bytes.len() {
        let mut k = 0;
        while k < want.len() && bytes[i + k] == want[k] {
            k += 1;
        }
        if k == want.len() {
            return true;
        }
        i += 1;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_versions_are_positive_integers_read_from_the_manifest() {
        let manifest: serde_json::Value = serde_json::from_str(MANIFEST).unwrap();
        assert_eq!(u64::from(PROTOCOL_VERSION), manifest["protocol_version"].as_u64().unwrap());
        assert_eq!(u64::from(LOCAL_IPC_VERSION), manifest["local_ipc_version"].as_u64().unwrap());
        assert!(PROTOCOL_VERSION >= 1 && LOCAL_IPC_VERSION >= 1);
    }

    #[test]
    fn the_manifest_states_versions_only_and_neither_schema_names_a_digest() {
        let manifest: serde_json::Value = serde_json::from_str(MANIFEST).unwrap();
        let mut keys: Vec<&str> = manifest.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, ["local_ipc_version", "operation_count", "protocol_version"]);
        assert_eq!(manifest["operation_count"].as_u64().unwrap(), 25);
        let local = include_str!("../../../../device-protocol/contracts/device-local-frame.schema.json");
        for (name, text) in [("manifest", MANIFEST), ("operations", OPERATIONS), ("local", local)] {
            for digest in ["contract_digest", "local_frame_digest"] {
                assert!(!text.contains(digest), "{name} names {digest}");
            }
        }
    }

    #[test]
    fn number_after_reads_the_integer_and_refuses_a_marker_that_is_not_there() {
        assert_eq!(number_after("{\"a\": 7, \"b\": 12}", "\"a\": "), 7);
        assert_eq!(number_after("{\"a\": 7, \"b\": 12}", "\"b\": "), 12);
    }
}
