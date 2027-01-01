//! The device contract this Engine is compiled against, read from the generated artefacts.
//!
//! The contract is authored once, as schemas, and built by one generator into
//! `device-protocol/contracts/`. The Engine validates every frame it sends or accepts against those
//! files, and the Device and the SDK embed the very same ones. This module is the single place the
//! Engine names them, so a binding reads the contract rather than a copy of it, and the two versions
//! it states are each declared once instead of being written out wherever they are needed.
//!
//! Pairing is decided by version alone (DV-26). Two peers either speak the same protocol or they
//! do not, and the number is the whole of that statement: no digest of the contract is compared
//! anywhere. Any change to the contract that a peer could notice raises the version, and Engine,
//! Device and SDK ship in the same implementation batch.

/// The generated manifest: the protocol version, the operation count and the private frame's version.
pub(crate) const MANIFEST: &str = include_str!("../../../../device-protocol/contracts/manifest.json");
/// The authoritative operation contract, which every frame is validated against.
pub(crate) const OPERATIONS: &str =
    include_str!("../../../../device-protocol/contracts/device-operations.schema.json");

/// The integer that follows `marker` in a JSON text, read at compile time.
///
/// Only indexing, slicing and arithmetic, so the result is usable wherever a constant is. The
/// generator writes the manifest in one layout, which is what makes a textual read sound here.
pub(crate) const fn number_after(text: &str, marker: &str) -> u32 {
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

/// The protocol version the manifest declares: the one number pairing rests on.
pub(crate) const PROTOCOL_VERSION: u32 = number_after(MANIFEST, "\"protocol_version\": ");
/// The private Local frame's version the manifest declares.
pub(crate) const LOCAL_IPC_VERSION: u32 = number_after(MANIFEST, "\"local_ipc_version\": ");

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
    fn the_manifest_states_versions_a_count_and_no_digest() {
        let manifest: serde_json::Value = serde_json::from_str(MANIFEST).unwrap();
        let mut keys: Vec<&str> = manifest.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, ["local_ipc_version", "operation_count", "protocol_version", "reverse_ipc_version"]);
        for digest in ["contract_digest", "local_frame_digest"] {
            assert!(!MANIFEST.contains(digest), "the manifest names {digest}");
            assert!(!OPERATIONS.contains(digest), "the operations schema names {digest}");
        }
    }

    #[test]
    fn the_manifest_operation_count_is_the_number_the_schema_enumerates() {
        // The manifest does not vouch for itself: the count it states is the number of operations
        // the operation schema actually lists.
        let manifest: serde_json::Value = serde_json::from_str(MANIFEST).unwrap();
        let schema: serde_json::Value = serde_json::from_str(OPERATIONS).unwrap();
        let catalog = schema["$defs"]["operation"]["enum"].as_array().unwrap();
        assert_eq!(manifest["operation_count"].as_u64(), Some(catalog.len() as u64));
    }
}
