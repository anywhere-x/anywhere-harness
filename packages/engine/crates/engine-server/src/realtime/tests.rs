// @proves SV-03
use serde_json::Value;
use super::{
    wire::{self, MAX_FRAME_BYTES, Terminal},
    write_deadline::WRITE_TIMEOUT,
};

#[test]
fn observation_resource_limits_follow_the_machine_contract() {
    let schema: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../semantic/specs/05-sdk/contracts/agent-stream.schema.json"
    )))
    .unwrap();
    let limits = &schema["x-limits"];
    assert_eq!(limits["max_frame_bytes"], MAX_FRAME_BYTES);
    assert_eq!(limits["max_batch_bytes"], MAX_FRAME_BYTES);
    assert_eq!(limits["write_timeout_s"], WRITE_TIMEOUT.as_secs());
}

#[test]
fn counts_full_utf8_frame_and_never_truncates_an_oversize_payload() {
    let cursor = Some("obs2.scope.0.1");
    let shell_size = wire::session_frame("update", cursor, &"").unwrap().len();
    let remaining = MAX_FRAME_BYTES - shell_size;
    let mut text = "字".repeat(remaining / 3);
    text.push_str(&"a".repeat(remaining % 3));
    let exact = wire::session_frame("update", cursor, &text).unwrap();
    assert_eq!(exact.len(), MAX_FRAME_BYTES);
    drop(exact);
    text.push('a');
    let result = wire::session_frame("update", cursor, &text);
    assert!(matches!(result, Err(Terminal::FrameTooLarge)));
}
