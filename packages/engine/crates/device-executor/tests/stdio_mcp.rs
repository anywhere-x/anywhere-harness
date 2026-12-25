//! Builds against the isolated macOS fixture binding. See `loopback.mjs` for the wire assertions.
#![cfg(all(target_os = "macos", feature = "private-http-shell-test"))]
// @proves DV-24 DV-28 DV-29 DV-30 DV-31 DV-32 TL-23 TL-24 TL-26
// @scenario mcp-pool-invalid-close@51a3add4df5aba7d

use std::{env, path::Path, process::Command};

fn loopback(mode: &str) {
    let binary = Path::new(env!("CARGO_BIN_EXE_anywhere-device"));
    let fixture = binary.parent().unwrap().join("examples/http-shell-fixture");
    let node = env::var_os("ANYWHERE_TEST_NODE").unwrap_or_else(|| "node".into());
    let protocol = env::var_os("ANYWHERE_TEST_PROTOCOL_V11").expect(
        "ANYWHERE_TEST_PROTOCOL_V11 must name the isolated v11.js with the matching contract",
    );
    let script = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/local_ipc/mcp/loopback.mjs"
    );
    let status = Command::new(node)
        .arg(script)
        .arg(mode)
        .arg(binary)
        .arg(fixture)
        .arg(protocol)
        .status()
        .expect("start the synthetic MCP loopback");
    assert!(status.success(), "the {mode} synthetic MCP loopback failed");
}

#[test]
fn stdio_mcp_private_ipc_loopback() {
    loopback("ipc");
}

#[test]
fn stdio_mcp_authenticated_private_http_loopback() {
    loopback("http");
}

#[test]
fn http_shell_observations_leave_capacity_for_process_control() {
    let binary = Path::new(env!("CARGO_BIN_EXE_anywhere-device"));
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/http_shell_session.mjs");
    let fixture = binary.parent().unwrap().join("examples/http-shell-fixture");
    let node = env::var_os("ANYWHERE_TEST_NODE").unwrap_or_else(|| "node".into());
    let sdk = env::var_os("ANYWHERE_TEST_SDK_INDEX")
        .expect("ANYWHERE_TEST_SDK_INDEX must name the built SDK index.js");
    // The shipping capacity is 64; the saturation proof lowers the fixture to
    // 2 instead of parking 64 real observations: two pending ones fill it and
    // the third is refused while process control keeps its own lane (DV-32).
    let mut command = Command::new(node);
    command
        .arg(script)
        .arg(binary)
        .arg(fixture)
        .arg(sdk)
        .env("ANYWHERE_DEVICE_TEST_OBSERVATION_SLOTS", "2");
    let status = command
        .status()
        .expect("start the private HTTP Shell integration");
    assert!(status.success(), "the private HTTP Shell integration failed");
}
