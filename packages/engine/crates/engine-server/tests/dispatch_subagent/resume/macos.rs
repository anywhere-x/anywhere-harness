use super::*;

#[cfg(target_os = "macos")]
#[tokio::test]
// @scenario long-session-reads-committed-views@3a087199dc5822f2
async fn approval_child_result_and_process_reconnect_share_one_sqlite_session() {
    let (short_windows, short_child, short_process) = approval_recovery_and_child_result(Some(136)).await.unwrap();
    let (long_windows, long_child, long_process) = approval_recovery_and_child_result(Some(1136)).await.unwrap();
    assert_eq!(short_windows, long_windows);
    // Separate runs can encode slightly different timestamp and duration widths.
    assert!(short_child.abs_diff(long_child) <= 32, "child delta bytes: {short_child}/{long_child}");
    assert!(short_process.abs_diff(long_process) <= 32, "process delta bytes: {short_process}/{long_process}");
}
