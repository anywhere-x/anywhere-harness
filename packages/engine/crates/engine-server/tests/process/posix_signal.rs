use super::*;

#[test]
// @scenario execution-workers-shutdown@3bfb546dbac2d32b
fn posix_sigterm_exits_cleanly_with_parent_pipe_and_idle_http_socket_open() {
    use rustix::process::{Pid, Signal, kill_process};
    let cwd = tempdir().unwrap();
    let mut process = Process::spawn(&mut no_file_command(cwd.path()));
    let address = process.address();
    let socket = TcpStream::connect_timeout(&address, HTTP_BUDGET).unwrap();
    kill_process(
        Pid::from_raw(process.child.id().try_into().unwrap()).unwrap(),
        Signal::TERM,
    )
    .unwrap();
    assert!(process.expect_exit().success());
    drop(socket);
}
