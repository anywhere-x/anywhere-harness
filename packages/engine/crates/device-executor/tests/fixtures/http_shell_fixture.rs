//! Private HTTP execution fixture. This example is outside the shipping CLI.

use std::process::ExitCode;

use anywhere_device_executor::{http, local_ipc};

fn main() -> ExitCode {
    if let Some(status) = local_ipc::internal_child() {
        return status;
    }
    match http::run_private_shell_fixture(std::env::args_os().skip(1)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
