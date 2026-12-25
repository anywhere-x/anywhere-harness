use std::{
    ffi::OsString,
    io::{self, IsTerminal},
    process::ExitCode,
};

use anywhere_device_executor::{
    http,
    local_ipc::{LocalDevice, internal_child},
};

const LOCAL_USAGE: &str = "anywhere-device local-ipc";

fn main() -> ExitCode {
    if let Some(status) = internal_child() {
        return status;
    }
    let mut args = std::env::args_os().skip(1);
    let subcommand = args.next();
    let result = match subcommand.as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("http") => http::run(args).map_err(|error| error.to_string()),
        // A management subcommand for the account that renews the listener's
        // leaf: it reports its outcome in its exit status (0 confirmed, 3
        // confirmed mismatch, 4 could not confirm) and prints its own line.
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        Some("active-leaf") => return http::active_leaf::dispatch(args),
        // Linux installation management returns a status for each operation.
        #[cfg(target_os = "linux")]
        Some("record" | "confirm-run" | "install-manual" | "manual-start" | "manual-stop" | "manual-upgrade" | "upgrade") => {
            return http::install_management::dispatch(subcommand.clone(), args);
        }
        #[cfg(target_os = "windows")]
        Some("sandbox-notice") if args.next().is_none() => {
            print!("{}", include_str!("../../../device-job-windows/NOTICE"));
            Ok(())
        }
        #[cfg(target_os = "windows")]
        Some("sandbox-account") => sandbox_account(args),
        Some("local-ipc") => serve_local(args),
        Some("reverse-ipc") => http::reverse_ipc::run(args),
        _ => Err(format!("Usage:\n{LOCAL_USAGE}\n{}", http::USAGE)),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(target_os = "windows")]
fn sandbox_account(mut args: impl Iterator<Item = OsString>) -> Result<(), String> {
    use anywhere_device_job_windows::sandbox_account::{Status, account_name, elevated_provision_worker, initialize, initialize_interactive, probe_launch, status, worker_command, worker_probe, worker_terminal};

    const USAGE: &str = "anywhere-device sandbox-account <status|init|setup|probe>";
    let command = args.next().ok_or(USAGE)?;
    if command == "__provision" {
        let key = args.next().ok_or(USAGE)?;
        let owner = args.next().ok_or(USAGE)?;
        let pid = args.next().and_then(|arg| arg.to_str()?.parse::<u32>().ok()).ok_or(USAGE)?;
        if args.next().is_some() { return Err(USAGE.into()); }
        return elevated_provision_worker(key.to_str().ok_or(USAGE)?, owner.to_str().ok_or(USAGE)?, pid)
            .map_err(|error| error.to_string());
    }
    if matches!(command.to_str(), Some("__worker-probe" | "__worker-command" | "__worker-terminal")) {
        let key = args.next().ok_or(USAGE)?;
        let broker = args.next().and_then(|arg| arg.to_str()?.parse::<u32>().ok()).ok_or(USAGE)?;
        if args.next().is_some() { return Err(USAGE.to_owned()); }
        let key = key.to_str().ok_or(USAGE)?;
        let result = if command == "__worker-probe" {
            worker_probe(key, broker)
        } else if command == "__worker-terminal" {
            worker_terminal(key, broker)
        } else {
            worker_command(key, broker)
        };
        return result.map_err(|error| error.to_string());
    }
    if args.next().is_some() {
        return Err(USAGE.to_owned());
    }
    let reported = match command.to_str() {
        Some("status") => status(),
        Some("init") => initialize(),
        Some("setup") => initialize_interactive(),
        Some("probe") => probe_launch(),
        _ => return Err(USAGE.to_owned()),
    }
    .map_err(|error| error.to_string())?;
    println!("{}", serde_json::json!({
        "account": account_name().map_err(|error| error.to_string())?,
        "status": match reported {
            Status::Ready => "ready",
            Status::Unprovisioned => "unprovisioned",
        },
    }));
    Ok(())
}

fn serve_local(mut args: impl Iterator<Item = OsString>) -> Result<(), String> {
    if args.next().is_some() { return Err(LOCAL_USAGE.to_owned()); }
    if io::stdin().is_terminal() || io::stdout().is_terminal() {
        return Err("Local device requires dedicated inherited stdin and stdout".to_owned());
    }
    LocalDevice::new()
        .and_then(|device| device.serve_stdio())
        .map_err(|error| error.to_string())
}
