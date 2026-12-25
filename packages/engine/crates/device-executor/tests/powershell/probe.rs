//! DV-21 on a real Windows host: the Device really starts PowerShell.
//!
//! Compiled only on Windows. Everything here needs an actual PowerShell, so
//! it cannot run anywhere else and is not pretended to. It checks what the
//! data rules in `selection.rs` assume and what no off-Windows test can:
//! that a selected interpreter starts, that the probe marker comes back
//! exactly, that the UTF-8 prefix leaves no BOM, that the working directory
//! arrives through `cwd` and not as a command, and that the trusted helper
//! environment is enough for PowerShell to run at all.
//!
//! PowerShell 5.1 is the acceptance baseline; PowerShell 7 is preferred when
//! present. Both are exercised, each only if this host has it.

use super::powershell::{
    PROBE_MARKER, candidates, helper_environment, launch_arguments, probe_directory, select,
};
use std::{collections::BTreeMap, io::Read, process::{Command, Stdio}, time::Duration};

/// Bound on one probe. The Node implementation gives a probe 3 seconds.
const PROBE_LIMIT: Duration = Duration::from_secs(3);

/// Read the process's environment as a case-folded map, the shape the rules take.
fn inherited() -> BTreeMap<String, String> {
    std::env::vars_os()
        .filter_map(|(name, value)| {
            let name = name.into_string().ok()?;
            let value = value.into_string().ok()?;
            Some((name.to_ascii_uppercase(), value))
        })
        .collect()
}

/// Run one program with `arguments`, in `directory`, with only `environment`.
/// Returns the exit status and everything written to stdout.
fn run(
    program: &str,
    arguments: &[String],
    directory: Option<&str>,
    environment: &BTreeMap<String, String>,
) -> std::io::Result<(Option<i32>, Vec<u8>)> {
    let mut command = Command::new(program);
    command
        .args(arguments)
        .env_clear()
        .envs(environment)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    if let Some(directory) = directory {
        command.current_dir(directory);
    }
    let mut child = command.spawn()?;
    let mut stdout = child.stdout.take().expect("stdout is piped");
    // The probe has a limit. A program that ignores it is not a usable
    // interpreter, and must not hang the test.
    let reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stdout.read_to_end(&mut bytes);
        bytes
    });
    let deadline = std::time::Instant::now() + PROBE_LIMIT;
    let status = loop {
        match child.try_wait()? {
            Some(status) => break status.code(),
            None if std::time::Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return Ok((None, Vec::new()));
            }
            None => std::thread::sleep(Duration::from_millis(10)),
        }
    };
    let bytes = reader.join().unwrap_or_default();
    Ok((status, bytes))
}

/// Every candidate on this host, through the same rules the Device uses.
fn host_candidates() -> Vec<String> {
    let env = inherited();
    let get = |name: &str| env.get(name).map(String::as_str);
    candidates(
        get("PROGRAMFILES"),
        get("SYSTEMROOT"),
        get("PATH").unwrap_or(""),
    )
}

/// Select an interpreter by really probing. The probe runs in the trusted
/// helper environment and in the interpreter's own directory.
///
/// Each candidate's stdout is kept in `output`, which outlives the probe, so
/// the selection rule borrows the real text rather than a stand-in. What each
/// candidate printed is reported when nothing is selected.
fn select_on_host() -> Result<String, String> {
    let env = inherited();
    let helper = helper_environment(&env).map_err(|_| "SystemRoot is not trusted on this host")?;
    let candidates = host_candidates();
    let arguments = launch_arguments(Some(&format!("Write-Output '{PROBE_MARKER}'"))).unwrap();
    let mut output = String::new();
    let mut seen = Vec::new();
    let selected = select(&candidates, |program, observe| {
        let directory = probe_directory(program);
        let (status, bytes) =
            match run(program, &arguments, directory.as_deref(), &helper) {
                Ok(result) => result,
                Err(error) => {
                    seen.push(format!("{program}: could not start ({error})"));
                    observe(None, "");
                    return;
                }
            };
        output.clear();
        output.push_str(&String::from_utf8_lossy(&bytes));
        seen.push(format!("{program}: status={status:?} stdout={output:?}"));
        observe(status, &output);
    });
    match selected {
        Ok(selected) => Ok(selected.shell),
        Err(_) => Err(format!(
            "no usable PowerShell; probed {} candidate(s): {}",
            seen.len(),
            seen.join(" | ")
        )),
    }
}

#[test]
fn a_powershell_is_selected_by_a_real_probe() {
    // DV-21: a running Windows device must find a PowerShell. There is no
    // fallback to Git Bash, WSL Bash or cmd.exe, so failure here is a real
    // failure of the host, not a reason to pick another shell.
    let shell = select_on_host().expect("this Windows host must provide a usable PowerShell");
    assert!(
        shell.to_ascii_lowercase().ends_with("pwsh.exe")
            || shell.to_ascii_lowercase().ends_with("powershell.exe"),
        "selected {shell}"
    );
    assert!(
        std::path::Path::new(&shell).is_absolute(),
        "the program path is absolute, got {shell}"
    );
}

#[test]
// @scenario windows-device-shell@9eccc62aac11e19f
fn powershell_5_1_is_the_acceptance_baseline() {
    // DV-21: Windows PowerShell 5.1 ships with the system and is the minimum
    // a host must provide.
    let env = inherited();
    let root = env.get("SYSTEMROOT").expect("SystemRoot");
    let system = format!(r"{}\System32\WindowsPowerShell\v1.0\powershell.exe", root.trim_end_matches('\\'));
    let helper = helper_environment(&env).unwrap();
    let arguments = launch_arguments(Some("$PSVersionTable.PSVersion.Major")).unwrap();
    let (status, bytes) = run(&system, &arguments, Some(&root), &helper).expect("start Windows PowerShell");
    assert_eq!(status, Some(0), "5.1 must start in the trusted helper environment");
    let text = String::from_utf8_lossy(&bytes);
    assert_eq!(text.trim(), "5", "the system shell reports major version 5");
}

#[test]
fn the_utf8_prefix_leaves_no_bom_and_the_output_is_utf8() {
    let shell = select_on_host().expect("a PowerShell");
    let env = inherited();
    let helper = helper_environment(&env).unwrap();
    let directory = probe_directory(&shell);
    // Non-ASCII text exercises the encoding the prefix sets up.
    let arguments = launch_arguments(Some("Write-Output '中文'")).unwrap();
    let (status, bytes) = run(&shell, &arguments, directory.as_deref(), &helper).expect("start");
    assert_eq!(status, Some(0));
    assert!(
        !bytes.starts_with(&[0xEF, 0xBB, 0xBF]),
        "no BOM may be injected, got {:?}",
        &bytes[..bytes.len().min(3)]
    );
    let text = String::from_utf8_lossy(&bytes);
    assert_eq!(text.trim(), "中文", "non-ASCII output keeps its characters");
}

#[test]
// @scenario windows-device-shell@9eccc62aac11e19f
fn the_working_directory_arrives_through_cwd_not_as_a_command() {
    let shell = select_on_host().expect("a PowerShell");
    let env = inherited();
    let helper = helper_environment(&env).unwrap();
    // A directory whose name contains a space and a single quote: if it were
    // concatenated onto the command as `cd <path>` it would break the script.
    let fixture = tempfile::tempdir().unwrap();
    let tricky = fixture.path().join("it's a dir");
    std::fs::create_dir(&tricky).unwrap();
    let directory = tricky.to_str().unwrap();
    // The prefix enters the process's working directory; ask where we are.
    let arguments = launch_arguments(Some("(Get-Location).Path")).unwrap();
    let (status, bytes) = run(&shell, &arguments, Some(directory), &helper).expect("start");
    assert_eq!(status, Some(0), "a quoted directory must not break the launch");
    let text = String::from_utf8_lossy(&bytes);
    let reported = std::path::Path::new(text.trim());
    assert!(
        reported.ends_with("it's a dir"),
        "the shell is in the directory passed through cwd, got {:?}",
        text.trim()
    );
}

#[test]
fn an_empty_command_is_refused_before_anything_starts() {
    assert!(launch_arguments(Some("")).is_err());
    assert!(launch_arguments(Some("   ")).is_err());
}
