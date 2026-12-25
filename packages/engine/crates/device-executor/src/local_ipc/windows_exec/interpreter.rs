use std::{
    io::Read,
    path::PathBuf,
    time::{Duration, Instant},
};

use super::super::powershell_rules::{
    POWERSHELL_SYNTAX, PROBE_MARKER, candidates, helper_environment, launch_arguments,
    probe_directory, select as select_interpreter,
};
use super::{
    Ceiling, Exec, TICK,
    foreground::{Failed, Handed, run_or_hand_over},
    terminal::{Opened, open_terminal},
};

/// Bound on one interpreter probe. The Node implementation gives it 3 seconds.
const PROBE_TIME: Duration = Duration::from_secs(3);

/// The interpreter DV-21 selected, fixed for the host's life, together with the
/// trusted environment a launch runs in.
///
/// The `program` is the absolute path the probe actually accepted — not a name
/// like `powershell` and not a path rebuilt from `SystemRoot`. That is DV-21's
/// requirement: the program the Device reports and the program it launches must
/// be the same fixed absolute path, so a change of `PATH` mid-life cannot swap
/// it out from under a running session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selected {
    /// The absolute path that passed the probe. Reported as-is.
    pub program: String,
    /// The DV-21 syntax string declared alongside it.
    pub syntax: &'static str,
    /// The trusted environment whitelist a launch runs in.
    pub environment: Vec<(String, String)>,
}

/// Probe every DV-21 candidate once and keep the result. `None` means no usable
/// PowerShell; there is no fallback to another shell.
pub fn select() -> Option<Selected> {
    let inherited = inherited_environment();
    let helper = helper_environment(&inherited).ok()?;
    let candidates = candidates(
        inherited.get("PROGRAMFILES").map(String::as_str),
        inherited.get("SYSTEMROOT").map(String::as_str),
        inherited.get("PATH").map(String::as_str).unwrap_or(""),
    );
    let arguments = launch_arguments(Some(&format!("Write-Output '{PROBE_MARKER}'"))).ok()?;
    let mut seen = String::new();
    let selected = select_interpreter(&candidates, |program, observe| {
        let directory = probe_directory(program);
        let (status, bytes) = match probe_run(
            program,
            &arguments,
            directory.as_deref(),
            &helper,
        ) {
            Ok(result) => result,
            Err(_) => {
                observe(None, "");
                return;
            }
        };
        seen.clear();
        seen.push_str(&String::from_utf8_lossy(&bytes));
        observe(status, &seen);
    })
    .ok()?;
    // The environment the interpreter runs in: the DV-21 whitelist, upper-cased
    // and sorted, which is the shape a Windows environment block requires.
    let mut environment: Vec<(String, String)> = helper.into_iter().collect();
    environment.sort_by(|a, b| a.0.cmp(&b.0));
    Some(Selected {
        program: selected.shell,
        syntax: POWERSHELL_SYNTAX,
        environment,
    })
}

/// Read this process's environment with upper-cased names, the shape the DV-21
/// rules take.
fn inherited_environment() -> std::collections::BTreeMap<String, String> {
    std::env::vars_os()
        .filter_map(|(name, value)| {
            let name = name.into_string().ok()?;
            let value = value.into_string().ok()?;
            Some((name.to_ascii_uppercase(), value))
        })
        .collect()
}

/// Run one probe with only `environment`, returning its exit code and stdout.
/// Bounded, and killed at the deadline. This is a `std::process` probe, not a
/// Job launch: a probe is over in milliseconds and owns nothing.
fn probe_run(
    program: &str,
    arguments: &[String],
    directory: Option<&str>,
    environment: &std::collections::BTreeMap<String, String>,
) -> std::io::Result<(Option<i32>, Vec<u8>)> {
    use std::process::{Command, Stdio};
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
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| std::io::ErrorKind::BrokenPipe)?;
    let reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stdout.read_to_end(&mut bytes);
        bytes
    });
    let deadline = Instant::now() + PROBE_TIME;
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Ok((None, Vec::new()));
        }
        std::thread::sleep(TICK);
    };
    let bytes = reader.join().unwrap_or_default();
    Ok((status.code(), bytes))
}

impl Selected {
    /// Run one foreground command, handing the tree over still running when
    /// the budget runs out and `keep_on_budget` is set. The same program path
    /// and environment every launch on this host uses; see
    /// [`run_or_hand_over`].
    pub fn run_or_hand_over(
        &self,
        exec: &Exec,
        ceiling: &Ceiling,
        cancelled: &dyn Fn() -> bool,
        keep_on_budget: bool,
        execution: Option<&super::super::exec_control::Execution<'_>>,
        launch: impl FnOnce(&anywhere_device_job_windows::Program<'_>) -> Result<anywhere_device_job_windows::Started, super::Fault>,
    ) -> Result<Handed, Failed> {
        run_or_hand_over(
            &PathBuf::from(&self.program),
            &self.environment,
            exec,
            ceiling,
            cancelled,
            keep_on_budget,
            execution,
            launch,
        )
    }

    /// Open one terminal with this fixed interpreter. The same program path
    /// and the same trusted environment `run` uses, so a terminal and an
    /// `exec` on one host can never run two different interpreters.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn open_terminal(
        &self,
        raw: &serde_json::value::RawValue,
        ceiling: &Ceiling,
        recheck_admission: &dyn Fn() -> Result<(), super::Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Opened, super::Fault> {
        open_terminal(self, false, raw, ceiling, recheck_admission, cancelled)
    }
}
