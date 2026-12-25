//! Measure the restricted Linux launch before advertising Bubblewrap.

use std::{
    fs,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    time::Instant,
};

use super::{
    Environment, PROBE_TIME, Sandbox, Shell, capture,
    launch::{self, sandbox_linux},
    sandbox::{Account, Policy},
};

const PROBE: &str = r#"
set -eu
[ "$(pwd -P)" = "$PWD" ]
[ "$(cat ../readonly/sample)" = baseline ]
if cat ../hidden/sample >/dev/null 2>&1; then exit 61; fi
if (printf changed > ../readonly/sample) 2>/dev/null; then exit 62; fi
if (printf changed > ../hidden/sample) 2>/dev/null; then exit 63; fi
if IFS= read -r stdin_line; then exit 64; fi
printf confirmed > confirmed
"#;

struct Fixture(PathBuf);

impl Fixture {
    fn create() -> std::io::Result<Self> {
        let parent = fs::canonicalize("/tmp")?;
        let mut random = [0; 16];
        getrandom::fill(&mut random).map_err(|_| std::io::ErrorKind::Other)?;
        let root = parent.join(format!(".anywhere-sandbox-{:032x}", u128::from_be_bytes(random)));
        fs::DirBuilder::new().mode(0o700).create(&root)?;
        let fixture = Self(root);
        for directory in ["write", "readonly", "hidden"] {
            fs::create_dir(fixture.0.join(directory))?;
        }
        for path in ["readonly/sample", "hidden/sample"] {
            fs::write(fixture.0.join(path), b"baseline")?;
        }
        Ok(fixture)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub(super) fn verify(account: &Account, cancelled: &dyn Fn() -> bool) -> Sandbox {
    match measure(account, cancelled) {
        Ok(identity) => Sandbox::Bubblewrap(identity),
        Err(reason) => Sandbox::BubblewrapUnavailable(reason),
    }
}

/// The explicit request's re-validation (Device v11 `probe_sandbox: true`,
/// DV-09). Returns the fact to report, which is also what the Shell keeps.
///
/// Only `Shell::probe_sandbox` calls this; the start-up `verify` never does,
/// and neither does a plain `capabilities` read. `current` is the fact the
/// Shell has been launching against:
///
/// - `Bubblewrap(identity)`: the executable is looked at again. The same
///   identity returns the measured fact untouched, so an unchanged host
///   re-runs nothing. A changed one is **not** carried forward: the launch
///   path compares every new plan against the recorded identity, so keeping
///   the old one here would either refuse a host that is still fine or, worse,
///   let a replaced binary be vouched for by the old measurement. It is
///   measured again instead, and a failed measurement becomes `none`.
/// - `BubblewrapUnavailable(reason)`: an earlier measurement failed, so the
///   host is measured again.
pub(super) fn revalidate(
    account: &Account,
    current: &Sandbox,
    cancelled: &dyn Fn() -> bool,
) -> Option<Sandbox> {
    match current {
        Sandbox::Bubblewrap(verified) => {
            let Some(trusted) = sandbox_linux::trusted_bwrap() else {
                return Some(Sandbox::BubblewrapUnavailable(
                    sandbox_linux::REASON_NO_TRUSTED,
                ));
            };
            // Same binary: the measured fact stands and nothing is re-run.
            if &trusted.identity == verified {
                return None;
            }
        }
        Sandbox::BubblewrapUnavailable(_) => {}
        Sandbox::Seatbelt | Sandbox::Unavailable => return None,
    }
    Some(verify(account, cancelled))
}

fn measure(account: &Account, cancelled: &dyn Fn() -> bool) -> Result<String, &'static str> {
    let unavailable = sandbox_linux::REASON_OTHER;
    if cancelled() {
        return Err(unavailable);
    }
    // Do not create probe data on a host without a candidate mechanism.
    sandbox_linux::trusted_bwrap().ok_or(sandbox_linux::REASON_NO_TRUSTED)?;
    sandbox_linux::host_abi().ok_or(sandbox_linux::REASON_ABI)?;
    let fixture = Fixture::create().map_err(|_| unavailable)?;
    let root = fixture.0.to_str().ok_or(unavailable)?;
    let cwd = fixture.0.join("write");
    let policy: Policy = serde_json::from_str(
        r#"{"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{"writable":["write"],"read_denied":["hidden"]}}"#,
    ).map_err(|_| unavailable)?;
    let executable = std::env::current_exe().map_err(|_| unavailable)?;
    let plan = policy.linux_plan(root, &cwd, executable, &[])
        .map_err(|fault| fault.code_and_detail().1)?;
    let shell = Shell::with_sandbox(account.clone(), Sandbox::Unavailable);
    let bootstrap = shell.bootstrap(&cwd, Some(PROBE.to_owned()), Environment::default(), false)
        .map_err(|_| unavailable)?;
    let launch::Started { mut job, mut output, .. } = launch::start_linux(
        &cwd, &plan, &bootstrap, &|| Ok(()), cancelled,
    ).map_err(|fault| fault.code_and_detail().1)?;
    let observed = capture(&mut job, &mut output, 0, Instant::now() + PROBE_TIME, cancelled, None)
        .map_err(|_| unavailable)?;
    if observed.timed_out || !observed.status.success()
        || fs::read(cwd.join("confirmed")).as_deref().ok() != Some(b"confirmed".as_slice())
        || ["readonly/sample", "hidden/sample"].iter().any(|path|
            fs::read(fixture.0.join(path)).as_deref().ok() != Some(b"baseline".as_slice()))
    {
        return Err(unavailable);
    }
    Ok(plan.identity)
}
