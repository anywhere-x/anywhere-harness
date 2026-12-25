//! DV-21 at the selection rules: the Device probes PowerShell in a fixed
//! order, accepts one only on a clean probe, launches it with the caller's
//! command intact, and starts it in a trusted environment.
//!
//! Every expectation below was produced by running the Node `platform.ts`
//! implementation (`selectWindowsShell`, `shellLaunch`,
//! `windowsHelperEnvironment`) with the same synthetic input. They record what
//! the shipped implementation does, so the two cannot drift apart silently.
//! None of this spawns anything: it is the data half of DV-21, and runs on
//! every host. Starting a real PowerShell is `probe.rs`, which runs only on
//! Windows.

use super::powershell::{
    self, Invalid, POWERSHELL_CWD, POWERSHELL_UTF8, PROBE_MARKER, Selection, Unavailable,
    Untrusted, candidates, helper_environment, launch_arguments, select,
};
use std::collections::BTreeMap;

const PROGRAM_FILES: &str = r"C:\Program Files";
const SYSTEM_ROOT: &str = r"C:\Windows";
const PATH: &str = r#"C:\custom;"C:\quoted dir";relative;D:\tools"#;

fn environment(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_ascii_uppercase(), (*value).to_owned()))
        .collect()
}

/// A probe that reports a clean pass: exit 0 and the marker on stdout.
fn passed(_: &str, observe: &mut dyn FnMut(Option<i32>, &str)) {
    observe(Some(0), PROBE_MARKER);
}

/// A probe that reports a failure: exit 1 and nothing on stdout.
fn failed(_: &str, observe: &mut dyn FnMut(Option<i32>, &str)) {
    observe(Some(1), "");
}

#[test]
// @scenario windows-device-shell@9eccc62aac11e19f
fn probes_powershell_7_then_system_5_1_and_never_another_shell() {
    let order = candidates(Some(PROGRAM_FILES), Some(SYSTEM_ROOT), PATH);
    assert_eq!(
        order,
        [
            r"C:\Program Files\PowerShell\7\pwsh.exe",
            r"C:\custom\pwsh.exe",
            r"C:\quoted dir\pwsh.exe",
            r"D:\tools\pwsh.exe",
            r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe",
            r"C:\custom\powershell.exe",
            r"C:\quoted dir\powershell.exe",
            r"D:\tools\powershell.exe",
        ]
    );
    // No candidate is Git Bash, WSL or cmd.exe, whatever PATH holds.
    let hostile = candidates(Some(PROGRAM_FILES), Some(SYSTEM_ROOT), r"C:\Git\bin;C:\Windows\System32");
    assert!(hostile.iter().all(|item| {
        !item.to_ascii_lowercase().contains("bash")
            && !item.to_ascii_lowercase().contains("wsl")
            && !item.to_ascii_lowercase().contains("cmd.exe")
    }));
}

#[test]
fn relative_path_entries_are_skipped_and_quotes_are_removed() {
    let only = candidates(None, None, r#"relative;"C:\quoted";C:\plain"#);
    assert_eq!(
        only,
        [
            r"C:\quoted\pwsh.exe",
            r"C:\plain\pwsh.exe",
            r"C:\quoted\powershell.exe",
            r"C:\plain\powershell.exe",
        ]
    );
}

#[test]
fn an_invalid_system_root_or_program_files_adds_no_candidate() {
    // DV-21: the program path is a fixed absolute path. A relative value or an
    // unnamed UNC root names no fixed location, so neither yields a candidate.
    assert!(candidates(Some("relative"), Some("relative"), "").is_empty());
    assert!(candidates(Some(r"\\root"), Some(r"\\root"), "").is_empty());
    // A bare drive root is a real location, as `path.win32` treats it.
    let drive_root = candidates(Some("C:\\"), None, "");
    assert_eq!(drive_root, [r"C:\PowerShell\7\pwsh.exe"]);
    // Without both, only PATH contributes.
    assert_eq!(
        candidates(None, None, r"C:\dir"),
        [r"C:\dir\pwsh.exe", r"C:\dir\powershell.exe"]
    );
}

/// The Node implementation filters relative entries out of PATH but applies
/// no such check to `PROGRAMFILES` or `SYSTEMROOT`: given `relative` it
/// builds `relative\PowerShell\7\pwsh.exe` as a candidate. DV-21 requires the
/// program path to be absolute, so these rules refuse it. The difference is
/// recorded here on purpose; it is a stricter reading of the constraint, not
/// an accident to be reconciled silently.
#[test]
fn a_relative_or_unnamed_program_files_is_refused_where_node_admits_it() {
    assert!(candidates(Some("relative"), None, "").is_empty());
    assert!(candidates(Some(r"\\root"), None, "").is_empty());
    assert!(candidates(None, Some("relative"), "").is_empty());
    assert!(candidates(None, Some(r"\\root"), "").is_empty());
}

#[test]
fn duplicate_directories_are_probed_once() {
    assert_eq!(
        candidates(None, None, r"C:\dir;C:\dir;C:\other"),
        [
            r"C:\dir\pwsh.exe",
            r"C:\other\pwsh.exe",
            r"C:\dir\powershell.exe",
            r"C:\other\powershell.exe",
        ]
    );
}

#[test]
fn the_first_clean_probe_wins_and_the_program_path_is_absolute() {
    let order = candidates(Some(PROGRAM_FILES), Some(SYSTEM_ROOT), PATH);
    let selected = select(&order, passed).unwrap();
    assert_eq!(
        selected,
        Selection {
            shell: r"C:\Program Files\PowerShell\7\pwsh.exe".to_owned(),
            syntax: powershell::POWERSHELL_SYNTAX,
        }
    );
    assert!(selected.shell.contains('\\'), "the selection is an absolute Windows path");
}

#[test]
fn a_failing_candidate_is_skipped_and_the_system_shell_takes_over() {
    let order = candidates(Some(PROGRAM_FILES), Some(SYSTEM_ROOT), PATH);
    let mut probed = Vec::new();
    let selected = select(&order, |program, observe| {
        probed.push(program.to_owned());
        // Every PowerShell 7 is broken on this host.
        if program.ends_with("pwsh.exe") {
            failed(program, observe)
        } else {
            passed(program, observe)
        }
    })
    .unwrap();
    assert_eq!(
        selected.shell,
        r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe"
    );
    // The system shell is reached after all four PowerShell 7 candidates.
    assert_eq!(probed.len(), 5);
}

#[test]
fn stdout_must_be_the_marker_alone() {
    let order = candidates(Some(PROGRAM_FILES), Some(SYSTEM_ROOT), PATH);
    for stdout in ["", "anywhere-powershel", "xanywhere-powershell", "anywhere-powershell\nextra"] {
        let selected = select(&order, |_, observe| observe(Some(0), stdout));
        assert_eq!(selected.unwrap_err(), Unavailable, "accepted {stdout:?}");
    }
    // Surrounding whitespace is the line ending a console adds; it is not content.
    assert!(select(&order, |_, observe| observe(Some(0), " anywhere-powershell \r\n")).is_ok());
}

#[test]
fn a_non_zero_or_unrunnable_probe_is_not_a_pass() {
    let order = candidates(Some(PROGRAM_FILES), Some(SYSTEM_ROOT), PATH);
    assert_eq!(select(&order, failed).unwrap_err(), Unavailable);
    // `None` is a program that could not be run at all.
    assert_eq!(
        select(&order, |_, observe| observe(None, PROBE_MARKER)).unwrap_err(),
        Unavailable
    );
    assert_eq!(
        select(&order, |_, observe| observe(Some(127), PROBE_MARKER)).unwrap_err(),
        Unavailable
    );
}

#[test]
// @scenario windows-device-shell@9eccc62aac11e19f
fn nothing_usable_is_an_explicit_failure_not_a_fallback() {
    // DV-21: no automatic switch to Git Bash, WSL Bash or cmd.exe.
    assert_eq!(select(&[], passed).unwrap_err(), Unavailable);
    assert_eq!(select(&candidates(Some(r"C:\Git"), None, ""), failed).unwrap_err(), Unavailable);
}

#[test]
fn a_command_runs_non_interactively_with_the_prefixes_then_the_verbatim_text() {
    let arguments = launch_arguments(Some("Write-Output 1")).unwrap();
    assert_eq!(
        arguments[..4],
        ["-NoLogo", "-NoProfile", "-NonInteractive", "-Command"]
    );
    assert_eq!(arguments[4], format!("{POWERSHELL_UTF8}{POWERSHELL_CWD}Write-Output 1"));
}

#[test]
fn the_command_text_is_not_rewritten() {
    let nasty = "  $x = \"ä 中\"; Write-Output $x  ";
    let arguments = launch_arguments(Some(nasty)).unwrap();
    assert_eq!(
        arguments[4],
        format!("{POWERSHELL_UTF8}{POWERSHELL_CWD}{nasty}")
    );
}

#[test]
fn a_terminal_launches_interactively_with_no_command() {
    let arguments = launch_arguments(None).unwrap();
    assert_eq!(arguments[..4], ["-NoLogo", "-NoProfile", "-NoExit", "-Command"]);
    assert_eq!(arguments[4], format!("{POWERSHELL_UTF8}{POWERSHELL_CWD}"));
}

#[test]
fn an_empty_or_nul_command_is_refused_before_any_launch() {
    assert_eq!(launch_arguments(Some("")).unwrap_err(), Invalid);
    assert_eq!(launch_arguments(Some("   ")).unwrap_err(), Invalid);
    assert_eq!(launch_arguments(Some("a\0b")).unwrap_err(), Invalid);
}

#[test]
fn the_prefixes_are_fixed_ascii_and_never_concatenate_the_directory() {
    assert!(powershell::is_ascii(POWERSHELL_UTF8));
    assert!(powershell::is_ascii(POWERSHELL_CWD));
    // DV-21: the working directory arrives through `cwd`, not as a `cd`.
    let lower = POWERSHELL_CWD.to_ascii_lowercase();
    assert!(!lower.contains("cd "), "the directory is not concatenated as a command");
    // The ConstrainedLanguage branch fails with a fixed ASCII diagnostic.
    assert!(POWERSHELL_UTF8.contains("exit 127"));
    assert!(POWERSHELL_UTF8.contains("ConstrainedLanguage") || POWERSHELL_UTF8.contains("LanguageMode"));
    // No BOM anywhere in either prefix.
    assert!(!POWERSHELL_UTF8.contains('\u{feff}') && !POWERSHELL_CWD.contains('\u{feff}'));
}

#[test]
fn the_helper_environment_is_a_whitelist() {
    let inherited = environment(&[
        ("SystemRoot", SYSTEM_ROOT),
        ("Path", r"C:\x;C:\y"),
        ("TMP", r"C:\T"),
        ("ProgramFiles", PROGRAM_FILES),
        ("USERNAME", "u"),
        ("HOME", r"C:\Users\u"),
        ("PSModulePath", r"C:\evil"),
        ("PATHEXT", ".COM;.EXE"),
        ("COR_ENABLE_PROFILING", "1"),
    ]);
    let helper = helper_environment(&inherited).unwrap();
    // The names are spelled as Node spells them: the system's own casing.
    let names: Vec<&str> = helper.keys().map(String::as_str).collect();
    assert_eq!(
        names,
        [
            "COMSPEC",
            "PATH",
            "PSModulePath",
            "SystemRoot",
            "TEMP",
            "TMP",
            "USERNAME",
            "WINDIR",
        ]
    );
    // The caller's PATH, PSModulePath and CLR startup variables do not reach it (DV-13).
    assert_eq!(helper["PATH"], r"C:\Windows\System32;C:\Windows;C:\Windows\System32\WindowsPowerShell\v1.0;C:\Program Files\nodejs");
    assert_eq!(helper["PSModulePath"], r"C:\Windows\System32\WindowsPowerShell\v1.0\Modules");
    assert!(!helper.contains_key("HOME"));
    assert!(!helper.contains_key("PATHEXT"));
    assert!(!helper.contains_key("COR_ENABLE_PROFILING"));
    assert_eq!(helper["TMP"], r"C:\T");
}

#[test]
fn an_invalid_system_root_makes_the_environment_untrusted() {
    assert_eq!(helper_environment(&environment(&[])).unwrap_err(), Untrusted);
    assert_eq!(
        helper_environment(&environment(&[("SystemRoot", "relative")])).unwrap_err(),
        Untrusted
    );
    // An unnamed UNC root names no volume, so nothing can be built on it.
    assert_eq!(
        helper_environment(&environment(&[("SystemRoot", r"\\root")])).unwrap_err(),
        Untrusted
    );
    // A bare drive root is accepted, and the paths built on it stay absolute.
    let root = helper_environment(&environment(&[("SystemRoot", r"C:\")])).unwrap();
    assert_eq!(root["SystemRoot"], r"C:\");
    assert_eq!(root["PATH"], r"C:\System32;C:\;C:\System32\WindowsPowerShell\v1.0");
    assert_eq!(root["COMSPEC"], r"C:\System32\cmd.exe");
    assert_eq!(root["PSModulePath"], r"C:\System32\WindowsPowerShell\v1.0\Modules");
}

#[test]
fn the_probe_runs_in_the_interpreters_own_directory() {
    assert_eq!(
        powershell::probe_directory(r"C:\Program Files\PowerShell\7\pwsh.exe").as_deref(),
        Some(r"C:\Program Files\PowerShell\7")
    );
}
