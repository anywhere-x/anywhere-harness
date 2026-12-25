use std::{cell::Cell, time::Duration};

use super::super::powershell_rules::{POWERSHELL_SYNTAX, POWERSHELL_UTF8, launch_arguments, terminal_arguments};
use super::{
    Ceiling, Exec, MAX_DECLARED_PROGRAM_CHARS, Refusal, Selected, TerminalRequest, WindowsShell,
    admit, admit_command, admit_environment, declarable, environment,
    foreground::{Capture, Ending, Failed, Foreground, ending_of},
    open_terminal,
    terminal::size_in_contract,
};

    /// The program path is bounded by `$defs/id` (256 code points); the syntax by
/// the schema's own `maxLength`. Both boundaries are checked on both sides of
/// the limit, because a wrong count unit (bytes vs. code points) only shows up
/// at the edge, and a non-ASCII path that is short in characters is the case
/// that would hide it.
///
/// @proves DV-21
    #[test]
    fn the_program_path_is_bounded_by_the_id_limit_and_the_syntax_by_the_schema() {
        let id = MAX_DECLARED_PROGRAM_CHARS;
        assert_eq!(id, 256, "shell is still device-operations $defs/id");
        assert!(declarable(r"C:\Program Files\PowerShell\7\pwsh.exe", id));
        assert!(declarable(&"x".repeat(id), id), "exactly the limit is inside it");
        assert!(!declarable(&"x".repeat(id + 1), id), "one past is refused");
        // Two UTF-8 bytes each: 130 code points is inside 256 even though the
        // string is 260 bytes, so the count must be characters.
        let wide = "目录".repeat(65);
        assert_eq!(wide.chars().count(), 130);
        assert!(declarable(&wide, id), "counting bytes would wrongly refuse this");
        assert!(!declarable("", id), "an empty value is no declaration at all");
        assert!(!declarable("C:\\a\0b", id), "a NUL never travels, whatever the bound");
        // The two ceilings are independent: a syntax-length text passes its own
        // bound while failing the id bound, and vice versa.
        let statement = "y".repeat(300);
        assert!(!declarable(&statement, id), "300 is past the id limit");
        assert!(declarable(&statement, 512), "300 is inside the syntax ceiling");
    }

    /// A failing probe, an undeclarable path, and an undeclarable syntax all end
    /// in the same state: no host, therefore no `exec`.
    ///
    /// `probe()` needs a real Windows interpreter, so the composition is pinned
    /// instead of run: the host exists only when `select()` yielded a path AND
    /// both declared members fit their own bound.
    ///
    /// @proves DV-21
    #[test]
    fn a_host_exists_only_when_every_declared_member_fits_its_own_bound() {
        fn compose<'a>(
            selected: Option<&'a str>,
            syntax: &str,
            syntax_max: usize,
        ) -> Option<&'a str> {
            selected.filter(|program| {
                declarable(program, MAX_DECLARED_PROGRAM_CHARS)
                    && declarable(syntax, syntax_max)
            })
        }
        let ok = Some(r"C:\Program Files\PowerShell\7\pwsh.exe");
        assert_eq!(compose(None, "syntax", 512), None, "a failed probe declares nothing");
        assert_eq!(
            compose(Some(&"x".repeat(257)), "syntax", 512),
            None,
            "an over-long path declares nothing"
        );
        assert_eq!(
            compose(ok, &"y".repeat(513), 512),
            None,
            "a syntax past its own ceiling declares nothing"
        );
        assert!(compose(ok, "PowerShell syntax", 512).is_some());
    }

    /// DV-21's real syntax statement fits the schema's ceiling and is refused by
    /// the id limit it used to inherit. This is the regression that the contract
    /// change exists for: before it, `declarable(POWERSHELL_SYNTAX, 256)` was
    /// false and the Windows host could never declare `exec`.
    ///
    /// @proves DV-21
    #[test]
    fn the_dv21_syntax_fits_the_schema_ceiling_and_outgrows_the_id_limit() {
        let length = POWERSHELL_SYNTAX.chars().count();
        assert_eq!(length, 289, "the statement both Node and Rust declare");
        assert!(
            !declarable(POWERSHELL_SYNTAX, MAX_DECLARED_PROGRAM_CHARS),
            "289 is past the id limit — this is why it needed its own bound"
        );
        assert!(
            declarable(POWERSHELL_SYNTAX, 512),
            "and 289 is inside the syntax ceiling, so the host may now declare `exec`"
        );
    }

    /// The live tree's constants, restated here only so the tests have a
    /// concrete ceiling to check against. The module itself never holds them.
    fn ceiling() -> Ceiling {
        Ceiling {
            timeout: Duration::from_millis(600_000),
            command_bytes: 64 * 1024,
            environment_bytes: 64 * 1024,
            environment_variables: 256,
            output_bytes: 16 * 1024 * 1024,
        }
    }

    fn request() -> Exec {
        Exec {
            cwd: r"C:\Windows\System32".to_owned(),
            command: "exit 0".to_owned(),
            timeout: Duration::from_secs(5),
            max_output_bytes: 4096,
            environment: Vec::new(),
        }
    }

    fn trusted() -> Vec<(String, String)> {
        vec![
            ("PATH".to_owned(), r"C:\Windows\System32".to_owned()),
            ("SystemRoot".to_owned(), r"C:\Windows".to_owned()),
            ("TEMP".to_owned(), r"C:\Windows\Temp".to_owned()),
        ]
    }

    #[test]
    fn a_well_formed_request_is_admitted() {
        assert_eq!(admit(&request(), &ceiling(), &trusted()), Ok(()));
    }

    #[test]
    fn a_relative_cwd_is_refused_before_anything_starts() {
        let mut exec = request();
        exec.cwd = "relative".to_owned();
        assert_eq!(
            admit(&exec, &ceiling(), &trusted()),
            Err(Refusal::CwdNotAbsolute)
        );
    }

    #[test]
    fn a_blank_command_is_refused() {
        let mut exec = request();
        exec.command = "   ".to_owned();
        assert_eq!(
            admit(&exec, &ceiling(), &trusted()),
            Err(Refusal::EmptyCommand)
        );
    }

    #[test]
    fn a_nul_in_the_command_is_refused() {
        let mut exec = request();
        exec.command = "exit 0\0".to_owned();
        assert_eq!(
            admit(&exec, &ceiling(), &trusted()),
            Err(Refusal::CommandHasNul)
        );
    }

    #[test]
    fn a_command_past_the_caller_limit_is_refused() {
        let mut exec = request();
        exec.command = "a".repeat(65);
        let mut ceiling = ceiling();
        ceiling.command_bytes = 64;
        assert_eq!(
            admit(&exec, &ceiling, &trusted()),
            Err(Refusal::CommandTooLong)
        );
    }

    #[test]
    fn a_zero_or_over_budget_timeout_is_refused() {
        let mut exec = request();
        exec.timeout = Duration::ZERO;
        assert_eq!(
            admit(&exec, &ceiling(), &trusted()),
            Err(Refusal::TimeoutOutOfRange)
        );
        exec.timeout = Duration::from_millis(600_001);
        assert_eq!(
            admit(&exec, &ceiling(), &trusted()),
            Err(Refusal::TimeoutOutOfRange)
        );
    }

    #[test]
    fn an_output_limit_past_the_caller_limit_is_refused() {
        let mut exec = request();
        exec.max_output_bytes = 16 * 1024 * 1024 + 1;
        assert_eq!(
            admit(&exec, &ceiling(), &trusted()),
            Err(Refusal::OutputLimitTooLarge)
        );
    }

    #[test]
    fn a_caller_variable_may_not_shadow_a_trusted_name() {
        for name in ["PATH", "path", "SystemRoot"] {
            let mut exec = request();
            exec.environment = vec![(name.to_owned(), "x".to_owned())];
            assert_eq!(
                admit(&exec, &ceiling(), &trusted()),
                Err(Refusal::EnvironmentCollidesWithTrusted),
                "{name} must not shadow a trusted name"
            );
        }
    }

    #[test]
    fn caller_temp_override_replaces_the_default_once_but_case_collisions_are_refused() {
        let mut exec = request();
        exec.environment = vec![("temp".into(), r"C:\fixture\override".into())];
        assert_eq!(admit(&exec, &ceiling(), &trusted()), Ok(()));
        let merged = environment(&trusted(), &exec.environment);
        let temps = merged.iter().filter(|(name, _)| name.eq_ignore_ascii_case("TEMP")).collect::<Vec<_>>();
        assert_eq!(temps.len(), 1);
        assert_eq!(temps[0].1, r"C:\fixture\override");
        exec.environment.push(("TEMP".into(), "ambiguous".into()));
        assert_eq!(admit(&exec, &ceiling(), &trusted()), Err(Refusal::EnvironmentMalformed));
    }

    #[test]
    fn a_new_caller_variable_is_merged_after_the_trusted_ones() {
        let mut exec = request();
        exec.environment = vec![("ANYWHERE_PROBE".to_owned(), "present".to_owned())];
        assert_eq!(admit(&exec, &ceiling(), &trusted()), Ok(()));
        let merged = environment(&trusted(), &exec.environment);
        assert!(
            merged
                .iter()
                .any(|(name, value)| name == "ANYWHERE_PROBE" && value == "present")
        );
        // Sorted by name, so `job::launch` gets the documented shape.
        assert!(merged.windows(2).all(|pair| pair[0].0 <= pair[1].0));
    }

    #[test]
    fn a_malformed_environment_entry_is_refused() {
        for (name, value) in [("", "x"), ("A=B", "x"), ("A", "x\0y")] {
            let mut exec = request();
            exec.environment = vec![(name.to_owned(), value.to_owned())];
            assert_eq!(
                admit(&exec, &ceiling(), &trusted()),
                Err(Refusal::EnvironmentMalformed),
                "{name:?}={value:?} must be refused"
            );
        }
    }

    #[test]
    fn too_many_variables_are_refused() {
        let mut exec = request();
        exec.environment = (0..257)
            .map(|index| (format!("V{index}"), "x".to_owned()))
            .collect();
        assert_eq!(
            admit(&exec, &ceiling(), &trusted()),
            Err(Refusal::TooManyVariables)
        );
    }

    #[test]
    fn the_variable_boundary_matches_the_live_tree() {
        // The live tree refuses at `env.len() >= MAX_ENV_VARIABLES`, so 255 is
        // the last admitted count and 256 is refused. If this drifts, the two
        // sides disagree only at the boundary, which no other test sees.
        let mut exec = request();
        exec.environment = (0..255)
            .map(|index| (format!("V{index}"), "x".to_owned()))
            .collect();
        assert_eq!(admit(&exec, &ceiling(), &trusted()), Ok(()));
        exec.environment.push(("V255".to_owned(), "x".to_owned()));
        assert_eq!(
            admit(&exec, &ceiling(), &trusted()),
            Err(Refusal::TooManyVariables)
        );
    }

    #[test]
    fn too_many_environment_bytes_are_refused() {
        let mut exec = request();
        exec.environment = vec![("BIG".to_owned(), "x".repeat(64 * 1024))];
        assert_eq!(
            admit(&exec, &ceiling(), &trusted()),
            Err(Refusal::EnvironmentTooLarge)
        );
    }

    #[test]
    fn appending_stops_at_the_limit_and_reports_truncation() {
        let mut capture = Capture::default();
        capture.append(b"abc", 4);
        assert_eq!(capture.bytes, b"abc");
        assert!(!capture.truncated);
        capture.append(b"de", 4);
        assert_eq!(capture.bytes, b"abcd");
        assert!(capture.truncated);
        capture.append(b"f", 4);
        assert_eq!(capture.bytes, b"abcd");
        assert!(!capture.ended, "only the reader sets `ended`");
    }

    #[test]
    fn a_success_ending_is_completed_and_a_failure_is_not() {
        let success = Foreground {
            ending: ending_of(Some(0)),
            output: Vec::new(),
            truncated: false,
            timed_out: false,
        };
        assert_eq!(success.outcome(), "completed");
        assert_eq!(success.ending.shown_code(), Some(0));
        assert_eq!(success.ending.signal(), None);

        let failure = Foreground {
            ending: ending_of(Some(7)),
            output: Vec::new(),
            truncated: false,
            timed_out: false,
        };
        assert_eq!(failure.outcome(), "failed");
        assert_eq!(failure.ending.shown_code(), Some(7));
        assert!(!failure.ending.success());
    }

    #[test]
    fn a_timed_out_command_is_failed_even_with_a_zero_code() {
        let timed = Foreground {
            ending: ending_of(Some(0)),
            output: Vec::new(),
            truncated: false,
            timed_out: true,
        };
        assert_eq!(timed.outcome(), "failed", "the budget ran out");
    }

    #[test]
    fn a_timed_out_result_is_the_same_fact_whatever_the_stop_code() {
        // The contract is `timed_out` + `outcome`, not the code. The Job gives
        // a terminated tree the code this seam set; a POSIX host would give
        // `137`. Both must fold to the same, deterministic result, so a caller
        // that only looks at `outcome`/`timed_out` cannot depend on the OS.
        for code in [Some(1u32), Some(137), Some(0), None] {
            let timed = Foreground {
                ending: ending_of(code),
                output: Vec::new(),
                truncated: false,
                timed_out: true,
            };
            assert_eq!(
                timed.outcome(),
                "failed",
                "code {code:?} must still be a timeout"
            );
            assert_eq!(timed.backgrounded(), false);
        }
    }

    #[test]
    fn a_normal_exit_code_is_reported_as_the_host_gave_it() {
        // A normal return is reported verbatim, not mapped to a POSIX shape.
        for code in [0u32, 1, 7, 127, 255] {
            let fact = ending_of(Some(code));
            assert_eq!(
                fact.shown_code(),
                Some(code as i32),
                "exit {code} must read as-is"
            );
            assert_eq!(fact.signal(), None, "Windows has no POSIX signal");
        }
        assert!(ending_of(Some(0)).success());
        assert!(!ending_of(Some(1)).success());
    }

    #[test]
    fn a_code_above_i32_max_reads_through_i32_and_is_not_compared() {
        // `ExitStatus::code()` renders a Windows u32 through i32, so
        // `0xFFFF_FFFF` reads as `-1`. That is the host's report; keeping it
        // as-is is the documented behaviour. The `i32` round-trip of the low
        // 31 bits is stable, which is all this fixes.
        let fact = ending_of(Some(u32::MAX));
        assert_eq!(fact.shown_code(), Some(-1));
        assert_eq!(fact.signal(), None);
        assert!(!fact.success(), "a non-zero code is not success");
    }

    #[test]
    fn an_unreported_ending_is_never_a_success() {
        let ending = Ending::unreported();
        assert_eq!(ending.shown_code(), None);
        assert_eq!(ending.signal(), None);
        assert!(!ending.success());
    }

    /// The three ways a run produced no `Foreground` answer with three
    /// different certainties, and each keeps its own on the wire.
    ///
    /// `Unconfirmed` means **something ran** and the result is not known, so
    /// it is a `failed` outcome with `unknown` certainty. It is never a
    /// rejection: a rejection is known not to have executed (EX-04), and
    /// `RESULT_UNKNOWN` must not appear beside `not_executed`. A caller that
    /// read "not executed" could safely resend the command — and run twice
    /// what already ran once. `Refused` and `NotStarted` created and ran
    /// nothing, so they stay rejections.
    ///
    /// NOT RUN ON A HOST: this crate is cross-compiled for Windows and this
    /// test has only been type-checked there. It drives `failed_fault`, the
    /// one function the live `execute` maps a failed run through, so what it
    /// pins is the mapping the binding really answers with.
    ///
    /// @proves EX-04 DV-07
    #[test]
    fn an_unconfirmed_run_is_failed_with_unknown_certainty_and_never_a_rejection() {
        use crate::local_ipc::{Certainty, Outcome};
        let fault = super::failed_fault(Failed::Unconfirmed("terminate_timed_out"));
        assert_eq!(fault.code_and_detail().0, "RESULT_UNKNOWN");
        assert_eq!(fault.code_and_detail().1, "Local command result or cleanup is unconfirmed");
        // The frame a caller reads.
        let frame = serde_json::to_value(Outcome::from(fault)).unwrap();
        assert_eq!(frame["state"], "failed");
        assert_ne!(frame["state"], "rejected", "a rejection claims not-executed (EX-04)");
        assert_eq!(frame["error"]["code"], "RESULT_UNKNOWN");
        assert_eq!(frame["result_certainty"], "unknown", "the unknown result is preserved on the wire");
        assert_ne!(frame["result_certainty"], "not_executed", "RESULT_UNKNOWN must not appear beside not_executed (EX-04)");
        // Every step an unconfirmed run can name maps the same way: the step
        // is diagnostic and is not read here, the certainty is the variant's.
        // These are the steps `foreground::stop` and the poll loop really
        // name, and one the Job crate's `terminate_job` can report.
        for step in ["terminate_timed_out", "cancelled_before_exit", "terminate_job"] {
            let frame = serde_json::to_value(Outcome::from(super::failed_fault(Failed::Unconfirmed(step)))).unwrap();
            assert_eq!(frame["state"], "failed", "{step}");
            assert_eq!(frame["result_certainty"], "unknown", "{step}");
        }
        // And the value itself, read through its own outcome, matches.
        assert!(matches!(
            Outcome::from(super::failed_fault(Failed::Unconfirmed("x"))),
            Outcome::Failed { result_certainty: Certainty::Unknown, .. }
        ));
    }

    /// Negative control for the test above: the two outcomes that ran nothing
    /// stay rejections, each with its own code. Without this, a mapping that
    /// made every run a `failed` would pass the unconfirmed test for the
    /// wrong reason.
    ///
    /// NOT RUN ON A HOST: type-checked on the Windows target only.
    ///
    /// @proves EX-04
    #[test]
    fn a_refused_or_never_started_run_stays_a_rejection() {
        use crate::local_ipc::{Certainty, Outcome};
        for (failure, code, detail) in [
            (Failed::Refused(Refusal::EmptyCommand), "INVALID_ARGUMENT", "Invalid Local command text"),
            (Failed::Refused(Refusal::CommandHasNul), "INVALID_ARGUMENT", "Invalid Local command text"),
            // A step the Job crate's launch really names.
            (Failed::NotStarted(crate::local_ipc::Fault::rejected("DEVICE_UNAVAILABLE", "Local command could not start")), "DEVICE_UNAVAILABLE", "Local command could not start"),
        ] {
            let fault = super::failed_fault(failure);
            assert_eq!(fault.code_and_detail(), (code, detail));
            let outcome = Outcome::from(fault);
            assert!(
                matches!(outcome, Outcome::Rejected { result_certainty: Certainty::NotExecuted, .. }),
                "{detail}: nothing ran, so the answer is a rejection known not to have executed"
            );
            let frame = serde_json::to_value(outcome).unwrap();
            assert_eq!(frame["state"], "rejected");
            assert_eq!(frame["result_certainty"], "not_executed");
            assert_ne!(frame["error"]["code"], "RESULT_UNKNOWN", "a rejection never carries RESULT_UNKNOWN (EX-04)");
        }
    }

    #[test]
    fn every_refusal_has_a_distinct_fixed_step() {
        let all = [
            Refusal::EmptyCommand,
            Refusal::CommandHasNul,
            Refusal::CommandTooLong,
            Refusal::CwdNotAbsolute,
            Refusal::EnvironmentMalformed,
            Refusal::TooManyVariables,
            Refusal::EnvironmentTooLarge,
            Refusal::EnvironmentCollidesWithTrusted,
            Refusal::OutputLimitTooLarge,
            Refusal::TimeoutOutOfRange,
        ];
        let mut steps: Vec<&'static str> = all.iter().map(|refusal| refusal.step()).collect();
        let count = steps.len();
        steps.sort_unstable();
        steps.dedup();
        assert_eq!(steps.len(), count, "refusal steps must be distinct");
    }

    // ---- terminal.open -------------------------------------------------------

    /// A `Selected` whose program does not exist. Every launch of it fails at
    /// `create_process`, which is what makes these tests honest: if a path
    /// that is supposed to refuse *before* the launch ever reached the launch,
    /// the answer would be `DEVICE_UNAVAILABLE "Local terminal setup is
    /// unavailable"` and the test would see it.
    fn selected() -> Selected {
        Selected {
            program: r"C:\nowhere\definitely-not-powershell.exe".to_owned(),
            syntax: POWERSHELL_SYNTAX,
            environment: trusted(),
        }
    }

    fn frame(extra: &str) -> Box<serde_json::value::RawValue> {
        let mut base = serde_json::json!({
            "root": "C:\\", "cwd": "C:\\Windows", "cols": 80, "rows": 24,
            "policy": {"apply_sandbox": false, "outside_sandbox": false},
        });
        if !extra.is_empty() {
            let fields: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(&format!("{{{}}}", extra.strip_prefix(',').unwrap())).unwrap();
            base.as_object_mut().unwrap().extend(fields);
        }
        serde_json::value::to_raw_value(&base).unwrap()
    }

    fn terminal_request() -> TerminalRequest {
        TerminalRequest {
            cwd: r"C:\Windows".to_owned(),
            command: None,
            environment: Vec::new(),
            cols: 80,
            rows: 24,
        }
    }

    /// The answer a request gets when it is refused before the launch.
    fn refused(fault: &super::super::Fault) -> (&'static str, &'static str) {
        fault.code_and_detail()
    }

    /// Every structural refusal happens before anything is created, and each
    /// carries the live tree's own answer — the same text the POSIX terminal
    /// gives for the same request.
    ///
    /// @proves DV-09 (a request for a sandbox is never run without it)
    #[test]
    fn a_terminal_request_is_refused_before_the_launch_with_the_live_tree_s_answer() {
        let selected = selected();
        let ceiling = ceiling();
        let admitted = || Ok(());
        let alive = || false;
        let cases: [(&str, &str, &str); 8] = [
            // (frame suffix, code, detail)
            (
                r#","command":"   ""#,
                "INVALID_ARGUMENT",
                "Invalid Local command text",
            ),
            (
                r#","command":"a\u0000b""#,
                "INVALID_ARGUMENT",
                "Invalid Local command text",
            ),
            (
                r#","cols":0"#,
                "INVALID_ARGUMENT",
                "Local terminal dimensions are outside 1 through 1000",
            ),
            (
                r#","rows":1001"#,
                "INVALID_ARGUMENT",
                "Local terminal dimensions are outside 1 through 1000",
            ),
            // The one policy this host cannot honour: a sandbox was asked for.
            (
                r#","policy":{"apply_sandbox":true,"outside_sandbox":false}"#,
                "DEVICE_UNSUPPORTED",
                "The Local sandbox mechanism is unavailable for the requested command policy",
            ),
            // A policy that contradicts itself is malformed, as on POSIX.
            (
                r#","policy":{"apply_sandbox":false,"outside_sandbox":true}"#,
                "INVALID_ARGUMENT",
                "Sandbox policy requires apply_sandbox",
            ),
            // A caller variable that would shadow a trusted name, whatever
            // its value.
            (
                r#","env":{"path":"x"}"#,
                "INVALID_ARGUMENT",
                "Invalid Local command environment",
            ),
            // A relative cwd is not a device path: refused as such, never
            // joined onto the root as a work path.
            (
                r#","cwd":"relative""#,
                "INVALID_ARGUMENT",
                "Local command cwd must be an absolute device path",
            ),
        ];
        for (suffix, code, detail) in cases {
            let raw = frame(suffix);
            let fault = open_terminal(&selected, false, &raw, &ceiling, &admitted, &alive)
                .err()
                .unwrap_or_else(|| panic!("{suffix} was not refused"));
            assert_eq!(refused(&fault), (code, detail), "frame {suffix}");
        }
    }

    /// The sandbox refusal is ordered before the size refusal and before the
    /// environment refusal: a frame that asks for a sandbox *and* is otherwise
    /// malformed is answered as unsupported, so the caller learns the real
    /// reason and not a detail it could fix only to be refused again.
    #[test]
    fn the_sandbox_is_decided_before_any_other_member() {
        let raw = frame(
            r#","cols":0,"env":{"PATH":"x"},"policy":{"apply_sandbox":true,"outside_sandbox":false}"#,
        );
        let fault = open_terminal(&selected(), false, &raw, &ceiling(), &|| Ok(()), &|| false)
            .err()
            .expect("refused");
        assert_eq!(
            refused(&fault).0,
            "DEVICE_UNSUPPORTED",
            "the sandbox, not the size or the environment, is the answer"
        );
    }

    /// A frame that is not a v11 `terminal.open` is malformed, never run.
    #[test]
    fn a_frame_outside_the_contract_shape_is_malformed() {
        for raw in [
            // `policy` is required: a frame without one is not a v11 request.
            r#"{"root":"C:\\","cwd":"C:\\Windows","cols":80,"rows":24}"#,
            // `cols` and `rows` are required.
            r#"{"root":"C:\\","cwd":"C:\\Windows","policy":{"apply_sandbox":false,"outside_sandbox":false}}"#,
            // No unknown member travels.
            r#"{"root":"C:\\","cwd":"C:\\Windows","cols":80,"rows":24,"policy":{"apply_sandbox":false,"outside_sandbox":false},"extra":1}"#,
            // `command` must be a string.
            r#"{"root":"C:\\","cwd":"C:\\Windows","cols":80,"rows":24,"policy":{"apply_sandbox":false,"outside_sandbox":false},"command":5}"#,
        ] {
            let raw: Box<serde_json::value::RawValue> = serde_json::from_str(raw).expect("json");
            let fault = open_terminal(&selected(), false, &raw, &ceiling(), &|| Ok(()), &|| false)
                .err()
                .expect("refused");
            assert_eq!(refused(&fault).0, "INVALID_ARGUMENT", "frame {raw}");
        }
    }

    /// The admission hook is synchronous and is the last step before the one
    /// call that can create a process. A revoked caller never reaches the
    /// launch: the hook's own fault is the answer, verbatim.
    ///
    /// @proves DV-09
    #[test]
    fn a_revoked_admission_never_reaches_the_launch() {
        let selected = selected();
        let ceiling = ceiling();
        let raw = frame("");
        let revoke = || Err(super::super::Fault::rejected("PERMISSION_DENIED", "revoked for the test"));
        let fault = open_terminal(&selected, false, &raw, &ceiling, &revoke, &|| false)
            .err()
            .expect("refused");
        assert_eq!(
            refused(&fault),
            ("PERMISSION_DENIED", "revoked for the test"),
            "the hook's answer must pass through unchanged"
        );
    }

    /// A cancelled request does not start a terminal either, and it is
    /// refused with the same answer `exec` gives.
    #[test]
    fn a_cancelled_request_never_reaches_the_launch() {
        let fault = open_terminal(&selected(), false, &frame(""), &ceiling(), &|| Ok(()), &|| true)
            .err()
            .expect("refused");
        assert_eq!(
            refused(&fault),
            ("DEVICE_UNAVAILABLE", "Local terminal was cancelled")
        );
    }

    /// The hook runs exactly once per request, and only after every local
    /// check passed: a malformed frame never consults admission at all, so a
    /// revoked caller cannot use a malformed frame to learn the hook's answer.
    #[test]
    fn the_admission_hook_runs_once_and_only_for_a_valid_request() {
        let selected = selected();
        let ceiling = ceiling();
        let calls = Cell::new(0usize);
        let counting = || {
            calls.set(calls.get() + 1);
            Err(super::super::Fault::rejected("PERMISSION_DENIED", "counted"))
        };
        // Valid request: the hook is reached, exactly once, and then the
        // launch is not.
        let _ = open_terminal(&selected, false, &frame(""), &ceiling, &counting, &|| false);
        assert_eq!(calls.get(), 1, "a valid request consults admission once");
        // Malformed request: never reached.
        let _ = open_terminal(&selected, false, &frame(r#","cols":0"#), &ceiling, &counting, &|| false);
        assert_eq!(calls.get(), 1, "an invalid request must not consult admission");
        let _ = open_terminal(&selected, false, &frame(r#","env":{"PATH":"x"}"#), &ceiling, &counting, &|| false);
        assert_eq!(calls.get(), 1, "an invalid environment must not consult admission");
    }

    /// The bound `open_terminal` refuses outside is the registry's own: on
    /// both axes `size_in_contract` reads `terminal_registry::dimensions`
    /// instead of restating it, so the launch cannot admit a size the
    /// registry refuses or refuse one it admits. `conpty`'s copy across the
    /// crate boundary is pinned by its own on-host test
    /// (`device-job-windows/tests/conpty_on_host.rs`).
    #[test]
    fn the_contract_size_bound_is_the_registry_s() {
        for (cols, rows) in [(0u16, 24u16), (80, 0), (1001, 24), (80, 1001)] {
            assert!(!size_in_contract(cols, rows), "{cols}x{rows} is outside the contract");
        }
        for (cols, rows) in [(1u16, 1u16), (80, 24), (1000, 1000)] {
            assert!(size_in_contract(cols, rows), "{cols}x{rows} is inside the contract");
        }
    }

    /// A request that passes every check really reaches the launch. With a
    /// program that does not exist the launch fails at `create_process`, and
    /// that failure is the answer — which is the proof that the checks above
    /// did not refuse this request, and that the launch is what was reached.
    #[test]
    fn a_valid_request_reaches_the_launch() {
        let fault = open_terminal(&selected(), false, &frame(""), &ceiling(), &|| Ok(()), &|| false)
            .err()
            .expect("the program does not exist");
        assert_eq!(
            refused(&fault),
            ("DEVICE_UNAVAILABLE", "Local terminal setup is unavailable"),
            "the launch, not a validation step, refused this"
        );
    }

    /// The two methods the next batch's registry will call — on `Selected`
    /// and on `WindowsShell` — are the same launch as the free function, not
    /// a second path: each answers exactly what the free function answers for
    /// the same request, and the host's own `ceiling()` is what it checks
    /// against.
    #[test]
    fn the_host_methods_are_the_same_launch_as_the_free_function() {
        let host = WindowsShell { selected: selected(), sandbox: Default::default(), executions: Default::default() };
        let raw = frame("");
        let via_host = host
            .open_terminal(&raw, &WindowsShell::ceiling(), &|| Ok(()), &|| false)
            .err()
            .expect("the program does not exist");
        let via_free = open_terminal(&host.selected, host.sandbox.verified(), &raw, &WindowsShell::ceiling(), &|| Ok(()), &|| false)
            .err()
            .expect("the program does not exist");
        assert_eq!(refused(&via_host), refused(&via_free));
        assert_eq!(refused(&via_host), ("DEVICE_UNAVAILABLE", "Local terminal setup is unavailable"));
        let via_selected = host
            .selected
            .open_terminal(&raw, &WindowsShell::ceiling(), &|| Ok(()), &|| false)
            .err()
            .expect("the program does not exist");
        assert_eq!(refused(&via_selected), refused(&via_free));
    }

    /// A host is not built on a program path the ready frame could not carry,
    /// and `terminal.open` inherits that: there is no way to open a terminal
    /// on an interpreter the host could not have declared.
    #[test]
    fn the_terminal_runs_the_same_program_the_host_declares() {
        let host = WindowsShell { selected: selected(), sandbox: Default::default(), executions: Default::default() };
        let (program, _) = host.shell_fact();
        assert_eq!(program, host.selected.program, "the declared program is the launched program");
        // The command's launch and the terminal's launch both start from that
        // one path: `Selected` holds it, and neither path rebuilds it.
        assert_eq!(
            std::path::Path::new(&host.selected.program),
            std::path::Path::new(r"C:\nowhere\definitely-not-powershell.exe")
        );
    }

    /// A login terminal and an explicit command start the same interpreter
    /// with the two argument shapes DV-21 defines; the command text is never
    /// concatenated onto a path and the cwd is never part of the command.
    #[test]
    fn a_login_terminal_and_an_explicit_command_use_the_two_dv21_shapes() {
        let login = launch_arguments(None).expect("login arguments");
        assert_eq!(login[..2], ["-NoLogo", "-NoProfile"]);
        assert!(login.contains(&"-NoExit".to_owned()), "a login terminal stays running");
        assert!(!login.contains(&"-NonInteractive".to_owned()));
        assert_eq!(login[3], "-Command");
        assert!(login[4].starts_with(POWERSHELL_UTF8));
        assert!(login[4].contains("Set-Location -LiteralPath ([Environment]::CurrentDirectory)"));

        let terminal_command = terminal_arguments(Some("Read-Host"))
            .expect("terminal command arguments");
        assert!(!terminal_command.contains(&"-NonInteractive".to_owned()));
        assert!(!terminal_command.contains(&"-NoExit".to_owned()));
        assert!(terminal_command.last().unwrap().ends_with("Read-Host"));

        let command = launch_arguments(Some("Get-Location")).expect("command arguments");
        assert!(command.contains(&"-NonInteractive".to_owned()));
        assert!(!command.contains(&"-NoExit".to_owned()), "an explicit command exits with it");
        assert!(command[4].ends_with("Get-Location"));
        // The cwd rides as the process's working directory, never as text.
        assert!(!command[4].contains("Windows"), "the cwd leaked into the command");
    }

    /// The caller's environment is merged after the trusted whitelist and
    /// sorted, the shape the environment block requires — the same merge
    /// `exec` performs.
    #[test]
    fn the_terminal_environment_is_the_trusted_whitelist_plus_the_caller() {
        let mut request = terminal_request();
        request.environment = vec![("ANYWHERE_PROBE".to_owned(), "present".to_owned())];
        assert_eq!(
            admit_environment(&request.environment, &ceiling(), &trusted()),
            Ok(())
        );
        let merged = environment(&trusted(), &request.environment);
        assert!(merged.iter().any(|(name, value)| name == "ANYWHERE_PROBE" && value == "present"));
        assert!(merged.windows(2).all(|pair| pair[0].0 <= pair[1].0));
        // The trusted names are all still there, untouched.
        for (name, _) in trusted() {
            assert!(merged.iter().any(|(known, _)| *known == name), "{name} was dropped");
        }
    }

    /// `exec` and `terminal.open` share one rule for the command text and one
    /// for the environment: a request one refuses for its text, the other
    /// refuses for its text too.
    #[test]
    fn exec_and_the_terminal_share_one_rule_for_text_and_environment() {
        // One rule, two callers: whatever `admit` answers for a command text,
        // `admit_command` answers for the same text.
        let too_long = "a".repeat(65);
        for command in ["   ", "exit 0\0", too_long.as_str()] {
            let mut ceiling = ceiling();
            ceiling.command_bytes = 64;
            let mut exec = request();
            exec.command = command.to_owned();
            let via_exec = admit(&exec, &ceiling, &trusted());
            let via_terminal = admit_command(Some(command), &ceiling);
            assert_eq!(via_exec, via_terminal, "the rule for {command:?} differs between exec and the terminal");
            assert!(via_exec.is_err(), "{command:?} must be refused by both");
        }
        let additions = vec![("PATH".to_owned(), "x".to_owned())];
        let mut exec = request();
        exec.environment = additions.clone();
        assert_eq!(
            admit(&exec, &ceiling(), &trusted()),
            Err(Refusal::EnvironmentCollidesWithTrusted)
        );
        assert_eq!(
            admit_environment(&additions, &ceiling(), &trusted()),
            Err(Refusal::EnvironmentCollidesWithTrusted)
        );
        // A login terminal carries no command, so there is nothing to refuse.
        assert_eq!(admit_command(None, &ceiling()), Ok(()));
    }

    /// The caller's variable-count and byte limits are the `exec` limits: a
    /// terminal cannot carry a larger environment than a command can.
    #[test]
    fn the_terminal_environment_is_bounded_by_the_exec_limits() {
        let mut request = terminal_request();
        request.environment = (0..256)
            .map(|index| (format!("V{index}"), "x".to_owned()))
            .collect();
        assert_eq!(
            admit_environment(&request.environment, &ceiling(), &trusted()),
            Err(Refusal::TooManyVariables)
        );
        request.environment = vec![("BIG".to_owned(), "x".repeat(64 * 1024))];
        assert_eq!(
            admit_environment(&request.environment, &ceiling(), &trusted()),
            Err(Refusal::EnvironmentTooLarge)
        );
    }
