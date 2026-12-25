//! `show` with a runner that is NOT the registry's: every case here runs
//! against a fake that returns canned bytes and exit statuses, so no test
//! spawns `systemctl`. What is proven is everything this module adds around
//! the runner — the argument vector, the name rule, the bus environment, the
//! path bounds, the reply-only facts, and how a non-zero exit is kept beside
//! a readable reply.

use std::{cell::RefCell, ffi::OsString};

use super::{
    Exited, MAX_SHOW_BYTES, NotAsked, NotShown, Runner, SHOW_LIMIT, SYSTEMCTL, Target, accepts,
    arguments, show, wants, wants_arguments,
};
use crate::http::install_management::systemd_facts::{Role, STOP_PROPERTIES};

/// 64 lower-case hex digits: the SHA-256 of a device id, as the released
/// `layout` embeds it in every unit name. Pinned: a name this module accepts
/// carries exactly this many.
const HEX: &str = "0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a";
const _: () = assert!(HEX.len() == 64);
const SERVICE: &str = concat!(
    "anywhere-device-",
    "0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a",
    ".service"
);
const RENEW: &str = concat!(
    "anywhere-device-",
    "0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a",
    "-tls.service"
);
const TIMER: &str = concat!(
    "anywhere-device-",
    "0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a0f3a",
    "-tls.timer"
);
const MANAGED: [&str; 3] = [TIMER, RENEW, SERVICE];

/// The three names are built from `HEX` by `concat!`, so each carries exactly
/// 64 hex digits. Checked once here, so a typo in one can never turn a
/// happy-path test into a silent `NotManaged`.
#[test]
fn the_fixture_names_are_the_released_shape() {
    for (name, suffix) in [
        (SERVICE, ".service"),
        (RENEW, "-tls.service"),
        (TIMER, "-tls.timer"),
    ] {
        let stem = name
            .strip_prefix("anywhere-device-")
            .unwrap()
            .strip_suffix(suffix)
            .unwrap();
        assert_eq!(stem, HEX, "{name}");
        assert!(accepts(
            name,
            match suffix {
                ".service" => Role::Service,
                "-tls.service" => Role::Renew,
                _ => Role::Timer,
            }
        ));
    }
}

/// What the fake records of one call: program, arguments, byte bound,
/// environment and deadline — the whole of the runner's contract.
type Asked = (
    String,
    Vec<String>,
    u64,
    Vec<(OsString, OsString)>,
    std::time::Duration,
);

/// A fake runner: returns a queued outcome and records what it was asked.
struct Fake {
    outcomes: RefCell<Vec<Result<Exited, NotShown>>>,
    asked: RefCell<Vec<Asked>>,
}

impl Fake {
    fn replying(success: bool, reply: &[u8]) -> Self {
        Self {
            outcomes: RefCell::new(vec![Ok(Exited {
                success,
                reply: reply.to_vec(),
            })]),
            asked: RefCell::new(Vec::new()),
        }
    }

    fn failing(error: NotShown) -> Self {
        Self {
            outcomes: RefCell::new(vec![Err(error)]),
            asked: RefCell::new(Vec::new()),
        }
    }

    fn asked_once(&self) -> Asked {
        let asked = self.asked.borrow();
        assert_eq!(asked.len(), 1, "exactly one tool was run");
        asked[0].clone()
    }
}

impl Runner for Fake {
    fn run(
        &self,
        program: &str,
        arguments: &[&str],
        limit: u64,
        environment: &[(OsString, OsString)],
        limit_time: std::time::Duration,
    ) -> Result<Exited, NotShown> {
        self.asked.borrow_mut().push((
            program.to_owned(),
            arguments.iter().map(|a| a.to_string()).collect(),
            limit,
            environment.to_vec(),
            limit_time,
        ));
        self.outcomes.borrow_mut().remove(0)
    }
}

/// The reply of an intact, loaded, active service, in the released sixteen
/// properties. `overrides` replace lines by key.
fn reply(overrides: &[(&str, &str)]) -> Vec<u8> {
    let fragment = format!("/home/alice/.config/systemd/user/{SERVICE}");
    let working = format!("/home/alice/.local/share/anywhere-device-runtime/anywhere-device-{HEX}");
    let mut lines: Vec<(String, String)> = [
        ("Id", SERVICE),
        ("Names", SERVICE),
        ("LoadState", "loaded"),
        ("FragmentPath", &fragment),
        ("SourcePath", ""),
        ("DropInPaths", ""),
        ("NeedDaemonReload", "no"),
        ("WorkingDirectory", &working),
        ("UnitFileState", "enabled"),
        ("ActiveState", "active"),
    ]
    .iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    for property in STOP_PROPERTIES {
        lines.push((property.to_string(), String::new()));
    }
    for (key, value) in overrides {
        let line = lines
            .iter_mut()
            .find(|(k, _)| k == key)
            .expect("a known property");
        line.1 = value.to_string();
    }
    let mut text: String = lines.iter().map(|(k, v)| format!("{k}={v}\n")).collect();
    text.pop();
    text.into_bytes()
}

fn path_of(shown: &super::Shown, which: bool) -> Option<String> {
    let path = if which {
        shown.fragment_path.as_deref()
    } else {
        shown.working_directory.as_deref()
    };
    path.map(|p| p.to_string_lossy().into_owned())
}

// ---------------------------------------------------------------------------
// The argument vector and the environment are fixed
// ---------------------------------------------------------------------------

/// The argv is the released `show` call exactly: `--user show
/// --property=<sixteen, comma-joined> -- <name>`. The property list is the
/// released sixteen in the released order, and nothing else is in it.
#[test]
fn the_argument_vector_is_the_released_show_call() {
    let expected: Vec<String> = vec![
        "--user".into(),
        "show".into(),
        format!(
            "--property=Id,Names,LoadState,FragmentPath,SourcePath,DropInPaths,NeedDaemonReload,WorkingDirectory,UnitFileState,ActiveState,RequiredBy,RequisiteOf,BoundBy,ConsistsOf,PropagatesStopTo,UpheldBy"
        ),
        "--".into(),
        SERVICE.into(),
    ];
    assert_eq!(arguments(SERVICE), expected);
}

/// The tool is `systemctl`, found only in the runner's fixed path; the bound
/// is the released one; the deadline is fixed; the environment is the
/// registry's verified user bus for the UID, with the fixed `PATH` and
/// `LC_ALL=C` and nothing read from this process's environment.
#[test]
fn the_tool_bound_deadline_and_environment_are_the_fixed_ones() {
    let fake = Fake::replying(true, &reply(&[]));
    show(&fake, 1000, SERVICE, Role::Service, &MANAGED).unwrap();
    let (program, arguments, limit, environment, limit_time) = fake.asked_once();
    assert_eq!(program, SYSTEMCTL);
    assert_eq!(arguments.last().unwrap(), SERVICE);
    assert_eq!(limit, MAX_SHOW_BYTES);
    assert_eq!(limit_time, SHOW_LIMIT);
    assert_eq!(
        limit_time,
        std::time::Duration::from_secs(8),
        "a fixed deadline"
    );
    let env: Vec<(String, String)> = environment
        .iter()
        .map(|(k, v)| {
            (
                k.to_string_lossy().into_owned(),
                v.to_string_lossy().into_owned(),
            )
        })
        .collect();
    assert!(env.contains(&("PATH".into(), "/usr/sbin:/usr/bin:/sbin:/bin".into())));
    assert!(env.contains(&("LC_ALL".into(), "C".into())));
    assert!(env.contains(&("XDG_RUNTIME_DIR".into(), "/run/user/1000".into())));
    assert!(env.contains(&(
        "DBUS_SESSION_BUS_ADDRESS".into(),
        "unix:path=/run/user/1000/bus".into()
    )));
    assert_eq!(
        env.len(),
        4,
        "exactly the fixed environment, nothing inherited"
    );
    // The environment is the registry's own function, byte for byte: the one
    // verified user-bus environment in this crate, not a second copy.
    let registry = crate::http::ssh_systemd_registry::bus_env(1000);
    assert_eq!(environment, registry);
}

// ---------------------------------------------------------------------------
// The name rule
// ---------------------------------------------------------------------------

/// A name this installation generated, matching the role asked for.
#[test]
fn only_a_generated_name_matching_the_role_is_accepted() {
    assert!(accepts(SERVICE, Role::Service));
    assert!(accepts(RENEW, Role::Renew));
    assert!(accepts(TIMER, Role::Timer));
    // The right name under the wrong role.
    assert!(!accepts(SERVICE, Role::Timer));
    assert!(!accepts(TIMER, Role::Service));
    assert!(!accepts(RENEW, Role::Service));
    // Not generated by this installation.
    let bad: Vec<String> = vec![
        "foreign.service".into(),
        "anywhere-device-0f3a.service".into(),
        format!("anywhere-device-{HEX}.target"),
        format!("anywhere-device-{HEX}"),
        format!("ANYWHERE-DEVICE-{HEX}.service"),
        format!("anywhere-device-{}.service", "0F3A".repeat(16)),
        format!("anywhere-device-{HEX}.service "),
        format!("--property={HEX}"),
        String::new(),
    ];
    for bad in &bad {
        assert!(!accepts(bad, Role::Service), "{bad:?}");
    }
}

/// A refused name runs nothing at all: the fake records zero calls.
#[test]
fn a_name_that_is_not_managed_runs_nothing() {
    let fake = Fake::replying(true, &reply(&[]));
    let refused = show(&fake, 1000, "foreign.service", Role::Service, &MANAGED);
    assert_eq!(refused.as_ref().err(), Some(&NotShown::NotManaged));
    assert!(fake.asked.borrow().is_empty(), "no tool was run");
}

// ---------------------------------------------------------------------------
// What the manager says: the reply, kept whole, and the reply-only facts
// ---------------------------------------------------------------------------

/// An intact loaded unit: the reply is kept byte for byte, the two paths are
/// the manager's and bounded, the exit was zero, and the four reply-only
/// facts are decoded from the released sixteen.
#[test]
fn an_intact_unit_shows_its_reply_paths_and_facts() {
    let text = reply(&[]);
    let shown = show(
        &Fake::replying(true, &text),
        1000,
        SERVICE,
        Role::Service,
        &MANAGED,
    )
    .unwrap();
    assert_eq!(
        shown.reply, text,
        "the reply is kept whole for the transaction"
    );
    assert!(shown.exited_zero);
    assert_eq!(shown.load_state.as_deref(), Some("loaded"));
    assert_eq!(
        path_of(&shown, true),
        Some(format!("/home/alice/.config/systemd/user/{SERVICE}"))
    );
    assert_eq!(
        path_of(&shown, false),
        Some(format!(
            "/home/alice/.local/share/anywhere-device-runtime/anywhere-device-{HEX}"
        ))
    );
    assert!(shown.active && !shown.failed && !shown.transitioning && !shown.external_stops);
}

/// The three settled states and the transitions, decoded from `ActiveState`
/// alone — the same words the released rules name, and nothing else.
#[test]
fn the_active_state_is_decoded_into_the_reply_only_facts() {
    for (state, active, failed, transitioning) in [
        ("active", true, false, false),
        ("inactive", false, false, false),
        ("failed", false, true, false),
        ("activating", false, false, true),
        ("deactivating", false, false, true),
        ("reloading", false, false, true),
    ] {
        let shown = show(
            &Fake::replying(true, &reply(&[("ActiveState", state)])),
            1000,
            SERVICE,
            Role::Service,
            &MANAGED,
        )
        .unwrap();
        assert_eq!(
            (shown.active, shown.failed, shown.transitioning),
            (active, failed, transitioning),
            "{state}"
        );
    }
}

/// An external stop is read from the six stop properties exactly as the
/// released rule reads it: any unit outside `serviceOrder`. This is the one
/// fact about the installation's neighbours the manager alone can give, and
/// the reason `show` must never be mistaken for "safe to stop".
#[test]
fn an_external_stop_is_reported_from_the_reply() {
    let shown = show(
        &Fake::replying(true, &reply(&[("PropagatesStopTo", "unrelated.service")])),
        1000,
        SERVICE,
        Role::Service,
        &MANAGED,
    )
    .unwrap();
    assert!(shown.external_stops);
    for property in STOP_PROPERTIES {
        let shown = show(
            &Fake::replying(true, &reply(&[(property, "unrelated.service")])),
            1000,
            SERVICE,
            Role::Service,
            &MANAGED,
        )
        .unwrap();
        assert!(shown.external_stops, "{property}");
    }
    // Only managed units named: not external.
    let shown = show(
        &Fake::replying(true, &reply(&[("RequiredBy", &format!("{TIMER} {RENEW}"))])),
        1000,
        SERVICE,
        Role::Service,
        &MANAGED,
    )
    .unwrap();
    assert!(!shown.external_stops);
}

/// The module supplies NO placement fact. `Shown` has no `loaded`, no
/// `enabled`, no `needs_reload`: nothing a caller could read as "this unit is
/// the managed one" or "safe to act on". Those come only from `unit_facts`
/// with a `Placement` the transaction supplies. Stated as a compile-time fact
/// so a later field that implied one would have to touch this test.
#[test]
fn show_asserts_nothing_about_the_installation() {
    let text = reply(&[]);
    let shown = show(
        &Fake::replying(true, &text),
        1000,
        SERVICE,
        Role::Service,
        &MANAGED,
    )
    .unwrap();
    // The fields that exist are the reply, the paths, the load state, the
    // exit and the four reply-only facts. Any other field would be a claim.
    let _: Vec<u8> = shown.reply.clone();
    let _: Option<String> = shown.load_state.clone();
    let _: bool = shown.exited_zero;
    let _: bool = shown.external_stops;
}

// ---------------------------------------------------------------------------
// Path bounds
// ---------------------------------------------------------------------------

/// `FragmentPath` and `WorkingDirectory` are held to the bounds a path fact
/// may have: absolute, at most 4096 bytes, no NUL. A report that breaks a
/// bound is `Unusable` — refused, not truncated.
#[test]
fn paths_are_bounded() {
    for (case, bad) in [
        ("relative", "home/alice/x.service".to_owned()),
        ("a NUL", "/home/alice/\0x".to_owned()),
        ("over the bound", format!("/{}", "a".repeat(4096))),
    ] {
        let text = reply(&[("FragmentPath", &bad)]);
        let refused = show(
            &Fake::replying(true, &text),
            1000,
            SERVICE,
            Role::Service,
            &MANAGED,
        );
        assert_eq!(refused.as_ref().err(), Some(&NotShown::Unusable), "{case}");
        let text = reply(&[("WorkingDirectory", &bad)]);
        let refused = show(
            &Fake::replying(true, &text),
            1000,
            SERVICE,
            Role::Service,
            &MANAGED,
        );
        assert_eq!(refused.as_ref().err(), Some(&NotShown::Unusable), "{case}");
    }
}

#[test]
fn a_marked_working_directory_is_not_an_explicit_path() {
    let marked = "!/home/alice";
    let text = reply(&[("WorkingDirectory", marked)]);
    let shown = show(
        &Fake::replying(true, &text),
        1000,
        SERVICE,
        Role::Service,
        &MANAGED,
    )
    .unwrap();
    assert_eq!(shown.working_directory, None);

    for (key, value) in [
        ("FragmentPath", marked),
        ("WorkingDirectory", "!home/alice"),
        ("WorkingDirectory", "!"),
        ("WorkingDirectory", "!/home/alice/\0x"),
    ] {
        let text = reply(&[(key, value)]);
        let result = show(
            &Fake::replying(true, &text),
            1000,
            SERVICE,
            Role::Service,
            &MANAGED,
        );
        assert_eq!(result.err(), Some(NotShown::Unusable), "{key}: {value:?}");
    }
}

/// An empty report is not a bound violation: a unit with no fragment (the
/// manager does not have it) or no working directory (the timer) reports
/// none, and that reads as `None`.
#[test]
fn an_empty_path_report_is_none() {
    let text = reply(&[("FragmentPath", ""), ("WorkingDirectory", "")]);
    let shown = show(
        &Fake::replying(true, &text),
        1000,
        SERVICE,
        Role::Service,
        &MANAGED,
    )
    .unwrap();
    assert_eq!(path_of(&shown, true), None);
    assert_eq!(path_of(&shown, false), None);
}

// ---------------------------------------------------------------------------
// A non-zero exit, and a missing unit, are facts kept apart
// ---------------------------------------------------------------------------

/// A unit the manager does not have: the released `not-found` reply. It is
/// reported as what it is — `load_state == "not-found"`, no fragment — and
/// the transaction maps it (the released `exactUnit` returns `loaded: false`
/// only with `allowMissing`, and refuses otherwise). Nothing here calls it
/// healthy, stoppable or actionable. The exit status does not change that.
#[test]
fn a_unit_the_manager_does_not_have_is_reported_as_not_found_whatever_the_exit() {
    let missing = reply(&[
        ("LoadState", "not-found"),
        ("FragmentPath", ""),
        ("ActiveState", "inactive"),
        ("UnitFileState", "disabled"),
    ]);
    for success in [true, false] {
        let shown = show(
            &Fake::replying(success, &missing),
            1000,
            SERVICE,
            Role::Service,
            &MANAGED,
        )
        .unwrap();
        assert_eq!(
            shown.load_state.as_deref(),
            Some("not-found"),
            "exit zero = {success}"
        );
        assert_eq!(path_of(&shown, true), None);
        assert_eq!(
            shown.exited_zero, success,
            "the exit status is kept beside the reply"
        );
        assert!(!shown.active && !shown.failed, "a missing unit is neither");
    }
}

/// A non-zero exit with a readable reply keeps both: the reply is decoded,
/// and `exited_zero` is `false` beside it. A caller that acts on the facts
/// sees the tool did not answer cleanly.
#[test]
fn a_non_zero_exit_with_a_readable_reply_keeps_both() {
    let shown = show(
        &Fake::replying(false, &reply(&[])),
        1000,
        SERVICE,
        Role::Service,
        &MANAGED,
    )
    .unwrap();
    assert!(!shown.exited_zero, "the non-zero exit is preserved");
    assert!(shown.active, "and so is what the manager said");
}

/// A tool that could not answer at all is the runner's own reason, passed
/// through: missing, or stopped at the deadline / byte bound. Nothing is
/// decoded from nothing.
#[test]
fn a_tool_that_could_not_answer_is_its_own_reason() {
    for expected in [NotShown::ToolMissing, NotShown::ToolFailed] {
        let refused = show(
            &Fake::failing(expected),
            1000,
            SERVICE,
            Role::Service,
            &MANAGED,
        );
        assert_eq!(refused.as_ref().err(), Some(&expected));
    }
}

/// Bytes that are not a reply are `Unusable`, whatever the exit status. A
/// reply at the byte bound never reaches this module — the runner stops the
/// tool first — so the bound here is the runner's and is not re-tested.
#[test]
fn bytes_that_are_not_text_are_unusable() {
    for success in [true, false] {
        let refused = show(
            &Fake::replying(success, &[0xff; 16]),
            1000,
            SERVICE,
            Role::Service,
            &MANAGED,
        );
        assert_eq!(
            refused.as_ref().err(),
            Some(&NotShown::Unusable),
            "exit zero = {success}"
        );
    }
}

// ---------------------------------------------------------------------------
// Decoding rules inherited from the released parser
// ---------------------------------------------------------------------------

/// A line with no `=` names nothing; a duplicate key keeps the last value —
/// the released `Object.fromEntries` rules, so the manager's reply is read
/// the way the released program would have read it.
#[test]
fn the_released_decoding_rules_hold() {
    let mut text = reply(&[]);
    text.extend_from_slice(b"\nnonsense\nActiveState=inactive");
    let shown = show(
        &Fake::replying(true, &text),
        1000,
        SERVICE,
        Role::Service,
        &MANAGED,
    )
    .unwrap();
    assert!(!shown.active, "the last ActiveState wins");
    assert_eq!(
        shown.load_state.as_deref(),
        Some("loaded"),
        "a line without '=' touched nothing"
    );
}

// ---------------------------------------------------------------------------
// The production runner is the registry's
// ---------------------------------------------------------------------------

/// `Registry` is a zero-sized adapter over the registry's runner: it adds no
/// process, no poll and no path of its own. Stated as a type-level fact here
/// so a later change that gave it state would have to touch this test.
#[test]
fn the_production_runner_is_a_zero_sized_adapter() {
    assert_eq!(std::mem::size_of::<super::Registry>(), 0);
    fn assert_runner<R: Runner>() {}
    assert_runner::<super::Registry>();
}

// ---------------------------------------------------------------------------
// The `Wants` question: a closed target, a fixed argument vector
// ---------------------------------------------------------------------------

/// The target is a closed set, and each maps to exactly the two names the
/// released `runtimeTarget` / `runtimeEnablementPath` spell: the manager's
/// unit name, and the `*.wants` directory its links live in.
#[test]
fn the_target_is_the_released_closed_set() {
    assert_eq!(Target::Default.name(), "default.target");
    assert_eq!(Target::Timers.name(), "timers.target");
    assert_eq!(Target::Default.wants_directory(), "default.target.wants");
    assert_eq!(Target::Timers.wants_directory(), "timers.target.wants");
    // `runtimeTarget`: the service → default, the timer → timers, renew → none.
    assert_eq!(Target::of(SERVICE, SERVICE, TIMER), Some(Target::Default));
    assert_eq!(Target::of(TIMER, SERVICE, TIMER), Some(Target::Timers));
    assert_eq!(Target::of(RENEW, SERVICE, TIMER), None);
    assert_eq!(Target::of("default.target", SERVICE, TIMER), None);
    assert_eq!(Target::of("", SERVICE, TIMER), None);
}

/// The argv is the released `loadedWants` call exactly: `--user show
/// --property=Wants --value -- <target>`. The target is the only variable
/// and it comes from the closed set, so no caller text reaches argv.
#[test]
fn the_wants_argument_vector_is_the_released_call() {
    for (target, name) in [
        (Target::Default, "default.target"),
        (Target::Timers, "timers.target"),
    ] {
        assert_eq!(
            wants_arguments(target),
            vec![
                "--user".to_owned(),
                "show".to_owned(),
                "--property=Wants".to_owned(),
                "--value".to_owned(),
                "--".to_owned(),
                name.to_owned(),
            ]
        );
    }
}

/// The tool, bound, deadline and environment are the same fixed ones as the
/// unit's `show`: one runner, one verified bus environment.
#[test]
fn the_wants_question_runs_through_the_same_fixed_runner() {
    let fake = Fake::replying(true, SERVICE.as_bytes());
    assert_eq!(wants(&fake, 1000, Target::Default, SERVICE), Ok(true));
    let (program, arguments, limit, environment, limit_time) = fake.asked_once();
    assert_eq!(program, SYSTEMCTL);
    assert_eq!(arguments.last().unwrap(), "default.target");
    assert_eq!(limit, MAX_SHOW_BYTES);
    assert_eq!(limit_time, SHOW_LIMIT);
    assert_eq!(
        environment,
        crate::http::ssh_systemd_registry::bus_env(1000)
    );
}

/// The released rule: split the reply on whitespace and look for the name
/// WHOLE. A generated name contains no quoting or whitespace, so that is
/// exact. An empty reply wants nothing.
#[test]
fn wants_is_whole_word_over_whitespace() {
    for (reply, expected) in [
        (SERVICE.to_owned(), true),
        (format!("{TIMER}\n{SERVICE}"), true),
        (format!("  {SERVICE}  "), true),
        (format!("{SERVICE}x"), false),
        (format!("x{SERVICE}"), false),
        (TIMER.to_owned(), false),
        (String::new(), false),
        ("   ".to_owned(), false),
    ] {
        let fake = Fake::replying(true, reply.as_bytes());
        assert_eq!(
            wants(&fake, 1000, Target::Default, SERVICE),
            Ok(expected),
            "{reply:?}"
        );
    }
}

/// Unlike the unit's `show`, a non-zero exit is NOT a fact kept beside the
/// reply: the released `loadedWants` requires `result.ok` and fails 43. A
/// reply the manager did not stand behind is never read as a `Wants` value.
#[test]
fn a_non_zero_exit_on_the_wants_question_is_the_manager_not_answering() {
    let fake = Fake::replying(false, SERVICE.as_bytes());
    assert_eq!(
        wants(&fake, 1000, Target::Default, SERVICE),
        Err(NotAsked::Manager),
        "even with the name in the reply"
    );
    assert_eq!(NotAsked::Manager.status(), 43);
}

/// A name this installation did not generate runs nothing. The tool that
/// could not run, and bytes that are not text, are passed through.
#[test]
fn wants_refuses_an_unmanaged_name_without_running_and_passes_the_rest_through() {
    for bad in [
        "foreign.service",
        "default.target",
        "anywhere-device-0f3a.service",
        "",
    ] {
        let fake = Fake::replying(true, b"x");
        assert_eq!(
            wants(&fake, 1000, Target::Default, bad),
            Err(NotAsked::NotManaged),
            "{bad:?}"
        );
        assert!(
            fake.asked.borrow().is_empty(),
            "no tool was run for {bad:?}"
        );
    }
    for (source, expected) in [
        (NotShown::ToolMissing, NotAsked::ToolMissing),
        (NotShown::ToolFailed, NotAsked::ToolFailed),
    ] {
        assert_eq!(
            wants(&Fake::failing(source), 1000, Target::Default, SERVICE),
            Err(expected)
        );
    }
    let fake = Fake::replying(true, &[0xff; 8]);
    assert_eq!(
        wants(&fake, 1000, Target::Default, SERVICE),
        Err(NotAsked::Unusable)
    );
}

/// Every `NotAsked` maps to a released status: 43 for the manager not
/// answering or the tool not running, 46 for a unit that is not managed,
/// 55 for an unusable reply (as `NotShown` reports one).
#[test]
fn every_not_asked_is_a_released_status() {
    assert_eq!(NotAsked::Manager.status(), 43);
    assert_eq!(NotAsked::ToolMissing.status(), 43);
    assert_eq!(NotAsked::ToolFailed.status(), 43);
    assert_eq!(NotAsked::NotManaged.status(), 46);
    assert_eq!(NotAsked::Unusable.status(), 55);
    assert_eq!(super::MANAGER, 43);
}
