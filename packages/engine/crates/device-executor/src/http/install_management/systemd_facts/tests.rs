//! Every branch of `unit_facts`, `external` and `Properties::parse`,
//! reached from bytes and booleans alone — nothing here runs a process or
//! opens a path.
//!
//! The reply shape is the one the released program's own fake `systemctl`
//! emits (one `KEY=VALUE` per requested property, trailing newline trimmed),
//! so a case here is the text the real command produces for that state.

use super::{
    Allow, Enablement, Facts, FileFacts, MAX_SHOW_BYTES, Placement, Refused, Role,
    STATE_PROPERTIES, STOP_PROPERTIES, external, unit_facts,
};

const SERVICE: &str = "anywhere-device-0f3a.service";
const RENEW: &str = "anywhere-device-0f3a-tls.service";
const TIMER: &str = "anywhere-device-0f3a-tls.timer";
/// `serviceOrder(placement)`: the three units an external stop is measured
/// against, in the released order.
const MANAGED: [&str; 3] = [TIMER, RENEW, SERVICE];

/// The unit file facts of an intact managed unit: present, the expected
/// source, loaded from the file the installation wrote, working directory
/// where the placement says.
const INTACT: FileFacts = FileFacts {
    exists: true,
    matches_source: true,
    fragment_is_managed: true,
    working_directory_is_state: true,
};

/// A data-root enablement that agrees with the manager: link present, wanted.
const LINKED: Enablement = Enablement {
    link_present: true,
    manager_wants: true,
};

/// A legacy (account-home) placement of an intact unit.
fn legacy() -> Placement {
    Placement::legacy(INTACT)
}

/// Build the reply `systemctl show --property=<sixteen>` gives, one
/// `KEY=VALUE` per line in the requested order, from the overrides. Every
/// property not named is the value an intact loaded-and-active unit has.
fn show(overrides: &[(&str, &str)]) -> Vec<u8> {
    let defaults = [
        ("Id", SERVICE),
        ("Names", SERVICE),
        ("LoadState", "loaded"),
        (
            "FragmentPath",
            "/home/alice/.config/systemd/user/anywhere-device-0f3a.service",
        ),
        ("SourcePath", ""),
        ("DropInPaths", ""),
        ("NeedDaemonReload", "no"),
        (
            "WorkingDirectory",
            "/home/alice/.local/share/anywhere-device-runtime/anywhere-device-0f3a",
        ),
        ("UnitFileState", "enabled"),
        ("ActiveState", "active"),
        ("RequiredBy", ""),
        ("RequisiteOf", ""),
        ("BoundBy", ""),
        ("ConsistsOf", ""),
        ("PropagatesStopTo", ""),
        ("UpheldBy", ""),
    ];
    let mut text = String::new();
    for (key, value) in defaults {
        let value = overrides
            .iter()
            .find(|(name, _)| *name == key)
            .map_or(value, |(_, value)| *value);
        text.push_str(key);
        text.push('=');
        text.push_str(value);
        text.push('\n');
    }
    // `system().text` is `trimEnd()`ed: the last newline is not there.
    text.pop();
    text.into_bytes()
}

/// `unit_facts` for the service, under a legacy intact placement.
fn facts(text: &[u8], allow: Allow) -> Result<Facts, Refused> {
    unit_facts(text, SERVICE, Role::Service, &MANAGED, legacy(), allow)
}

fn strict() -> Allow {
    Allow::default()
}

fn lenient() -> Allow {
    Allow {
        missing: true,
        reload: true,
        transition: true,
    }
}

// ---------------------------------------------------------------------------
// Decoding
// ---------------------------------------------------------------------------

/// The reply decodes to exactly the lines it holds, and `system().text`'s
/// trimmed last line is read like any other.
#[test]
fn a_reply_decodes_to_its_lines() {
    let facts = facts(&show(&[]), strict()).unwrap();
    assert_eq!(
        facts,
        Facts {
            exists: true,
            loaded: true,
            needs_reload: false,
            enabled: true,
            active: true,
            failed: false,
            transitioning: false,
            external_stops: false,
        }
    );
}

/// A line with no `=` is the pair `['', '']`, as `Object.fromEntries` makes
/// it: it names no property, so it neither satisfies nor breaks a rule.
#[test]
fn a_line_without_an_equals_sign_is_an_empty_pair_not_a_property() {
    let mut text = show(&[]);
    text.extend_from_slice(b"\nnonsense");
    assert!(facts(&text, strict()).unwrap().active);
    // And a `KEY` with no `=` is likewise not that property: the reply then
    // lacks `Id`, which the unit rules refuse rather than default.
    let missing_id = b"Id\nNames=x\nLoadState=loaded\n";
    assert_eq!(facts(missing_id, strict()), Err(Refused::Mismatch));
}

/// A duplicate key keeps the LAST value, exactly as `Object.fromEntries`
/// does: the manager never sends one, so a reply that does is read the way
/// the released program would have read it, not refused for its shape.
#[test]
fn a_duplicate_key_keeps_its_last_value() {
    let mut text = show(&[("ActiveState", "active")]);
    text.extend_from_slice(b"\nActiveState=inactive");
    let facts = facts(&text, strict()).unwrap();
    assert_eq!((facts.active, facts.failed), (false, false));
}

/// The byte bound of `system()`: a reply at or past `maxBuffer` is not
/// parsed. It is `Unusable`, never a unit verdict. One byte under the bound
/// IS parsed, and what it says decides: this padding is one line with no
/// `=`, so it names no property and `Id` is absent — a mismatch about the
/// unit, not a complaint about the bytes.
#[test]
fn a_reply_at_the_byte_bound_is_unusable_not_a_verdict() {
    let padded = vec![b'x'; MAX_SHOW_BYTES];
    assert_eq!(facts(&padded, strict()), Err(Refused::Unusable));
    let one_under = vec![b'x'; MAX_SHOW_BYTES - 1];
    assert_eq!(facts(&one_under, strict()), Err(Refused::Mismatch));
    // Bytes that are not UTF-8 are unusable at any length: the manager's
    // reply is text, and this is not text.
    let not_text = vec![0xff; 16];
    assert_eq!(facts(&not_text, strict()), Err(Refused::Unusable));
}

// ---------------------------------------------------------------------------
// The file and fragment rules
// ---------------------------------------------------------------------------

/// A unit file that exists but is not the expected source is not the managed
/// unit, whatever the manager says about it.
#[test]
fn a_displaced_unit_file_is_a_mismatch() {
    let displaced = Placement::legacy(FileFacts {
        matches_source: false,
        ..INTACT
    });
    assert_eq!(
        unit_facts(
            &show(&[]),
            SERVICE,
            Role::Service,
            &MANAGED,
            displaced,
            strict()
        ),
        Err(Refused::Mismatch)
    );
}

/// A drop-in or a vendor source path means the loaded unit is not the one the
/// installer wrote. Both are refused before any state is looked at.
#[test]
fn a_drop_in_or_a_source_path_is_a_mismatch() {
    for (case, key) in [
        ("a drop-in", "DropInPaths"),
        ("a source path", "SourcePath"),
    ] {
        let value = if key == "DropInPaths" {
            "/home/alice/.config/systemd/user/anywhere-device-0f3a.service.d/override.conf"
        } else {
            "/usr/lib/systemd/user/anywhere-device-0f3a.service"
        };
        assert_eq!(
            facts(&show(&[(key, value)]), strict()),
            Err(Refused::Mismatch),
            "{case}"
        );
    }
}

/// The manager must have loaded THIS unit: `Id` and `Names` both the unit's
/// own name.
#[test]
fn the_manager_must_have_loaded_exactly_this_unit() {
    for (case, overrides) in [
        ("another Id", vec![("Id", "foreign.service")]),
        (
            "several Names",
            vec![("Names", "anywhere-device-0f3a.service alias.service")],
        ),
    ] {
        assert_eq!(
            facts(&show(&overrides), strict()),
            Err(Refused::Mismatch),
            "{case}"
        );
    }
}

/// The fragment rule is the CALLER'S, by name. The released check is
/// `matchesManagedPath(info.FragmentPath, file)`, which resolves the account's
/// real home — a file fact this module cannot establish from bytes. So a
/// reply whose `FragmentPath` TEXT looks wrong is not refused here when the
/// caller says the fragment IS the managed one (an aliased login home is the
/// case the released function accepts), and a reply whose text looks RIGHT is
/// refused when the caller says it is not. The boolean decides; the text
/// never does.
#[test]
fn the_fragment_rule_is_the_callers_fact_not_the_reply_text() {
    let looks_wrong = show(&[(
        "FragmentPath",
        "/home/mallory/.config/systemd/user/anywhere-device-0f3a.service",
    )]);
    assert!(
        facts(&looks_wrong, strict()).is_ok(),
        "the caller's `fragment_is_managed: true` is the fact; this module does not compare paths"
    );
    let looks_right = Placement::legacy(FileFacts {
        fragment_is_managed: false,
        ..INTACT
    });
    assert_eq!(
        unit_facts(
            &show(&[]),
            SERVICE,
            Role::Service,
            &MANAGED,
            looks_right,
            strict()
        ),
        Err(Refused::Mismatch),
        "the caller's `fragment_is_managed: false` refuses, whatever the text says"
    );
}

// ---------------------------------------------------------------------------
// Allowed-missing
// ---------------------------------------------------------------------------

/// With `allowMissing`, a `not-found` unit with no fragment is
/// `{ exists, loaded: false }` — not a refusal, and not a loaded unit either.
/// `assertVacant` reads exactly these two fields.
#[test]
fn an_allowed_missing_unit_is_unloaded_not_refused() {
    let missing = show(&[
        ("LoadState", "not-found"),
        ("FragmentPath", ""),
        ("ActiveState", "inactive"),
        ("UnitFileState", "disabled"),
    ]);
    let unloaded = facts(
        &missing,
        Allow {
            missing: true,
            ..strict()
        },
    )
    .unwrap();
    assert_eq!(unloaded, Facts::missing(true));
    // The same reply without the switch is a mismatch.
    assert_eq!(facts(&missing, strict()), Err(Refused::Mismatch));
}

/// `not-found` but a fragment IS recorded: the manager knows a file for a
/// unit it says it cannot find. That is not "missing", with or without the
/// switch — the released early return requires both.
#[test]
fn a_not_found_unit_with_a_fragment_is_not_missing() {
    let half = show(&[("LoadState", "not-found"), ("ActiveState", "inactive")]);
    assert_eq!(
        facts(
            &half,
            Allow {
                missing: true,
                ..strict()
            }
        ),
        Err(Refused::Mismatch)
    );
}

// ---------------------------------------------------------------------------
// Reload
// ---------------------------------------------------------------------------

/// `NeedDaemonReload=yes` is a `needsReload` fact when reloads are allowed,
/// and a mismatch when they are not.
#[test]
fn a_pending_reload_is_a_fact_or_a_mismatch() {
    let dirty = show(&[("NeedDaemonReload", "yes")]);
    let allowed = facts(
        &dirty,
        Allow {
            reload: true,
            ..strict()
        },
    )
    .unwrap();
    assert!(allowed.needs_reload);
    assert_eq!(facts(&dirty, strict()), Err(Refused::Mismatch));
}

/// The released rule is `!== 'no'`, not `=== 'yes'`: any other value — an
/// absent property, an unknown word — is a mismatch unless reloads are
/// allowed AND the value is exactly `yes`.
#[test]
fn any_reload_value_other_than_no_is_refused_unless_exactly_yes_is_allowed() {
    let absent =
        b"Id=anywhere-device-0f3a.service\nNames=anywhere-device-0f3a.service\nLoadState=loaded\n\
         FragmentPath=/x\nSourcePath=\nDropInPaths=\nUnitFileState=enabled\nActiveState=active\n";
    assert_eq!(facts(absent, strict()), Err(Refused::Mismatch), "absent");
    assert_eq!(
        facts(absent, lenient()),
        Err(Refused::Mismatch),
        "absent is not 'yes'"
    );
    let odd = show(&[("NeedDaemonReload", "maybe")]);
    assert_eq!(
        facts(&odd, lenient()),
        Err(Refused::Mismatch),
        "an unknown word is not 'yes'"
    );
}

// ---------------------------------------------------------------------------
// Working directory and unit-file state
// ---------------------------------------------------------------------------

/// Outside a data root, the service and the renew service must run in the
/// placement's state directory. The timer has no working directory and is
/// exempt — the released `name !== placement.timer`.
#[test]
fn the_working_directory_rule_applies_to_everything_but_the_timer() {
    let elsewhere = Placement::legacy(FileFacts {
        working_directory_is_state: false,
        ..INTACT
    });
    assert_eq!(
        unit_facts(
            &show(&[]),
            SERVICE,
            Role::Service,
            &MANAGED,
            elsewhere,
            strict()
        ),
        Err(Refused::Mismatch),
        "the service runs somewhere else"
    );
    let renew_reply = show(&[("Id", RENEW), ("Names", RENEW), ("UnitFileState", "static")]);
    assert_eq!(
        unit_facts(
            &renew_reply,
            RENEW,
            Role::Renew,
            &MANAGED,
            elsewhere,
            strict()
        ),
        Err(Refused::Mismatch),
        "the renew service runs somewhere else"
    );
    let timer_reply = show(&[
        ("Id", TIMER),
        ("Names", TIMER),
        ("UnitFileState", "enabled"),
    ]);
    assert!(
        unit_facts(
            &timer_reply,
            TIMER,
            Role::Timer,
            &MANAGED,
            elsewhere,
            strict()
        )
        .is_ok(),
        "the timer is exempt"
    );
    // Under a data root the rule is not applied at all: there, the placement
    // is anchored by the fragment, not the working directory.
    let rooted = Placement::data_root(
        FileFacts {
            working_directory_is_state: false,
            ..INTACT
        },
        LINKED,
    );
    assert!(
        unit_facts(
            &show(&[]),
            SERVICE,
            Role::Service,
            &MANAGED,
            rooted,
            strict()
        )
        .is_ok()
    );
}

/// The renew service is `static` — never enabled, it is pulled in by the
/// timer. The service and the timer are `enabled` or `disabled`.
#[test]
fn each_role_has_its_own_unit_file_state() {
    for bad in ["enabled", "disabled", "linked", "masked", ""] {
        let reply = show(&[("Id", RENEW), ("Names", RENEW), ("UnitFileState", bad)]);
        assert_eq!(
            unit_facts(&reply, RENEW, Role::Renew, &MANAGED, legacy(), strict()),
            Err(Refused::Mismatch),
            "renew as {bad:?}"
        );
    }
    let renew_ok = show(&[("Id", RENEW), ("Names", RENEW), ("UnitFileState", "static")]);
    let renew = unit_facts(&renew_ok, RENEW, Role::Renew, &MANAGED, legacy(), strict()).unwrap();
    assert!(!renew.enabled, "static is not enabled");

    for bad in ["static", "masked", ""] {
        assert_eq!(
            facts(&show(&[("UnitFileState", bad)]), strict()),
            Err(Refused::Mismatch),
            "service as {bad:?}"
        );
    }
    let disabled = facts(&show(&[("UnitFileState", "disabled")]), strict()).unwrap();
    assert!(!disabled.enabled, "disabled is a fact, not a refusal");
}

// ---------------------------------------------------------------------------
// Active state and transitions
// ---------------------------------------------------------------------------

/// `active`, `inactive` and `failed` are the three settled states; `active`
/// and `failed` are facts the switch compares before and after.
#[test]
fn the_three_settled_states_are_facts() {
    let active = facts(&show(&[("ActiveState", "active")]), strict()).unwrap();
    assert_eq!(
        (active.active, active.failed, active.transitioning),
        (true, false, false)
    );
    let inactive = facts(&show(&[("ActiveState", "inactive")]), strict()).unwrap();
    assert_eq!(
        (inactive.active, inactive.failed, inactive.transitioning),
        (false, false, false)
    );
    let failed = facts(&show(&[("ActiveState", "failed")]), strict()).unwrap();
    assert_eq!(
        (failed.active, failed.failed, failed.transitioning),
        (false, true, false)
    );
}

/// `activating`, `deactivating` and `reloading` are transitions: refused
/// when transitions are not allowed, the `transitioning` fact when they are.
/// `upgradeUnits` always allows them and maps a still-transitioning unit to
/// 63 one level up — that mapping is the caller's, not this module's.
#[test]
fn a_transition_is_refused_or_reported_depending_on_the_switch() {
    for state in ["activating", "deactivating", "reloading"] {
        let reply = show(&[("ActiveState", state)]);
        assert_eq!(
            facts(&reply, strict()),
            Err(Refused::Mismatch),
            "{state} not allowed"
        );
        let allowed = facts(
            &reply,
            Allow {
                transition: true,
                ..strict()
            },
        )
        .unwrap();
        assert!(allowed.transitioning, "{state}");
        assert_eq!(
            (allowed.active, allowed.failed),
            (false, false),
            "{state} is neither settled fact"
        );
    }
}

/// A state the released program does not know is refused even with
/// transitions allowed: the switch admits three named states, not any
/// unsettled one.
#[test]
fn an_unknown_active_state_is_refused_even_with_transitions_allowed() {
    assert_eq!(
        facts(&show(&[("ActiveState", "maintenance")]), lenient()),
        Err(Refused::Mismatch)
    );
    assert_eq!(
        facts(&show(&[("ActiveState", "")]), lenient()),
        Err(Refused::Mismatch)
    );
}

// ---------------------------------------------------------------------------
// External stops
// ---------------------------------------------------------------------------

/// THE safety rule. A stop of one managed unit reaches every unit in its six
/// stop properties. If any of those is not one of the installation's own
/// three, stopping would reach outside the installation: `externalStops`.
/// `assertRemovalScope` refuses 55 on it; `reuse` will not stop such a service.
#[test]
fn a_stop_property_naming_an_unmanaged_unit_is_an_external_stop() {
    // The released product's own scenario: the renew service propagates its
    // stop to an unrelated unit.
    let reply = show(&[("PropagatesStopTo", "unrelated.service")]);
    assert!(facts(&reply, strict()).unwrap().external_stops);
    // Each of the six on its own.
    for property in STOP_PROPERTIES {
        let reply = show(&[(property, "unrelated.service")]);
        assert!(
            facts(&reply, strict()).unwrap().external_stops,
            "{property}"
        );
    }
}

/// Naming only managed units is not an external stop: the timer stopping its
/// own service is the installation's business.
#[test]
fn a_stop_property_naming_only_managed_units_is_not_external() {
    let reply = show(&[("PropagatesStopTo", &format!("{TIMER} {RENEW}"))]);
    assert!(!facts(&reply, strict()).unwrap().external_stops);
    let all = format!("{TIMER}\t{RENEW}  {SERVICE}");
    let reply = show(&[("RequiredBy", &all)]);
    assert!(!facts(&reply, strict()).unwrap().external_stops);
}

/// An empty value, or one of only whitespace, names nothing.
#[test]
fn an_empty_stop_property_names_nothing() {
    for empty in ["", " ", "\t"] {
        let reply = show(&[("BoundBy", empty)]);
        assert!(
            !facts(&reply, strict()).unwrap().external_stops,
            "{empty:?}"
        );
    }
}

/// A managed name is matched whole: a unit whose name merely CONTAINS a
/// managed one, or differs by a suffix, is outside the installation.
#[test]
fn a_managed_name_is_matched_whole_not_as_a_substring() {
    for outside in [
        "anywhere-device-0f3a.servicex",
        "xanywhere-device-0f3a.service",
        "anywhere-device-0f3a-tls.service.part",
        "0f3a.service",
    ] {
        let reply = show(&[("UpheldBy", outside)]);
        assert!(facts(&reply, strict()).unwrap().external_stops, "{outside}");
    }
}

/// `external` on its own, the whole rule in one function.
#[test]
fn external_is_false_for_managed_or_empty_input_and_true_otherwise() {
    assert!(!external("", &MANAGED));
    assert!(!external("   ", &MANAGED));
    assert!(!external(SERVICE, &MANAGED));
    assert!(!external(&format!("{TIMER} {RENEW}"), &MANAGED));
    assert!(external("unrelated.service", &MANAGED));
    assert!(external(&format!("{TIMER} unrelated.service"), &MANAGED));
    assert!(
        external(SERVICE, &[]),
        "with nothing managed, everything is external"
    );
}

// ---------------------------------------------------------------------------
// Enablement (data-root installations)
// ---------------------------------------------------------------------------

/// Under a data root, `enabled` is the verified enablement link, not the
/// manager's `UnitFileState`. Here the link is present and wanted: enabled,
/// with no reload owed.
#[test]
fn under_a_data_root_the_link_decides_enabled() {
    let reply = show(&[("UnitFileState", "disabled")]);
    let facts = unit_facts(
        &reply,
        SERVICE,
        Role::Service,
        &MANAGED,
        Placement::data_root(INTACT, LINKED),
        strict(),
    )
    .unwrap();
    assert!(
        facts.enabled,
        "the verified link is the fact, not UnitFileState"
    );
    assert!(!facts.needs_reload);
}

/// A verified link the manager does not want yet: an older installer used
/// `enable --no-reload`. With reloads allowed that is a reload owed, not a
/// displacement; without them it is 55.
#[test]
fn a_link_the_manager_does_not_want_yet_is_a_reload_or_55() {
    let lagging = Placement::data_root(
        INTACT,
        Enablement {
            link_present: true,
            manager_wants: false,
        },
    );
    let allowed = unit_facts(
        &show(&[]),
        SERVICE,
        Role::Service,
        &MANAGED,
        lagging,
        Allow {
            reload: true,
            ..strict()
        },
    )
    .unwrap();
    assert!(
        allowed.needs_reload,
        "the manager lags a verified link: reload owed"
    );
    assert!(allowed.enabled);
    assert_eq!(
        unit_facts(
            &show(&[]),
            SERVICE,
            Role::Service,
            &MANAGED,
            lagging,
            strict()
        ),
        Err(Refused::Enablement),
        "no reload allowed: the lag is an enablement refusal"
    );
}

/// The manager wants a unit whose link is NOT there. That is never a reload
/// — there is nothing verified to reload towards — so it is 55 even with
/// reloads allowed.
#[test]
fn a_wanted_unit_without_its_link_is_55_even_with_reloads_allowed() {
    let wanted_only = Placement::data_root(
        INTACT,
        Enablement {
            link_present: false,
            manager_wants: true,
        },
    );
    assert_eq!(
        unit_facts(
            &show(&[]),
            SERVICE,
            Role::Service,
            &MANAGED,
            wanted_only,
            lenient()
        ),
        Err(Refused::Enablement)
    );
}

/// No link and not wanted agree: the unit is disabled under a data root,
/// whatever `UnitFileState` says.
#[test]
fn an_unlinked_unwanted_unit_is_disabled_under_a_data_root() {
    let neither = Placement::data_root(
        INTACT,
        Enablement {
            link_present: false,
            manager_wants: false,
        },
    );
    let facts = unit_facts(
        &show(&[("UnitFileState", "enabled")]),
        SERVICE,
        Role::Service,
        &MANAGED,
        neither,
        strict(),
    )
    .unwrap();
    assert!(!facts.enabled);
}

/// The enablement step is the data root's: a legacy installation, or the
/// renew service under either, never reaches it. The same lagging facts that
/// are 55 under a data root are not even consulted there.
#[test]
fn enablement_is_consulted_only_under_a_data_root_and_never_for_renew() {
    let lagging = Enablement {
        link_present: true,
        manager_wants: false,
    };
    // A legacy placement carries no enablement at all, by construction.
    assert!(legacy().enablement.is_none());
    let legacy_facts = facts(&show(&[]), strict()).unwrap();
    assert!(legacy_facts.enabled, "legacy: UnitFileState is the fact");
    assert!(
        !legacy_facts.needs_reload,
        "legacy: no enablement check, no reload from it"
    );
    // Under a data root the renew service skips the check too.
    let renew_reply = show(&[("Id", RENEW), ("Names", RENEW), ("UnitFileState", "static")]);
    let renew = unit_facts(
        &renew_reply,
        RENEW,
        Role::Renew,
        &MANAGED,
        Placement::data_root(INTACT, lagging),
        strict(),
    )
    .unwrap();
    assert!(
        !renew.enabled && !renew.needs_reload,
        "renew has no enablement to verify"
    );
}

// ---------------------------------------------------------------------------
// The vocabulary is the released one
// ---------------------------------------------------------------------------

/// The sixteen properties this module reads are exactly the sixteen the
/// released function asks for, and the refusal statuses are 46 and 55.
#[test]
fn the_property_vocabulary_and_statuses_are_the_released_ones() {
    let mut asked: Vec<&str> = STATE_PROPERTIES.to_vec();
    asked.extend(STOP_PROPERTIES);
    let released = [
        "Id",
        "Names",
        "LoadState",
        "FragmentPath",
        "SourcePath",
        "DropInPaths",
        "NeedDaemonReload",
        "WorkingDirectory",
        "UnitFileState",
        "ActiveState",
        "RequiredBy",
        "RequisiteOf",
        "BoundBy",
        "ConsistsOf",
        "PropagatesStopTo",
        "UpheldBy",
    ];
    assert_eq!(asked, released, "same sixteen, same order");
    assert_eq!(
        (Refused::Mismatch.status(), Refused::Enablement.status()),
        (46, 55)
    );
}
