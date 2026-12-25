//! Pure decoding of `systemctl show` output and the unit-state rules the
//! released management program applies to it — for a host that runs no Node.
//!
//! This is the Rust form of `exactUnit` in the released installer
//! (`ssh-device-persistent-runtime.ts`), reduced to what can be decided from
//! BYTES ALONE. The released function does four kinds of thing:
//!
//! 1. reads the unit file on disk and compares it with the expected source;
//! 2. runs `systemctl show --property=…` and parses the reply;
//! 3. decides, from the parsed properties and the file facts, whether the
//!    unit is exactly the managed one and in an admissible state;
//! 4. for a data-root installation, verifies the enablement link and the
//!    manager's `Wants`.
//!
//! This module is **(2) and (3) only**. It runs nothing, opens nothing, and
//! stops nothing: (1) and (4) are facts a caller establishes and hands in as
//! booleans ([`Placement`]). The split is deliberate — the state rules are
//! where a mistake would stop a neighbouring unit or declare a displaced
//! unit "loaded", so they are kept where they can be exercised from bytes
//! alone, with every branch reachable by a test.
//!
//! # Compatibility is the contract
//!
//! Every rule here is the released one, in the released order, neither
//! relaxed nor narrowed. Where the released rule depends on a file fact, this
//! module asks for that fact by name and refuses when it is absent rather
//! than assuming it. The refusal codes are the released ones: 46 for a unit
//! that is not exactly the managed one, 55 for an enablement that disagrees
//! with the manager. Mapping them to what a transaction does next — including
//! 63 for a unit still transitioning when it may not — belongs to the caller,
//! exactly as `upgradeUnits` maps it in the released program.
//!
//! # What this module will never do
//!
//! Run `systemctl`, send a stop, expose a command, read a path. There is no
//! `dispatch` and no `main`; the only way in is [`unit_facts`] with bytes and
//! facts a caller already established.

use std::collections::BTreeMap;

/// The released `system()` bound on a `show` reply (`maxBuffer: 64 * 1024`).
/// A reply at or past it is not something this module parses.
pub(crate) const MAX_SHOW_BYTES: usize = 64 * 1024;

/// 46: a record, unit or identity that does not match. The released
/// `fail(46)` on every `exactUnit` refusal.
pub(crate) const MISMATCH: u8 = 46;
/// 55: an enablement link or the manager's `Wants` disagrees with what is
/// on disk. The released `fail(55)`.
pub(crate) const ENABLEMENT: u8 = 55;

/// The six properties whose values name units a stop would reach. A unit in
/// any of them that the installation does not manage is an external stop.
pub(crate) const STOP_PROPERTIES: [&str; 6] = [
    "RequiredBy",
    "RequisiteOf",
    "BoundBy",
    "ConsistsOf",
    "PropagatesStopTo",
    "UpheldBy",
];

/// The ten scalar properties `exactUnit` asks for, before the stop set.
pub(crate) const STATE_PROPERTIES: [&str; 10] = [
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
];

/// Every way [`unit_facts`] refuses. No variant carries data: a caller learns
/// that the unit is not the managed one, never what it found instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// `fail(46)`: the unit is not exactly the managed one, or is in a state
    /// the caller did not allow.
    Mismatch,
    /// `fail(55)`: the enablement link and the manager disagree (data-root
    /// installations only).
    Enablement,
    /// The reply is not something this module parses: over the byte bound,
    /// or not UTF-8.
    Unusable,
}

impl Refused {
    /// The released status a caller already maps. An unusable reply is not a
    /// verdict about the unit; it is reported with the enablement status so
    /// a caller that only branches on 46 never mistakes it for one.
    pub(crate) fn status(self) -> u8 {
        match self {
            Self::Mismatch => MISMATCH,
            Self::Enablement | Self::Unusable => ENABLEMENT,
        }
    }
}

/// Which of the installation's three units is being asked about. The three
/// have different rules: the renew service must be `static`, the timer is
/// exempt from the working-directory rule, and the service is the one whose
/// `active` state a switch changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Role {
    Service,
    Renew,
    Timer,
}

/// The `allow*` switches of the released `exactUnit`, all off by default
/// exactly as there.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Allow {
    /// A `not-found` unit with no fragment is `{ loaded: false }`, not a
    /// refusal (`assertVacant`, `removeFailedReplacement`).
    pub(crate) missing: bool,
    /// `NeedDaemonReload=yes` is a `needsReload` fact, not a refusal.
    pub(crate) reload: bool,
    /// An `activating` / `deactivating` / `reloading` unit is a
    /// `transitioning` fact, not a refusal (`upgradeUnits` always allows it
    /// and decides 63 one level up).
    pub(crate) transition: bool,
}

/// The facts about one unit's file that the released function reads from
/// disk, established by the caller and supplied as booleans. This module
/// opens nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FileFacts {
    /// `stat(path.join(unitDir, name))` found an entry.
    pub(crate) exists: bool,
    /// When `exists`: the entry is an ordinary file whose content, read with
    /// the owner-private rules, equals the expected `source`.
    pub(crate) matches_source: bool,
    /// `matchesManagedPath(info.FragmentPath, file)`: the fragment the manager
    /// loaded is the file the installation wrote, under the account's real
    /// home. For a data-root installation the released function additionally
    /// accepts a fragment whose `realpath` is that file; a caller that took
    /// that step folds the answer in here. This module never compares the
    /// `FragmentPath` TEXT itself — it cannot resolve a home from bytes.
    pub(crate) fragment_is_managed: bool,
    /// For a unit the working-directory rule applies to:
    /// `matchesManagedPath(info.WorkingDirectory, placement.state)`.
    pub(crate) working_directory_is_state: bool,
}

/// The data-root enablement facts. `None` for a legacy (account-home)
/// installation or for the renew service, where the released function has no
/// enablement to verify.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Enablement {
    /// `verifiedEnablementLink(target, name)`: the `*.wants` link exists,
    /// is owned by this account and resolves to the unit file.
    pub(crate) link_present: bool,
    /// `loadedWants(target, name)`: the manager's loaded `Wants` for the
    /// target contains the unit.
    pub(crate) manager_wants: bool,
}

/// Where the unit lives and what the caller already established about it on
/// disk. The released `placement`, reduced to the facts the state rules read.
/// The production caller (`placement::verify`) hands those facts to
/// [`admitted`] and [`enabled_facts`] one by one; this bundle is the tests'
/// shorthand for the one-shot [`unit_facts`] form.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Placement {
    /// A data-root installation anchors the placement by the fragment and
    /// verifies enablement links; a legacy one anchors it by the working
    /// directory and trusts `UnitFileState`. `placement.dataRoot`.
    pub(crate) data_root: bool,
    pub(crate) files: FileFacts,
    /// Under a data root, for the service or the timer: the enablement facts.
    /// `None` is "nothing to verify" (legacy, or the renew service).
    pub(crate) enablement: Option<Enablement>,
}

#[cfg(test)]
impl Placement {
    /// A legacy (account-home) placement of a unit whose file facts are
    /// `files`: no data root, no enablement to verify. The production caller
    /// (`placement::verify`) builds the struct directly from the layout it
    /// established, so these two constructors are the tests' own shorthand.
    #[cfg(test)]
    pub(crate) fn legacy(files: FileFacts) -> Self {
        Self {
            data_root: false,
            files,
            enablement: None,
        }
    }

    /// A data-root placement with its enablement facts.
    #[cfg(test)]
    pub(crate) fn data_root(files: FileFacts, enablement: Enablement) -> Self {
        Self {
            data_root: true,
            files,
            enablement: Some(enablement),
        }
    }
}

/// What `exactUnit` returns: the facts a transaction branches on, and the
/// only thing this module hands back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Facts {
    /// The unit file exists on disk.
    pub(crate) exists: bool,
    /// The manager has a unit loaded. `false` only on the allowed-missing
    /// path, where every other field is the released default.
    pub(crate) loaded: bool,
    /// The unit file changed since the manager loaded it, or the manager's
    /// `Wants` lags a verified link: a `daemon-reload` is owed.
    pub(crate) needs_reload: bool,
    /// `UnitFileState === 'enabled'`, or — under a data root — the verified
    /// enablement link.
    pub(crate) enabled: bool,
    pub(crate) active: bool,
    pub(crate) failed: bool,
    /// `activating`, `deactivating` or `reloading`.
    pub(crate) transitioning: bool,
    /// Some unit a stop would reach is not one this installation manages.
    /// `assertRemovalScope` refuses 55 on this; `reuse` will not stop a
    /// service that has it.
    pub(crate) external_stops: bool,
}

impl Facts {
    /// The released `{ exists, loaded: false }`: the early return on an
    /// allowed-missing unit carries only these two, and every later read of
    /// such a unit treats it as not loaded.
    pub(crate) fn missing(exists: bool) -> Self {
        Self {
            exists,
            loaded: false,
            needs_reload: false,
            enabled: false,
            active: false,
            failed: false,
            transitioning: false,
            external_stops: false,
        }
    }
}

/// Everything the enablement step needs from a reply that passed every rule
/// BEFORE it: the released `exactUnit` up to the line `const target = …`.
/// Private: a caller outside this module reaches it through [`admitted`],
/// and finishes through [`enabled_facts`] or [`unit_facts`].
pub(crate) struct Admitted {
    needs_reload: bool,
    /// `info.UnitFileState === 'enabled'`: the LEGACY notion of enabled,
    /// which a data root replaces with the verified link.
    enabled_by_state: bool,
    active_state: Option<String>,
    transitioning: bool,
    exists: bool,
    properties: Properties,
}

/// What [`admitted`] answers: the released rules up to the enablement step
/// have either refused, returned early (an allowed-missing unit), or let the
/// unit through to the enablement step.
pub(crate) enum Admission {
    /// The unit is allowed-missing: `{ exists, loaded: false }`, and nothing
    /// else is asked. The released early return.
    Missing(Facts),
    /// Every rule before enablement passed; the enablement facts decide the
    /// rest.
    Loaded(Admitted),
}

/// The released rules of `exactUnit` BEFORE its enablement step, in the
/// released order, deciding from the reply and the file facts ALONE:
///
/// 1. a file that exists but is not the source: 46;
/// 2. a `SourcePath` or a `DropInPaths`: 46;
/// 3. with `allowMissing`, `LoadState=not-found` and no fragment: the
///    `{ exists, loaded: false }` early return;
/// 4. the one long refusal (existence, load state, `Id`, `Names`, the
///    fragment, the reload flag, the working directory, the unit-file state,
///    the active state): 46.
///
/// This is where a caller that must still ESTABLISH the enablement facts —
/// ask the manager for the target's `Wants`, read the link — stops to look.
/// Nothing after this point can turn a 46 or an allowed-missing unit into
/// anything else, so the manager is not asked about a unit already refused
/// or already settled: the released order asks `loadedWants` only for a
/// unit that got past every rule above, and so must its caller.
pub(crate) fn admitted(
    text: &[u8],
    name: &str,
    role: Role,
    files: FileFacts,
    data_root: bool,
    allow: Allow,
) -> Result<Admission, Refused> {
    let properties = Properties::parse(text)?;
    // `exists && (!isFile || content !== source)` — the caller has already
    // folded "is an ordinary file" into `matches_source`.
    if files.exists && !files.matches_source {
        return Err(Refused::Mismatch);
    }
    if !properties.is_empty("SourcePath") || !properties.is_empty("DropInPaths") {
        return Err(Refused::Mismatch);
    }
    if allow.missing
        && properties.get("LoadState") == Some("not-found")
        && properties.is_empty("FragmentPath")
    {
        return Ok(Admission::Missing(Facts::missing(files.exists)));
    }
    let needs_reload = properties.get("NeedDaemonReload") == Some("yes");
    let active_state = properties.get("ActiveState");
    let transitioning = matches!(
        active_state,
        Some("activating" | "deactivating" | "reloading")
    );
    let unit_file_state = properties.get("UnitFileState");

    // ---- The one long refusal, in the released order --------------------
    let state_ok = matches!(active_state, Some("active" | "inactive" | "failed"))
        || (allow.transition && transitioning);
    let working_directory_applies = !data_root && role != Role::Timer;
    let unit_file_state_ok = match role {
        Role::Renew => unit_file_state == Some("static"),
        Role::Service | Role::Timer => matches!(unit_file_state, Some("enabled" | "disabled")),
    };
    if !files.exists
        || properties.get("LoadState") != Some("loaded")
        || properties.get("Id") != Some(name)
        || properties.get("Names") != Some(name)
        || !files.fragment_is_managed
        || (properties.get("NeedDaemonReload") != Some("no") && !(allow.reload && needs_reload))
        || (working_directory_applies && !files.working_directory_is_state)
        || !unit_file_state_ok
        || !state_ok
    {
        return Err(Refused::Mismatch);
    }
    Ok(Admission::Loaded(Admitted {
        needs_reload,
        enabled_by_state: unit_file_state == Some("enabled"),
        active_state: active_state.map(str::to_owned),
        transitioning,
        exists: files.exists,
        properties,
    }))
}

/// Finish an admitted unit through the enablement step and the stop set:
/// the rest of the released `exactUnit`, from `const target = …` on.
pub(crate) fn enabled_facts(
    admitted: Admitted,
    role: Role,
    managed: &[&str],
    data_root: bool,
    enablement: Option<Enablement>,
    allow: Allow,
) -> Result<Facts, Refused> {
    let Admitted {
        needs_reload,
        enabled_by_state,
        active_state,
        transitioning,
        exists,
        properties,
    } = admitted;
    // ---- Enablement, for a data-root service or timer -------------------
    let mut needs_reload = needs_reload;
    let mut enabled = enabled_by_state;
    if let Some(enablement) = enablement.filter(|_| data_root && role != Role::Renew) {
        enabled = enablement.link_present;
        if enablement.manager_wants != enabled {
            // An older installer used `enable --no-reload`: a verified link
            // can exist while the target still has its old dependencies. That
            // is a reload, not a displacement — but only when one is allowed
            // and only when the link is the thing that is present.
            if !allow.reload || !enabled {
                return Err(Refused::Enablement);
            }
            needs_reload = true;
        }
    }
    let active_state = active_state.as_deref();
    let external_stops = STOP_PROPERTIES.iter().any(|property| {
        properties
            .get(property)
            .is_some_and(|value| external(value, managed))
    });
    Ok(Facts {
        exists,
        loaded: true,
        needs_reload,
        enabled,
        active: active_state == Some("active"),
        failed: active_state == Some("failed"),
        transitioning,
        external_stops,
    })
}

/// Decide the facts of one unit from a `show` reply and the caller's
/// placement facts, under the released rules and the caller's `allow`
/// switches.
///
/// `text` is the whole reply of `systemctl show --property=<the sixteen
/// properties> -- <name>` as `system().text` delivers it: one `KEY=VALUE`
/// per line, trailing whitespace already trimmed. `name` is the unit being
/// asked about and `managed` is `serviceOrder(placement)` — the three unit
/// names an external stop is measured against.
/// The two halves ([`admitted`], [`enabled_facts`]) are what the production
/// caller (`placement::verify`) runs over a real `show`; this one-shot form is
/// the tests' way to state the same rules over a reply alone.
#[cfg(test)]
pub(crate) fn unit_facts(
    text: &[u8],
    name: &str,
    role: Role,
    managed: &[&str],
    placement: Placement,
    allow: Allow,
) -> Result<Facts, Refused> {
    match admitted(
        text,
        name,
        role,
        placement.files,
        placement.data_root,
        allow,
    )? {
        Admission::Missing(facts) => Ok(facts),
        Admission::Loaded(admitted) => enabled_facts(
            admitted,
            role,
            managed,
            placement.data_root,
            placement.enablement,
            allow,
        ),
    }
}

/// Whether any unit named in a stop property is outside `managed`.
///
/// The released rule: split the value on whitespace, and a stop reaches
/// outside the installation if any resulting token is non-empty and not one
/// of the managed names. An empty value, or one naming only managed units,
/// has no external stop.
pub(crate) fn external(value: &str, managed: &[&str]) -> bool {
    value
        .split_whitespace()
        .any(|unit| !unit.is_empty() && !managed.contains(&unit))
}

/// The decoded `show` reply: every `KEY=VALUE` line, with the released rule
/// for a line that carries no `=` (it becomes the pair `['', '']`).
#[derive(Debug, PartialEq, Eq)]
struct Properties(BTreeMap<String, String>);

impl Properties {
    /// Decode a reply under [`MAX_SHOW_BYTES`]. A line without `=` yields the
    /// key `""` with an empty value, as `Object.fromEntries` does there; a
    /// duplicate key keeps the LAST value, as there.
    fn parse(text: &[u8]) -> Result<Self, Refused> {
        if text.len() >= MAX_SHOW_BYTES {
            return Err(Refused::Unusable);
        }
        let text = std::str::from_utf8(text).map_err(|_| Refused::Unusable)?;
        let mut map = BTreeMap::new();
        for line in text.split('\n') {
            let (key, value) = match line.split_once('=') {
                Some((key, value)) => (key, value),
                None => ("", ""),
            };
            map.insert(key.to_owned(), value.to_owned());
        }
        Ok(Self(map))
    }

    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    /// The released truthiness test `info.X`: a missing property and an
    /// empty one are both "nothing here".
    fn is_empty(&self, key: &str) -> bool {
        self.get(key).is_none_or(str::is_empty)
    }
}

#[cfg(test)]
mod tests;

// The first internal consumer: one read-only `systemctl show` of a managed
// unit over the account's verified user bus, through the registry's bounded
// runner, decoded by `unit_facts`. It supplies no placement fact and adds no
// verb but `show`. NOT WIRED INTO PRODUCTION.
pub(crate) mod show;

// The second: the caller that ESTABLISHES the placement facts `unit_facts`
// asks for by name — the unit file against its expected source, the
// fragment and working directory by `matchesManagedPath`, the enablement
// link and the manager's `Wants` — on a verified unit directory, and then
// runs `unit_facts` over the manager's reply. Read-only; the only verbs are
// the two `show`s. NOT WIRED INTO PRODUCTION.
pub(crate) mod placement;
