//! `placement::verify` against REAL directories and a FAKE manager: every
//! file fact (the unit file, the enablement link, the registry walk) is
//! established on a temp directory this test creates, with real owners,
//! modes and symbolic links, so the `openat`/`statat`/`NOFOLLOW` path is
//! the production one. No test runs `systemctl`: the two `show` calls are
//! answered by a fake runner that returns canned bytes in call order.
//!
//! The temp root's ancestors are the host's own (`/`, `/private/var`, …):
//! root-owned and possibly shared, which is exactly the released account
//! branch — shared ANCESTORS are trusted, the LEAF must be the account's
//! own and unshared.

use std::{
    cell::RefCell,
    ffi::OsString,
    fs::{self, OpenOptions, Permissions},
    os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
};

use super::{Account, Allow, Host, Layout, Refused, Role, Sources, Units, Verified, verify};
use crate::http::install_management::systemd_facts::{
    Facts, Refused as UnitRefused,
    show::{Exited, NotAsked, NotShown, Runner, SYSTEMCTL, Target, wants, wants_arguments},
};

const DEVICE_ID: &str = "placement-device-7f3a";
const UID: u32 = 1000;

/// One installed fixture: a temp tree holding the account's home, the unit
/// directory and the state directory, the three expected sources, and a
/// fake manager with queued replies.
struct Fixture {
    /// The account's PHYSICAL home, `<temp>/home/alice` with every link
    /// resolved, as the released program's `fs.realpathSync(process.env.HOME)`.
    home: PathBuf,
    /// The unit directory, `<home>/.config/systemd/user`.
    units: PathBuf,
    /// The installation's state directory, `<home>/.local/share/
    /// anywhere-device-runtime/<name>`.
    state: PathBuf,
    derived: Units,
    sources: Sources,
    fake: Fake,
    /// Kept last so it is dropped AFTER every path above is done with it.
    _temp: tempfile::TempDir,
}

/// Where a fixture tree may live: NOT in a tree whose contents do not
/// survive a reboot. The released `assertPersistentRegistryDirectory` —
/// which the implementation under test applies — refuses a unit directory
/// under `/tmp`, `/var/tmp` or `/run`, and correctly so. A host whose
/// `TMPDIR` is `/tmp` (Ubuntu's default) would therefore make every
/// positive case refuse with 52 for a reason that has nothing to do with
/// the case. So the tree is placed under the system temp dir when that is
/// persistent (macOS's `/var/folders`), and otherwise under the account's
/// own `~/.cache`, which is persistent and this account's.
fn scratch() -> tempfile::TempDir {
    let system = std::env::temp_dir();
    let persistent = fs::canonicalize(&system)
        .map(|physical| !super::volatile_path(&physical))
        .unwrap_or(false);
    if persistent {
        return tempfile::Builder::new()
            .prefix("device-mgmt-placement-")
            .tempdir()
            .expect("tempdir");
    }
    let home = std::env::home_dir().expect("a home directory");
    let cache = home.join(".cache");
    fs::create_dir_all(&cache).expect("~/.cache");
    tempfile::Builder::new()
        .prefix("device-mgmt-placement-")
        .tempdir_in(cache)
        .expect("tempdir under ~/.cache")
}

impl Fixture {
    /// An installed, intact placement: the three unit files holding the
    /// expected sources, the state directory present, no enablement links.
    fn new() -> Self {
        let temp = scratch();
        let logical = temp.path().join("home/alice");
        let derived = Units::derive(DEVICE_ID);
        let state = logical
            .join(".local/share/anywhere-device-runtime")
            .join(&derived.name);
        let units = logical.join(".config/systemd/user");
        for directory in [&logical, &units, &state] {
            fs::create_dir_all(directory).expect("directories");
            fs::set_permissions(directory, Permissions::from_mode(0o700)).expect("mode");
        }
        let sources = Sources {
            service: format!(
                "[Service]\nExecStart=/bin/true # service {}\n",
                derived.name
            )
            .into_bytes(),
            renew: format!("[Service]\nType=oneshot # renew {}\n", derived.name).into_bytes(),
            timer: format!("[Timer]\nOnCalendar=daily # timer {}\n", derived.name).into_bytes(),
        };
        private_file(&units.join(&derived.service), &sources.service);
        private_file(&units.join(&derived.renew), &sources.renew);
        private_file(&units.join(&derived.timer), &sources.timer);
        Self {
            home: fs::canonicalize(&logical).expect("physical home"),
            units: fs::canonicalize(&units).expect("physical unit dir"),
            state: fs::canonicalize(&state).expect("physical state dir"),
            derived,
            sources,
            fake: Fake::default(),
            _temp: temp,
        }
    }

    fn layout(&self) -> Layout {
        Layout {
            home: self.home.clone(),
            login_home: None,
            state: self.state.clone(),
            unit_directory: self.units.clone(),
            data_root: false,
        }
    }

    /// The same tree as a DATA-ROOT placement: the enablement rules on, the
    /// working-directory rule off.
    fn data_root(&self) -> Layout {
        Layout {
            data_root: true,
            ..self.layout()
        }
    }

    fn path_of(&self, role: Role) -> PathBuf {
        self.units.join(self.derived.unit(role))
    }

    fn name_of(&self, role: Role) -> &str {
        self.derived.unit(role)
    }
}

/// Write an owner-private file the way the installer does: created new,
/// mode 0600.
fn private_file(path: &Path, bytes: &[u8]) {
    use std::io::Write;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .expect("open")
        .write_all(bytes)
        .expect("write");
}

/// The account as the test sees it: the REAL effective uid for every owner
/// check (the temp tree is this account's), and a filesystem the test
/// names so a volatile mount can be proved without one.
struct TestAccount {
    kind: RefCell<u64>,
}

impl TestAccount {
    fn persistent() -> Self {
        Self {
            kind: RefCell::new(0xef53), // ext4
        }
    }

    fn volatile(&self) {
        *self.kind.borrow_mut() = 0x0102_1994; // tmpfs
    }
}

impl Account for TestAccount {
    fn euid(&self) -> u32 {
        rustix::process::geteuid().as_raw()
    }

    fn filesystem(&self, _: &Path) -> std::io::Result<u64> {
        Ok(*self.kind.borrow())
    }
}

/// A fake runner: returns queued outcomes in call order and records what it
/// was asked, so a test can pin BOTH argument vectors — the unit's sixteen
/// properties, then the target's `Wants` — and prove nothing else ran.
#[derive(Default)]
struct Fake {
    outcomes: RefCell<Vec<Result<Exited, NotShown>>>,
    asked: RefCell<Vec<(String, Vec<String>)>>,
}

impl Fake {
    fn queue(&self, outcome: Result<Exited, NotShown>) -> &Self {
        self.outcomes.borrow_mut().push(outcome);
        self
    }

    /// Queue a reply with exit 0. Accepts `&[u8]` or `&str`.
    fn replying(&self, reply: impl AsRef<[u8]>) -> &Self {
        self.queue(Ok(Exited {
            success: true,
            reply: reply.as_ref().to_vec(),
        }))
    }

    /// Queue a non-zero exit with whatever reply. Accepts `&[u8]` or `&str`.
    fn exiting(&self, reply: impl AsRef<[u8]>) -> &Self {
        self.queue(Ok(Exited {
            success: false,
            reply: reply.as_ref().to_vec(),
        }))
    }

    fn programs(&self) -> Vec<String> {
        self.asked.borrow().iter().map(|(p, _)| p.clone()).collect()
    }

    fn argument(&self, call: usize) -> Vec<String> {
        self.asked.borrow()[call].1.clone()
    }

    fn calls(&self) -> usize {
        self.asked.borrow().len()
    }
}

impl Runner for Fake {
    fn run(
        &self,
        program: &str,
        arguments: &[&str],
        _: u64,
        _: &[(OsString, OsString)],
        _: std::time::Duration,
    ) -> Result<Exited, NotShown> {
        self.asked.borrow_mut().push((
            program.to_owned(),
            arguments.iter().map(|a| a.to_string()).collect(),
        ));
        // In call order (FIFO). A call with nothing queued is the tool
        // failing, so a test that under-queues cannot pass by accident.
        let mut outcomes = self.outcomes.borrow_mut();
        if outcomes.is_empty() {
            return Err(NotShown::ToolFailed);
        }
        outcomes.remove(0)
    }
}

/// The reply of `systemctl show --property=<sixteen>` for a loaded, active
/// unit, as the released fake emits it. `overrides` replace lines by key.
fn reply(name: &str, fragment: &str, working: &str, overrides: &[(&str, &str)]) -> Vec<u8> {
    let mut lines: Vec<(String, String)> = [
        ("Id", name),
        ("Names", name),
        ("LoadState", "loaded"),
        ("FragmentPath", fragment),
        ("SourcePath", ""),
        ("DropInPaths", ""),
        ("NeedDaemonReload", "no"),
        ("WorkingDirectory", working),
        ("UnitFileState", "enabled"),
        ("ActiveState", "active"),
        ("RequiredBy", ""),
        ("RequisiteOf", ""),
        ("BoundBy", ""),
        ("ConsistsOf", ""),
        ("PropagatesStopTo", ""),
        ("UpheldBy", ""),
    ]
    .iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    for (key, value) in overrides {
        lines
            .iter_mut()
            .find(|(k, _)| k == key)
            .expect("a known property")
            .1 = value.to_string();
    }
    let mut text: String = lines.iter().map(|(k, v)| format!("{k}={v}\n")).collect();
    text.pop();
    text.into_bytes()
}

impl Fixture {
    /// The intact reply of `role`: the fragment is the unit's own file,
    /// the working directory the state directory (the timer has none, and
    /// the renew service is `static`).
    fn reply_for(&self, role: Role, overrides: &[(&str, &str)]) -> Vec<u8> {
        let state_dir = self.state.to_string_lossy();
        let (working, state) = match role {
            Role::Timer => ("", "enabled"),
            Role::Renew => (state_dir.as_ref(), "static"),
            Role::Service => (state_dir.as_ref(), "enabled"),
        };
        let mut all = vec![("UnitFileState", state)];
        all.extend(overrides.iter().copied());
        reply(
            self.name_of(role),
            &self.path_of(role).to_string_lossy(),
            working,
            &all,
        )
    }

    /// Create the enablement link the released installer creates: `../<name>`
    /// inside `<units>/<target>.wants`, the directory owner-private.
    fn enable(&self, target: Target, name: &str) {
        let wants = self.units.join(target.wants_directory());
        fs::create_dir_all(&wants).expect("wants dir");
        fs::set_permissions(&wants, Permissions::from_mode(0o700)).expect("mode");
        symlink(format!("../{name}"), wants.join(name)).expect("symlink");
    }

    fn verify(&self, layout: &Layout, role: Role, allow: Allow) -> Result<Verified, Refused> {
        let account = TestAccount::persistent();
        verify(
            &Host {
                runner: &self.fake,
                account: &account,
                uid: UID,
            },
            layout,
            &self.derived,
            &self.sources,
            role,
            allow,
        )
    }
}

const INTACT: Facts = Facts {
    exists: true,
    loaded: true,
    needs_reload: false,
    enabled: true,
    active: true,
    failed: false,
    transitioning: false,
    external_stops: false,
};

// ---------------------------------------------------------------------------
// Derived names, and the closed target set
// ---------------------------------------------------------------------------

/// The three names come from ONE device id and nowhere else: the same
/// `anywhere-device-<sha256(deviceId)>` the record, the registry and the
/// listener use, with the `-tls` companions in the released order.
#[test]
fn the_three_names_are_derived_from_one_device_id() {
    let units = Units::derive(DEVICE_ID);
    assert!(units.name.starts_with("anywhere-device-"));
    assert_eq!(units.name.len(), "anywhere-device-".len() + 64);
    assert!(
        units.name["anywhere-device-".len()..]
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    assert_eq!(units.service, format!("{}.service", units.name));
    assert_eq!(units.renew, format!("{}-tls.service", units.name));
    assert_eq!(units.timer, format!("{}-tls.timer", units.name));
    assert_eq!(
        units.service_order(),
        [
            units.timer.as_str(),
            units.renew.as_str(),
            units.service.as_str()
        ]
    );
    for (role, name) in [
        (Role::Service, &units.service),
        (Role::Renew, &units.renew),
        (Role::Timer, &units.timer),
    ] {
        assert_eq!(units.unit(role), name);
        assert_eq!(units.role(name), Some(role));
    }
    assert_eq!(units.role("foreign.service"), None);
    // Every derived name is one the registry admits.
    for name in [&units.service, &units.renew, &units.timer] {
        assert!(crate::http::ssh_systemd_registry::managed_unit(
            name.as_bytes()
        ));
    }
    // A different device derives different names.
    assert_ne!(Units::derive("another-device").service, units.service);
}

/// The target of a managed unit is a closed set: the service is wanted by
/// `default.target`, the timer by `timers.target`, the renew service by
/// nothing. No other name has a target.
#[test]
fn the_target_is_a_closed_set() {
    let units = Units::derive(DEVICE_ID);
    assert_eq!(
        Target::of(&units.service, &units.service, &units.timer),
        Some(Target::Default)
    );
    assert_eq!(
        Target::of(&units.timer, &units.service, &units.timer),
        Some(Target::Timers)
    );
    assert_eq!(Target::of(&units.renew, &units.service, &units.timer), None);
    assert_eq!(
        Target::of("default.target", &units.service, &units.timer),
        None
    );
    assert_eq!(Target::Default.name(), "default.target");
    assert_eq!(Target::Timers.name(), "timers.target");
    assert_eq!(Target::Default.wants_directory(), "default.target.wants");
    assert_eq!(Target::Timers.wants_directory(), "timers.target.wants");
}

// ---------------------------------------------------------------------------
// The two argument vectors: fixed, released, and nothing else
// ---------------------------------------------------------------------------

/// Exactly two tools run for a data-root service, in order: the unit's
/// `show` with the released sixteen properties, then the target's `Wants`
/// with the released argument vector. Both are `systemctl`, both end in a
/// fixed name, and the `Wants` call carries no caller text.
#[test]
fn a_data_root_service_runs_exactly_the_two_released_shows() {
    let fixture = Fixture::new();
    fixture.enable(Target::Default, fixture.name_of(Role::Service));
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    fixture
        .fake
        .replying(fixture.name_of(Role::Service).as_bytes());
    fixture
        .verify(&fixture.data_root(), Role::Service, Allow::default())
        .unwrap();
    assert_eq!(fixture.fake.programs(), [SYSTEMCTL, SYSTEMCTL]);
    let wants = fixture.fake.argument(1);
    assert_eq!(wants, wants_arguments(Target::Default));
    assert_eq!(
        wants,
        [
            "--user",
            "show",
            "--property=Wants",
            "--value",
            "--",
            "default.target"
        ]
        .map(String::from)
    );
    assert!(fixture.fake.argument(0).contains(
        &"--property=Id,Names,LoadState,FragmentPath,SourcePath,DropInPaths,NeedDaemonReload,WorkingDirectory,UnitFileState,ActiveState,RequiredBy,RequisiteOf,BoundBy,ConsistsOf,PropagatesStopTo,UpheldBy".to_owned()
    ));
    assert_eq!(fixture.fake.calls(), 2);
}

/// A legacy placement, and the renew service under either, never ask the
/// manager for `Wants`: one `show` and nothing else.
#[test]
fn a_legacy_unit_and_the_renew_service_ask_nothing_about_wants() {
    let fixture = Fixture::new();
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    fixture
        .verify(&fixture.layout(), Role::Service, Allow::default())
        .unwrap();
    assert_eq!(fixture.fake.calls(), 1, "legacy service: one show");

    let fixture = Fixture::new();
    fixture.fake.replying(fixture.reply_for(Role::Renew, &[]));
    fixture
        .verify(&fixture.data_root(), Role::Renew, Allow::default())
        .unwrap();
    assert_eq!(fixture.fake.calls(), 1, "renew under a data root: one show");
}

// ---------------------------------------------------------------------------
// With a source: the intact unit, under both placements
// ---------------------------------------------------------------------------

/// An intact service under a LEGACY placement: the file is the source, the
/// fragment and the working directory are where the layout says, and the
/// facts are `unit_facts`' own, unchanged.
#[test]
fn an_intact_legacy_service_verifies() {
    let fixture = Fixture::new();
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    let verified = fixture
        .verify(&fixture.layout(), Role::Service, Allow::default())
        .unwrap();
    assert_eq!(verified.facts, INTACT);
}

/// The timer and the renew service under a legacy placement verify too: the
/// timer is exempt from the working-directory rule, the renew service is
/// `static` and so not enabled.
#[test]
fn the_timer_and_the_renew_service_verify_under_a_legacy_placement() {
    let fixture = Fixture::new();
    fixture.fake.replying(fixture.reply_for(Role::Timer, &[]));
    let timer = fixture
        .verify(&fixture.layout(), Role::Timer, Allow::default())
        .unwrap();
    assert!(timer.facts.enabled);

    let fixture = Fixture::new();
    fixture.fake.replying(fixture.reply_for(Role::Renew, &[]));
    let renew = fixture
        .verify(&fixture.layout(), Role::Renew, Allow::default())
        .unwrap();
    assert!(!renew.facts.enabled, "static is not enabled");
}

/// An intact service under a DATA ROOT: the verified link decides `enabled`,
/// the manager's `Wants` agrees, and the working-directory rule is not
/// applied at all — here the reply names the state directory, but a
/// different one would verify the same.
#[test]
fn an_intact_data_root_service_verifies_by_its_link_and_the_manager_s_wants() {
    let fixture = Fixture::new();
    fixture.enable(Target::Default, fixture.name_of(Role::Service));
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    fixture
        .fake
        .replying(fixture.name_of(Role::Service).as_bytes());
    let verified = fixture
        .verify(&fixture.data_root(), Role::Service, Allow::default())
        .unwrap();
    assert_eq!(verified.facts, INTACT);
    assert!(!verified.facts.needs_reload);

    // Under a data root the working directory is not the anchor.
    let fixture = Fixture::new();
    fixture.enable(Target::Default, fixture.name_of(Role::Service));
    fixture
        .fake
        .replying(fixture.reply_for(Role::Service, &[("WorkingDirectory", "/somewhere/else")]));
    fixture
        .fake
        .replying(fixture.name_of(Role::Service).as_bytes());
    assert!(
        fixture
            .verify(&fixture.data_root(), Role::Service, Allow::default())
            .is_ok()
    );
}

/// The timer under a data root is enabled by ITS link, under `timers.target`.
#[test]
fn the_data_root_timer_verifies_by_its_own_link() {
    let fixture = Fixture::new();
    fixture.enable(Target::Timers, fixture.name_of(Role::Timer));
    fixture.fake.replying(fixture.reply_for(Role::Timer, &[]));
    fixture
        .fake
        .replying(fixture.name_of(Role::Timer).as_bytes());
    let verified = fixture
        .verify(&fixture.data_root(), Role::Timer, Allow::default())
        .unwrap();
    assert!(verified.facts.enabled);
    assert_eq!(fixture.fake.argument(1).last().unwrap(), "timers.target");
}

// ---------------------------------------------------------------------------
// Missing: no file, and the manager does not have it
// ---------------------------------------------------------------------------

/// No unit file and the manager reports `not-found` with no fragment: with
/// `allowMissing` that is the released `{ exists: false, loaded: false }`,
/// and nothing else. Without the switch it is 46.
#[test]
fn a_missing_unit_is_unloaded_only_when_missing_is_allowed() {
    let fixture = Fixture::new();
    fs::remove_file(fixture.path_of(Role::Service)).expect("remove");
    let missing = fixture.reply_for(
        Role::Service,
        &[
            ("LoadState", "not-found"),
            ("FragmentPath", ""),
            ("ActiveState", "inactive"),
            ("UnitFileState", "disabled"),
        ],
    );
    fixture.fake.replying(&missing);
    let unloaded = fixture
        .verify(
            &fixture.layout(),
            Role::Service,
            Allow {
                missing: true,
                ..Allow::default()
            },
        )
        .unwrap();
    assert_eq!(unloaded.facts, Facts::missing(false));

    let fixture = Fixture::new();
    fs::remove_file(fixture.path_of(Role::Service)).expect("remove");
    fixture.fake.replying(&missing);
    assert_eq!(
        fixture.verify(&fixture.layout(), Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Mismatch))
    );
}

/// The file is gone but the manager still has the unit LOADED: that is not
/// "missing" under any switch — the manager is running a unit whose file
/// this installation cannot show. 46.
#[test]
fn a_loaded_unit_whose_file_is_gone_is_a_mismatch_even_with_missing_allowed() {
    let fixture = Fixture::new();
    fs::remove_file(fixture.path_of(Role::Service)).expect("remove");
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    assert_eq!(
        fixture.verify(
            &fixture.layout(),
            Role::Service,
            Allow {
                missing: true,
                ..Allow::default()
            }
        ),
        Err(Refused::Unit(UnitRefused::Mismatch))
    );
}

// ---------------------------------------------------------------------------
// Drift: the file, the fragment, the working directory, the manager's state
// ---------------------------------------------------------------------------

/// The file on disk is not the expected source: a displaced unit. 46,
/// before the manager is even asked anything else — one `show` ran.
#[test]
fn a_displaced_unit_file_is_46() {
    let fixture = Fixture::new();
    fs::remove_file(fixture.path_of(Role::Service)).expect("remove");
    private_file(
        &fixture.path_of(Role::Service),
        b"[Service]\nExecStart=/bin/false\n",
    );
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    assert_eq!(
        fixture.verify(&fixture.layout(), Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Mismatch))
    );
    assert_eq!(
        fixture.fake.calls(),
        1,
        "the displaced file needs no second question"
    );
}

/// The file exists but is not owner-private (0644): the released
/// `readPrivate` throws, which is `matches_source: false`. 46.
#[test]
fn a_unit_file_that_is_not_owner_private_is_46() {
    let fixture = Fixture::new();
    fs::set_permissions(
        fixture.path_of(Role::Service),
        Permissions::from_mode(0o644),
    )
    .expect("mode");
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    assert_eq!(
        fixture.verify(&fixture.layout(), Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Mismatch))
    );
}

/// The fragment the manager loaded is NOT the installation's file: 46,
/// under either placement. The data root's `realpath` branch does not rescue
/// a path that resolves somewhere else.
#[test]
fn a_fragment_that_is_not_the_managed_file_is_46_under_both_placements() {
    for data_root in [false, true] {
        let fixture = Fixture::new();
        if data_root {
            fixture.enable(Target::Default, fixture.name_of(Role::Service));
        }
        let elsewhere = fixture.units.join("foreign.service");
        private_file(&elsewhere, b"[Unit]\nDescription=foreign\n");
        fixture.fake.replying(fixture.reply_for(
            Role::Service,
            &[("FragmentPath", &elsewhere.to_string_lossy())],
        ));
        if data_root {
            fixture
                .fake
                .replying(fixture.name_of(Role::Service).as_bytes());
        }
        let layout = if data_root {
            fixture.data_root()
        } else {
            fixture.layout()
        };
        assert_eq!(
            fixture.verify(&layout, Role::Service, Allow::default()),
            Err(Refused::Unit(UnitRefused::Mismatch)),
            "data_root = {data_root}"
        );
    }
}

/// Under a LEGACY placement the service must run in the state directory;
/// elsewhere is 46. The timer is exempt.
#[test]
fn a_legacy_service_running_outside_the_state_directory_is_46() {
    let fixture = Fixture::new();
    fixture
        .fake
        .replying(fixture.reply_for(Role::Service, &[("WorkingDirectory", "/somewhere/else")]));
    assert_eq!(
        fixture.verify(&fixture.layout(), Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Mismatch))
    );
    let fixture = Fixture::new();
    fixture
        .fake
        .replying(fixture.reply_for(Role::Timer, &[("WorkingDirectory", "/somewhere/else")]));
    assert!(
        fixture
            .verify(&fixture.layout(), Role::Timer, Allow::default())
            .is_ok(),
        "the timer is exempt"
    );
}

/// A drop-in, a source path, another `Id`, or an external stop is read from
/// the reply exactly as `unit_facts` reads it — the established file facts
/// do not soften any of them.
#[test]
fn reply_only_drift_is_46_and_an_external_stop_is_a_fact() {
    for (case, overrides) in [
        (
            "a drop-in",
            vec![(
                "DropInPaths",
                "/x/anywhere-device-0f3a.service.d/override.conf",
            )],
        ),
        (
            "a source path",
            vec![("SourcePath", "/usr/lib/systemd/user/x.service")],
        ),
        ("another Id", vec![("Id", "foreign.service")]),
        ("not loaded", vec![("LoadState", "masked")]),
    ] {
        let fixture = Fixture::new();
        fixture
            .fake
            .replying(fixture.reply_for(Role::Service, &overrides));
        assert_eq!(
            fixture.verify(&fixture.layout(), Role::Service, Allow::default()),
            Err(Refused::Unit(UnitRefused::Mismatch)),
            "{case}"
        );
    }
    let fixture = Fixture::new();
    fixture
        .fake
        .replying(fixture.reply_for(Role::Service, &[("PropagatesStopTo", "unrelated.service")]));
    let verified = fixture
        .verify(&fixture.layout(), Role::Service, Allow::default())
        .unwrap();
    assert!(
        verified.facts.external_stops,
        "a fact for the transaction, refused by nothing here"
    );
}

/// Reload and transition are the released switches, passed straight through:
/// a pending reload is a fact when allowed and 46 when not; a transition is
/// `transitioning` when allowed and 46 when not.
#[test]
fn the_missing_reload_and_transition_switches_are_the_released_ones() {
    let fixture = Fixture::new();
    fixture
        .fake
        .replying(fixture.reply_for(Role::Service, &[("NeedDaemonReload", "yes")]));
    assert_eq!(
        fixture.verify(&fixture.layout(), Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Mismatch))
    );
    let fixture = Fixture::new();
    fixture
        .fake
        .replying(fixture.reply_for(Role::Service, &[("NeedDaemonReload", "yes")]));
    let allowed = fixture
        .verify(
            &fixture.layout(),
            Role::Service,
            Allow {
                reload: true,
                ..Allow::default()
            },
        )
        .unwrap();
    assert!(allowed.facts.needs_reload);

    let fixture = Fixture::new();
    fixture
        .fake
        .replying(fixture.reply_for(Role::Service, &[("ActiveState", "activating")]));
    assert_eq!(
        fixture.verify(&fixture.layout(), Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Mismatch))
    );
    let fixture = Fixture::new();
    fixture
        .fake
        .replying(fixture.reply_for(Role::Service, &[("ActiveState", "activating")]));
    let allowed = fixture
        .verify(
            &fixture.layout(),
            Role::Service,
            Allow {
                transition: true,
                ..Allow::default()
            },
        )
        .unwrap();
    assert!(allowed.facts.transitioning);
}

// ---------------------------------------------------------------------------
// The enablement link, under a data root
// ---------------------------------------------------------------------------

/// No link and not wanted agree: the unit is DISABLED under a data root,
/// whatever `UnitFileState` says. The manager is still asked.
#[test]
fn no_link_and_not_wanted_is_disabled() {
    let fixture = Fixture::new();
    fixture
        .fake
        .replying(fixture.reply_for(Role::Service, &[("UnitFileState", "enabled")]));
    fixture.fake.replying("");
    let verified = fixture
        .verify(&fixture.data_root(), Role::Service, Allow::default())
        .unwrap();
    assert!(!verified.facts.enabled);
    assert_eq!(fixture.fake.calls(), 2, "Wants is asked even with no link");
}

/// A verified link the manager does not want yet (an older installer used
/// `enable --no-reload`): a reload owed when reloads are allowed, 55 when
/// not. A link that is absent while the manager wants the unit is 55 always.
#[test]
fn a_link_and_the_manager_s_wants_disagreeing_is_a_reload_or_55() {
    // Link present, not wanted.
    let fixture = Fixture::new();
    fixture.enable(Target::Default, fixture.name_of(Role::Service));
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    fixture.fake.replying("");
    let allowed = fixture
        .verify(
            &fixture.data_root(),
            Role::Service,
            Allow {
                reload: true,
                ..Allow::default()
            },
        )
        .unwrap();
    assert!(allowed.facts.needs_reload && allowed.facts.enabled);

    let fixture = Fixture::new();
    fixture.enable(Target::Default, fixture.name_of(Role::Service));
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    fixture.fake.replying("");
    assert_eq!(
        fixture.verify(&fixture.data_root(), Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Enablement))
    );

    // No link, wanted.
    let fixture = Fixture::new();
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    fixture
        .fake
        .replying(fixture.name_of(Role::Service).as_bytes());
    assert_eq!(
        fixture.verify(
            &fixture.data_root(),
            Role::Service,
            Allow {
                reload: true,
                ..Allow::default()
            }
        ),
        Err(Refused::Unit(UnitRefused::Enablement))
    );
}

/// A missing `*.wants` directory is not a failure: there is no link, so
/// `link_present` is false, and the manager's `Wants` is still asked on its
/// own. (The released `assertPersistentRegistryDirectory` accepts a missing
/// directory, and `stat(link)` then finds nothing.)
#[test]
fn a_missing_wants_directory_means_no_link_and_wants_is_still_asked() {
    let fixture = Fixture::new();
    assert!(
        !fixture.units.join("default.target.wants").exists(),
        "no wants directory at all"
    );
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    fixture.fake.replying("");
    let verified = fixture
        .verify(&fixture.data_root(), Role::Service, Allow::default())
        .unwrap();
    assert!(!verified.facts.enabled);
    assert_eq!(
        fixture.fake.calls(),
        2,
        "Wants is asked independently of the link"
    );

    // And when the directory exists but holds no link for this unit.
    let fixture = Fixture::new();
    let wants = fixture.units.join("default.target.wants");
    fs::create_dir(&wants).expect("wants dir");
    fs::set_permissions(&wants, Permissions::from_mode(0o700)).expect("mode");
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    fixture.fake.replying("");
    let verified = fixture
        .verify(&fixture.data_root(), Role::Service, Allow::default())
        .unwrap();
    assert!(!verified.facts.enabled);
}

/// THE link rules. An entry that is not a symbolic link, a link owned by
/// another account, or a link that resolves to something other than the
/// unit file is 55 — never read as "present", never read as "absent".
#[test]
fn a_wrong_link_is_55() {
    // A regular file standing where the link must be.
    let fixture = Fixture::new();
    let wants = fixture.units.join("default.target.wants");
    fs::create_dir(&wants).expect("wants dir");
    fs::set_permissions(&wants, Permissions::from_mode(0o700)).expect("mode");
    private_file(&wants.join(fixture.name_of(Role::Service)), b"not a link\n");
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    assert_eq!(
        fixture.verify(&fixture.data_root(), Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Enablement))
    );
    assert_eq!(
        fixture.fake.calls(),
        1,
        "the link refused before the manager was asked about Wants"
    );

    // A link to ANOTHER unit's file.
    let fixture = Fixture::new();
    let wants = fixture.units.join("default.target.wants");
    fs::create_dir(&wants).expect("wants dir");
    fs::set_permissions(&wants, Permissions::from_mode(0o700)).expect("mode");
    symlink(
        format!("../{}", fixture.name_of(Role::Renew)),
        wants.join(fixture.name_of(Role::Service)),
    )
    .expect("symlink");
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    assert_eq!(
        fixture.verify(&fixture.data_root(), Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Enablement))
    );

    // A dangling link.
    let fixture = Fixture::new();
    let wants = fixture.units.join("default.target.wants");
    fs::create_dir(&wants).expect("wants dir");
    fs::set_permissions(&wants, Permissions::from_mode(0o700)).expect("mode");
    symlink(
        "../does-not-exist.service",
        wants.join(fixture.name_of(Role::Service)),
    )
    .expect("symlink");
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    assert_eq!(
        fixture.verify(&fixture.data_root(), Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Enablement))
    );
}

/// A `*.wants` directory that is shared (writable by group or others), or
/// not this account's own, is not a place a link can be verified in: 52.
///
/// The directory is made shared AFTER the link exists: `enable` writes the
/// directory owner-private, and setting the mode first would be undone by
/// it (the first Ubuntu run failed exactly so — a test-order defect, not an
/// implementation one; `set_permissions` is an explicit `chmod` and no
/// umask touches it). The mode is asserted here as evidence, and the
/// `Wants` question is never reached.
#[test]
fn a_shared_wants_directory_is_untrusted() {
    let fixture = Fixture::new();
    fixture.enable(Target::Default, fixture.name_of(Role::Service));
    let wants = fixture.units.join("default.target.wants");
    fs::set_permissions(&wants, Permissions::from_mode(0o775)).expect("mode");
    // Evidence that the directory IS shared when the unit is verified:
    // the mode is read back from the filesystem, not assumed.
    let mode = fs::metadata(&wants).expect("stat").permissions().mode() & 0o777;
    assert_eq!(mode, 0o775, "the wants directory is group-writable");
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    assert_eq!(
        fixture.verify(&fixture.data_root(), Role::Service, Allow::default()),
        Err(Refused::Untrusted),
        "the status is 52: {}",
        Refused::Untrusted.status()
    );
    assert_eq!(
        fixture.fake.calls(),
        1,
        "the link refused before Wants was asked"
    );
}

/// The same for a wants directory owned by the account but writable by
/// OTHERS (0o707): shared is shared, whichever bit is set.
#[test]
fn a_wants_directory_writable_by_others_is_untrusted() {
    let fixture = Fixture::new();
    fixture.enable(Target::Default, fixture.name_of(Role::Service));
    let wants = fixture.units.join("default.target.wants");
    fs::set_permissions(&wants, Permissions::from_mode(0o707)).expect("mode");
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    assert_eq!(
        fixture.verify(&fixture.data_root(), Role::Service, Allow::default()),
        Err(Refused::Untrusted)
    );
    // ...and a clean owner-private one verifies, so the refusal above is
    // about the mode and nothing else.
    fs::set_permissions(&wants, Permissions::from_mode(0o700)).expect("mode");
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    fixture.fake.replying(fixture.name_of(Role::Service));
    assert!(
        fixture
            .verify(&fixture.data_root(), Role::Service, Allow::default())
            .unwrap()
            .facts
            .enabled
    );
}

// ---------------------------------------------------------------------------
// Untrusted paths: the unit directory itself
// ---------------------------------------------------------------------------

/// The unit directory is held to the released `assertPersistentRegistryDirectory`.
/// Shared ANCESTORS are allowed; the LEAF must be this account's own and
/// writable by no one else; a link anywhere on the way, a volatile tree, a
/// volatile filesystem or `/proc` is refused — and NOTHING is asked of the
/// manager, because nothing can be said about a unit whose registry cannot
/// be trusted.
#[test]
fn an_untrusted_unit_directory_is_52_and_nothing_is_asked() {
    // A leaf another account could write.
    let fixture = Fixture::new();
    fs::set_permissions(&fixture.units, Permissions::from_mode(0o775)).expect("mode");
    assert_eq!(
        fixture.verify(&fixture.layout(), Role::Service, Allow::default()),
        Err(Refused::Untrusted)
    );
    assert_eq!(fixture.fake.calls(), 0, "nothing is asked of the manager");

    // A link standing where the unit directory must be.
    let fixture = Fixture::new();
    let elsewhere = fixture.home.join("elsewhere");
    fs::rename(&fixture.units, &elsewhere).expect("move");
    symlink(&elsewhere, &fixture.units).expect("symlink");
    assert_eq!(
        fixture.verify(&fixture.layout(), Role::Service, Allow::default()),
        Err(Refused::Untrusted)
    );

    // A volatile filesystem.
    let fixture = Fixture::new();
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    let account = TestAccount::persistent();
    account.volatile();
    assert_eq!(
        verify(
            &Host {
                runner: &fixture.fake,
                account: &account,
                uid: UID
            },
            &fixture.layout(),
            &fixture.derived,
            &fixture.sources,
            Role::Service,
            Allow::default()
        ),
        Err(Refused::Untrusted)
    );
    assert_eq!(fixture.fake.calls(), 0);
}

/// The spelling must be canonical — the released `registryAbsolutePath(value)
/// === value`: `path.resolve` leaves a path unchanged exactly when it is one
/// leading `/` and non-empty components joined by one `/` each, with no `.`
/// or `..` among them. Every other spelling is RESOLVED to another string
/// and so refused, never normalised. The first Ubuntu run showed the
/// trailing separator slipping through: `Path::components` DROPS it, so a
/// component-based check read `/a/b/` as `/a/b`. The check is now over the
/// raw bytes, and this pins the whole released refusal set against it.
#[test]
fn every_spelling_the_released_registry_resolves_is_refused() {
    let base = PathBuf::from("/home/alice/.config/systemd/user");
    // Each of these `path.resolve` would change; the released rule refuses.
    for (case, spelled) in [
        (
            "a trailing separator",
            PathBuf::from(format!("{}/", base.display())),
        ),
        (
            "a doubled separator",
            PathBuf::from("/home/alice//.config/systemd/user"),
        ),
        (
            "a current directory",
            PathBuf::from("/home/alice/./.config/systemd/user"),
        ),
        (
            "a parent directory",
            PathBuf::from("/home/alice/../alice/.config/systemd/user"),
        ),
        (
            "a relative path",
            PathBuf::from("home/alice/.config/systemd/user"),
        ),
        ("an empty path", PathBuf::new()),
        ("the root", PathBuf::from("/")),
        ("a NUL", PathBuf::from("/home/alice/\0/systemd/user")),
        (
            "a backslash",
            PathBuf::from("/home/alice\\.config/systemd/user"),
        ),
        (
            "a control character",
            PathBuf::from("/home/alice/.con\tfig/systemd/user"),
        ),
        (
            "U+FFFD",
            PathBuf::from("/home/alice/.con\u{FFFD}fig/systemd/user"),
        ),
        (
            "a component over 255 bytes",
            PathBuf::from(format!("/home/{}", "a".repeat(256))),
        ),
        (
            "a path at the 4096-byte bound",
            PathBuf::from(format!("/{}", "a".repeat(4095))),
        ),
    ] {
        assert!(!super::canonical(&spelled), "{case}: {:?}", spelled);
    }
    // The released LEGAL range, which must not be narrowed: one leading
    // `/`, non-empty components of at most 255 bytes joined by one `/`
    // each, text without control characters, up to 4095 bytes, and —
    // unlike the volatile-root rule — including `/tmp`, `.` and `..` INSIDE
    // a component name, which `path.resolve` does not touch.
    for (case, spelled) in [
        ("the default under the home", base.clone()),
        (
            "a custom XDG data directory",
            PathBuf::from("/home/alice/.local/share/systemd/user"),
        ),
        (
            "a server-managed shared ancestor",
            PathBuf::from("/data/app/member/site/systemd/user"),
        ),
        (
            "a dot inside a component",
            PathBuf::from("/home/alice/.config../systemd/user"),
        ),
        (
            "a component of exactly 255 bytes",
            PathBuf::from(format!("/home/{}", "a".repeat(255))),
        ),
        (
            "spaces and unicode in a component",
            PathBuf::from("/home/alice/my dir_配置/systemd/user"),
        ),
        (
            "/tmp itself, as a spelling",
            PathBuf::from("/tmp/x/systemd/user"),
        ),
    ] {
        assert!(super::canonical(&spelled), "{case}: {:?}", spelled);
    }
    // `/tmp/x/...` is canonically SPELT and still refused by the walk —
    // the two rules are separate, and the spelling rule does not do the
    // volatile rule's work (nor narrow the legal range to exclude it).
    assert!(super::volatile_path(Path::new("/tmp/x/systemd/user")));
}

/// Through `verify`: a non-canonical spelling of the unit directory is 52
/// and NOTHING is asked of the manager — the refusal is about the path,
/// before any reply exists to read.
#[test]
fn a_unit_directory_that_is_not_spelt_canonically_is_52() {
    let fixture = Fixture::new();
    for spelled in [
        PathBuf::from("relative/systemd/user"),
        fixture.units.join(".."),
        // One defect each: the trailing separator, a doubled one, a `.`.
        PathBuf::from(format!("{}/", fixture.units.display())),
        PathBuf::from(format!("{}", fixture.units.display()).replace("/.config/", "//.config/")),
        PathBuf::from(format!("{}", fixture.units.display()).replace("/.config/", "/./.config/")),
    ] {
        let layout = Layout {
            unit_directory: spelled,
            ..fixture.layout()
        };
        assert_eq!(
            fixture.verify(&layout, Role::Service, Allow::default()),
            Err(Refused::Untrusted),
            "{:?}",
            layout.unit_directory
        );
    }
    assert_eq!(fixture.fake.calls(), 0, "nothing is asked of the manager");
    // And the fixture's own physical spelling, which IS canonical, opens.
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    assert!(super::canonical(&fixture.units), "{:?}", fixture.units);
    assert!(
        fixture
            .verify(&fixture.layout(), Role::Service, Allow::default())
            .is_ok()
    );
}

/// The registry walk allows a shared, root-owned ANCESTOR (the released
/// account branch: a server-managed `/home`), and refuses nothing for it.
#[test]
fn a_shared_ancestor_of_the_unit_directory_is_allowed() {
    let fixture = Fixture::new();
    // `<home>` is this account's own; make it shared, as a server-managed
    // home would be, and the leaf stays unshared.
    fs::set_permissions(&fixture.home, Permissions::from_mode(0o755)).expect("mode");
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    assert_eq!(
        fixture
            .verify(&fixture.layout(), Role::Service, Allow::default())
            .unwrap()
            .facts,
        INTACT
    );
}

// ---------------------------------------------------------------------------
// The released ORDER: everything before enablement is decided before the
// manager is asked about `Wants`
// ---------------------------------------------------------------------------

/// A data-root renew service has NO enablement to verify, and is still a
/// DATA-ROOT unit: the working-directory rule does not apply to it. The
/// released data-root renew unit carries no `WorkingDirectory=` at all, so
/// the manager reports none — and that must verify, not become a 46 by
/// being read as a legacy unit that runs elsewhere. Exactly one `show` runs.
#[test]
fn a_data_root_renew_service_is_exempt_from_the_working_directory_rule() {
    // The manager reports no working directory, as the released unit has none.
    let fixture = Fixture::new();
    fixture
        .fake
        .replying(fixture.reply_for(Role::Renew, &[("WorkingDirectory", "")]));
    let verified = fixture
        .verify(&fixture.data_root(), Role::Renew, Allow::default())
        .unwrap();
    assert!(
        verified.facts.loaded && !verified.facts.enabled,
        "static, loaded, not enabled"
    );
    assert_eq!(
        fixture.fake.calls(),
        1,
        "renew has no target: no Wants question"
    );

    // And one that reports a working directory SOMEWHERE ELSE verifies the
    // same: under a data root nothing is anchored by it.
    let fixture = Fixture::new();
    fixture
        .fake
        .replying(fixture.reply_for(Role::Renew, &[("WorkingDirectory", "/somewhere/else")]));
    assert!(
        fixture
            .verify(&fixture.data_root(), Role::Renew, Allow::default())
            .is_ok()
    );

    // Under a LEGACY placement the same empty report is 46: there the renew
    // service DOES run in the state directory, and the rule applies.
    let fixture = Fixture::new();
    fixture
        .fake
        .replying(fixture.reply_for(Role::Renew, &[("WorkingDirectory", "")]));
    assert_eq!(
        fixture.verify(&fixture.layout(), Role::Renew, Allow::default()),
        Err(Refused::Unit(UnitRefused::Mismatch))
    );
}

/// THE ORDER RULE. Every released rule before the enablement step is decided
/// BEFORE the manager is asked about the target's `Wants`. A unit that is
/// already 46 — a displaced file, a drop-in, a fragment that is not the
/// installation's, a reload not allowed — is reported as 46 even when the
/// `Wants` question queued behind it would have failed: the question is
/// never asked. Otherwise a 46 could surface as 43 or 55.
#[test]
fn a_unit_already_refused_is_46_and_the_wants_question_is_never_asked() {
    // One way to build the reply of a unit that is already refused.
    type RefusedReply = Box<dyn Fn(&Fixture) -> Vec<u8>>;
    let cases: Vec<(&str, RefusedReply)> = vec![
        (
            "a displaced file",
            Box::new(|f: &Fixture| f.reply_for(Role::Service, &[])),
        ),
        (
            "a drop-in",
            Box::new(|f: &Fixture| {
                f.reply_for(
                    Role::Service,
                    &[("DropInPaths", "/x/y.service.d/override.conf")],
                )
            }),
        ),
        (
            "a source path",
            Box::new(|f: &Fixture| {
                f.reply_for(
                    Role::Service,
                    &[("SourcePath", "/usr/lib/systemd/user/y.service")],
                )
            }),
        ),
        (
            "a fragment that is not the managed file",
            Box::new(|f: &Fixture| {
                let elsewhere = f.units.join("foreign.service");
                f.reply_for(
                    Role::Service,
                    &[("FragmentPath", &elsewhere.to_string_lossy())],
                )
            }),
        ),
        (
            "a reload not allowed",
            Box::new(|f: &Fixture| f.reply_for(Role::Service, &[("NeedDaemonReload", "yes")])),
        ),
        (
            "another Id",
            Box::new(|f: &Fixture| f.reply_for(Role::Service, &[("Id", "foreign.service")])),
        ),
    ];
    for (case, reply) in &cases {
        let fixture = Fixture::new();
        if *case == "a displaced file" {
            fs::remove_file(fixture.path_of(Role::Service)).expect("remove");
            private_file(
                &fixture.path_of(Role::Service),
                b"[Service]\nExecStart=/bin/false\n",
            );
        }
        // The link is intact, so nothing on disk refuses; the `Wants`
        // question queued behind the reply would be a non-zero exit (43)
        // if it were ever asked.
        fixture.enable(Target::Default, fixture.name_of(Role::Service));
        fixture.fake.replying(reply(&fixture));
        fixture.fake.exiting(b"");
        assert_eq!(
            fixture.verify(&fixture.data_root(), Role::Service, Allow::default()),
            Err(Refused::Unit(UnitRefused::Mismatch)),
            "{case}"
        );
        assert_eq!(
            fixture.fake.calls(),
            1,
            "{case}: the Wants question was never asked"
        );
    }
}

/// The allowed-missing early return comes before enablement too: a missing
/// unit is `{ exists: false, loaded: false }` and the manager is NOT asked
/// about `Wants`, whatever it would have answered.
#[test]
fn an_allowed_missing_unit_returns_before_the_wants_question() {
    let fixture = Fixture::new();
    fs::remove_file(fixture.path_of(Role::Service)).expect("remove");
    let missing = fixture.reply_for(
        Role::Service,
        &[
            ("LoadState", "not-found"),
            ("FragmentPath", ""),
            ("ActiveState", "inactive"),
            ("UnitFileState", "disabled"),
        ],
    );
    fixture.fake.replying(missing);
    fixture.fake.exiting(b"");
    let unloaded = fixture
        .verify(
            &fixture.data_root(),
            Role::Service,
            Allow {
                missing: true,
                ..Allow::default()
            },
        )
        .unwrap();
    assert_eq!(unloaded.facts, Facts::missing(false));
    assert_eq!(fixture.fake.calls(), 1, "missing is settled before Wants");
}

/// The link is verified BEFORE the manager is asked, in the released order
/// (`verifiedEnablementLink` then `loadedWants`): a wrong link is 55 and
/// the `Wants` question is never reached.
#[test]
fn a_wrong_link_is_55_before_the_wants_question() {
    let fixture = Fixture::new();
    let wants = fixture.units.join("default.target.wants");
    fs::create_dir(&wants).expect("wants dir");
    fs::set_permissions(&wants, Permissions::from_mode(0o700)).expect("mode");
    symlink(
        format!("../{}", fixture.name_of(Role::Renew)),
        wants.join(fixture.name_of(Role::Service)),
    )
    .expect("symlink");
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    fixture.fake.exiting(b"");
    assert_eq!(
        fixture.verify(&fixture.data_root(), Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Enablement))
    );
    assert_eq!(fixture.fake.calls(), 1);
}

// ---------------------------------------------------------------------------
// The manager not answering, and the tool not running
// ---------------------------------------------------------------------------

/// The `Wants` question answered by a non-zero exit: the released `fail(43)`.
/// The unit may be healthy; its enablement is not known.
#[test]
fn a_wants_question_the_manager_does_not_answer_is_43() {
    let fixture = Fixture::new();
    fixture.enable(Target::Default, fixture.name_of(Role::Service));
    fixture.fake.replying(fixture.reply_for(Role::Service, &[]));
    fixture.fake.exiting(b"");
    assert_eq!(
        fixture.verify(&fixture.data_root(), Role::Service, Allow::default()),
        Err(Refused::Manager)
    );
    assert_eq!(Refused::Manager.status(), 43);
}

/// A `show` that could not be taken at all is passed through with the
/// runner's own reason, and nothing is decided about the unit.
#[test]
fn a_show_that_cannot_be_taken_is_passed_through() {
    for error in [NotShown::ToolMissing, NotShown::ToolFailed] {
        let fixture = Fixture::new();
        fixture.fake.queue(Err(error));
        assert_eq!(
            fixture.verify(&fixture.layout(), Role::Service, Allow::default()),
            Err(Refused::NotShown(error))
        );
        assert_eq!(
            Refused::NotShown(error).status(),
            43,
            "the manager did not answer"
        );
    }
}

/// Every refusal maps to the released status: 46, 55, 52, 43, and an
/// unusable reply to 55 as `unit_facts` maps it.
#[test]
fn every_refusal_is_a_released_status() {
    assert_eq!(Refused::Unit(UnitRefused::Mismatch).status(), 46);
    assert_eq!(Refused::Unit(UnitRefused::Enablement).status(), 55);
    assert_eq!(Refused::Unit(UnitRefused::Unusable).status(), 55);
    assert_eq!(Refused::Untrusted.status(), 52);
    assert_eq!(Refused::Manager.status(), 43);
    assert_eq!(Refused::NotShown(NotShown::ToolMissing).status(), 43);
    assert_eq!(Refused::NotShown(NotShown::ToolFailed).status(), 43);
    assert_eq!(Refused::NotShown(NotShown::Unusable).status(), 55);
    assert_eq!(Refused::NotShown(NotShown::NotManaged).status(), 43);
}

// ---------------------------------------------------------------------------
// `wants` on its own
// ---------------------------------------------------------------------------

/// `wants` splits on whitespace and matches the name whole; a name this
/// installation did not generate runs nothing.
#[test]
fn wants_matches_whole_and_runs_nothing_for_an_unmanaged_name() {
    let units = Units::derive(DEVICE_ID);
    for (reply, expected) in [
        (units.service.clone(), true),
        (format!("{} {}", units.renew, units.service), true),
        (format!("{}x", units.service), false),
        (String::new(), false),
        (units.timer.clone(), false),
    ] {
        let fake = Fake::default();
        fake.replying(reply.as_bytes());
        assert_eq!(
            wants(&fake, UID, Target::Default, &units.service),
            Ok(expected),
            "{reply:?}"
        );
    }
    let fake = Fake::default();
    assert_eq!(
        wants(&fake, UID, Target::Default, "foreign.service"),
        Err(NotAsked::NotManaged)
    );
    assert_eq!(fake.calls(), 0);
}

/// `wants` refuses a non-zero exit with the manager's status, and bytes
/// that are not text as unusable.
#[test]
fn wants_refuses_a_non_zero_exit_and_bytes_that_are_not_text() {
    let units = Units::derive(DEVICE_ID);
    let fake = Fake::default();
    fake.exiting(units.service.as_bytes());
    assert_eq!(
        wants(&fake, UID, Target::Default, &units.service),
        Err(NotAsked::Manager)
    );
    assert_eq!(NotAsked::Manager.status(), 43);
    let fake = Fake::default();
    fake.replying([0xff; 8]);
    assert_eq!(
        wants(&fake, UID, Target::Default, &units.service),
        Err(NotAsked::Unusable)
    );
    assert_eq!(NotAsked::Unusable.status(), 55);
    assert_eq!(NotAsked::NotManaged.status(), 46);
}

// ---------------------------------------------------------------------------
// `matchesManagedPath`, through `verify`: the aliased login home
// ---------------------------------------------------------------------------

/// An aliased login home: the manager reports the managed path spelt under
/// a login home that RESOLVES to the account's home. That is the one case
/// the released `matchesManagedPath` accepts besides the literal, and only
/// when the reported path resolves to the managed one.
#[test]
fn an_aliased_login_home_is_accepted_when_it_resolves_to_the_managed_path() {
    let fixture = Fixture::new();
    // A link standing for the login home, resolving to the real home.
    let alias = fixture.home.parent().expect("parent").join("alice-alias");
    symlink(&fixture.home, &alias).expect("symlink");
    let aliased_fragment = alias
        .join(".config/systemd/user")
        .join(fixture.name_of(Role::Service));
    let aliased_working = alias
        .join(".local/share/anywhere-device-runtime")
        .join(&fixture.derived.name);
    let layout = Layout {
        login_home: Some(alias.clone()),
        ..fixture.layout()
    };
    fixture.fake.replying(reply(
        fixture.name_of(Role::Service),
        &aliased_fragment.to_string_lossy(),
        &aliased_working.to_string_lossy(),
        &[],
    ));
    assert_eq!(
        fixture
            .verify(&layout, Role::Service, Allow::default())
            .unwrap()
            .facts,
        INTACT
    );

    // Without the layout naming the alias, the same reply is 46.
    let fixture = Fixture::new();
    let alias = fixture.home.parent().expect("parent").join("alice-alias");
    symlink(&fixture.home, &alias).expect("symlink");
    let aliased_fragment = alias
        .join(".config/systemd/user")
        .join(fixture.name_of(Role::Service));
    fixture.fake.replying(reply(
        fixture.name_of(Role::Service),
        &aliased_fragment.to_string_lossy(),
        &fixture.state.to_string_lossy(),
        &[],
    ));
    assert_eq!(
        fixture.verify(&fixture.layout(), Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Mismatch))
    );
}

/// A login home that does NOT resolve to the account's home is no alias at
/// all: every comparison is false, as the released `checkedLoginHome` throws.
#[test]
fn a_login_home_that_does_not_resolve_to_the_home_is_no_alias() {
    let fixture = Fixture::new();
    let elsewhere = fixture.home.parent().expect("parent").join("someone-else");
    fs::create_dir(&elsewhere).expect("dir");
    let layout = Layout {
        login_home: Some(elsewhere.clone()),
        ..fixture.layout()
    };
    let spelled = elsewhere
        .join(".config/systemd/user")
        .join(fixture.name_of(Role::Service));
    fixture.fake.replying(reply(
        fixture.name_of(Role::Service),
        &spelled.to_string_lossy(),
        &fixture.state.to_string_lossy(),
        &[],
    ));
    assert_eq!(
        fixture.verify(&layout, Role::Service, Allow::default()),
        Err(Refused::Unit(UnitRefused::Mismatch))
    );
}
