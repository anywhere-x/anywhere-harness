//! Named directory facts discovered once at startup on the execution device
//! (DV-02, DV-27). The Ready frame carries the stable paths of the names that
//! resolved to real directories; every other registered name stays `None`
//! (missing/unsupported/error collapse to "no path" for scope expansion —
//! approval snapshots report the distinction separately when needed).

use std::collections::BTreeMap;
use std::path::PathBuf;
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::{fs, io, path::Path};

pub(super) const DIRECTORY_NAMES: &[&str] = &[
    "home",
    "tmp",
    "desktop",
    "downloads",
    "documents",
    "pictures",
    "music",
    "movies",
];

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
const WINDOWS_SUBDIRS: &[(&str, &str)] = &[
    ("desktop", "Desktop"),
    ("downloads", "Downloads"),
    ("documents", "Documents"),
    ("pictures", "Pictures"),
    ("music", "Music"),
    ("movies", "Movies"),
];

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .filter(|home| home.is_absolute())
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn subdirectories(home: &PathBuf, subs: &[(&'static str, &str)]) -> Vec<(&'static str, PathBuf)> {
    subs.iter()
        .filter_map(|(name, sub)| {
            let dir = home.join(sub);
            dir.is_dir().then(|| (*name, dir))
        })
        .collect()
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn xdg_directories(home: &PathBuf) -> Vec<(&'static str, PathBuf)> {
    let mut found = Vec::new();
    let Ok(text) = std::fs::read_to_string(home.join(".config/user-dirs.dirs")) else {
        return found;
    };
    for line in text.lines() {
        let Some(rest) = line.strip_prefix("XDG_") else {
            continue;
        };
        let Some((key, value)) = rest.split_once("_DIR") else {
            continue;
        };
        let name = match key.to_ascii_lowercase().as_str() {
            "desktop" => "desktop",
            "download" => "downloads",
            "documents" => "documents",
            "pictures" => "pictures",
            "music" => "music",
            "videos" => "movies",
            _ => continue,
        };
        let value = value
            .trim()
            .trim_start_matches('=')
            .trim()
            .trim_matches('"')
            .replace("$HOME", home.to_string_lossy().as_ref());
        let dir = PathBuf::from(value);
        if dir.is_absolute() && dir.is_dir() {
            found.push((name, dir));
        }
    }
    found
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn locations() -> Vec<(&'static str, PathBuf)> {
    let mut found: Vec<(&'static str, PathBuf)> = Vec::new();
    let Some(home) = home_dir() else {
        return found;
    };
    if home.is_dir() {
        found.push(("home", home.clone()));
    }
    let temp = std::env::temp_dir();
    if temp.is_dir() {
        found.push(("tmp", temp));
    }
    match std::env::consts::OS {
        "windows" => {
            found.extend(subdirectories(&home, WINDOWS_SUBDIRS));
        }
        _ => {
            found.extend(xdg_directories(&home));
        }
    }
    found
}

/// One-shot startup discovery: every registered name maps to its stable path
/// when a real directory exists, otherwise stays absent.
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub(super) fn discover() -> BTreeMap<&'static str, Option<String>> {
    let mut facts: BTreeMap<&'static str, Option<String>> = DIRECTORY_NAMES
        .iter()
        .copied()
        .map(|name| (name, None))
        .collect();
    for (name, path) in locations() {
        if let Ok(canonical) = path.canonicalize() {
            facts.insert(name, directory_path(&canonical));
        }
    }
    facts
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub(super) fn directory_path(path: &std::path::Path) -> Option<String> {
    let text = path.to_str()?;
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};
        // DOS parsing changes the meaning of these names. Keep them out of
        // the ordinary path projection instead of returning a different file.
        for name in path.components().filter_map(|part| match part {
            Component::Normal(name) => Some(name),
            _ => None,
        }) {
            let name = name.to_str()?;
            let stem = name.split('.').next()?.trim_end().to_ascii_uppercase();
            if name.ends_with(['.', ' '])
                || name.contains([':', '<', '>', '"', '|', '?', '*'])
                || matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$")
                || ["COM", "LPT"].into_iter().any(|prefix| {
                    stem.strip_prefix(prefix).is_some_and(|tail| matches!(tail, "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"))
                })
            {
                return None;
            }
        }
        if let Some(Component::Prefix(prefix)) = path.components().next() {
            match prefix.kind() {
                Prefix::VerbatimDisk(_) => return text.strip_prefix(r"\\?\").map(str::to_owned),
                Prefix::VerbatimUNC(_, _) => {
                    return text.strip_prefix(r"\\?\UNC\").map(|tail| format!(r"\\{tail}"));
                }
                Prefix::Disk(_) | Prefix::UNC(_, _) => {}
                _ => return None,
            }
        }
    }
    Some(text.to_owned())
}

#[cfg(all(test, windows))]
#[test]
fn windows_directory_facts_use_drive_or_share_paths_accepted_by_the_device_contract() {
    use std::path::Path;

    let directory = tempfile::tempdir().unwrap();
    let canonical = directory.path().canonicalize().unwrap();
    let reported = directory_path(&canonical).unwrap();
    assert!(Path::new(&reported).is_absolute());
    assert!(!reported.starts_with(r"\\?\"));
    assert_eq!(Path::new(&reported).canonicalize().unwrap(), canonical);
    assert_eq!(directory_path(Path::new(r"\\?\UNC\server\share\folder")).as_deref(), Some(r"\\server\share\folder"));
    assert!(directory_path(Path::new(r"\\?\Volume{fixture}\folder")).is_none());
}

/// The same start-up snapshot the POSIX `Snapshot` gives the HTTP profile,
/// on a host that discovers its directories through [`discover`]: one status
/// and one path for every registered name, so a capabilities receipt carries
/// the complete `directory_status` the contract requires.
///
/// The one status this host can honestly give for a name it looked for and
/// did not find is `missing`: [`locations`] probes `home`, `tmp` and each of
/// the user folders on every run, so an absent name was sought and is not
/// there. It never claims `unsupported` for a name it did probe, nor
/// `available` for one it did not canonicalize.
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub(crate) struct Snapshot(BTreeMap<&'static str, Option<String>>);

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
impl Snapshot {
    pub(crate) fn discover() -> Self {
        Self(discover())
    }

    pub(crate) fn statuses(&self) -> BTreeMap<&'static str, &'static str> {
        self.0
            .iter()
            .map(|(&name, path)| (name, if path.is_some() { "available" } else { "missing" }))
            .collect()
    }

    pub(crate) fn into_paths(self) -> impl Iterator<Item = (&'static str, Option<String>)> {
        self.0.into_iter()
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
enum Directory {
    Available(String),
    Missing,
    Unsupported,
    Error,
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
impl Directory {
    fn resolve(path: &Path) -> Self {
        if !path.is_absolute() {
            return Self::Error;
        }
        match fs::canonicalize(path).and_then(|path| fs::metadata(&path).map(|facts| (path, facts)))
        {
            Ok((path, facts)) if facts.is_dir() => match path.into_os_string().into_string() {
                Ok(path) => Self::Available(path),
                Err(_) => Self::Error,
            },
            Ok(_) => Self::Missing,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Self::Missing,
            Err(_) => Self::Error,
        }
    }

    fn status(&self) -> &'static str {
        match self {
            Self::Available(_) => "available",
            Self::Missing => "missing",
            Self::Unsupported => "unsupported",
            Self::Error => "error",
        }
    }

    fn into_path(self) -> Option<String> {
        match self {
            Self::Available(path) => Some(path),
            _ => None,
        }
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(crate) struct Snapshot {
    directories: BTreeMap<&'static str, Directory>,
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
impl Snapshot {
    pub(crate) fn discover() -> Self {
        Self::from_paths(native_paths())
    }

    fn from_paths(mut paths: BTreeMap<&'static str, PathBuf>) -> Self {
        let directories = DIRECTORY_NAMES
            .iter()
            .map(|&name| {
                let directory = match paths.remove(name) {
                    Some(path) => Directory::resolve(&path),
                    None if matches!(name, "home" | "tmp") => Directory::Error,
                    None => Directory::Unsupported,
                };
                (name, directory)
            })
            .collect();
        Self { directories }
    }

    pub(crate) fn statuses(&self) -> BTreeMap<&'static str, &'static str> {
        self.directories
            .iter()
            .map(|(&name, directory)| (name, directory.status()))
            .collect()
    }

    pub(crate) fn into_paths(self) -> impl Iterator<Item = (&'static str, Option<String>)> {
        self.directories
            .into_iter()
            .map(|(name, directory)| (name, directory.into_path()))
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(super) fn discover() -> impl Iterator<Item = (&'static str, Option<String>)> {
    Snapshot::discover().into_paths()
}

#[cfg(target_os = "macos")]
fn native_paths() -> BTreeMap<&'static str, PathBuf> {
    use objc2::rc::autoreleasepool;
    use objc2_foundation::{
        NSFileManager, NSSearchPathDirectory as Search, NSSearchPathDomainMask,
    };

    // Foundation's user domain is relative to the account running this Device.
    autoreleasepool(|_| {
        let manager = NSFileManager::defaultManager();
        let mut paths = BTreeMap::new();
        for (name, url) in [
            ("home", manager.homeDirectoryForCurrentUser()),
            ("tmp", manager.temporaryDirectory()),
        ] {
            if let Some(path) = url.to_file_path() {
                paths.insert(name, path);
            }
        }
        for (name, search) in [
            ("desktop", Search::DesktopDirectory),
            ("downloads", Search::DownloadsDirectory),
            ("documents", Search::DocumentDirectory),
            ("pictures", Search::PicturesDirectory),
            ("music", Search::MusicDirectory),
            ("movies", Search::MoviesDirectory),
        ] {
            let urls =
                manager.URLsForDirectory_inDomains(search, NSSearchPathDomainMask::UserDomainMask);
            if let Some(path) = urls.firstObject().and_then(|url| url.to_file_path()) {
                paths.insert(name, path);
            }
        }
        paths
    })
}

#[cfg(target_os = "linux")]
fn native_paths() -> BTreeMap<&'static str, PathBuf> {
    let mut paths = BTreeMap::from([("tmp", std::env::temp_dir())]);
    if let Some(home) = account_home() {
        let config = std::env::var_os("XDG_CONFIG_HOME").map(PathBuf::from);
        paths.extend(xdg_locations(&home, config.as_deref()));
        paths.insert("home", home);
    }
    paths
}

#[cfg(target_os = "linux")]
fn account_home() -> Option<PathBuf> {
    let uid = rustix::process::geteuid().as_raw();
    let passwd = read_locations(Path::new("/etc/passwd"), 1024 * 1024)?;
    let mut homes = passwd.lines().filter_map(|line| {
        let fields: Vec<_> = line.split(':').collect();
        if fields.len() != 7 || fields[2].parse::<u32>().ok()? != uid {
            return None;
        }
        let path = PathBuf::from(fields[5]);
        path.is_absolute().then_some(path)
    });
    let home = homes.next()?;
    homes.next().is_none().then_some(home)
}

#[cfg(target_os = "linux")]
fn read_locations(path: &Path, limit: u64) -> Option<String> {
    use std::io::Read;
    let (file, _) = crate::open_regular_file(path).ok()?;
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes).ok()?;
    if bytes.len() as u64 > limit {
        return None;
    }
    String::from_utf8(bytes).ok()
}

#[cfg(target_os = "linux")]
fn xdg_locations(home: &Path, config: Option<&Path>) -> BTreeMap<&'static str, PathBuf> {
    let config = config.filter(|path| path.is_absolute()).map_or_else(
        || home.join(".config/user-dirs.dirs"),
        |path| path.join("user-dirs.dirs"),
    );
    let mut locations = BTreeMap::new();
    let Some(config) = read_locations(&config, 64 * 1024) else {
        return locations;
    };
    let Ok(line) = regex::Regex::new(r#"^\s*XDG_([A-Z]+)_DIR="([^"\\]*)"\s*(?:#.*)?$"#) else {
        return locations;
    };
    for entry in config.lines() {
        let Some(parts) = line.captures(entry) else {
            continue;
        };
        let name = match &parts[1] {
            "DESKTOP" => "desktop",
            "DOWNLOAD" => "downloads",
            "DOCUMENTS" => "documents",
            "PICTURES" => "pictures",
            "MUSIC" => "music",
            "VIDEOS" => "movies",
            _ => continue,
        };
        let value = &parts[2];
        let path = if let Some(tail) = value
            .strip_prefix("$HOME/")
            .or_else(|| value.strip_prefix("${HOME}/"))
        {
            if tail.contains(['$', '`', '\0']) {
                continue;
            }
            home.join(tail)
        } else {
            if value.contains(['$', '`', '\0']) {
                continue;
            }
            PathBuf::from(value)
        };
        if path.is_absolute() && path != home {
            locations.insert(name, path);
        }
    }
    locations
}

#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod redirect_tests;

#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod tests {
    use super::*;

    #[cfg(target_os = "macos")]
    #[test]
    fn device_home_comes_from_the_macos_account() {
        let expected = crate::local_ipc::account_home().expect("macOS device account");
        let snapshot = Snapshot::discover();
        assert_eq!(snapshot.statuses()["home"], "available");
        assert_eq!(
            snapshot
                .into_paths()
                .find(|(name, _)| *name == "home")
                .unwrap()
                .1
                .as_deref(),
            expected.to_str(),
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn custom_xdg_config_overrides_home_defaults_without_granting_disabled_directories() {
        let fixture = tempfile::tempdir().unwrap();
        let home = fixture.path().join("account home");
        let config = fixture.path().join("custom config");
        fs::create_dir_all(home.join(".config")).unwrap();
        fs::create_dir(&config).unwrap();
        fs::write(
            home.join(".config/user-dirs.dirs"),
            "XDG_DOWNLOAD_DIR=\"$HOME/default\"\n",
        )
        .unwrap();
        fs::write(
            config.join("user-dirs.dirs"),
            concat!(
                "XDG_DOWNLOAD_DIR=\"$HOME/Redirected Downloads\" # comment\n",
                "XDG_DESKTOP_DIR=\"$HOME/\"\n",
                "XDG_DOCUMENTS_DIR=\"`unexpanded`\"\n",
            ),
        )
        .unwrap();
        let directories = xdg_locations(&home, Some(&config));
        assert_eq!(
            directories,
            BTreeMap::from([("downloads", home.join("Redirected Downloads"))])
        );
        assert_eq!(
            xdg_locations(&home, Some(Path::new("relative config"))),
            BTreeMap::from([("downloads", home.join("default")),])
        );
    }
}
