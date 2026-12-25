//! Remote path rules. None of these operations consults the Engine filesystem.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum DeviceOs {
    Darwin,
    Linux,
    Posix,
    Windows,
}

impl DeviceOs {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Darwin => "darwin",
            Self::Linux => "linux",
            Self::Posix => "posix",
            Self::Windows => "windows",
        }
    }
    pub(super) fn absolute(self, path: &str) -> Option<String> {
        self.normalize(path, false)
    }

    pub(super) fn resolve(self, cwd: &str, requested: &str) -> Option<String> {
        if let Some(absolute) = self.absolute(requested) {
            return Some(absolute);
        }
        if requested.starts_with('/')
            || (matches!(self, Self::Windows)
                && (requested.starts_with('\\') || requested.contains(':')))
        {
            return None;
        }
        self.absolute(&format!("{cwd}/{requested}"))
    }

    fn normalize(self, path: &str, pattern: bool) -> Option<String> {
        if path.is_empty() || path.len() > 4_096 || (!pattern && path.contains('\0')) {
            return None;
        }
        let text;
        let (root, remaining) = if matches!(self, Self::Windows) {
            text = path.replace('\\', "/");
            if let Some(unc) = text.strip_prefix("//") {
                let mut parts = unc.splitn(3, '/');
                let (server, share) = (parts.next()?, parts.next()?);
                if ![server, share]
                    .into_iter()
                    .all(|part| windows_component(part, false))
                {
                    return None;
                }
                (
                    format!("//{server}/{share}/"),
                    parts.next().unwrap_or_default(),
                )
            } else {
                let bytes = text.as_bytes();
                if bytes.len() < 3 || !bytes[0].is_ascii_alphabetic() || &bytes[1..3] != b":/" {
                    return None;
                }
                (text[..3].to_owned(), &text[3..])
            }
        } else {
            ("/".to_owned(), path.strip_prefix('/')?)
        };
        let mut parts = Vec::new();
        for part in remaining.split('/') {
            match part {
                "" | "." => (),
                ".." => {
                    parts.pop();
                }
                value if !matches!(self, Self::Windows) || windows_component(value, pattern) => {
                    parts.push(value);
                }
                _ => return None,
            }
        }
        Some(root + &parts.join("/"))
    }

    fn compare(self, text: &str) -> String {
        if matches!(self, Self::Windows) {
            text.to_lowercase()
        } else {
            text.to_owned()
        }
    }
}

fn windows_component(part: &str, pattern: bool) -> bool {
    !part.is_empty()
        && !part.ends_with(['.', ' '])
        && !part.chars().any(|ch| {
            matches!(ch, ':' | '<' | '>' | '"' | '|')
                || (!pattern && (matches!(ch, '*' | '?') || ch.is_ascii_control()))
        })
}

pub(super) fn contains(root: &str, path: &str) -> bool {
    root == path
        || path
            .strip_prefix(root)
            .is_some_and(|tail| root.ends_with('/') || tail.starts_with('/'))
}

pub(super) fn uses_workspace(rule: &str) -> bool {
    rule.contains("{workspace}")
}

pub(super) fn compile_denials(
    rules: &[String],
    os: DeviceOs,
    places: &BTreeMap<String, String>,
    workspaces: &[String],
) -> Option<Vec<Pattern>> {
    expand_rules(rules, os, places, workspaces).collect()
}

pub(super) fn matches_allowance(
    rules: &[String],
    os: DeviceOs,
    places: &BTreeMap<String, String>,
    workspaces: &[String],
    path: &str,
) -> bool {
    expand_rules(rules, os, places, workspaces)
        .flatten()
        .any(|pattern| pattern.matches(path, os))
}

fn expand_rules<'a>(
    rules: &'a [String],
    os: DeviceOs,
    places: &'a BTreeMap<String, String>,
    workspaces: &'a [String],
) -> impl Iterator<Item = Option<Pattern>> + 'a {
    rules.iter().flat_map(move |rule| {
        let roots = if uses_workspace(rule) { workspaces } else { &[] };
        // A denial with no expansion must fail closed. An allowance with no
        // expansion grants nothing. Compile rules without the token once.
        roots.iter().map(Some).chain(roots.is_empty().then_some(None))
            .map(move |root| Pattern::authored_at(rule, os, places, root.map(String::as_str)))
    })
}

pub(super) fn denies_scan(
    path: &str,
    os: DeviceOs,
    forbidden: &[Pattern],
    no_follow: bool,
    reads_ignore_files: bool,
) -> bool {
    !forbidden.is_empty()
        && (!no_follow
            || forbidden.iter().any(|rule| rule.intersects_scan(path, os))
            || reads_ignore_files && denies_ignore_input(path, os, forbidden))
}

/// Some Devices read ancestor ignore files when starting a search.
fn denies_ignore_input(start: &str, os: DeviceOs, forbidden: &[Pattern]) -> bool {
    let mut directory = start.to_owned();
    loop {
        let Some(ignore) = os.resolve(&directory, ".gitignore") else {
            return true;
        };
        if forbidden.iter().any(|pattern| pattern.matches(&ignore, os)) {
            return true;
        }
        let Some(parent) = os.resolve(&directory, "..") else {
            return true;
        };
        if parent == directory {
            return false;
        }
        directory = parent;
    }
}

/// The Device id of a locator, decoded once, and its path still as written.
///
/// Rule 3 reads the path by the OS the target Device reports, so the path is
/// deliberately not interpreted here: it is resolved later with that OS in hand
/// by `resolve_locator`. Splitting consults neither the configuration nor the
/// Engine filesystem, and routes, authorizes and approves nothing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct FileLocator {
    pub(super) device: String,
    pub(super) raw_path: String,
}

/// How a tool position argument relates to the Device locator syntax.
#[derive(Debug, Eq, PartialEq)]
pub(super) enum Location {
    /// Not a locator: the active workspace resolves the value as an ordinary path.
    Plain(String),
    /// Has the shape of a locator but violates rule 4 of `device-locators.md`.
    Invalid,
    Locator(FileLocator),
}

/// Rule 4 of `device-locators.md`, first half: is this a locator, and for which
/// Device? A value starting with `file:` that is not a well-formed locator is
/// `Invalid`, never `Plain`: a broken or case-mismatched `file:` must fail as a
/// parameter error rather than reach the active workspace as an ordinary path.
pub(super) fn split_locator(raw: &str) -> Location {
    // Rule 4: only a lowercase `file://` introduces a locator. Any other
    // `file:` spelling is a case mismatch or a truncated prefix, which is a
    // parameter error rather than an ordinary path for the active workspace.
    if !raw.get(..5).is_some_and(|head| head.eq_ignore_ascii_case("file:")) {
        return Location::Plain(raw.to_owned());
    }
    match locator(raw) {
        Some(found) => Location::Locator(found),
        None => Location::Invalid,
    }
}

const LOCATOR_PREFIX: &str = "file://";
const LOCATOR_MAX_BYTES: usize = 4_096;

/// Rule 3, second half: reads the locator's path by the OS the target Device
/// reports. Called only after the Device has been contacted and its `os` is known.
pub(super) fn resolve_locator(raw_path: &str, os: DeviceOs) -> Option<String> {
    locator_path(raw_path, os)
}

fn locator(raw: &str) -> Option<FileLocator> {
    let rest = raw.strip_prefix(LOCATOR_PREFIX)?;
    if raw.len() > LOCATOR_MAX_BYTES {
        return None;
    }
    let (device, raw_path) = rest.split_once('/')?;
    Some(FileLocator {
        device: locator_device(device)?,
        raw_path: raw_path.to_owned(),
    })
}

/// Raw Device id characters are ASCII unreserved; anything else is percent-encoded.
/// The id is decoded once and later matched case-sensitively, so decoding is exact.
fn locator_device(raw: &str) -> Option<String> {
    let decoded = percent_decode(raw)?;
    if decoded.is_empty() {
        return None;
    }
    decoded
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~'))
        .then_some(decoded)
}

/// `raw` is everything after the `/` that separates the Device id from the path,
/// so the separator itself is gone. Rule 3 fixes how the absolute path is read
/// back: POSIX keeps that leading `/` (`file://d/work` → `/work`), a Windows
/// drive is written without it (`file://d/C:/work` → `C:/work`) and Windows UNC
/// keeps a doubled one (`file://d//server/share` → `//server/share`). Segments
/// are decoded once; the target OS's own validation has the final say.
fn locator_path(raw: &str, os: DeviceOs) -> Option<String> {
    if raw.contains(['?', '#', '\\']) {
        return None;
    }
    let mut segments = Vec::new();
    for segment in raw.split('/') {
        let decoded = percent_decode(segment)?;
        // An encoded separator is still a separator, and NUL is never a path byte.
        if decoded.contains(['/', '\0']) || (os == DeviceOs::Windows && decoded.contains('\\')) {
            return None;
        }
        segments.push(decoded);
    }
    let rejoined = segments.join("/");
    // Only a Windows drive is written right after the separator; every other
    // form restores the `/` the separator consumed. An empty rest is the POSIX
    // root. Windows has no bare root, so it needs the drive or UNC head.
    let drive = os == DeviceOs::Windows
        && rejoined
            .as_bytes()
            .get(..2)
            .is_some_and(|head| head[0].is_ascii_alphabetic() && head[1] == b':');
    let candidate = if drive {
        rejoined
    } else if rejoined.is_empty() && os == DeviceOs::Windows {
        return None;
    } else {
        format!("/{rejoined}")
    };
    os.absolute(&candidate)
}

/// Decodes `%XX` once. Malformed escapes and bytes that are not UTF-8 are rejected.
fn percent_decode(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = bytes.get(index + 1..index + 3)?;
            let digit = |byte: u8| match byte {
                b'0'..=b'9' => Some(byte - b'0'),
                b'a'..=b'f' => Some(byte - b'a' + 10),
                b'A'..=b'F' => Some(byte - b'A' + 10),
                _ => None,
            };
            out.push(digit(hex[0])? * 16 + digit(hex[1])?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod read_policy_tests {
    use super::*;

    #[test]
    fn union_expansion_keeps_named_tokens_and_wildcards_in_directory_facts_literal() {
        let os = DeviceOs::Posix;
        let roots = ["/fixture/{home}*".to_owned(), "/fixture/question?".to_owned()];
        let places = BTreeMap::from([("home".to_owned(), "/somewhere".to_owned())]);
        let rules = ["{workspace}/**".to_owned()];
        let deny = compile_denials(&rules, os, &places, &roots).unwrap();
        assert!(deny.iter().any(|rule| rule.matches("/fixture/{home}*/x", os)));
        assert!(deny.iter().any(|rule| rule.matches("/fixture/question?/x", os)));
        assert!(!deny.iter().any(|rule| rule.matches("/fixture/question1/x", os)));
        assert!(!deny.iter().any(|rule| rule.matches("/fixture/{home}suffix/x", os)));
        assert!(!deny.iter().any(|rule| rule.matches("/fixture/somewhere/x", os)));
        assert!(compile_denials(&rules, os, &places, &[]).is_none());
        assert!(!matches_allowance(&rules, os, &places, &[], "/fixture/anywhere"));
    }

    #[test]
    fn scans_check_explicit_denials_of_ancestor_ignore_files() {
        let os = DeviceOs::Posix;
        let rules = ["/fixture/.gitignore".to_owned()];
        let forbidden = compile_denials(&rules, os, &BTreeMap::new(), &[]).unwrap();
        assert!(denies_scan("/fixture/project", os, &forbidden, true, true));
        assert!(!denies_scan("/fixture/project", os, &forbidden, true, false));
        assert!(!denies_scan("/other/project", os, &forbidden, true, true));
    }
}

#[cfg(test)]
mod locator_tests {
    use super::*;

    const POSIX: DeviceOs = DeviceOs::Posix;
    const WINDOWS: DeviceOs = DeviceOs::Windows;

    /// The whole two-stage read, exactly as `prepare_file` performs it: split
    /// the Device id first, then read the path by the OS the Device reports.
    /// A path the target OS refuses makes the locator as a whole invalid.
    fn parse(raw: &str, os: DeviceOs) -> Location {
        match split_locator(raw) {
            Location::Locator(found) => match resolve_locator(&found.raw_path, os) {
                Some(path) => Location::Locator(FileLocator {
                    device: found.device,
                    raw_path: path,
                }),
                None => Location::Invalid,
            },
            other => other,
        }
    }

    /// End-to-end: the Device id and the real path the target OS reads back.
    fn locator(raw: &str, os: DeviceOs) -> (String, String) {
        match parse(raw, os) {
            Location::Locator(found) => (found.device, found.raw_path),
            other => panic!("{raw}: expected a locator, got {other:?}"),
        }
    }

    fn plain(raw: &str) {
        for os in [POSIX, WINDOWS] {
            assert_eq!(
                parse(raw, os),
                Location::Plain(raw.to_owned()),
                "{raw} on {os:?}"
            );
        }
    }

    fn invalid(raw: &str) {
        for os in [POSIX, WINDOWS] {
            assert_eq!(parse(raw, os), Location::Invalid, "{raw} on {os:?}");
        }
    }

    fn located(raw: &str, device: &str, path: &str, os: DeviceOs) {
        assert_eq!(locator(raw, os), (device.to_owned(), path.to_owned()), "{raw} on {os:?}");
    }

    #[test]
    fn stage_one_splits_the_id_and_leaves_the_path_as_written() {
        // The path is not read until the Device's OS is known: a value that is
        // absolute on one OS and not on the other still splits cleanly.
        for raw in [
            "file://dev-win/C:/work",
            "file://dev-win/work/report",
            "file://dev-build//server/share",
        ] {
            let (_, id_and_path) = raw.split_at(LOCATOR_PREFIX.len());
            let (id, path) = id_and_path.split_once('/').unwrap();
            assert_eq!(
                split_locator(raw),
                Location::Locator(FileLocator {
                    device: id.to_owned(),
                    raw_path: path.to_owned(),
                }),
                "{raw}"
            );
        }
        // What stage one refuses outright needs no OS at all.
        for raw in ["file://dev", "file:///work", "File://dev/work", "file://dev%2Fx/y"] {
            assert_eq!(split_locator(raw), Location::Invalid, "{raw}");
        }
        // What stage two refuses depends on the OS the Device reports.
        let same = "file://dev-win/work/report";
        assert_eq!(split_locator(same), Location::Locator(FileLocator {
            device: "dev-win".to_owned(),
            raw_path: "work/report".to_owned(),
        }));
        assert_eq!(parse(same, WINDOWS), Location::Invalid);
        assert!(matches!(parse(same, POSIX), Location::Locator(_)));
    }

    #[test]
    fn ordinary_paths_are_not_locators() {
        plain("");
        plain("src/main.rs");
        plain("/etc/hosts");
        plain("file.txt");
        plain("file");
        plain("files://dev/work");
        plain("../file:x");
        plain("./file://dev/work");
    }

    #[test]
    fn a_broken_or_case_mismatched_file_prefix_is_never_an_ordinary_path() {
        invalid("file:");
        invalid("file:/dev/work");
        invalid("file:////dev/work");
        invalid("File://dev/work");
        invalid("FILE://dev/work");
        invalid("fIle://dev/work");
        invalid("file://dev");
        invalid("file://dev?x");
        invalid("file:///work");
        invalid("file:///");
    }

    #[test]
    fn posix_keeps_the_leading_slash_after_the_device_id() {
        located("file://dev-build/work/project", "dev-build", "/work/project", POSIX);
        located("file://dev-build//tmp/x", "dev-build", "/tmp/x", POSIX);
        located("file://dev-build/", "dev-build", "/", POSIX);
        located("file://dev-build/work/../etc", "dev-build", "/etc", POSIX);
    }

    #[test]
    fn windows_drive_and_unc_are_restored() {
        located("file://dev-win/C:/work/report.txt", "dev-win", "C:/work/report.txt", WINDOWS);
        located(
            "file://dev-win//server/share/report.txt",
            "dev-win",
            "//server/share/report.txt",
            WINDOWS,
        );
        located("file://dev-win/C:/", "dev-win", "C:/", WINDOWS);
    }

    #[test]
    fn the_path_is_interpreted_by_the_target_os() {
        // `C:` is a plain directory name on POSIX and a drive on Windows.
        located("file://dev-build/C:/work", "dev-build", "/C:/work", POSIX);
        // Without a drive or UNC head a Windows locator is not absolute.
        assert_eq!(
            parse("file://dev-win/work/report", WINDOWS),
            Location::Invalid
        );
        // `//server/share` on POSIX is just the root followed by a segment.
        located(
            "file://dev-build//server/share/x",
            "dev-build",
            "/server/share/x",
            POSIX,
        );
    }

    #[test]
    fn device_ids_accept_raw_ascii_unreserved_characters() {
        for device in ["a", "0", "dev-build", "x.y_z~w-1", "DEV", "dev.1", "~"] {
            located(&format!("file://{device}/work"), device, "/work", POSIX);
        }
    }

    #[test]
    fn device_ids_reject_characters_outside_ascii_unreserved() {
        for device in [
            "dev+build",
            "dev build",
            "dev_build!",
            "dev@host",
            "dev#1",
            "dev?x",
            "dev%zz",
            "dev%2",
            "dev%GZ",
            "dev%",
            "dev%C3%28",
            "dev%FF",
            "dev\\x",
            "dev:1",
            "dev\u{e9}",
            "dev\u{1f525}",
        ] {
            assert_eq!(
                parse(&format!("file://{device}/work"), POSIX),
                Location::Invalid,
                "{device:?}"
            );
        }
        // An encoded separator does not split the id from the path.
        assert_eq!(parse("file://dev%2Fwork/x", POSIX), Location::Invalid);
    }

    #[test]
    fn device_ids_decode_percent_escapes_exactly_once() {
        located("file://dev%2Dbuild/work", "dev-build", "/work", POSIX);
        located("file://dev%4fb%2Dbuild/work", "devOb-build", "/work", POSIX);
        // Decoding once: `%252D` is the literal text `%2D`, not `-`.
        assert_eq!(
            parse("file://dev%252Dbuild/work", POSIX),
            Location::Invalid
        );
        // Mixed-case hex is the same byte, so the id still matches exactly.
        located("file://dev%2dbuild/work", "dev-build", "/work", POSIX);
    }

    #[test]
    fn path_segments_are_percent_decoded_once() {
        located("file://dev/work/a%20b.txt", "dev", "/work/a b.txt", POSIX);
        located("file://dev/work/100%25", "dev", "/work/100%", POSIX);
        located("file://dev/work/a%3Fb%23c", "dev", "/work/a?b#c", POSIX);
        located("file://dev/work/%E4%B8%AD%E6%96%87.rs", "dev", "/work/中文.rs", POSIX);
        // Decoding once: `%2520` is the literal text `%20`, not a space.
        located("file://dev/work/a%2520b", "dev", "/work/a%20b", POSIX);
        // Unencoded UTF-8 is legal in a path and stays as-is.
        located("file://dev/work/café.rs", "dev", "/work/café.rs", POSIX);
    }

    #[test]
    fn paths_reject_an_encoded_separator_or_nul() {
        for raw in [
            "file://dev/a%2Fb",
            "file://dev/a%2fb",
            "file://dev/a%00",
            "file://dev/%00",
            "file://dev/a%00b",
        ] {
            invalid(raw);
        }
    }

    #[test]
    fn windows_paths_reject_an_encoded_backslash_or_colon_in_a_segment() {
        for raw in [
            "file://dev-win/a%5Cb",
            "file://dev-win/a%5cb",
            "file://dev-win/C:/a%5Cb",
            // Rule 4: an encoded backslash is refused in a Windows segment.
            // A colon inside a segment is refused by the target OS's own
            // component validation, not by the locator syntax.
            "file://dev-win/C:/a%3Ab",
        ] {
            assert_eq!(parse(raw, WINDOWS), Location::Invalid, "{raw}");
        }
        // Rule 4 lists what decoding refuses and an encoded drive colon is not
        // on that list: decoded once it is the same drive the author writes raw.
        // The drive letter is kept exactly as written; the target OS's own
        // validation only requires an ASCII letter and never rewrites case.
        located("file://dev-win/C%3A/work", "dev-win", "C:/work", WINDOWS);
        located("file://dev-win/c%3a/work", "dev-win", "c:/work", WINDOWS);
        located("file://dev-win/d:/work", "dev-win", "d:/work", WINDOWS);
        // On POSIX a backslash or colon is an ordinary character.
        located("file://dev/a%5Cb", "dev", "/a\\b", POSIX);
        located("file://dev/C%3A/work", "dev", "/C:/work", POSIX);
    }

    #[test]
    fn a_raw_query_fragment_or_backslash_is_a_parameter_error() {
        for raw in [
            "file://dev/a?b",
            "file://dev/a#b",
            "file://dev/a\\b",
            "file://dev-win/a?b",
            "file://dev-win/a#b",
            "file://dev-win/a\\b",
        ] {
            invalid(raw);
        }
    }

    #[test]
    fn malformed_escapes_and_invalid_utf8_are_parameter_errors() {
        for raw in [
            "file://dev/%",
            "file://dev/%zz",
            "file://dev/%2",
            "file://dev/100%",
            "file://dev/%C3%28",
            "file://dev/%FF",
            "file://dev/%C3",
            "file://dev/%E4%B8",
            "file://dev/%F0%9F%92",
        ] {
            invalid(raw);
        }
    }

    #[test]
    fn an_empty_device_id_is_a_parameter_error() {
        invalid("file:///work/project");
        invalid("file:///C:/work");
        invalid("file:////server/share");
        invalid("file:///");
    }

    #[test]
    fn windows_path_validation_still_applies_after_decoding() {
        for raw in [
            "file://dev-win/C:/a.",
            "file://dev-win/C:/a%20",
            "file://dev-win/C:/a<b",
            "file://dev-win/C:/a*b",
            "file://dev-win/C:/a?b",
            "file://dev-win/C:/a|b",
            "file://dev-win//server/share./x",
        ] {
            assert_eq!(parse(raw, WINDOWS), Location::Invalid, "{raw}");
        }
        located("file://dev-win/C:/work/../report", "dev-win", "C:/report", WINDOWS);
    }

    #[test]
    fn an_oversized_locator_is_a_parameter_error() {
        let raw = format!("file://dev/{}", "a".repeat(4_096));
        assert_eq!(parse(&raw, POSIX), Location::Invalid);
    }
}

/// A path author may use `*`, `**`, `**/` and `?`. Directory facts are literal.
pub(super) enum Pattern {
    All,
    Literal(String),
    Glob {
        expression: String,
        fixed_prefix: String,
    },
    Relative,
}

impl Pattern {
    pub(super) fn authored(
        raw: &str,
        os: DeviceOs,
        places: &BTreeMap<String, String>,
    ) -> Option<Self> {
        Self::authored_at(raw, os, places, places.get("workspace").map(String::as_str))
    }

    fn authored_at(
        raw: &str,
        os: DeviceOs,
        places: &BTreeMap<String, String>,
        workspace: Option<&str>,
    ) -> Option<Self> {
        if raw == "*" {
            return Some(Self::All);
        }
        if raw.is_empty() || raw.contains('\0') || raw.len() > 4_096 {
            return None;
        }
        // These non-path placeholders are produced only by this function.
        const PLACES: &[&str] = &[
            "workspace",
            "home",
            "tmp",
            "desktop",
            "downloads",
            "documents",
            "pictures",
            "music",
            "movies",
        ];
        let mut expanded = String::new();
        let mut offset = 0;
        while offset < raw.len() {
            let rest = &raw[offset..];
            let place = PLACES.iter().find_map(|place| {
                let mut tail = rest.strip_prefix('{')?.strip_prefix(place)?;
                tail = tail.strip_prefix('}')?;
                Some((*place, rest.len() - tail.len()))
            });
            if let Some((place, len)) = place {
                let value = if place == "workspace" {
                    workspace?
                } else {
                    places.get(place)?
                };
                expanded.push_str(&value.replace('*', "\0s").replace('?', "\0q"));
                offset += len;
            } else {
                let character = rest.chars().next()?;
                expanded.push(character);
                offset += character.len_utf8();
            }
        }
        let absolute = expanded.starts_with('/')
            || matches!(os, DeviceOs::Windows)
                && (expanded.starts_with('\\') || expanded.as_bytes().get(1) == Some(&b':'));
        if !absolute && !expanded.contains(['*', '?']) {
            return Some(Self::Relative);
        }
        // Relative globs may begin with **; they match the absolute target as supplied by Device.
        let normalized = if absolute {
            os.normalize(&expanded, true)?
        } else {
            expanded
        };
        let normalized = os.compare(&normalized);
        if let Some(first) = normalized.find(['*', '?']) {
            let prefix = &normalized[..first];
            let anchor = prefix.rsplit_once('/').map_or("", |(parent, _)| parent);
            let anchor = if anchor.is_empty() && prefix.starts_with('/') {
                "/"
            } else {
                anchor
            };
            let anchor = if matches!(os, DeviceOs::Windows) && anchor.ends_with(':') {
                format!("{anchor}/")
            } else {
                unescape(anchor)
            };
            return Some(Self::Glob {
                expression: normalized,
                fixed_prefix: anchor,
            });
        }
        Some(Self::Literal(unescape(&normalized)))
    }

    pub(super) fn literal(path: &str, os: DeviceOs) -> Option<Self> {
        Some(Self::Literal(os.compare(&os.absolute(path)?)))
    }

    pub(super) fn matches(&self, path: &str, os: DeviceOs) -> bool {
        let probe = os.compare(path);
        match self {
            Self::All => true,
            Self::Relative => false,
            Self::Literal(root) => contains(root, &probe),
            Self::Glob { expression, .. } => glob(&probe, expression),
        }
    }

    /// Intersection is conservative for glob tails. Only evidence of a disjoint subtree permits a scan.
    pub(super) fn intersects_scan(&self, path: &str, os: DeviceOs) -> bool {
        let probe = os.compare(path);
        let anchor = match self {
            Self::All => return true,
            Self::Relative => return false,
            Self::Literal(root) => root,
            Self::Glob { fixed_prefix, .. } => {
                if fixed_prefix.is_empty() || os.absolute(fixed_prefix).is_none() {
                    return true;
                }
                fixed_prefix
            }
        };
        contains(anchor, &probe) || contains(&probe, anchor)
    }
}

/// PM-13 sensitive file names and directory segments from the baseline file tools.
pub(super) fn sensitive_write(path: &str) -> bool {
    const FILES: &[&str] = &[
        ".env",
        ".env.local",
        ".netrc",
        ".npmrc",
        ".pypirc",
        ".gitconfig",
        ".bashrc",
        ".bash_profile",
        ".zshrc",
        ".zprofile",
        ".profile",
        "microsoft.powershell_profile.ps1",
        "profile.ps1",
        "_vimrc",
        ".exrc",
    ];
    const SYSTEM_ROOTS: &[&str] = &["/etc", "/private/etc", "/boot", "/sys"];
    const DIRECTORIES: &[&str] = &[
        ".ssh",
        ".gnupg",
        ".aws",
        ".kube",
        "windows/system32/config",
        "windows/system32/drivers/etc",
        "programdata/microsoft/crypto",
        "appdata/roaming/gnupg",
    ];
    let path = path.replace('\\', "/").to_lowercase();
    let basename = path.rsplit('/').next().unwrap_or_default();
    FILES.contains(&basename)
        || basename.starts_with(".env.")
        || SYSTEM_ROOTS.iter().any(|root| contains(root, &path))
        || DIRECTORIES
            .iter()
            .any(|name| format!("/{}/", path.trim_matches('/')).contains(&format!("/{name}/")))
}

fn unescape(text: &str) -> String {
    text.replace("\0s", "*").replace("\0q", "?")
}

/// Case-sensitive argument match (PM-02). Literal directories are represented by escaped markers.
pub(super) fn glob(path: &str, pattern: &str) -> bool {
    let path: Vec<_> = path.chars().collect();
    let mut matcher = pattern.chars().peekable();
    let mut current = vec![false; path.len() + 1];
    let mut next = current.clone();
    current[0] = true;
    while let Some(token) = matcher.next() {
        next.fill(false);
        match token {
            '*' => {
                let recursive = matcher.next_if_eq(&'*').is_some();
                let dirs_only = recursive && matcher.next_if_eq(&'/').is_some();
                let mut active = false;
                for (index, character) in path.iter().enumerate() {
                    active |= current[index];
                    if *character == '/' {
                        if dirs_only {
                            next[index + 1] = active;
                        }
                        if !recursive {
                            active = false;
                        }
                    }
                    if !dirs_only {
                        next[index + 1] = active;
                    }
                }
                for (matched, prior) in next.iter_mut().zip(&current) {
                    *matched |= prior;
                }
            }
            '?' => {
                for (index, character) in path.iter().enumerate() {
                    next[index + 1] = current[index] && *character != '/';
                }
            }
            literal => {
                let literal = if literal == '\0' {
                    match matcher.next() {
                        Some('s') => '*',
                        Some('q') => '?',
                        _ => return false,
                    }
                } else {
                    literal
                };
                for (index, character) in path.iter().enumerate() {
                    next[index + 1] = current[index] && *character == literal;
                }
            }
        }
        if !next.iter().any(|matched| *matched) {
            return false;
        }
        std::mem::swap(&mut current, &mut next);
    }
    current[path.len()]
}
