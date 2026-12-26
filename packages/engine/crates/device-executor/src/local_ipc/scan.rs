//! File scans use bounded regular-expression work and held directory handles.

use std::{
    ffi::OsString,
    io::{self, Read},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use regex::{Regex, RegexBuilder};
#[cfg(unix)]
use std::os::fd::{AsFd, OwnedFd};
#[cfg(unix)]
use rustix::fs::{CWD, FileType, Stat};
#[cfg(windows)]
use super::tree::{AsFd, OwnedFd, CWD, FileType, Stat};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json, value::RawValue};

use super::{Fault, files, tree};

const SCAN_TIME: Duration = Duration::from_secs(30);
const FILE_STALL: Duration = Duration::from_secs(10);
const MAX_FILE_BYTES: usize = 10 * 1024 * 1024;
const MAX_IGNORE_BYTES: usize = 64 * 1024;
const MAX_IGNORE_RULES: usize = 256;
const MAX_PATTERN_BYTES: usize = 4096;
const MAX_SEGMENTS: usize = 64;
const MAX_DEPTH: usize = 128;
const MAX_MATCHES: usize = 50_000;
const MAX_VISITED: usize = 500_000;
const MAX_NAMES_BYTES: usize = 24 * 1024 * 1024;
const MAX_RESULT_BYTES: usize = 24 * 1024 * 1024;
const MAX_LINE_CHARS: usize = 2048;
const NOISE: &[&str] = &[
    "node_modules",
    ".git",
    ".svn",
    ".hg",
    ".bzr",
    "__pycache__",
    ".venv",
    "venv",
    ".tox",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".next",
    ".nuxt",
    ".cache",
    ".sass-cache",
    ".parcel-cache",
    ".turbo",
    ".yarn",
    ".idea",
    "dist",
    "build",
    "coverage",
    ".eggs",
    "egg-info",
    ".egg-info",
    "target",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchParams {
    root: String,
    path: String,
    pattern: String,
    include: String,
    max_matches: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GlobParams {
    root: String,
    path: String,
    pattern: String,
}

pub(super) fn search(raw: &RawValue, cancelled: &dyn Fn() -> bool) -> Result<Value, Fault> {
    let params: SearchParams = files::parse(raw)?;
    if !(1..=MAX_MATCHES).contains(&params.max_matches) {
        return Err(files::invalid(
            "Search match limit is outside the contract bounds",
        ));
    }
    let target = files::target(&params.root, &params.path)?;
    let expression = compile(&params.pattern)?;
    let include = segment(&params.include)?;
    Scan::new(
        Job::Search {
            expression,
            include,
            max_matches: params.max_matches,
        },
        cancelled,
    )
    .run(&target)
}

pub(super) fn glob(raw: &RawValue, cancelled: &dyn Fn() -> bool) -> Result<Value, Fault> {
    let params: GlobParams = files::parse(raw)?;
    let target = files::target(&params.root, &params.path)?;
    Scan::new(Job::Glob(Glob::new(&params.pattern)?), cancelled).run(&target)
}

#[derive(Serialize)]
struct Hit {
    path: String,
    line_number: usize,
    line: String,
}

enum Job {
    Search {
        expression: Regex,
        include: Regex,
        max_matches: usize,
    },
    Glob(Glob),
}

struct Scan<'a> {
    job: Job,
    cancelled: &'a dyn Fn() -> bool,
    deadline: Instant,
    visited: usize,
    name_bytes: usize,
    result_bytes: usize,
    truncated: bool,
    budget_exceeded: bool,
    matches: Vec<Hit>,
    paths: Vec<String>,
    skipped: Vec<String>,
    ignores: Vec<Ignore>,
}

impl<'a> Scan<'a> {
    fn new(job: Job, cancelled: &'a dyn Fn() -> bool) -> Self {
        Self {
            job,
            cancelled,
            deadline: Instant::now() + SCAN_TIME,
            visited: 0,
            name_bytes: 0,
            result_bytes: 0,
            truncated: false,
            budget_exceeded: false,
            matches: Vec::new(),
            paths: Vec::new(),
            skipped: Vec::new(),
            ignores: Vec::new(),
        }
    }

    fn run(mut self, path: &Path) -> Result<Value, Fault> {
        let root: PathBuf = path.components().collect();
        let facts = tree::named(CWD, &root).map_err(files::file_error)?;
        match tree::kind(&facts) {
            FileType::Directory => {
                let root = tree::directory(CWD, &root, &facts).map_err(files::file_error)?;
                self.load_ignore(&root)?;
                self.walk(&root, "", 0)?;
            }
            FileType::RegularFile => {
                let name = root
                    .file_name()
                    .and_then(|name| name.to_str())
                    .ok_or_else(|| files::invalid("Scan start has no UTF-8 file name"))?;
                self.visit_file(CWD, &root, &facts, name, name)?;
            }
            FileType::Symlink => return Err(files::invalid("Scan start is a symbolic link")),
            _ => {
                return Err(files::invalid(
                    "Scan start is not a regular file or directory",
                ));
            }
        }
        match self.job {
            Job::Glob(_) => {
                self.paths.sort_unstable();
                Ok(
                    json!({"paths":self.paths, "truncated":self.truncated, "budget_exceeded":self.budget_exceeded}),
                )
            }
            Job::Search { .. } => Ok(json!({"matches":self.matches, "truncated":self.truncated,
                "skipped_oversized":self.skipped, "budget_exceeded":self.budget_exceeded})),
        }
    }

    fn stop(&mut self) -> bool {
        if (self.cancelled)() || Instant::now() >= self.deadline {
            self.budget_exceeded = true;
        }
        self.truncated || self.budget_exceeded
    }

    fn walk(&mut self, directory: &OwnedFd, prefix: &str, depth: usize) -> Result<(), Fault> {
        if depth >= MAX_DEPTH {
            self.budget_exceeded = true;
            return Ok(());
        }
        let mut names = Vec::new();
        for entry in tree::entries(directory).map_err(files::file_error)? {
            if self.stop() {
                break;
            }
            let entry = entry.map_err(io::Error::from).map_err(files::file_error)?;
            let Some(name) = tree::entry_name(&entry) else {
                continue;
            };
            self.visited += 1;
            self.name_bytes += name.len();
            if self.visited > MAX_VISITED || self.name_bytes > MAX_NAMES_BYTES {
                self.budget_exceeded = true;
                break;
            }
            names.push(name.to_owned());
        }
        names.sort_unstable();
        for name in names {
            if self.stop() {
                break;
            }
            self.visit_child(directory, &name, prefix, depth)?;
        }
        Ok(())
    }

    fn visit_child(
        &mut self,
        directory: &OwnedFd,
        name: &OsString,
        prefix: &str,
        depth: usize,
    ) -> Result<(), Fault> {
        let Some(text) = name.to_str() else {
            return Ok(());
        };
        let path = Path::new(name);
        let Some(facts) = current(tree::named(directory, path))? else {
            return Ok(());
        };
        let relative = if prefix.is_empty() {
            text.to_owned()
        } else {
            format!("{prefix}/{text}")
        };
        match tree::kind(&facts) {
            FileType::Directory => {
                if NOISE.contains(&text)
                    || self
                        .ignores
                        .iter()
                        .any(|rule| rule.matches(&relative, text))
                {
                    return Ok(());
                }
                self.visit_glob(&relative, true);
                if !self.stop()
                    && let Some(child) = current(tree::directory(directory, path, &facts))?
                {
                    self.walk(&child, &relative, depth + 1)?;
                }
            }
            FileType::RegularFile => self.visit_file(directory, path, &facts, &relative, text)?,
            _ => (),
        }
        Ok(())
    }

    fn visit_glob(&mut self, relative: &str, directory: bool) {
        if matches!(&self.job, Job::Glob(pattern) if pattern.matches(relative, directory))
            && self.reserve_result(&relative)
        {
            self.paths.push(relative.to_owned());
            self.truncated = self.paths.len() == MAX_MATCHES;
        }
    }

    fn visit_file(
        &mut self,
        parent: impl AsFd,
        name: &Path,
        facts: &Stat,
        relative: &str,
        basename: &str,
    ) -> Result<(), Fault> {
        if matches!(self.job, Job::Glob(_)) {
            self.visit_glob(relative, false);
            return Ok(());
        }
        if !matches!(&self.job, Job::Search { include, .. } if include.is_match(basename)) {
            return Ok(());
        }
        let Some(mut file) = current(tree::regular(parent, name, facts))? else {
            return Ok(());
        };
        if file.metadata().map_err(files::file_error)?.len() > MAX_FILE_BYTES as u64 {
            self.skip(relative);
            return Ok(());
        }
        let mut buffer = [0; 64 * 1024];
        let mut bytes = Vec::new();
        while bytes.len() <= MAX_FILE_BYTES {
            if self.stop() {
                return Ok(());
            }
            let started = Instant::now();
            let limit = (MAX_FILE_BYTES + 1 - bytes.len()).min(buffer.len());
            let count = match file.read(&mut buffer[..limit]) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                result => result.map_err(files::file_error)?,
            };
            if self.stop() {
                return Ok(());
            }
            if started.elapsed() >= FILE_STALL {
                return Err(Fault::failed(
                    "RESOURCE_EXHAUSTED",
                    "Device search file made no progress within its budget",
                    false,
                ));
            }
            if count == 0 {
                break;
            }
            bytes.extend_from_slice(&buffer[..count]);
        }
        if bytes.len() > MAX_FILE_BYTES {
            self.skip(relative);
        } else if !bytes.contains(&0) {
            self.match_lines(relative, &String::from_utf8_lossy(&bytes))?;
        }
        Ok(())
    }

    fn match_lines(&mut self, path: &str, text: &str) -> Result<(), Fault> {
        for (index, line) in text.lines().enumerate() {
            if self.stop() {
                break;
            }
            let end = line
                .char_indices()
                .nth(MAX_LINE_CHARS)
                .map(|(index, _)| index);
            let prefix = &line[..end.unwrap_or(line.len())];
            let Job::Search {
                expression,
                max_matches,
                ..
            } = &self.job
            else {
                break;
            };
            let limit = *max_matches;
            let started = Instant::now();
            let matched = expression.is_match(prefix);
            if self.stop() {
                break;
            }
            if started.elapsed() >= FILE_STALL {
                return Err(Fault::failed(
                    "RESOURCE_EXHAUSTED",
                    "Device search expression exceeded its file budget",
                    false,
                ));
            }
            if matched {
                let line = if end.is_some() {
                    format!("{prefix} [line truncated]")
                } else {
                    prefix.to_owned()
                };
                let hit = Hit {
                    path: path.to_owned(),
                    line_number: index + 1,
                    line,
                };
                if !self.reserve_result(&hit) {
                    break;
                }
                self.matches.push(hit);
                self.truncated = self.matches.len() == limit;
            }
        }
        Ok(())
    }

    fn skip(&mut self, path: &str) {
        if self.reserve_result(&path) {
            self.skipped.push(path.to_owned());
        }
    }

    fn reserve_result(&mut self, value: &impl Serialize) -> bool {
        let length = serde_json::to_vec(value).map_or(MAX_RESULT_BYTES, |bytes| bytes.len() + 1);
        self.result_bytes += length;
        if self.result_bytes > MAX_RESULT_BYTES {
            self.truncated = true;
        }
        !self.truncated
    }

    fn load_ignore(&mut self, directory: &OwnedFd) -> Result<(), Fault> {
        let pattern_file = Path::new(".gitignore");
        let Ok(facts) = tree::named(directory, pattern_file) else {
            return Ok(());
        };
        if tree::kind(&facts) != FileType::RegularFile {
            return Ok(());
        }
        let Ok(file) = tree::regular(directory, pattern_file, &facts) else {
            return Ok(());
        };
        let mut bytes = Vec::new();
        if file
            .take((MAX_IGNORE_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .is_err()
            || bytes.len() > MAX_IGNORE_BYTES
        {
            return Ok(());
        }
        for rule in String::from_utf8_lossy(&bytes).lines() {
            if self.stop() || self.ignores.len() == MAX_IGNORE_RULES {
                break;
            }
            let rule = rule.trim();
            if rule.is_empty() || rule.starts_with(['#', '!']) {
                continue;
            }
            let body = rule.trim_matches('/');
            let pattern = if rule.starts_with('/') || body.contains('/') {
                Glob::new(body).map(Ignore::Path)
            } else {
                segment(body).map(Ignore::Basename)
            };
            if let Ok(pattern) = pattern {
                self.ignores.push(pattern);
            }
        }
        Ok(())
    }
}

fn current<T>(value: io::Result<T>) -> Result<Option<T>, Fault> {
    match value {
        Ok(value) => Ok(Some(value)),
        Err(error) if tree::escaped_or_missing(&error) => Ok(None),
        Err(error) => Err(files::file_error(error)),
    }
}

enum Ignore {
    Path(Glob),
    Basename(Regex),
}

impl Ignore {
    fn matches(&self, relative: &str, name: &str) -> bool {
        match self {
            Self::Path(pattern) => pattern.matches(relative, true),
            Self::Basename(pattern) => pattern.is_match(name),
        }
    }
}

struct Glob {
    parts: Vec<Segment>,
    directories_only: bool,
}
enum Segment {
    Recursive,
    Pattern(Regex),
}

impl Glob {
    fn new(pattern: &str) -> Result<Self, Fault> {
        check_pattern(pattern)?;
        let mut parts = Vec::new();
        for part in pattern.split('/').filter(|part| !part.is_empty()) {
            if parts.len() == MAX_SEGMENTS {
                return Err(files::invalid("Glob exceeds its segment limit"));
            }
            if part == "**" {
                parts.push(Segment::Recursive);
            } else {
                parts.push(Segment::Pattern(segment(part)?));
            }
        }
        Ok(Self {
            parts,
            directories_only: pattern.ends_with('/'),
        })
    }

    fn matches(&self, path: &str, directory: bool) -> bool {
        if self.directories_only && !directory {
            return false;
        }
        let mut states = [false; MAX_SEGMENTS + 1];
        states[0] = true;
        for (index, part) in self.parts.iter().enumerate() {
            states[index + 1] = states[index] && matches!(part, Segment::Recursive);
        }
        for name in path.split('/') {
            let mut next = [false; MAX_SEGMENTS + 1];
            for (index, part) in self.parts.iter().enumerate() {
                next[index + 1] = match part {
                    Segment::Recursive => next[index] || states[index + 1],
                    Segment::Pattern(pattern) => states[index] && pattern.is_match(name),
                };
            }
            states = next;
        }
        states[self.parts.len()]
    }
}

fn check_pattern(pattern: &str) -> Result<(), Fault> {
    if pattern.len() > MAX_PATTERN_BYTES {
        return Err(files::invalid("Device scan pattern exceeds its limit"));
    }
    Ok(())
}

fn compile(pattern: &str) -> Result<Regex, Fault> {
    check_pattern(pattern)?;
    bounded_regex(pattern)
        .map_err(|_| files::invalid("Invalid or unsupported Device search expression"))
}

fn bounded_regex(expression: &str) -> Result<Regex, regex::Error> {
    RegexBuilder::new(expression)
        .size_limit(1024 * 1024)
        .dfa_size_limit(512 * 1024)
        .build()
}

/// Compile one fnmatch segment. Path-wide `**` is handled as a separate state.
fn segment(pattern: &str) -> Result<Regex, Fault> {
    check_pattern(pattern)?;
    let characters: Vec<_> = pattern.chars().collect();
    let mut expression = String::from("(?s)\\A");
    let mut index = 0;
    while let Some(&character) = characters.get(index) {
        match character {
            '*' => expression.push_str(".*"),
            '?' => expression.push('.'),
            '[' => {
                if let Some((end, class)) = character_class(&characters, index) {
                    expression.push_str(&class);
                    index = end;
                } else {
                    expression.push_str(r"\[");
                }
            }
            value => expression.push_str(&regex::escape(&value.to_string())),
        }
        index += 1;
    }
    expression.push_str(r"\z");
    bounded_regex(&expression).map_err(|_| files::invalid("Invalid Device wildcard pattern"))
}

fn character_class(characters: &[char], start: usize) -> Option<(usize, String)> {
    let negated = characters.get(start + 1) == Some(&'!');
    let first = start + 1 + usize::from(negated);
    let skip = usize::from(characters.get(first) == Some(&']'));
    let end = characters
        .get(first + skip..)?
        .iter()
        .position(|character| *character == ']')?
        + first
        + skip;
    let values = &characters[first..end];
    if values.is_empty() {
        return None;
    }
    let mut class = String::from(if negated { "[^" } else { "[" });
    let mut index = 0;
    while index < values.len() {
        if let Some(range) = values.get(index..index + 3)
            && range[1] == '-'
            && range[0] <= range[2]
        {
            class.push_str(&format!(
                "\\x{{{:x}}}-\\x{{{:x}}}",
                range[0] as u32, range[2] as u32
            ));
            index += 3;
        } else {
            class.push_str(&format!("\\x{{{:x}}}", values[index] as u32));
            index += 1;
        }
    }
    class.push(']');
    Some((end, class))
}
