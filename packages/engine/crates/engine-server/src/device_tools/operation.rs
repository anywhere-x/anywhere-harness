use std::{collections::BTreeMap, sync::Arc};

use anywhere_engine_core::{ToolCall, Value as Arg};
use anywhere_engine_runtime::{
    execution::ToolAuthorization, model_http::ResponsesTool, run_state::EffectiveConfig,
};
use serde_json::{Map, Value, json};

use super::{
    MAX_SAFE_INTEGER, PAGE_BYTES,
    config::{self, FileConfig},
    http::{Connected, DeviceError, EntryType, Scope},
    local::LocalDevice,
    local_scope::PathAccess,
    paths::{self, DeviceOs},
};

const MAX_WRITE_BYTES: usize = 1024 * 1024;
/// The Device search primitive refuses more than this many hits per request.
const MAX_GREP_MATCHES: u64 = 50_000;
/// The default Grep hit cap when the model does not pass `head_limit`.
const DEFAULT_GREP_HITS: u64 = 500;

pub(super) struct CopyLocation {
    pub(super) file: FileConfig,
    path: paths::Location,
}

impl CopyLocation {
    pub(super) fn select(config: &EffectiveConfig, path: &str) -> Result<Self, Failure> {
        let path = paths::split_locator(path);
        let file = match &path {
            paths::Location::Plain(_) => FileConfig::read(config)?,
            paths::Location::Locator(locator) => FileConfig::for_locator(config, &locator.device)?,
            paths::Location::Invalid => return Err(Failure::arguments()),
        };
        Ok(Self { file, path })
    }

    pub(super) fn requested_path(&self, os: DeviceOs) -> Result<String, Failure> {
        match &self.path {
            paths::Location::Plain(path) => {
                let workspace = os
                    .absolute(&self.file.workspace)
                    .ok_or_else(Failure::config)?;
                os.resolve(&workspace, path).ok_or_else(Failure::arguments)
            }
            paths::Location::Locator(locator) => {
                paths::resolve_locator(&locator.raw_path, os).ok_or_else(Failure::arguments)
            }
            paths::Location::Invalid => Err(Failure::arguments()),
        }
    }
}

pub(super) struct ResolvedCopyEnd {
    pub(super) device: FileBinding,
    pub(super) requested: String,
    pub(super) path: String,
    pub(super) places: BTreeMap<String, String>,
    pub(super) workspaces: Vec<String>,
}

pub(super) enum FileBinding {
    Http(Connected),
    /// The Local binding keeps the config-declared device id next to the
    /// runtime: file_change and public facts must speak the declared id
    /// (TL-16), never the runtime instance id.
    Local(LocalDevice, Arc<str>),
}

impl FileBinding {
    pub(super) fn os(&self) -> DeviceOs {
        match self {
            Self::Http(device) => device.os,
            Self::Local(device, _) => device.os(),
        }
    }

    pub(super) fn directory_places(&self) -> BTreeMap<String, String> {
        match self {
            Self::Http(device) => device.directories.clone(),
            Self::Local(device, _) => device.directories(),
        }
    }

    /// Resolve every declared root using this Device's path rules and stat.
    /// A failed root invalidates the rule expansion rather than silently
    /// shrinking a deny set or widening a write scope.
    pub(super) async fn verified_workspace_roots(
        &self,
        config: &EffectiveConfig,
        device_id: &str,
        scope: &Scope<'_>,
        request_id: impl Fn(usize) -> String,
    ) -> Result<Vec<String>, Failure> {
        let os = self.os();
        let roots =
            config::workspace_roots(config, device_id).map_err(|_| Failure::workspace_root())?;
        let mut real_roots = Vec::with_capacity(roots.len());
        for (index, root) in roots.iter().enumerate() {
            let requested = os.absolute(root).ok_or_else(Failure::workspace_root)?;
            let stat = self
                .stat(scope, &request_id(index), &requested)
                .await
                .map_err(Failure::discovery)?;
            if stat.kind != Some(EntryType::Dir)
                || os.absolute(&stat.path).as_deref() != Some(stat.path.as_str())
            {
                return Err(Failure::workspace_root());
            }
            real_roots.push(stat.path);
        }
        Ok(real_roots)
    }

    pub(super) async fn stat(
        &self,
        scope: &Scope<'_>,
        id: &str,
        path: &str,
    ) -> Result<PathFact, DeviceError> {
        self.stat_for(scope, id, path, PathAccess::Read).await
    }

    pub(super) async fn stat_for(
        &self,
        scope: &Scope<'_>,
        id: &str,
        path: &str,
        access: PathAccess,
    ) -> Result<PathFact, DeviceError> {
        let stat = match self {
            Self::Http(device) => device.stat(scope, id, path).await?,
            Self::Local(device, _) => device.stat(id, path, access).await?,
        };
        Ok(PathFact {
            path: stat.resolved_path,
            kind: stat.kind.filter(|_| stat.exists),
            size: stat.size.filter(|_| stat.exists),
            modified_at: stat.modified_at.filter(|_| stat.exists),
        })
    }
}

#[derive(PartialEq, Eq)]
pub(super) struct PathFact {
    pub(super) path: String,
    pub(super) kind: Option<EntryType>,
    pub(super) size: Option<u64>,
    pub(super) modified_at: Option<String>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Operation {
    Read,
    List,
    Glob,
    Grep,
    Write,
    Edit,
    ApplyPatch,
    CopyFile,
}

impl Operation {
    pub(super) const INSTALLED: [Self; 8] = [
        Self::Read,
        Self::List,
        Self::Glob,
        Self::Grep,
        Self::Write,
        Self::Edit,
        Self::ApplyPatch,
        Self::CopyFile,
    ];

    pub(super) fn name(self) -> &'static str {
        self.identity().0
    }

    pub(super) fn title(self) -> &'static str {
        self.identity().1
    }

    fn identity(self) -> (&'static str, &'static str) {
        match self {
            Self::Read => ("Read", "Read File"),
            Self::List => ("List", "List Files"),
            Self::Glob => ("Glob", "Find Files"),
            Self::Grep => ("Grep", "Search Content"),
            Self::Write => ("Write", "Write File"),
            Self::Edit => ("Edit", "Edit File"),
            Self::ApplyPatch => ("apply_patch", "Apply Patch"),
            Self::CopyFile => ("CopyFile", "Copy File"),
        }
    }

    pub(super) fn writes(self) -> bool {
        matches!(
            self,
            Self::Write | Self::Edit | Self::ApplyPatch | Self::CopyFile
        )
    }

    pub(super) fn from_name(name: &str) -> Option<Self> {
        Self::INSTALLED.into_iter().find(|tool| tool.name() == name)
    }

    pub(super) fn scans(self) -> bool {
        matches!(self, Self::List | Self::Glob | Self::Grep)
    }

    pub(super) fn primitive(self) -> &'static str {
        match self {
            Self::Read => "file.read",
            Self::List => "file.list",
            Self::Glob => "glob",
            Self::Grep => "search",
            // Edit and CopyFile run over the Device's write primitive: their
            // result is a published file (TL-16), composed of reads the write
            // shape already owns (PM-13, PM-21, PM-22).
            Self::Write | Self::Edit | Self::ApplyPatch | Self::CopyFile => "file.write",
        }
    }

    pub(super) fn path_access(self) -> PathAccess {
        match self {
            Self::Read => PathAccess::Read,
            Self::List | Self::Glob | Self::Grep => PathAccess::Scan,
            Self::Write | Self::Edit | Self::ApplyPatch | Self::CopyFile => PathAccess::Write,
        }
    }

    pub(super) fn declaration(self) -> ResponsesTool {
        let path = json!({"type":"string", "description":"Path on the current Device, or a resource locator file://<device_id>/<absolute-path>. Relative paths use the active workspace."});
        let (description, properties, required) = match self {
            Self::Read => (
                "Read one file. Omit range to start at the beginning. To continue, use the same path and the suggested range. Images are read whole.",
                json!({"path":path, "range":{"type":"string", "description":READ_RANGE_HELP, "pattern":READ_RANGE_PATTERN}}),
                json!(["path"]),
            ),
            Self::List => (
                "List entries under one directory on the current Device. With no path, list the active workspace.",
                json!({"path":path}),
                json!([]),
            ),
            Self::Glob => (
                "Find file paths on the current Device by glob pattern. Pass path first (the search start; relative paths use the active workspace), then pattern (for example **/*.py). The traversal skips noise directories such as node_modules/.git/dist; set path explicitly to search inside them. Results carry partiality markers when the collection cap or the scan budget was reached.",
                json!({"path":path, "pattern":{"type":"string","description":"Glob pattern, for example **/*.py."}}),
                json!(["pattern"]),
            ),
            Self::Grep => (
                "Search file contents on the current Device by regular expression. Pass path first (the search start; relative paths use the active workspace), then pattern. Hits are path:line_number:line. include filters by file name (for example *.py); output_mode selects content (default) / files_with_matches / count; case_insensitive ignores case; head_limit caps the hits (default 500). The traversal skips noise directories such as node_modules/.git/dist. Results carry partiality markers when the hit cap or the scan budget was reached or oversized files were skipped.",
                json!({"path":path,
                    "pattern":{"type":"string","description":"Regular expression pattern."},
                    "include":{"type":"string","description":"File name filter glob, for example *.py."},
                    "output_mode":{"type":"string","enum":["content","files_with_matches","count"],
                        "description":"content shows line numbers and line content; files_with_matches lists files only; count shows hits per file."},
                    "case_insensitive":{"type":"boolean","description":"Ignore case."},
                    "head_limit":{"type":"integer","minimum":1,"maximum":MAX_GREP_MATCHES,
                        "description":"Maximum number of hits."}}),
                json!(["pattern"]),
            ),
            Self::Write => (
                "Overwrite a UTF-8 text file on the current Device within an explicitly authorized write scope. Pass path first, then content.",
                json!({"path":path, "content":{"type":"string","description":"Text to publish, at most 1 MiB encoded as UTF-8."}}),
                json!(["path", "content"]),
            ),
            Self::Edit => (
                "Replace exactly one passage of original text in a file on the current Device. Pass path first, then old_text and new_text.",
                json!({"path":path,
                    "old_text":{"type":"string","description":"The exact passage to replace; it must occur exactly once."},
                    "new_text":{"type":"string","description":"The replacement content."}}),
                json!(["path", "old_text", "new_text"]),
            ),
            Self::ApplyPatch => (
                "The `apply_patch` tool can be used to edit files. This is a FREEFORM tool, so do not wrap the patch in JSON.",
                json!({"input":{"type":"string"}}),
                json!(["input"]),
            ),
            Self::CopyFile => (
                "Copy one file, overwriting the target. Each path independently selects its Device.",
                json!({
                    "source_path":{"type":"string","minLength":1,"description":"Source file on the active workspace Device, or file://<device_id>/<absolute-path>. Relative paths use the active workspace directory."},
                    "target_path":{"type":"string","minLength":1,"description":"Target file on the active workspace Device, or file://<device_id>/<absolute-path>. Relative paths use the active workspace directory."}}),
                json!(["source_path", "target_path"]),
            ),
        };
        ResponsesTool {
            custom_grammar: (self == Self::ApplyPatch).then_some(PATCH_GRAMMAR),
            name: self.name().into(),
            description: description.into(),
            side_effect: self.writes(),
            inbox_wait_only: false,
            title: Some(self.title().into()),
            parameters: json!({"type":"object", "properties":properties, "required":required, "additionalProperties":false}),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum OutputMode {
    Content,
    Files,
    Count,
}

pub(super) const READ_RANGE_HELP: &str = concat!(
    "Use one range without spaces. Lines start at 1. ",
    "100-200 or 100,200 reads lines 100 through 200 inclusive. ",
    "100,$ starts at line 100. -100 reads the last 100 lines. ",
    "Bytes start at 0. bytes=0-99 reads the first 100 bytes. bytes=100- starts at byte 100. ",
    "The end must be at least the start."
);
const READ_RANGE_PATTERN: &str = r"^([0-9]+[-,][0-9]+|[0-9]+,\$|-[0-9]+|bytes=[0-9]+-[0-9]*)$";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReadRange {
    Bytes { offset: u64, length: u64 },
    Lines { start: u64, end: Option<u64> },
    Tail(u64),
}

impl ReadRange {
    pub(super) fn parse(spec: &str) -> Option<Self> {
        let number = |s: &str| {
            if !s.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            s.parse::<u64>().ok().filter(|n| *n <= MAX_SAFE_INTEGER)
        };
        let positive = |s: &str| number(s).filter(|n| *n > 0);
        if let Some(bytes) = spec.strip_prefix("bytes=") {
            let (first, last) = bytes.split_once('-')?;
            let offset = number(first)?;
            let length = if last.is_empty() {
                PAGE_BYTES
            } else {
                number(last)?.checked_sub(offset)? + 1
            };
            return (offset < MAX_SAFE_INTEGER).then_some(Self::Bytes { offset, length });
        }
        if let Some(count) = spec.strip_prefix('-') {
            return Some(Self::Tail(positive(count)?));
        }
        if let Some(first) = spec.strip_suffix(",$") {
            return Some(Self::Lines {
                start: positive(first)?,
                end: None,
            });
        }
        let (first, last) = spec.split_once([',', '-'])?;
        let start = positive(first)?;
        let end = positive(last).filter(|n| *n >= start)?;
        Some(Self::Lines {
            start,
            end: Some(end),
        })
    }
}

#[derive(PartialEq)]
pub(super) enum Args {
    Read {
        path: String,
        range: ReadRange,
    },
    List {
        path: Option<String>,
    },
    Glob {
        path: Option<String>,
        pattern: String,
    },
    Grep {
        path: Option<String>,
        pattern: String,
        include: String,
        output_mode: OutputMode,
        max_matches: u64,
    },
    Write {
        path: String,
        content: String,
    },
    Edit {
        path: String,
        old_text: String,
        new_text: String,
    },
    Patch(Vec<super::patch::Action>),
    CopyFile {
        source_path: String,
        target_path: String,
    },
}

impl Args {
    pub(super) fn parse(op: Operation, call: &ToolCall) -> Result<Self, Failure> {
        if !call.argument_error.is_empty() || call.id.is_empty() {
            return Err(Failure::arguments());
        }
        let path = match call.arguments.get("path") {
            Some(Arg::String(path))
                if !path.is_empty() && !path.contains('\0') && path.len() <= 4096 =>
            {
                Some(path.clone())
            }
            None => None,
            _ => return Err(Failure::arguments()),
        };
        let integer = |name, default| {
            match call.arguments.get(name) {
                None => Some(default),
                Some(Arg::Integer(number)) => u64::try_from(*number).ok(),
                Some(Arg::Unsigned(number)) => Some(*number),
                _ => None,
            }
            .filter(|n| *n <= MAX_SAFE_INTEGER)
            .ok_or_else(Failure::arguments)
        };
        match op {
            Operation::Read
                if call
                    .arguments
                    .keys()
                    .all(|key| matches!(key.as_str(), "path" | "range")) =>
            {
                let invalid = || Failure::new("argument_validation", READ_RANGE_HELP);
                let range = match call.arguments.get("range") {
                    None => ReadRange::Bytes {
                        offset: 0,
                        length: PAGE_BYTES,
                    },
                    Some(Arg::String(spec)) => ReadRange::parse(spec).ok_or_else(invalid)?,
                    _ => return Err(invalid()),
                };
                Ok(Self::Read {
                    path: path.ok_or_else(Failure::arguments)?,
                    range,
                })
            }
            Operation::List if call.arguments.keys().all(|key| key == "path") => {
                Ok(Self::List { path })
            }
            Operation::Glob
                if call
                    .arguments
                    .keys()
                    .all(|key| matches!(key.as_str(), "path" | "pattern")) =>
            {
                let pattern = match call.arguments.get("pattern") {
                    Some(Arg::String(pattern))
                        if !pattern.is_empty()
                            && !pattern.contains('\0')
                            && pattern.len() <= 4096 =>
                    {
                        pattern.clone()
                    }
                    _ => return Err(Failure::arguments()),
                };
                Ok(Self::Glob { path, pattern })
            }
            Operation::Grep
                if call.arguments.keys().all(|key| {
                    matches!(
                        key.as_str(),
                        "path"
                            | "pattern"
                            | "include"
                            | "output_mode"
                            | "case_insensitive"
                            | "head_limit"
                    )
                }) =>
            {
                let pattern = match call.arguments.get("pattern") {
                    Some(Arg::String(pattern))
                        if !pattern.is_empty()
                            && !pattern.contains('\0')
                            && pattern.len() <= 4096 =>
                    {
                        pattern.clone()
                    }
                    _ => return Err(Failure::arguments()),
                };
                let include = match call.arguments.get("include") {
                    None => "*".to_owned(),
                    Some(Arg::String(include))
                        if !include.is_empty()
                            && !include.contains('\0')
                            && include.len() <= 4096 =>
                    {
                        include.clone()
                    }
                    _ => return Err(Failure::arguments()),
                };
                let output_mode = match call.arguments.get("output_mode") {
                    None => OutputMode::Content,
                    Some(Arg::String(mode)) if mode == "content" => OutputMode::Content,
                    Some(Arg::String(mode)) if mode == "files_with_matches" => OutputMode::Files,
                    Some(Arg::String(mode)) if mode == "count" => OutputMode::Count,
                    _ => return Err(Failure::arguments()),
                };
                let case_insensitive = match call.arguments.get("case_insensitive") {
                    None => false,
                    Some(Arg::Bool(flag)) => *flag,
                    _ => return Err(Failure::arguments()),
                };
                let head_limit = integer("head_limit", DEFAULT_GREP_HITS)?;
                if !(1..=MAX_GREP_MATCHES).contains(&head_limit) {
                    return Err(Failure::arguments());
                }
                let pattern = if case_insensitive {
                    format!("(?i){pattern}")
                } else {
                    pattern
                };
                Ok(Self::Grep {
                    path,
                    pattern,
                    include,
                    output_mode,
                    max_matches: head_limit,
                })
            }
            Operation::ApplyPatch if call.custom && call.arguments.len() == 1 => {
                let Some(Arg::String(raw)) = call.arguments.get("input") else {
                    return Err(Failure::arguments());
                };
                let actions = super::patch::parse(raw).map_err(Failure::patch_syntax)?;
                Ok(Self::Patch(actions))
            }
            Operation::Write
                if call
                    .arguments
                    .keys()
                    .all(|key| matches!(key.as_str(), "path" | "content")) =>
            {
                let Some(Arg::String(content)) = call.arguments.get("content") else {
                    return Err(Failure::arguments());
                };
                if content.len() > MAX_WRITE_BYTES {
                    return Err(Failure::arguments());
                }
                Ok(Self::Write {
                    path: path.ok_or_else(Failure::arguments)?,
                    content: content.clone(),
                })
            }
            Operation::Edit
                if call
                    .arguments
                    .keys()
                    .all(|key| matches!(key.as_str(), "path" | "old_text" | "new_text")) =>
            {
                let text = |name: &str| match call.arguments.get(name) {
                    Some(Arg::String(value)) => Some(value.clone()),
                    _ => None,
                };
                let Some(old_text) = text("old_text") else {
                    return Err(Failure::arguments());
                };
                let Some(new_text) = text("new_text") else {
                    return Err(Failure::arguments());
                };
                if old_text.len() > MAX_WRITE_BYTES || new_text.len() > MAX_WRITE_BYTES {
                    return Err(Failure::arguments());
                }
                Ok(Self::Edit {
                    path: path.ok_or_else(Failure::arguments)?,
                    old_text,
                    new_text,
                })
            }
            Operation::CopyFile
                if call
                    .arguments
                    .keys()
                    .all(|key| matches!(key.as_str(), "source_path" | "target_path")) =>
            {
                let field = |name: &str| match call.arguments.get(name) {
                    Some(Arg::String(value))
                        if !value.is_empty() && !value.contains('\0') && value.len() <= 4096 =>
                    {
                        Some(value.clone())
                    }
                    _ => None,
                };
                Ok(Self::CopyFile {
                    source_path: field("source_path").ok_or_else(Failure::arguments)?,
                    target_path: field("target_path").ok_or_else(Failure::arguments)?,
                })
            }
            _ => Err(Failure::arguments()),
        }
    }

    pub(super) fn requested_path(&self) -> Option<&str> {
        match self {
            Self::Patch(actions) => actions.first().map(|action| action.path.as_str()),
            Self::Read { path, .. } | Self::Write { path, .. } | Self::Edit { path, .. } => {
                Some(path)
            }
            Self::List { path } | Self::Glob { path, .. } | Self::Grep { path, .. } => {
                path.as_deref()
            }
            // The rule's path matcher looks at the target end: that is the end
            // being rewritten.
            Self::CopyFile { target_path, .. } => Some(target_path),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Failure {
    pub(super) source: &'static str,
    pub(super) reason: &'static str,
    pub(super) code: Option<&'static str>,
    pub(super) rule_index: Option<usize>,
    pub(super) patch_syntax: Option<super::patch::SyntaxError>,
}

/// The `allow_basis` of a file tool, in the shape the pre-hook code wrote it:
/// what vouched for the call, the resolved fact it was judged on, and the Device
/// binding that supplied it. A hook's `allow` adds its own records on top of the
/// source that stopped the call.
///
/// The Device is named by the binding's own `device_id()`, exactly as before.
/// This is deliberately not the config-declared id: that id belongs to the
/// `file_change` declaration (TL-16), which is produced elsewhere and is not
/// touched here.
pub(super) fn file_allow_basis(
    source: &str,
    rule_index: Option<usize>,
    device: &FileBinding,
    resolved_file: Map<String, Value>,
    hook: Option<Map<String, Value>>,
) -> Map<String, Value> {
    let mut basis = Map::from_iter([
        ("source".into(), json!(source)),
        ("decision".into(), json!("allowed")),
        ("resolved_file".into(), Value::Object(resolved_file)),
    ]);
    let (field, device_id) = match device {
        FileBinding::Http(device) => ("remote_device_id", device.device_id()),
        FileBinding::Local(device, _) => ("local_device_id", device.device_id()),
    };
    basis.insert(field.into(), json!(device_id));
    if let Some(index) = rule_index {
        basis.insert("rule_index".into(), json!(index));
    }
    if let Some(hook) = hook {
        // The hook's account of its own answer rides along; the tool's account
        // of the judgement stays the one already written above.
        for (key, value) in hook {
            basis.entry(key).or_insert(value);
        }
    }
    basis
}

/// The `allow_basis` of CopyFile: what vouched for the copy and the two fixed
/// ends it was judged on. A hook's `allow` adds its own records on top.
pub(super) fn copy_allow_basis(
    source: &str,
    rule_index: Option<usize>,
    resolved_paths: Map<String, Value>,
    hook: Option<Map<String, Value>>,
) -> Map<String, Value> {
    let mut basis = Map::from_iter([
        ("source".into(), json!(source)),
        ("decision".into(), json!("allowed")),
        ("resolved_paths".into(), Value::Object(resolved_paths)),
    ]);
    if let Some(index) = rule_index {
        basis.insert("rule_index".into(), json!(index));
    }
    if let Some(hook) = hook {
        for (key, value) in hook {
            basis.entry(key).or_insert(value);
        }
    }
    basis
}

impl Failure {
    pub(super) const fn new(source: &'static str, reason: &'static str) -> Self {
        Self {
            source,
            reason,
            code: None,
            rule_index: None,
            patch_syntax: None,
        }
    }
    fn patch_syntax(error: super::patch::SyntaxError) -> Self {
        Self {
            patch_syntax: Some(error),
            ..Self::new("argument_validation", "Invalid patch syntax.")
        }
    }

    pub(super) fn reason_message(self) -> String {
        self.patch_syntax
            .map_or_else(|| self.reason.into(), |error| error.to_string())
    }

    pub(super) const fn config() -> Self {
        Self::new(
            "tool_config",
            "File tools require a valid active Device and effective permission configuration.",
        )
    }
    const fn workspace_root() -> Self {
        Self::new(
            "tool_config",
            "A configured workspace root could not be verified as a directory on the selected Device.",
        )
    }
    pub(super) const fn arguments() -> Self {
        Self::new(
            "argument_validation",
            "The file tool arguments are invalid.",
        )
    }
    pub(super) const fn unregistered() -> Self {
        Self::new(
            "tool_registry",
            "No executable tool with this identity is configured.",
        )
    }
    pub(super) const fn authority() -> Self {
        Self::new(
            "source_principal",
            "The accepted product authorization is unavailable or has changed.",
        )
    }

    pub(super) const fn device_binding(code: &'static str, reason: &'static str) -> Self {
        Self {
            code: Some(code),
            ..Self::new("device_binding", reason)
        }
    }

    pub(super) fn discovery(error: DeviceError) -> Self {
        Self::device_binding(error.code, device_error_reason(error.code))
    }

    pub(super) fn denial_basis(self) -> Map<String, Value> {
        let mut basis = Map::from_iter([
            ("source".into(), json!(self.source)),
            ("decision".into(), json!("denied")),
            ("reason".into(), json!(self.reason_message())),
        ]);
        if let Some(code) = self.code {
            basis.insert("code".into(), json!(code));
        }
        if let Some(rule) = self.rule_index {
            basis.insert("rule_index".into(), json!(rule));
        }
        basis
    }

    pub(super) fn denied(self) -> ToolAuthorization {
        ToolAuthorization::Deny {
            reason: self.reason_message(),
            basis: self.denial_basis(),
        }
    }
}

/// Safe, explicit agent-facing wording for closed Device error codes (EX-04).
/// Never includes raw URLs, credentials, or upstream exception text.
pub(super) fn device_error_reason(code: &'static str) -> &'static str {
    match code {
        "DEVICE_UNREACHABLE" => {
            "The device is unreachable. Check its connection (DEVICE_UNREACHABLE)."
        }
        "DEVICE_UNAVAILABLE" => "The Device is currently unavailable (DEVICE_UNAVAILABLE).",
        "DEVICE_NOT_FOUND" => "The target Device was not found (DEVICE_NOT_FOUND).",
        "DEVICE_UNSUPPORTED" => {
            "The Device does not support the required capability (DEVICE_UNSUPPORTED)."
        }
        "DEVICE_TLS_VERIFICATION_FAILED" => {
            "TLS certificate verification failed when connecting to the Device (DEVICE_TLS_VERIFICATION_FAILED)."
        }
        "DEVICE_PROTOCOL_TOO_OLD" => {
            "The Device protocol version is too old (DEVICE_PROTOCOL_TOO_OLD)."
        }
        "DEVICE_PROTOCOL_INCOMPATIBLE" => {
            "This device uses an incompatible version. Select a compatible device (DEVICE_PROTOCOL_INCOMPATIBLE)."
        }
        "DEVICE_PROTOCOL_VIOLATION" => {
            "The Device returned an invalid protocol response (DEVICE_PROTOCOL_VIOLATION)."
        }
        "CREDENTIAL_INVALID" => {
            "The Device rejected the credential as invalid (CREDENTIAL_INVALID)."
        }
        "CREDENTIAL_ROTATED" => "The Device credential has been rotated (CREDENTIAL_ROTATED).",
        "AUTHORIZATION_REVOKED" => {
            "Authorization for this Device operation was revoked (AUTHORIZATION_REVOKED)."
        }
        "PERMISSION_DENIED" => {
            "The Device denied access to the requested path or operation (PERMISSION_DENIED)."
        }
        "RUNTIME_INSTANCE_MISMATCH" => {
            "The device session changed. Request approval again (RUNTIME_INSTANCE_MISMATCH)."
        }
        "REQUEST_EXPIRED" => "The Device request expired before completion (REQUEST_EXPIRED).",
        "ADMISSION_CLOCK_UNVERIFIABLE" => {
            "The device could not verify the request time. Check its connection (ADMISSION_CLOCK_UNVERIFIABLE)."
        }
        "ADMISSION_TIME_UNCERTAIN" => {
            "The device could not confirm that the request was still valid (ADMISSION_TIME_UNCERTAIN)."
        }
        "PATH_NOT_FOUND" => "The requested path was not found on the Device (PATH_NOT_FOUND).",
        "PROCESS_NOT_FOUND" => {
            "The requested process was not found on the Device (PROCESS_NOT_FOUND)."
        }
        "PATH_EXISTS" => "The target path already exists on the Device (PATH_EXISTS).",
        "NOT_A_FILE" => "The requested path on the Device is not a file (NOT_A_FILE).",
        "NOT_A_DIRECTORY" => {
            "The requested path on the Device is not a directory (NOT_A_DIRECTORY)."
        }
        "FILE_CONFLICT" => "The target file changed unexpectedly on the Device (FILE_CONFLICT).",
        "REQUEST_CONFLICT" => "The Device reported a request conflict (REQUEST_CONFLICT).",
        "INVALID_ARGUMENT" => {
            "The Device rejected the request arguments as invalid (INVALID_ARGUMENT)."
        }
        "RESOURCE_EXHAUSTED" => {
            "The Device refused the request due to resource limits (RESOURCE_EXHAUSTED)."
        }
        "PAYLOAD_TOO_LARGE" => {
            "The Device request or response exceeded its size limit (PAYLOAD_TOO_LARGE)."
        }
        "CROSS_DEVICE_MOVE_UNSUPPORTED" => {
            "Moving across different Devices is not supported (CROSS_DEVICE_MOVE_UNSUPPORTED)."
        }
        "RESULT_UNKNOWN" => {
            "The operation may have completed. Check its result before retrying (RESULT_UNKNOWN)."
        }
        "MCP_INSTANCE_NOT_FOUND" => {
            "The MCP instance was not found on the Device (MCP_INSTANCE_NOT_FOUND)."
        }
        "MCP_INITIALIZE_FAILED" => {
            "The MCP server on the Device failed to initialize (MCP_INITIALIZE_FAILED)."
        }
        "MCP_START_FAILED" => "The Device failed to start the MCP server (MCP_START_FAILED).",
        "MCP_LOCATION_FAILED" => {
            "The Device could not prepare the MCP working location (MCP_LOCATION_FAILED)."
        }
        "MCP_UNREACHABLE" => {
            "The MCP server could not be reached from the Device (MCP_UNREACHABLE)."
        }
        "MCP_INVALID_RESPONSE" => {
            "The MCP server on the Device returned an invalid response (MCP_INVALID_RESPONSE)."
        }
        _ => "The Device could not verify execution requirements.",
    }
}

const PATCH_GRAMMAR: &str = include_str!("patch/apply_patch.lark");
