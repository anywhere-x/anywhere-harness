//! Parse Codex freeform patches, then authorize all targets on one Device.
use super::{
    http::{DeviceGate, WriteResult},
    *,
};
use parser::{Hunk, ParseError, UpdateFileChunk};
use std::fmt;

mod matching;
mod parser;
mod seek_sequence;
mod streaming_parser;
mod text_file;
use matching::update;

#[derive(PartialEq)]
enum Patch {
    Add(String),
    Update(Vec<UpdateFileChunk>),
    Delete,
}

#[derive(PartialEq)]
pub(super) struct Action {
    pub(super) path: String,
    destination: Option<String>,
    patch: Patch,
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Target {
    Create,
    Edit,
    Delete,
    Move,
    Destination,
}

pub(super) fn targets(actions: &[Action]) -> impl Iterator<Item = (&str, Target)> {
    actions.iter().flat_map(|action| {
        let kind = match action.patch {
            Patch::Add(_) => Target::Create,
            Patch::Delete => Target::Delete,
            Patch::Update(_) if action.destination.is_some() => Target::Move,
            Patch::Update(_) => Target::Edit,
        };
        std::iter::once((action.path.as_str(), kind)).chain(
            action
                .destination
                .as_deref()
                .map(|path| (path, Target::Destination)),
        )
    })
}

/// Do not return untrusted source lines embedded in upstream parser errors.
#[derive(Clone, Copy, Debug)]
pub(super) struct SyntaxError {
    line: usize,
    reason: &'static str,
}

impl fmt::Display for SyntaxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "patch line {}: {} No changes applied.",
            self.line, self.reason
        )
    }
}

pub(super) fn parse(input: &str) -> Result<Vec<Action>, SyntaxError> {
    let bad = |reason| SyntaxError { line: 1, reason };
    if input.len() > 1024 * 1024 {
        return Err(bad("The patch exceeds 1 MiB."));
    }
    if let Some(at) = input.find('\0') {
        return Err(SyntaxError {
            line: input[..at].matches('\n').count() + 1,
            reason: "The patch contains a NUL character.",
        });
    }
    let args = parser::parse_patch(input).map_err(|err| match err {
        ParseError::InvalidPatchError(_) => bad("Use *** Begin Patch and *** End Patch around the file sections."),
        ParseError::InvalidAddLine { line_number } => SyntaxError {
            line: line_number,
            reason: "Add File: remove @@ markers and prefix every content line with +. Use +@@ to write a literal @@.",
        },
        ParseError::InvalidHunkError { line_number, .. } => SyntaxError { line: line_number,
            reason: "Expected a file header or a nonempty update. Put Move to immediately after Update File. Prefix whole lines with space, + or -." },
    })?;
    if args.environment_id.is_some() {
        return Err(bad(
            "Select a Device with a file locator, not an Environment ID.",
        ));
    }
    if !(1..=32).contains(&args.hunks.len()) {
        return Err(bad("Expected 1 to 32 file sections."));
    }
    let path = |p: std::path::PathBuf| {
        p.into_os_string()
            .into_string()
            .ok()
            .filter(|p| !p.trim().is_empty() && p.len() <= 4096 && !p.contains('\r'))
            .ok_or_else(|| bad("Expected a nonempty file path of at most 4096 bytes."))
    };
    args.hunks
        .into_iter()
        .map(|hunk| {
            let (source, destination, patch) = match hunk {
                Hunk::AddFile { path, contents } => (path, None, Patch::Add(contents)),
                Hunk::DeleteFile { path } => (path, None, Patch::Delete),
                Hunk::UpdateFile {
                    path,
                    move_path,
                    chunks,
                } => (path, move_path, Patch::Update(chunks)),
            };
            Ok(Action {
                path: path(source)?,
                destination: destination.map(path).transpose()?,
                patch,
            })
        })
        .collect()
}

/// An entry mutation may traverse directory aliases (e.g. /tmp on macOS),
/// but must not operate on the referent of a symlink in the final component.
pub(super) async fn authorize_target(
    kind: Target,
    requested: &str,
    fact: &operation::PathFact,
    device: &FileBinding,
    scope: &Scope<'_>,
    parent_id: impl FnOnce() -> String,
) -> Result<(), Failure> {
    if !matches!(kind, Target::Move | Target::Delete) || requested == fact.path {
        return Ok(());
    }
    let denied = || {
        Failure::new(
            "path",
            "Move and Delete require a regular file, not a symbolic link.",
        )
    };
    let slash = requested.rfind('/').ok_or_else(denied)?;
    let parent = device
        .os()
        .absolute(&requested[..=slash])
        .ok_or_else(denied)?;
    let directory = device
        .stat_for(scope, &parent_id(), &parent, PathAccess::Write)
        .await
        .map_err(Failure::discovery)?;
    if directory.kind != Some(EntryType::Dir)
        || device
            .os()
            .resolve(&directory.path, &requested[slash + 1..])
            .as_deref()
            != Some(fact.path.as_str())
    {
        return Err(denied());
    }
    Ok(())
}

// Repeated paths in separate sections are legal. Only a move onto its own
// frozen source is unsafe: the final unlink would erase the published target.
pub(super) fn same_path(a: &str, b: &str, os: DeviceOs) -> bool {
    match os {
        DeviceOs::Darwin | DeviceOs::Windows => a.to_lowercase() == b.to_lowercase(),
        _ => a == b,
    }
}

pub(super) fn frozen(args: &Args, file: &Map<String, Value>, os: DeviceOs) -> Option<Vec<String>> {
    let Args::Patch(actions) = args else {
        return Some(Vec::new());
    };
    let first = file.get("resolved_path")?.as_str()?;
    let n = targets(actions).count();
    if n == 1 && !file.contains_key("patch_paths") {
        return Some(vec![first.to_owned()]);
    }
    let list = file.get("patch_paths")?.as_array()?;
    if n < 2 || list.len() != n || list.first()?.as_str()? != first {
        return None;
    }
    let mut frozen: Vec<String> = Vec::new();
    for (value, (_, kind)) in list.iter().zip(targets(actions)) {
        let path = value.as_str()?;
        if os.absolute(path).as_deref() != Some(path) {
            return None;
        }
        if kind == Target::Destination && same_path(frozen.last()?, path, os) {
            return None;
        }
        frozen.push(path.to_owned());
    }
    Some(frozen)
}

mod execute;
pub(super) use execute::apply;

#[cfg(test)]
mod tests {
    use super::*;

    fn edit(file: &str, changes: &str) -> Result<String, matching::MatchError> {
        let input = format!("*** Begin Patch\n*** Update File: sample\n{changes}\n*** End Patch");
        let Patch::Update(hunks) = parse(&input).unwrap().remove(0).patch else {
            panic!()
        };
        update(file, &hunks)
    }

    // @scenario patch-replace-text@c97a9b2bbdd93db2
    #[test]
    fn literal_markers_and_whole_lines_only() {
        let file = "  前缀：原文，末尾。\r\nsecond\r\nlast";
        assert!(edit(file, "@@\n-原文\n+新文").is_err());
        assert_eq!(
            edit(file, "@@\n-  前缀：原文，末尾。\n+  前缀：新文，末尾。").unwrap(),
            "  前缀：新文，末尾。\r\nsecond\r\nlast\r\n"
        );
        for body in [
            "==\n-x\n+y",
            "*** Replace\nx\n*** With\ny",
            "*** With\ny",
            "@@\n@@\n-x\n+y",
        ] {
            let input = format!("*** Begin Patch\n*** Update File: f\n{body}\n*** End Patch");
            assert!(parse(&input).is_err());
        }
        assert_eq!(
            edit("x\n", "@@\n-x\n+*** Replace\n+*** With\n+==").unwrap(),
            "*** Replace\n*** With\n==\n"
        );
        assert_eq!(
            edit(
                "*** Replace\n*** With\n==\n",
                "@@\n *** Replace\n-*** With\n =="
            )
            .unwrap(),
            "*** Replace\n==\n"
        );
    }

    // @scenario patch-context-matching@c6d2f58667850e2e
    #[test]
    fn chunks_advance_over_context_and_do_not_wrap() {
        let src = "first\n  old\nsecond\n  old\n";
        assert_eq!(
            edit(src, "@@\n second\n@@\n-old\n+new").unwrap(),
            "first\n  old\nsecond\nnew\n"
        );
        assert_eq!(
            edit(src, "@@ second\n-old\n+new").unwrap(),
            "first\n  old\nsecond\nnew\n"
        );
        assert_eq!(
            edit(src, "-old\n+new").unwrap(),
            "first\nnew\nsecond\n  old\n"
        );
        assert_eq!(
            edit(src, "@@\n-old\n+new\n*** End of File").unwrap(),
            "first\n  old\nsecond\nnew\n"
        );
        assert_eq!(edit(src, "@@\n first").unwrap(), src);
        assert_eq!(edit(src, "-first\n+first").unwrap(), src);
        assert_eq!(
            edit(src, "-second\n+two\n@@\n-first\n+one")
                .unwrap_err()
                .chunk,
            2
        );
        assert_eq!(edit("a\n\nb\n", "@@\n a\n\n-b\n+B").unwrap(), "a\n\nB\n");
        assert_eq!(edit("a", "@@\n+b").unwrap(), "a\nb\n");
        assert_eq!(edit("a\n", "@@\n-a\n+b\n ").unwrap(), "b\n");
    }

    #[test]
    fn prefer_strictest_then_first_match_in_remaining_range() {
        assert_eq!(
            edit("ctx \nold\nctx\nold\n", "@@\n ctx\n-old\n+new").unwrap(),
            "ctx \nold\nctx\nnew\n"
        );
        assert_eq!(
            edit(" ctx\nold\nctx \nold\n", "@@\n ctx\n-old\n+new").unwrap(),
            " ctx\nold\nctx \nnew\n"
        );
        assert_eq!(
            edit(
                "  “header”  \r\n  old — value\r\n",
                "@@\n \"header\"\n-old - value\n+new"
            )
            .unwrap(),
            "  “header”  \r\nnew\r\n"
        );
        assert_eq!(edit("a\na\na\n", "@@\n-a\n-a\n+b").unwrap(), "b\na\n");
    }

    // @scenario patch-add-marker@ad22d4f64b3d57f0
    #[test]
    fn add_marker_is_local_to_the_first_line_of_each_file() {
        let input = "*** Begin Patch\r\n*** Add File: a\r\n@@\r\n+@@\r\n+\r\n*** Add File: b\r\n@@\r\n+hello\r\n*** End Patch";
        let mut stream = streaming_parser::StreamingPatchParser::default();
        for part in input.split_inclusive('@') {
            stream.push_delta(part).unwrap();
        }
        let hunks = stream.finish().unwrap();
        assert_eq!(hunks, parser::parse_patch(input).unwrap().hunks);
        assert!(matches!(&hunks[..], [Hunk::AddFile { contents: a, .. }, Hunk::AddFile { contents: b, .. }]
            if a == "@@\n\n" && b == "hello\n"));
    }

    #[test]
    fn add_marker_errors_explain_the_prefix_without_echoing_content() {
        for (body, line) in [
            ("@@\n@@\n+ok", 4),
            ("@@ private\n+ok", 3),
            ("+private\n@@", 4),
            ("+\n@@", 4),
            ("@@\nprivate", 4),
            (" @@", 3),
        ] {
            let input = format!("*** Begin Patch\n*** Add File: a\n{body}\n*** End Patch");
            let error = parse(&input).err().expect("invalid Add File line");
            assert_eq!(error.line, line);
            let message = error.to_string();
            assert!(message.contains("Add File") && message.contains("+@@"));
            assert!(!message.contains("private") && !message.contains("Move to"));
        }
    }

    // @scenario patch-hunk-diagnostics@3f704ac573528dc2
    #[test]
    fn errors_never_echo_patch_bodies() {
        let err = parse("*** Begin Patch\n*** Update File: f\n@@\nprivate\n*** End Patch")
            .err()
            .unwrap();
        assert_eq!(err.line, 4);
        assert!(!err.to_string().contains("private"));
        let err = edit("a\nb\n", "-a\n+A\n@@ private\n-b\n+B").unwrap_err();
        assert_eq!(err.chunk, 2);
        assert_eq!(err.reason, "Failed to find context");
        assert!(
            parse(
                "*** Begin Patch\n*** Environment ID: other\n*** Add File: a\n+new\n*** End Patch"
            )
            .is_err()
        );
    }

    #[test]
    fn move_needs_an_update_body_not_a_trailing_directive() {
        for body in ["*** Move to: b", "@@\n-a\n+b\n*** Move to: b"] {
            let input = format!("*** Begin Patch\n*** Update File: a\n{body}\n*** End Patch");
            assert!(parse(&input).is_err());
        }
        let actions =
            parse("*** Begin Patch\n*** Update File: a\n*** Move to: b\n@@\n keep\n*** End Patch")
                .unwrap();
        assert_eq!(actions[0].destination.as_deref(), Some("b"));
    }
}
