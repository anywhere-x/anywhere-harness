//! The file change a writing tool declares when its write succeeds (TL-16).
//!
//! The patch goes only into the `file_change` declaration on `tool.ended`, never
//! into the result text the model sees. Budgets keep a whole-file diff from
//! being computed for oversized inputs: the declaration then carries `null`
//! counts, an empty patch and `patch_truncated = true`.

use serde_json::{Map, Value, json};
use tokio::{sync::Semaphore, task::spawn_blocking};

static DIFF_SLOTS: Semaphore = Semaphore::const_new(4);

/// UTF-8 cap for the patch. Beyond it the patch is truncated; the line counts
/// still describe the whole diff.
pub(super) const PATCH_LIMIT: usize = 256 * 1024;
/// Per-side cap for the diff. Exceeding either side skips the diff entirely so
/// a whole file is not pulled into memory and run in quadratic time.
pub(super) const DIFF_MAX_BYTES: usize = 1024 * 1024;
pub(super) const DIFF_MAX_LINES: usize = 20000;

/// Context lines around each hunk in the unified patch.
const CONTEXT: usize = 3;

const EQUAL: u8 = 0;
const DELETE: u8 = 1;
const INSERT: u8 = 2;
/// An adjacent delete+insert run, as difflib collapses it into `replace`.
const REPLACE: u8 = 3;

/// Content with NUL or invalid UTF-8 is not text: no reliable original exists,
/// so no file change may be declared for it.
pub(super) fn text(bytes: &[u8]) -> Option<&str> {
    if bytes.contains(&0) {
        return None;
    }
    std::str::from_utf8(bytes).ok()
}

/// More than 1 MiB of UTF-8, or more than 20000 lines. Exactly at the limit
/// still computes.
pub(super) fn exceeds_budget(content: &str) -> bool {
    content.len() > DIFF_MAX_BYTES || content.split_inclusive('\n').count() > DIFF_MAX_LINES
}

/// The state of the target's previous content, read before the write.
#[derive(Debug)]
pub(super) enum Prior {
    /// The target did not exist before the write.
    Missing,
    /// The previous text was read.
    Text(String),
    /// The previous content is not text; no reliable original.
    Binary,
    /// Reading the previous content failed (a missing target is not a failure).
    Unreadable,
    /// The device declared a size over the diff budget and the body was not read.
    Oversized,
}

impl Prior {
    /// The original text, when a diff can name it. `Oversized` keeps the
    /// `modified` change without reading a body into memory.
    pub(super) fn before(&self) -> Option<&str> {
        match self {
            Self::Text(content) => Some(content),
            _ => None,
        }
    }

    pub(super) fn skip_diff(&self) -> bool {
        matches!(self, Self::Oversized)
    }
}

/// The largest new content a writer keeps in memory for a diff. A chunked
/// copy holds one chunk at a time and keeps the whole only up to this size;
/// beyond it the change is declared without counts and patch, exactly as a
/// one-shot write of the same size would be (DV-36).
pub(super) const KEEP_FOR_DIFF_BYTES: usize = DIFF_MAX_BYTES;

/// Declare a change whose new content was not kept (it exceeded
/// `KEEP_FOR_DIFF_BYTES`): `change` is still declared, counts and patch are
/// not computed.
pub(super) async fn calculate_unkept(path: &str, device_id: &str, prior: Prior) -> Option<Map<String, Value>> {
    if matches!(prior, Prior::Binary | Prior::Unreadable) {
        return None;
    }
    let slot = DIFF_SLOTS.acquire().await.expect("diff semaphore stays open");
    let path = path.to_owned();
    let device_id = device_id.to_owned();
    spawn_blocking(move || {
        let _slot = slot;
        let (added, removed, patch, truncated) = (Value::Null, Value::Null, String::new(), true);
        let change = match prior {
            Prior::Missing => "created",
            _ => "modified",
        };
        let mut declaration = Map::from_iter([
            ("path".into(), json!(path)),
            ("change".into(), json!(change)),
            ("added".into(), added),
            ("removed".into(), removed),
            ("patch".into(), json!(patch)),
            ("patch_truncated".into(), json!(truncated)),
        ]);
        declaration.insert("device_id".into(), json!(device_id));
        Some(declaration)
    })
    .await
    .expect("file diff worker completed")
}

/// Build the `file_change` declaration. `prior` names the state of the target's
/// previous content: `Missing` marks a creation, everything else a modification.
pub(super) async fn calculate(
    path: &str,
    device_id: &str,
    prior: Prior,
    after: Vec<u8>,
) -> Option<Map<String, Value>> {
    if matches!(prior, Prior::Binary | Prior::Unreadable) {
        return None;
    }
    let slot = DIFF_SLOTS.acquire().await.expect("diff semaphore stays open");
    let path = path.to_owned();
    let device_id = device_id.to_owned();
    spawn_blocking(move || {
        // The slot stays occupied even if the Run stops waiting for the diff.
        let _slot = slot;
        let after = text(&after)?;
        Some(build_file_change(&path, Some(&device_id), &prior, after))
    })
    .await
    .expect("file diff worker completed")
}

fn build_file_change(
    path: &str,
    device_id: Option<&str>,
    prior: &Prior,
    after: &str,
) -> Map<String, Value> {
    let change = match prior {
        Prior::Missing => "created",
        _ => "modified",
    };
    let uncalculated =
        prior.skip_diff() || prior.before().is_some_and(exceeds_budget) || exceeds_budget(after);
    let (added, removed, patch, truncated) = if uncalculated {
        (Value::Null, Value::Null, String::new(), true)
    } else {
        let old_lines: Vec<&str> = prior.before().unwrap_or("").split_inclusive('\n').collect();
        let new_lines: Vec<&str> = after.split_inclusive('\n').collect();
        let script = diff_script(&old_lines, &new_lines);
        let added = script.iter().filter(|op| **op == INSERT).count();
        let removed = script.iter().filter(|op| **op == DELETE).count();
        let patch = unified_patch(&old_lines, &new_lines, &script);
        let raw = patch.as_bytes();
        if raw.len() > PATCH_LIMIT {
            (
                json!(added),
                json!(removed),
                truncate_utf8(raw, PATCH_LIMIT),
                true,
            )
        } else {
            (json!(added), json!(removed), patch, false)
        }
    };
    let mut declaration = Map::from_iter([
        ("path".into(), json!(path)),
        ("change".into(), json!(change)),
        ("added".into(), added),
        ("removed".into(), removed),
        ("patch".into(), json!(patch)),
        ("patch_truncated".into(), json!(truncated)),
    ]);
    if let Some(device_id) = device_id {
        declaration.insert("device_id".into(), json!(device_id));
    }
    declaration
}

fn truncate_utf8(raw: &[u8], limit: usize) -> String {
    let mut end = raw.len().min(limit);
    while end > 0 && std::str::from_utf8(&raw[..end]).is_err() {
        end -= 1;
    }
    String::from_utf8_lossy(&raw[..end]).into_owned()
}

/// The minimal edit script between two line lists: a run of EQUAL, DELETE and
/// INSERT codes. Myers' linear-space middle-snake search, driven by an explicit
/// work stack so a deep history cannot exhaust the thread stack.
fn diff_script(old: &[&str], new: &[&str]) -> Vec<u8> {
    enum Work {
        Region(usize, usize, usize, usize),
        Equals(usize),
    }
    let mut script = Vec::with_capacity(old.len() + new.len());
    let mut pending = vec![Work::Region(0, old.len(), 0, new.len())];
    while let Some(work) = pending.pop() {
        match work {
            Work::Equals(count) => script.resize(script.len() + count, EQUAL),
            Work::Region(mut a0, mut a1, mut b0, mut b1) => {
                // Remove matching boundaries from the region before splitting.
                // An empty middle snake at a boundary must not requeue the
                // original region with its unchanged suffix or prefix.
                while a0 < a1 && b0 < b1 && old[a0] == new[b0] {
                    script.push(EQUAL);
                    a0 += 1;
                    b0 += 1;
                }
                let mut suffix = 0;
                while a0 < a1 && b0 < b1 && old[a1 - 1] == new[b1 - 1] {
                    a1 -= 1;
                    b1 -= 1;
                    suffix += 1;
                }
                if suffix > 0 {
                    pending.push(Work::Equals(suffix));
                }
                let a = &old[a0..a1];
                let b = &new[b0..b1];
                if a.is_empty() {
                    script.resize(script.len() + b.len(), INSERT);
                    continue;
                }
                if b.is_empty() {
                    script.resize(script.len() + a.len(), DELETE);
                    continue;
                }
                let (x, y, u, v, distance) = middle_snake(a, b);
                if distance > 1 {
                    debug_assert!((x, y) != (a.len(), b.len()) && (u, v) != (0, 0));
                    pending.push(Work::Region(a0 + u, a1, b0 + v, b1));
                    pending.push(Work::Equals(u - x));
                    pending.push(Work::Region(a0, a0 + x, b0, b0 + y));
                } else {
                    // At most one edit: a shared prefix, the single edit, and a
                    // matching remainder.
                    let mut shared = 0;
                    while shared < a.len() && shared < b.len() && a[shared] == b[shared] {
                        shared += 1;
                    }
                    script.resize(script.len() + shared, EQUAL);
                    let rest = a.len().max(b.len()) - shared - usize::from(a.len() != b.len());
                    if a.len() > b.len() {
                        script.push(DELETE);
                        script.resize(script.len() + rest, EQUAL);
                    } else if b.len() > a.len() {
                        script.push(INSERT);
                        script.resize(script.len() + rest, EQUAL);
                    }
                }
            }
        }
    }
    script
}

type Snake = (usize, usize, usize, usize, usize);

/// Myers' middle snake between two non-empty line slices: the equal run
/// `(x, y)..(u, v)` on the shortest edit path, with the path length.
fn middle_snake(a: &[&str], b: &[&str]) -> Snake {
    let n = a.len() as isize;
    let m = b.len() as isize;
    let max_d = (n + m + 1) / 2;
    let offset = n + m;
    let mut forward = vec![0isize; (2 * (n + m) + 1) as usize];
    let mut backward = vec![0isize; (2 * (n + m) + 1) as usize];
    let read = |table: &[isize], index: isize| table[(index + offset) as usize];
    let odd = (n - m) % 2 != 0;
    for d in 0..=max_d {
        let range = (-d..=d).step_by(2);
        for k in range.clone() {
            let previous = read(&forward, k - 1);
            let following = read(&forward, k + 1);
            let mut x = if k == -d || (k != d && previous < following) {
                following
            } else {
                previous + 1
            };
            let mut y = x - k;
            let (head_x, head_y) = (x, y);
            while x < n && y < m && a[x as usize] == b[y as usize] {
                x += 1;
                y += 1;
            }
            forward[(k + offset) as usize] = x;
            if odd && (n - m - k).abs() <= d - 1 && x + read(&backward, n - m - k) >= n {
                return (
                    head_x as usize,
                    head_y as usize,
                    x as usize,
                    y as usize,
                    (2 * d - 1) as usize,
                );
            }
        }
        for k in range {
            let previous = read(&backward, k - 1);
            let following = read(&backward, k + 1);
            let mut x = if k == -d || (k != d && previous < following) {
                following
            } else {
                previous + 1
            };
            let mut y = x - k;
            let (head_x, head_y) = (x, y);
            while x < n && y < m && a[(n - 1 - x) as usize] == b[(m - 1 - y) as usize] {
                x += 1;
                y += 1;
            }
            backward[(k + offset) as usize] = x;
            if !odd && (n - m - k).abs() <= d && x + read(&forward, n - m - k) >= n {
                return (
                    (n - x) as usize,
                    (m - y) as usize,
                    (n - head_x) as usize,
                    (m - head_y) as usize,
                    (2 * d) as usize,
                );
            }
        }
    }
    unreachable!("the forward and backward edit paths meet within the search bound")
}

/// A unified patch with three lines of context: `@@` hunk headers only, no
/// `---` / `+++` file headers.
fn unified_patch(old: &[&str], new: &[&str], script: &[u8]) -> String {
    let mut patch = String::new();
    for group in grouped_opcodes(script, CONTEXT) {
        let first = group.first().expect("a group holds an opcode");
        let last = group.last().expect("a group holds an opcode");
        patch.push_str(&format!(
            "@@ -{} +{} @@\n",
            format_range(first.1, last.2),
            format_range(first.3, last.4)
        ));
        for (tag, i1, i2, j1, j2) in group {
            match tag {
                EQUAL => {
                    for line in &old[i1..i2] {
                        push_line(&mut patch, ' ', line);
                    }
                }
                DELETE => {
                    for line in &old[i1..i2] {
                        push_line(&mut patch, '-', line);
                    }
                }
                INSERT => {
                    for line in &new[j1..j2] {
                        push_line(&mut patch, '+', line);
                    }
                }
                REPLACE => {
                    for line in &old[i1..i2] {
                        push_line(&mut patch, '-', line);
                    }
                    for line in &new[j1..j2] {
                        push_line(&mut patch, '+', line);
                    }
                }
                _ => unreachable!("the opcode table is closed"),
            }
        }
    }
    patch
}

fn push_line(patch: &mut String, marker: char, line: &str) {
    patch.push(marker);
    patch.push_str(line);
    if !line.ends_with('\n') {
        patch.push('\n');
    }
}

fn format_range(start: usize, stop: usize) -> String {
    let length = stop.saturating_sub(start);
    if length == 1 {
        return format!("{}", start + 1);
    }
    if length == 0 {
        return format!("{start},0");
    }
    format!("{},{}", start + 1, length)
}

/// `(tag, i1, i2, j1, j2)` over the old and new line indexes, grouped the way
/// `difflib.get_grouped_opcodes` groups them: change clusters separated by more
/// than `2 * context` equal lines become separate hunks, and the leading and
/// trailing context of the whole diff is capped.
fn grouped_opcodes(script: &[u8], context: usize) -> Vec<Vec<(u8, usize, usize, usize, usize)>> {
    let mut opcodes: Vec<(u8, usize, usize, usize, usize)> = Vec::new();
    let (mut old_at, mut new_at, mut at) = (0, 0, 0);
    while at < script.len() {
        match script[at] {
            EQUAL => {
                let (i1, j1) = (old_at, new_at);
                while at < script.len() && script[at] == EQUAL {
                    old_at += 1;
                    new_at += 1;
                    at += 1;
                }
                opcodes.push((EQUAL, i1, old_at, j1, new_at));
            }
            _ => {
                let (i1, j1) = (old_at, new_at);
                let (mut deletes, mut inserts) = (0, 0);
                while at < script.len() && script[at] != EQUAL {
                    if script[at] == DELETE {
                        deletes += 1;
                        old_at += 1;
                    } else {
                        inserts += 1;
                        new_at += 1;
                    }
                    at += 1;
                }
                let tag = if deletes > 0 && inserts > 0 {
                    REPLACE
                } else if deletes > 0 {
                    DELETE
                } else {
                    INSERT
                };
                opcodes.push((tag, i1, i1 + deletes, j1, j1 + inserts));
            }
        }
    }
    if let Some(head) = opcodes.first_mut() {
        if head.0 == EQUAL {
            head.1 = head.1.max(head.2.saturating_sub(context));
            head.3 = head.3.max(head.4.saturating_sub(context));
        }
    }
    if let Some(tail) = opcodes.last_mut() {
        if tail.0 == EQUAL {
            tail.2 = tail.2.min(tail.1 + context);
            tail.4 = tail.4.min(tail.3 + context);
        }
    }
    let mut groups: Vec<Vec<(u8, usize, usize, usize, usize)>> = Vec::new();
    let mut current: Vec<(u8, usize, usize, usize, usize)> = Vec::new();
    for opcode @ (tag, i1, i2, j1, j2) in opcodes.iter().copied() {
        if tag == EQUAL && i2 - i1 > 2 * context {
            if !current.is_empty() {
                current.push((
                    EQUAL,
                    i1,
                    (i1 + context).min(i2),
                    j1,
                    (j1 + context).min(j2),
                ));
                groups.push(std::mem::take(&mut current));
            }
            current.push((
                EQUAL,
                i2.saturating_sub(context),
                i2,
                j2.saturating_sub(context),
                j2,
            ));
        } else {
            current.push(opcode);
        }
    }
    if !(current.is_empty() || (current.len() == 1 && current[0].0 == EQUAL)) {
        groups.push(current);
    }
    groups
}

#[cfg(test)]
mod tests {
    use super::*;

    fn declare(prior: Prior, after: &str) -> Map<String, Value> {
        build_file_change("/f", None, &prior, after)
    }

    fn counts(declaration: &Map<String, Value>) -> (Value, Value, String, bool) {
        (
            declaration["added"].clone(),
            declaration["removed"].clone(),
            declaration["patch"].as_str().unwrap().to_owned(),
            declaration["patch_truncated"].as_bool().unwrap(),
        )
    }

    #[test]
    fn created_file_lists_every_line() {
        let declaration = declare(Prior::Missing, "alpha\nbeta\n");
        assert_eq!(declaration["change"], json!("created"));
        assert_eq!(
            counts(&declaration),
            (
                json!(2),
                json!(0),
                "@@ -0,0 +1,2 @@\n+alpha\n+beta\n".into(),
                false
            )
        );
    }

    #[test]
    fn single_edit_keeps_three_context_lines() {
        let rows: Vec<String> = (1..=8).map(|index| format!("row-{index:02}\n")).collect();
        let before: String = rows.concat();
        let after = before.replace("row-05\n", "row-05-new\n");
        let declaration = declare(Prior::Text(before), &after);
        assert_eq!(declaration["change"], json!("modified"));
        assert_eq!(
            counts(&declaration),
            (
                json!(1),
                json!(1),
                "@@ -2,7 +2,7 @@\n row-02\n row-03\n row-04\n-row-05\n+row-05-new\n row-06\n row-07\n row-08\n"
                    .into(),
                false
            )
        );
    }

    #[test]
    fn distant_changes_split_into_hunks() {
        let before: String = (b'a'..=b'l').map(|c| format!("{}\n", c as char)).collect();
        let after = before.replace("b\n", "X\n").replace("k\n", "Y\n");
        let (added, removed, patch, _) = counts(&declare(Prior::Text(before), &after));
        assert_eq!((added, removed), (json!(2), json!(2)));
        assert_eq!(patch.matches("@@ -").count(), 2, "{patch}");
        assert_eq!(
            patch,
            "@@ -1,5 +1,5 @@\n a\n-b\n+X\n c\n d\n e\n@@ -8,5 +8,5 @@\n h\n i\n j\n-k\n+Y\n l\n"
        );
    }

    #[test]
    fn near_changes_share_one_hunk() {
        let before = "a\nb\nc\nd\ne\nf\ng\nh\n";
        let after = "a\nX\nc\nd\ne\nf\ng\nY\n";
        let (_, _, patch, _) = counts(&declare(Prior::Text(before.into()), after));
        assert_eq!(
            patch,
            "@@ -1,8 +1,8 @@\n a\n-b\n+X\n c\n d\n e\n f\n g\n-h\n+Y\n"
        );
    }

    #[test]
    fn oversized_patch_truncates_but_counts_stay_complete() {
        let after: String = (0..8000).map(|_| format!("{}\n", "x".repeat(40))).collect();
        let (added, removed, patch, truncated) = counts(&declare(Prior::Missing, &after));
        assert_eq!((added, removed), (json!(8000), json!(0)));
        assert!(truncated);
        assert!(patch.len() <= PATCH_LIMIT);
        assert!(patch.starts_with("@@"));
    }

    #[test]
    fn over_budget_skips_the_diff_without_reading_the_body() {
        let lines = "a\n".repeat(DIFF_MAX_LINES + 1);
        let declaration = declare(Prior::Text(lines), "z\n");
        assert_eq!(declaration["change"], json!("modified"));
        assert_eq!(
            counts(&declaration),
            (Value::Null, Value::Null, String::new(), true)
        );
        let over_bytes = "x".repeat(DIFF_MAX_BYTES + 1);
        assert_eq!(
            counts(&declare(Prior::Missing, &over_bytes)),
            (Value::Null, Value::Null, String::new(), true)
        );
        // The not-read oversize case stays a modification, not a creation.
        let oversized = declare(Prior::Oversized, "z\n");
        assert_eq!(oversized["change"], json!("modified"));
        assert_eq!(
            counts(&oversized),
            (Value::Null, Value::Null, String::new(), true)
        );
    }

    #[test]
    fn no_trailing_newline_still_emits_lines() {
        let (added, removed, patch, _) =
            counts(&declare(Prior::Text("one\ntwo".into()), "one\nTWO"));
        assert_eq!((added, removed), (json!(1), json!(1)));
        assert!(patch.contains("-two\n"));
        assert!(patch.contains("+TWO\n"));
    }

    #[test]
    fn a_full_rewrite_counts_every_line() {
        let (added, removed, patch, _) =
            counts(&declare(Prior::Text("a\nb\nc\n".into()), "x\ny\nz\nw\n"));
        assert_eq!((added, removed), (json!(4), json!(3)));
        assert_eq!(patch, "@@ -1,3 +1,4 @@\n-a\n-b\n-c\n+x\n+y\n+z\n+w\n");
    }
}
