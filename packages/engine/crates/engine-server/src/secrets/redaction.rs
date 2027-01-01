//! Output redaction for declared secrets (CF-29).
//!
//! A value the product declared encrypted (`$enc`, sealed as `$secret`) is ciphertext in
//! every durable fact and API response (CF-07, CF-17). But the Agent runs commands with
//! those values in its environment, and a command can `echo` them straight back; a file
//! the command wrote (a process log, a `.env`) can be read back with `Read`. This module
//! removes the plaintext of every declared secret from tool output before it reaches the
//! model, the user, or any durable projection.
//!
//! The approach is deterministic enumeration, not guessing: for each declared secret we
//! register the exact forms it can take in output (raw, per-line, JSON-escaped, URL
//! query/path escaped) and replace them longest-first. Nothing is matched by "looks like
//! a credential"; only values the product actually declared are removed, so ordinary text
//! is never touched (zero false positives). This mirrors the credential redactor already
//! used for subagent observation, restricted to declared values only.

use std::collections::BTreeSet;
use std::sync::Arc;

use serde_json::{Map, Value};
use zeroize::Zeroizing;

mod arguments;
mod structured;

/// The replacement shown in place of a declared secret.
pub(crate) const MARK: &str = "[redacted]";

/// Bound undecided argument bytes independently of the public preview cap.
pub(crate) const MAX_DOCUMENT_HOLD_BYTES: usize = 64 * 1024;

/// A longest-first replacer for the declared secret values of one effective configuration.
/// Built once per redaction scope; holds the opened plaintext only for its own lifetime and
/// zeroizes it on drop. With nothing declared every method is a no-op fast path.
#[derive(Clone)]
pub(crate) struct OutputRedactor {
    /// Every enumerated form, longest first so a prefix secret never tears a longer one.
    /// The forms, not the raw values, decide cut edges: an escaped copy of a declared value
    /// is just as much the secret, so a cut must never land inside one.
    forms: Vec<String>,
    /// A declared `$secret` envelope could not be opened. The plaintext is unknown, so no
    /// output can be proven safe: every surface is masked (fail closed) rather than passed.
    blocked: bool,
}

impl OutputRedactor {
    /// Collect every `$secret` envelope in the configuration tree, open it, and build the
    /// replacer. If any declared envelope cannot be opened the replacer is *blocked*: its
    /// plaintext is unknown, so callers must fail closed (mask everything / refuse delivery)
    /// rather than pass text that might contain it. Literal (unsealed) configuration values
    /// are ordinary text and are never collected.
    pub(crate) fn from_config(
        config: &Map<String, Value>,
        open: &dyn Fn(&Value) -> Option<Zeroizing<String>>,
    ) -> Self {
        let mut secrets = Vec::new();
        let mut blocked = false;
        for value in config.values() {
            collect(value, open, &mut secrets, &mut blocked);
        }
        let mut redactor = Self::from_values(secrets);
        redactor.blocked = blocked;
        redactor
    }

    /// CF-30: the model-output replacer. Every declared `$secret` of the configuration
    /// (including envelopes inside the term list itself) is collected exactly as
    /// `from_config` does, then the non-empty *literal strings* of `config[field]` are
    /// appended as additional match values. Only the model-output surfaces use this;
    /// tool results and executed tool arguments keep the CF-29 replacer. An unopenable
    /// declared envelope still blocks (fail closed); a null/absent list adds nothing.
    pub(crate) fn from_config_with_terms(
        config: &Map<String, Value>,
        open: &dyn Fn(&Value) -> Option<Zeroizing<String>>,
        field: &str,
    ) -> Self {
        let (mut secrets, blocked) = secret_values(config, open);
        if let Some(terms) = config.get(field).and_then(Value::as_array) {
            for term in terms {
                if let Some(literal) = term.as_str()
                    && !literal.is_empty()
                {
                    secrets.push(Zeroizing::new(literal.to_owned()));
                }
            }
        }
        let mut redactor = Self::from_values(secrets);
        redactor.blocked = blocked;
        redactor
    }

    /// Build from already-opened secret values. Empty values are dropped: an empty string
    /// would match everywhere and replace the whole output (the防误伤 floor).
    pub(crate) fn from_values(secrets: Vec<Zeroizing<String>>) -> Self {
        let mut forms: BTreeSet<String> = BTreeSet::new();
        for secret in secrets {
            if secret.is_empty() {
                continue;
            }
            for form in variants(&secret) {
                if !form.is_empty() {
                    forms.insert(form);
                }
            }
        }
        let mut forms: Vec<String> = forms.into_iter().collect();
        forms.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        Self { forms, blocked: false }
    }

    /// Whether anything is declared. The zero-overhead fast path: with no declared secret
    /// the caller passes text through untouched. A blocked replacer is never empty: it
    /// masks every non-empty text.
    pub(crate) fn is_empty(&self) -> bool {
        self.forms.is_empty() && !self.blocked
    }

    /// A replacer that masks every non-empty text. For a caller that could not
    /// read or resolve the configuration a mask is built from: nothing can be
    /// proven undeclared, so no model output is shown (fail closed).
    #[cfg(test)]
    pub(crate) fn blocked() -> Self {
        Self { forms: Vec::new(), blocked: true }
    }

    /// Whether a declared `$secret` envelope could not be opened: no output can
    /// be proven safe, so callers fail closed. A deployment that cannot open
    /// secrets at all (no master keyring) clears this via `clear_blocked`:
    /// such envelopes are foreign, not declared secrets (CF-17 refuses them
    /// at the write boundary).
    pub(crate) fn is_blocked(&self) -> bool {
        self.blocked
    }

    /// Clear the fail-closed flag for a deployment that cannot open secrets.
    pub(crate) fn clear_blocked(&mut self) {
        self.blocked = false;
    }

    /// Longest enumerated form, in bytes. A stream holds back this many bytes minus one so a
    /// secret straddling a fragment boundary is never emitted in half.
    pub(crate) fn max_len(&self) -> usize {
        self.forms.first().map(String::len).unwrap_or(0)
    }

    /// The length of the longest proper prefix of any enumerated form that `bytes` ends
    /// with: the smallest tail a stream must hold back, because only that tail can still
    /// complete into a declared form as the next fragment arrives. Zero says every byte is
    /// safe to emit now. A stronger form inside the tail is caught by `cut_back`, so this
    /// never has to be the longest-form window.
    pub(crate) fn trailing_prefix_len(&self, bytes: &[u8]) -> usize {
        let Some(longest) = self.forms.first().map(String::len) else {
            return 0;
        };
        let max_k = longest.saturating_sub(1).min(bytes.len());
        for k in (1..=max_k).rev() {
            let tail = &bytes[bytes.len() - k..];
            if self
                .forms
                .iter()
                .any(|form| form.len() > k && &form.as_bytes()[..k] == tail)
            {
                return k;
            }
        }
        0
    }

    fn safe_cut(&self, text: &str) -> usize {
        let hold = self.trailing_prefix_len(text.as_bytes());
        self.cut_back(text.as_bytes(), text.floor_char_boundary(text.len() - hold))
    }

    /// Replace every declared form in `text` with the mark, longest first. A blocked replacer
    /// (an unopenable declared secret) masks the whole text. Structured JSON/JSONL output is
    /// redacted at the decoded-token level so escaping cannot hide a value (see `structured`).
    pub(crate) fn text(&self, text: &str) -> String {
        if self.blocked {
            return if text.is_empty() { String::new() } else { MARK.to_owned() };
        }
        if self.forms.is_empty() {
            return text.to_owned();
        }
        structured::text(text, &|s| self.literal_mask(s))
    }

    /// Longest-first literal replacement of every enumerated form (no JSON awareness).
    fn literal_mask(&self, text: &str) -> String {
        let mut safe = Zeroizing::new(text.to_owned());
        for form in &self.forms {
            if safe.contains(form.as_str()) {
                *safe = safe.replace(form.as_str(), MARK);
            }
        }
        safe.to_string()
    }

    /// Back a byte cut off so no declared secret straddles it: the largest cut `<= cut` that
    /// is not inside any secret occurrence. Used for the head of a bounded log preview, where
    /// the bytes after the cut are available as look-ahead. The result is backed up to a UTF-8
    /// character boundary so the preview never splits a character.
    pub(crate) fn cut_back(&self, bytes: &[u8], cut: usize) -> usize {
        let mut cut = self.retreat(bytes, cut.min(bytes.len()));
        while cut > 0 && !is_char_boundary(bytes, cut) {
            cut -= 1;
        }
        cut
    }

    /// Advance a byte offset past any declared secret that straddles it: the smallest offset
    /// `>= offset` that is not inside any secret occurrence. Used for the tail of a bounded log
    /// preview, where the bytes before the offset are look-behind. Advanced to a UTF-8 boundary.
    #[cfg(test)]
    pub(crate) fn cut_forward(&self, bytes: &[u8], offset: usize) -> usize {
        let mut offset = self.advance(bytes, offset.min(bytes.len()));
        while offset < bytes.len() && !is_char_boundary(bytes, offset) {
            offset += 1;
        }
        offset
    }

    fn retreat(&self, bytes: &[u8], mut cut: usize) -> usize {
        // Every enumerated form, not only the raw value: an escaped copy of a declared
        // value (JSON, percent or JS encoding) must not be torn either. Moving the cut
        // left can put it inside an occurrence already passed, so repeat until stable.
        loop {
            let before = cut;
            for form in &self.forms {
                let pattern = form.as_bytes();
                if pattern.is_empty() || pattern.len() > bytes.len() {
                    continue;
                }
                let lo = cut.saturating_sub(pattern.len());
                let hi = (cut + pattern.len()).min(bytes.len());
                if hi <= lo {
                    continue;
                }
                for (offset, found) in bytes[lo..hi].windows(pattern.len()).enumerate() {
                    if found == pattern {
                        let start = lo + offset;
                        if start < cut && start + pattern.len() > cut {
                            cut = start;
                        }
                    }
                }
            }
            if cut == before {
                return cut;
            }
        }
    }

    #[cfg(test)]
    fn advance(&self, bytes: &[u8], mut offset: usize) -> usize {
        loop {
            let before = offset;
            for form in &self.forms {
                let pattern = form.as_bytes();
                if pattern.is_empty() || pattern.len() > bytes.len() {
                    continue;
                }
                let lo = offset.saturating_sub(pattern.len());
                let hi = (offset + pattern.len()).min(bytes.len());
                if hi <= lo {
                    continue;
                }
                for (idx, found) in bytes[lo..hi].windows(pattern.len()).enumerate() {
                    if found == pattern {
                        let start = lo + idx;
                        if start < offset && start + pattern.len() > offset {
                            offset = (start + pattern.len()).min(bytes.len());
                        }
                    }
                }
            }
            if offset == before {
                return offset;
            }
        }
    }

    /// The byte ranges of `text` that must be masked, sorted and non-overlapping. Covers every
    /// complete form occurrence plus, at an *open* edge, a partial form that could be the start
    /// (right edge) or the tail (left edge) of a secret continuing beyond the window. A partial
    /// at a *closed* edge is ordinary text and is left alone. Callers render these ranges with
    /// the mark; `text_window` is the convenience that does so.
    pub(crate) fn masked_ranges(&self, text: &str, left_open: bool, right_open: bool) -> Vec<std::ops::Range<usize>> {
        let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
        if self.blocked {
            if !text.is_empty() {
                ranges.push(0..text.len());
            }
            return ranges;
        }
        let bytes = text.as_bytes();
        for form in &self.forms {
            let pattern = form.as_bytes();
            if pattern.is_empty() {
                continue;
            }
            // Complete occurrences anywhere in the window.
            if pattern.len() <= bytes.len() {
                for (at, found) in bytes.windows(pattern.len()).enumerate() {
                    if found == pattern {
                        ranges.push(at..at + pattern.len());
                    }
                }
            }
            // Right-open edge: a trailing proper prefix of a form may continue past the window.
            if right_open {
                let max_k = pattern.len().saturating_sub(1).min(bytes.len());
                for k in (1..=max_k).rev() {
                    if &bytes[bytes.len() - k..] == &pattern[..k] {
                        ranges.push(bytes.len() - k..bytes.len());
                        break;
                    }
                }
            }
            // Left-open edge: a leading proper suffix of a form may have begun before the window.
            if left_open {
                let max_k = pattern.len().saturating_sub(1).min(bytes.len());
                for k in (1..=max_k).rev() {
                    if &bytes[..k] == &pattern[pattern.len() - k..] {
                        ranges.push(0..k);
                        break;
                    }
                }
            }
        }
        merge_ranges(ranges)
    }

    /// Redact a window of text whose edges may cut through a secret. `left_open`/`right_open`
    /// mark edges where the surrounding bytes are unavailable, so a partial secret at that edge
    /// is masked conservatively; a closed edge is a true text boundary and is left alone.
    #[cfg(test)]
    pub(crate) fn text_window(&self, text: &str, left_open: bool, right_open: bool) -> String {
        let ranges = self.masked_ranges(text, left_open, right_open);
        if ranges.is_empty() {
            return text.to_owned();
        }
        let mut out = String::with_capacity(text.len());
        let mut cursor = 0;
        for range in ranges {
            out.push_str(&text[cursor..range.start]);
            out.push_str(MARK);
            cursor = range.end;
        }
        out.push_str(&text[cursor..]);
        out
    }

    /// The longest prefix of `text` that is safe to emit on a stream: it contains no complete
    /// secret and no trailing partial that could become one. With `left_open`, a leading partial
    /// (a secret that began before this window) is held back too. The returned cut is on a UTF-8
    /// boundary; the caller emits `[..cut]` and holds the rest for the next fragment.
    #[cfg(test)]
    pub(crate) fn safe_prefix_window(&self, text: &str, left_open: bool) -> usize {
        if self.blocked {
            return 0;
        }
        if self.forms.is_empty() {
            return text.len();
        }
        let bytes = text.as_bytes();
        let mut cut = bytes.len();
        // No complete secret may be emitted: back up before the earliest one.
        for form in &self.forms {
            let pattern = form.as_bytes();
            if pattern.len() <= bytes.len() {
                if let Some(at) = bytes.windows(pattern.len()).position(|w| w == pattern) {
                    cut = cut.min(at);
                }
            }
        }
        // Hold back a trailing proper prefix of any form (it may complete next fragment).
        for form in &self.forms {
            let pattern = form.as_bytes();
            let max_k = pattern.len().saturating_sub(1).min(cut);
            for k in (1..=max_k).rev() {
                if &bytes[cut - k..cut] == &pattern[..k] {
                    cut = cut.min(cut - k);
                    break;
                }
            }
        }
        // A leading partial (left-open) is not safe to emit either.
        if left_open {
            for form in &self.forms {
                let pattern = form.as_bytes();
                let max_k = pattern.len().saturating_sub(1).min(bytes.len());
                for k in (1..=max_k).rev() {
                    if &bytes[..k] == &pattern[pattern.len() - k..] {
                        cut = 0;
                        break;
                    }
                }
                if cut == 0 {
                    break;
                }
            }
        }
        while cut > 0 && !is_char_boundary(bytes, cut) {
            cut -= 1;
        }
        cut
    }
}

/// Sort and merge overlapping/adjacent byte ranges into a non-overlapping ordered set.
fn merge_ranges(mut ranges: Vec<std::ops::Range<usize>>) -> Vec<std::ops::Range<usize>> {
    if ranges.is_empty() {
        return ranges;
    }
    ranges.sort_by_key(|r| (r.start, r.end));
    let mut merged: Vec<std::ops::Range<usize>> = Vec::new();
    for range in ranges {
        match merged.last_mut() {
            Some(last) if range.start <= last.end => last.end = last.end.max(range.end),
            _ => merged.push(range),
        }
    }
    merged
}

fn is_char_boundary(bytes: &[u8], at: usize) -> bool {
    at == bytes.len() || (bytes[at] & 0xC0) != 0x80
}

/// Incremental redaction for a growing text stream (live command output or model-output
/// display). Each fragment is appended to the accumulated text; everything up to a safe cut
/// is redacted and emitted, while only a real tail — the part that could still become a
/// declared form — is held back, so a secret straddling a fragment boundary is never emitted
/// in half and no other byte waits for a window it cannot need. The caller concatenates the
/// emitted pieces; their sum equals redacting the whole stream once it is complete.
///
/// Tool arguments use a JSON decoder so the same safe cut applies to decoded
/// string data, even when an escape or surrogate pair crosses fragments.
pub(crate) struct RedactionStream<'a> {
    redactor: std::borrow::Cow<'a, OutputRedactor>,
    pending: String,
    document: Option<Box<arguments::Arguments>>,
}

impl<'a> RedactionStream<'a> {
    pub(crate) fn new(redactor: &'a OutputRedactor) -> Self {
        Self {
            redactor: std::borrow::Cow::Borrowed(redactor),
            pending: String::new(),
            document: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_document(redactor: &'a OutputRedactor) -> Self {
        Self { document: Some(Box::default()), ..Self::new(redactor) }
    }

    /// Append a decoded fragment and return the newly-safe redacted text (may be empty while
    /// a possible secret is still being held back).
    pub(crate) fn push(&mut self, fragment: &str) -> String {
        if self.redactor.is_empty() {
            return fragment.to_owned();
        }
        if let Some(document) = &mut self.document {
            return document.push(&self.redactor, fragment);
        }
        self.pending.push_str(fragment);
        let cut = self.redactor.safe_cut(&self.pending);
        if cut == 0 {
            return String::new();
        }
        let head = self.pending[..cut].to_owned();
        self.pending.drain(..cut);
        self.redactor.text(&head)
    }

    /// Only text may release an unmatched tail at end of stream. Incomplete
    /// argument tokens fail closed, including a dangling escape.
    pub(crate) fn finish(&mut self) -> String {
        if let Some(document) = &mut self.document { return document.finish(); }
        let tail = std::mem::take(&mut self.pending);
        self.redactor.text(&tail)
    }
}

impl RedactionStream<'static> {
    /// An owned stream that keeps its replacer alive (the model-progress consumer
    /// stores one per channel for the attempt's lifetime, CF-30).
    pub(crate) fn owned(redactor: Arc<OutputRedactor>) -> Self {
        Self {
            redactor: std::borrow::Cow::Owned(Arc::unwrap_or_clone(redactor)),
            pending: String::new(),
            document: None,
        }
    }

    /// An owned stream for one JSON value delivered in fragments (CF-30 tool arguments).
    pub(crate) fn owned_document(redactor: Arc<OutputRedactor>) -> Self {
        Self { document: Some(Box::default()), ..Self::owned(redactor) }
    }
}

/// Open every `$secret` envelope in a configuration tree into its plaintext value. Used by
/// callers that need the raw values (e.g. the background summary's cut-edge safety) rather
/// than a replacer. Returns the values and whether any declared envelope failed to open.
pub(crate) fn secret_values(
    config: &Map<String, Value>,
    open: &dyn Fn(&Value) -> Option<Zeroizing<String>>,
) -> (Vec<Zeroizing<String>>, bool) {
    let mut secrets = Vec::new();
    let mut blocked = false;
    for value in config.values() {
        collect(value, open, &mut secrets, &mut blocked);
    }
    (secrets, blocked)
}

/// Walk the configuration tree for `$secret` envelopes and open each one. An envelope that
/// cannot be opened sets `blocked` (its plaintext is unknown → fail closed downstream).
fn collect(
    value: &Value,
    open: &dyn Fn(&Value) -> Option<Zeroizing<String>>,
    out: &mut Vec<Zeroizing<String>>,
    blocked: &mut bool,
) {
    match value {
        Value::Object(fields) => {
            if fields.len() == 1 && fields.contains_key("$secret") {
                match open(value) {
                    Some(secret) if !secret.is_empty() => out.push(secret),
                    Some(_) => {} // declared but empty: nothing to match, not a failure
                    None => *blocked = true,
                }
                return;
            }
            for item in fields.values() {
                collect(item, open, out, blocked);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect(item, open, out, blocked);
            }
        }
        _ => {}
    }
}

/// Enumerate the deterministic forms one secret value can take in output. Multi-line values
/// register each line separately (a single line of a key may appear on its own) and the whole
/// value as well. Each form covers a concrete encoder the output may have passed through.
fn variants(value: &str) -> Vec<String> {
    let mut forms = Vec::new();
    let mut push = |part: &str| {
        if part.is_empty() {
            return;
        }
        forms.push(part.to_owned());
        let json = json_escape(part);
        forms.push(json.clone());
        forms.push(json.replace('/', "\\/"));
        forms.push(json_escape_ascii(part, false));
        forms.push(json_escape_ascii(part, true));
        forms.push(json_escape_html(&json));
        forms.push(percent_encode(part, false));
        forms.push(percent_encode(part, true));
        forms.push(js_component(part));
    };
    for line in value.split('\n') {
        push(line.trim_end_matches('\r'));
    }
    if value.contains('\n') {
        push(value);
    }
    forms
}

/// The JSON string form serde_json and JavaScript's JSON.stringify produce: quotes and
/// backslashes escaped, control characters as \uXXXX, non-ASCII left as UTF-8.
fn json_escape(value: &str) -> String {
    let encoded = serde_json::to_string(value).expect("a string serializes");
    encoded[1..encoded.len() - 1].to_owned()
}

/// The JSON form Python's json.dumps(ensure_ascii=True) produces: every non-ASCII character
/// as \uXXXX, on top of the standard escapes. `upper` selects uppercase hex (some encoders).
fn json_escape_ascii(value: &str, upper: bool) -> String {
    let mut out = String::new();
    for ch in json_escape(value).chars() {
        if ch.is_ascii() {
            out.push(ch);
        } else {
            for unit in ch.encode_utf16(&mut [0; 2]) {
                if upper {
                    out.push_str(&format!("\\u{unit:04X}"));
                } else {
                    out.push_str(&format!("\\u{unit:04x}"));
                }
            }
        }
    }
    out
}

/// The JSON form Go's encoding/json produces by default: additionally HTML-escapes
/// `<`, `>` and `&` as \u003c, \u003e, \u0026.
fn json_escape_html(json: &str) -> String {
    json.replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
}

/// Percent-encoding over RFC 3986 unreserved characters. `query` turns space into `+`
/// (application/x-www-form-urlencoded); otherwise space is %20 (URL path form).
fn percent_encode(value: &str, query: bool) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            b' ' if query => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// JavaScript's encodeURIComponent: unreserved plus `!'()*` stay literal, space is %20.
fn js_component(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9'
            | b'-' | b'_' | b'.' | b'~' | b'!' | b'\'' | b'(' | b')' | b'*' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn redactor(values: &[&str]) -> OutputRedactor {
        OutputRedactor::from_values(values.iter().map(|v| Zeroizing::new((*v).to_owned())).collect())
    }

    // @proves CF-29
    #[test]
    fn raw_and_escaped_forms_are_all_replaced_and_empty_values_are_ignored() {
        let secret = "abc\"123\\x";
        let r = redactor(&[secret, ""]);
        assert_eq!(r.text(&format!("value={secret} end")), "value=[redacted] end");
        assert_eq!(r.text(r#"{"k":"abc\"123\\x"}"#), r#"{"k":"[redacted]"}"#);
        assert_eq!(r.text("token=abc%22123%5Cx"), "token=[redacted]");
        assert_eq!(redactor(&[""]).text("anything at all"), "anything at all");
        assert!(redactor(&[""]).is_empty());
    }

    // @proves CF-29
    #[test]
    fn longest_match_wins_so_a_prefix_secret_never_tears_a_longer_one() {
        let r = redactor(&["abc123", "abc123xyz"]);
        assert_eq!(r.text("abc123xyz"), "[redacted]");
        assert_eq!(r.text("abc123"), "[redacted]");
    }

    // @proves CF-29
    #[test]
    fn multiline_values_match_whole_and_per_line() {
        let r = redactor(&["line-one\nline-two"]);
        assert_eq!(r.text("line-one\nline-two"), "[redacted]");
        assert_eq!(r.text("only line-two here"), "only [redacted] here");
        // CRLF output: the \r is trimmed so each line still matches on its own.
        assert_eq!(r.text("line-one\r\nline-two\r\n"), "[redacted]\r\n[redacted]\r\n");
    }

    // @proves CF-29
    #[test]
    fn non_ascii_and_html_json_forms_are_covered() {
        let r = redactor(&["密钥<>&"]);
        assert_eq!(r.text(&format!("\"{}\"", json_escape_ascii("密钥<>&", false))), "\"[redacted]\"");
        assert_eq!(r.text(&format!("\"{}\"", json_escape_ascii("密钥<>&", true))), "\"[redacted]\"");
        assert_eq!(r.text(&format!("\"{}\"", json_escape_html(&json_escape("密钥<>&")))), "\"[redacted]\"");
        assert_eq!(r.text("密钥<>&"), "[redacted]");
    }

    // @proves CF-29
    #[test]
    fn ordinary_text_is_untouched_and_no_secret_means_zero_change() {
        let r = redactor(&["s3cr3t-value"]);
        assert_eq!(r.text("plain output with no secrets"), "plain output with no secrets");
        assert!(redactor(&[]).is_empty());
        assert_eq!(redactor(&[]).text("unchanged"), "unchanged");
    }

    // @proves CF-29
    #[test]
    fn cut_helpers_never_leave_a_secret_straddling_a_bounded_preview_edge() {
        let r = redactor(&["abcdef"]);
        let bytes = b"xxabcdefyy";
        assert_eq!(r.cut_back(bytes, 4), 2);
        assert_eq!(r.cut_back(bytes, 1), 1);
        assert_eq!(r.cut_forward(bytes, 4), 8);
        assert_eq!(r.cut_forward(bytes, 9), 9);
    }

    // @proves CF-29
    #[test]
    fn cut_helpers_stay_on_utf8_boundaries() {
        let r = redactor(&["x"]);
        // "中" is three bytes; a cut inside it must back up / advance to a boundary.
        let bytes = "a中b".as_bytes();
        let back = r.cut_back(bytes, 2);
        assert!(back == 1 || back == 4, "back to a boundary: {back}");
        let forward = r.cut_forward(bytes, 2);
        assert!(forward == 1 || forward == 4, "forward to a boundary: {forward}");
    }

    // @proves CF-29
    #[test]
    fn stream_holds_back_a_straddling_secret_and_matches_the_whole_text_redaction() {
        let secret = "abcdef";
        let r = redactor(&[secret]);
        // Feed the secret split across fragments; nothing leaks before it is complete.
        let mut stream = RedactionStream::new(&r);
        let mut emitted = String::new();
        for fragment in ["xxab", "cd", "efyy"] {
            emitted.push_str(&stream.push(fragment));
        }
        emitted.push_str(&stream.finish());
        assert_eq!(emitted, "xx[redacted]yy");
        assert!(!emitted.contains("abcdef"));
        // The concatenated stream equals redacting the whole text at once.
        let whole = "xxabcdefyy";
        assert_eq!(emitted, r.text(whole));
    }

    // @proves CF-29
    #[test]
    fn stream_without_secrets_passes_every_fragment_through() {
        let r = redactor(&[]);
        let mut stream = RedactionStream::new(&r);
        assert_eq!(stream.push("hello "), "hello ");
        assert_eq!(stream.push("world"), "world");
        assert_eq!(stream.finish(), "");
    }

    // @proves CF-29
    #[test]
    fn from_config_collects_only_sealed_envelopes_not_literals() {
        let config: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "devices": {"list": [{"id": "d", "exec": {"env": {
                "LITERAL": "plain-visible",
                "SEALED": {"$secret": {"kid": "k", "nonce": "n", "ct": "c"}},
            }}}]},
            "model": {"api_key": {"$secret": {"kid": "k", "nonce": "n", "ct": "c"}}},
        })).unwrap();
        let r = OutputRedactor::from_config(&config, &|value| {
            (value.get("$secret").is_some()).then(|| Zeroizing::new("opened-secret".to_owned()))
        });
        assert_eq!(r.text("opened-secret"), "[redacted]");
        assert_eq!(r.text("plain-visible"), "plain-visible");
    }

    // @proves CF-29
    #[test]
    fn masked_ranges_cover_complete_occurrences_and_open_edges_only() {
        let red = redactor(&["abcdef"]);
        assert_eq!(red.masked_ranges("xxabcdefyy", false, false), vec![2..8]);
        // A trailing proper prefix at a right-open edge may continue past the window.
        assert_eq!(red.masked_ranges("xxabc", false, true), vec![2..5]);
        // The same trailing bytes at a closed edge are ordinary text.
        assert_eq!(red.masked_ranges("xxabc", false, false), Vec::<std::ops::Range<usize>>::new());
        // A leading proper suffix at a left-open edge may have begun before the window.
        assert_eq!(red.masked_ranges("defyy", true, false), vec![0..3]);
        assert_eq!(red.masked_ranges("defyy", false, false), Vec::<std::ops::Range<usize>>::new());
    }

    // @proves CF-29
    #[test]
    fn text_window_masks_open_edges_and_keeps_closed_text() {
        let red = redactor(&["abcdef"]);
        assert_eq!(red.text_window("xxabcdefyy", false, false), "xx[redacted]yy");
        assert_eq!(red.text_window("xxabc", false, true), "xx[redacted]");
        assert_eq!(red.text_window("defyy", true, false), "[redacted]yy");
        assert_eq!(red.text_window("plain", false, false), "plain");
    }

    // @proves CF-29
    #[test]
    fn safe_prefix_holds_partial_and_complete_secrets() {
        let red = redactor(&["abcdef"]);
        assert_eq!(red.safe_prefix_window("hello abc", false), 6);
        assert_eq!(red.safe_prefix_window("hi abcdef tail", false), 3);
        assert_eq!(red.safe_prefix_window("hello world", false), 11);
        assert_eq!(red.safe_prefix_window("def tail", true), 0);
    }

    // @proves CF-29
    #[test]
    fn an_unopenable_declared_secret_blocks_every_surface() {
        let config: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "devices": {"list": [{"id": "d", "exec": {"env": {"S": {"$secret": {"kid": "k"}}}}}]}
        })).unwrap();
        let red = OutputRedactor::from_config(&config, &|_| None);
        assert!(red.is_blocked());
        assert!(!red.is_empty());
        assert_eq!(red.text("anything"), "[redacted]");
        assert_eq!(red.text_window("anything", false, false), "[redacted]");
        assert_eq!(red.safe_prefix_window("anything", false), 0);
    }

    /// Opens only envelopes whose `$secret.kid` is "known"; anything else fails to open.
    fn known_opener(value: &Value) -> Option<Zeroizing<String>> {
        (value.get("$secret")?.get("kid")? == "known")
            .then(|| Zeroizing::new("opened-secret".to_owned()))
    }

    // @proves CF-30
    #[test]
    fn with_terms_masks_literal_terms_and_sealed_envelope_terms_together() {
        let config: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "model": {"api_key": {"$secret": {"kid": "known"}}},
            "model_output_redaction": [
                "literal-term",
                {"$secret": {"kid": "known"}},
            ],
        })).unwrap();
        let r = OutputRedactor::from_config_with_terms(&config, &known_opener, "model_output_redaction");
        assert_eq!(r.text("say literal-term and opened-secret now"), "say [redacted] and [redacted] now");
        // The literal term gets the same enumerated forms as a secret (JSON escaping etc.).
        assert_eq!(r.text("{\"k\":\"literal-term\"}"), "{\"k\":\"[redacted]\"}");
    }

    // @proves CF-30
    #[test]
    fn with_terms_skips_empty_literal_terms() {
        let config: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "model_output_redaction": ["", "kept"],
        })).unwrap();
        let r = OutputRedactor::from_config_with_terms(&config, &known_opener, "model_output_redaction");
        assert_eq!(r.text("kept stays ordinary"), "[redacted] stays ordinary");
        assert_eq!(r.text("an empty term must not match everywhere"), "an empty term must not match everywhere");
        let only_empty: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "model_output_redaction": [""],
        })).unwrap();
        let r = OutputRedactor::from_config_with_terms(&only_empty, &known_opener, "model_output_redaction");
        assert!(r.is_empty());
    }

    // @proves CF-30
    #[test]
    fn with_terms_null_or_absent_list_equals_from_config() {
        for list in [serde_json::Value::Null, serde_json::json!([])] {
            let mut fields = serde_json::json!({
                "model": {"api_key": {"$secret": {"kid": "known"}}},
            });
            fields["model_output_redaction"] = list.clone();
            let config: Map<String, Value> = fields.as_object().unwrap().clone();
            let with = OutputRedactor::from_config_with_terms(&config, &known_opener, "model_output_redaction");
            let without = OutputRedactor::from_config(&config, &known_opener);
            for text in ["opened-secret inside", "ordinary text", ""] {
                assert_eq!(with.text(text), without.text(text), "list {list}");
            }
            assert_eq!(with.is_blocked(), without.is_blocked());
        }
        let config: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "model": {"api_key": {"$secret": {"kid": "known"}}},
        })).unwrap();
        let with = OutputRedactor::from_config_with_terms(&config, &known_opener, "model_output_redaction");
        assert_eq!(with.text("opened-secret"), "[redacted]");
        assert!(!with.is_empty());
        // An unopenable envelope still fails closed with no list declared.
        let config: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "model": {"api_key": {"$secret": {"kid": "unknown"}}},
        })).unwrap();
        let with = OutputRedactor::from_config_with_terms(&config, &known_opener, "model_output_redaction");
        assert!(with.is_blocked());
        assert_eq!(with.text("anything"), "[redacted]");
    }

    // @proves CF-30
    #[test]
    fn the_term_list_does_not_change_secret_values_semantics() {
        let config: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "model": {"api_key": {"$secret": {"kid": "known"}}},
            "model_output_redaction": ["literal-term", {"$secret": {"kid": "known"}}],
        })).unwrap();
        // secret_values still collects exactly the sealed envelopes (including the one
        // inside the list) and never the literal term.
        let (values, blocked) = secret_values(&config, &known_opener);
        assert!(!blocked);
        assert_eq!(values.len(), 2);
        assert!(values.iter().all(|v| v.as_str() == "opened-secret"));
        // An unopenable envelope inside the list still blocks, same as anywhere else.
        let config: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "model_output_redaction": [{"$secret": {"kid": "unknown"}}],
        })).unwrap();
        let (_, blocked) = secret_values(&config, &known_opener);
        assert!(blocked);
        let r = OutputRedactor::from_config_with_terms(&config, &known_opener, "model_output_redaction");
        assert!(r.is_blocked());
    }

    /// The cluster fixture's synthetic default model credential: a 43-byte base64 value
    /// sealed as the `$secret` of `models[].api_key`.
    fn sealed_model_key() -> &'static str {
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopq"
    }

    // @proves CF-30
    // A reply shorter than the longest declared value must not wait for that value's
    // window: with no byte of the reply able to start a declared form, all of it is safe.
    #[test]
    fn a_fragment_shorter_than_the_longest_declared_value_is_emitted_at_once() {
        assert_eq!(sealed_model_key().len(), 43);
        let r = redactor(&[sealed_model_key()]);
        let mut stream = RedactionStream::new(&r);
        assert_eq!(stream.push("Hello"), "Hello");
        assert_eq!(stream.push(", how can I help you?"), ", how can I help you?");
        assert_eq!(stream.finish(), "");
    }

    // @proves CF-30
    // The same fragment immediately before a real declared form is emitted at once too:
    // only the form's own prefix is held, not a 42-byte window.
    #[test]
    fn only_the_real_tail_prefix_is_held_back() {
        let r = redactor(&[sealed_model_key()]);
        let mut stream = RedactionStream::new(&r);
        let key = sealed_model_key();
        assert_eq!(stream.push(&format!("key={}", &key[..4])), "key=");
        assert_eq!(stream.push(&key[4..]), "[redacted]");
    }

    // @proves CF-30
    // A term split across fragments is never shown in half, at a multi-byte boundary too,
    // and the concatenated pieces equal redacting the whole text once.
    #[test]
    fn a_term_split_across_fragments_is_never_shown_in_half() {
        for secret in ["abcdef", "项目青竹", sealed_model_key()] {
            let r = redactor(&[secret]);
            let mut stream = RedactionStream::new(&r);
            let split = secret.len() / 2;
            let split = (1..secret.len()).find(|at| secret.is_char_boundary(*at) && *at >= split).unwrap();
            let mut emitted = stream.push(&format!("before {}", &secret[..split]));
            emitted.push_str(&stream.push(&format!("{} after", &secret[split..])));
            emitted.push_str(&stream.finish());
            assert_eq!(emitted, format!("before [redacted] after"), "secret {secret:?}");
            assert_eq!(emitted, r.text(&format!("before {} after", secret)), "secret {secret:?}");
        }
    }

    // @proves CF-30 CF-29
    // A complete shorter form inside the held tail is still replaced whole (longest form
    // first), so a short secret is never torn by a longer one's hold-back.
    #[test]
    fn a_complete_shorter_form_inside_the_held_tail_still_matches_whole() {
        let r = redactor(&["ab", "abcdef"]);
        let mut stream = RedactionStream::new(&r);
        let mut emitted = stream.push("xxab");
        emitted.push_str(&stream.push("cdef"));
        emitted.push_str(&stream.finish());
        assert_eq!(emitted, "xx[redacted]");
        assert_eq!(emitted, r.text("xxabcdef"));
    }

    // @proves CF-30 CF-29
    // A whole JSON document delivered in one push keeps the token-level (decoded) redaction
    // of CF-29: the hold-back change must not fall back to the literal path here.
    #[test]
    fn a_whole_json_document_in_one_push_keeps_token_level_redaction() {
        let r = redactor(&["abcdef"]);
        let mut stream = RedactionStream::new(&r);
        assert_eq!(
            stream.push(r#"{"k":"abc\u0064ef"}"#),
            r#"{"k":"[redacted]"}"#
        );
        assert_eq!(stream.finish(), "");
    }

    // @proves CF-30
    // A blocked replacer (unreadable configuration) still masks every fragment, and the
    // pieces concatenate to one mark per fragment rather than holding back.
    #[test]
    fn a_blocked_replacer_masks_each_fragment_without_holding_back() {
        let r = OutputRedactor::blocked();
        let mut stream = RedactionStream::new(&r);
        let mut emitted = stream.push("Hello");
        emitted.push_str(&stream.push(" there"));
        emitted.push_str(&stream.finish());
        assert_eq!(emitted, "[redacted][redacted]");
        assert!(!emitted.contains("Hello"));
    }

    // @proves CF-30 SV-13
    #[test]
    fn live_argument_escapes_are_safe_in_both_wire_and_decoded_text() {
        let r = redactor(&[r"\nkey", "🔐key", "ab\ncd", "1234"]);
        let wire = r#"{"body":"x\u000akey|\nkey|\uD83D\uDD10key|ab\ncd","n":[1234,20,false,null]}"#;
        for split in 0..=wire.len() {
            let mut stream = RedactionStream::new_document(&r);
            let mut result = stream.push(&wire[..split]);
            result.push_str(&stream.push(&wire[split..]));
            result.push_str(&stream.finish());
            assert!(!result.contains(r"\nkey"), "raw JSON at split {split}");
            assert!(result.contains(r"\u000akey"), "preserve spelling at split {split}");
            let doc: Value = serde_json::from_str(&result).unwrap();
            assert_eq!(doc["body"], "x\nkey|[redacted]|[redacted]|[redacted]", "split {split}");
            assert_eq!(doc["n"], serde_json::json!(["[redacted]", 20, false, null]));
        }
        let mut stream = RedactionStream::new_document(&r);
        assert_eq!(stream.push(r#"{"x":"ok\uD800"#), r#"{"x":"ok"#);
        assert_eq!(stream.push(r#"\u1234"}"#), MARK);
        assert_eq!(stream.push("untrusted"), "");
    }

    // @proves CF-30 SV-13
    #[test]
    fn live_arguments_show_safe_lines_before_the_json_string_closes() {
        let r = redactor(&["secret", "1234", "🔐key"]);
        let mut stream = RedactionStream::new_document(&r);
        let head = r#"{"path":"example","content":"第一行\nsecond line\n"#;
        assert_eq!(stream.push(head), head);
        assert_eq!(stream.push(r#"third line\nse\u00"#), r#"third line\n"#);
        assert_eq!(stream.push("63r"), "");
        assert_eq!(stream.push(r#"et\n\uD83D"#), r#"[redacted]\n"#);
        assert_eq!(stream.push(r#"\uDD10ke"#), "");
        assert_eq!(stream.push(r#"y","n":12"#), r#"[redacted]","n":"#);
        assert_eq!(stream.push("34}"), r#""[redacted]"}"#);
        assert_eq!(stream.finish(), "");
    }

    // @proves CF-30 CF-29
    // A JSON value delivered in fragments cannot be masked per fragment: a split inside a
    // token or an escape leaves text that is not a document, and no enumeration lists every
    // escape spelling. The document stream masks the whole value once instead, and the same
    // escaped forms decide cut edges, so a shorter escaped copy is never torn either.
    #[test]
    fn a_split_json_document_is_masked_whole_and_escaped_forms_never_straddle_a_cut() {
        let r = redactor(&["foo"]);
        let mut stream = RedactionStream::new_document(&r);
        // `{"x":"f\u006fo"}` splits inside the `\u006f` escape.
        assert_eq!(stream.push(r#"{"x":"f\u00"#), "");
        let emitted = stream.push("6fo\"}");
        assert_eq!(emitted, r#"{"x":"[redacted]"}"#);
        assert!(!emitted.contains("foo"));
        assert_eq!(emitted, r.text(r#"{"x":"f\u006fo"}"#));
        assert_eq!(stream.finish(), "");
        // The same value split between tokens, not inside one, behaves identically.
        let mut stream = RedactionStream::new_document(&r);
        let mut emitted = stream.push(r#"{"a":"z","#);
        emitted.push_str(&stream.push(r#""x":"f\u006fo"}"#));
        assert_eq!(emitted, r#"{"a":"z","x":"[redacted]"}"#);
        // A document bound is a fail-closed bound: past it the value is one mark, never text.
        let mut stream = RedactionStream::new_document(&r);
        let opened = format!("{{\"x\":\"{}", "y".repeat(super::MAX_DOCUMENT_HOLD_BYTES));
        assert_eq!(stream.push(&opened), "[redacted]");
        assert_eq!(stream.push("foo\"}"), "");
        assert_eq!(stream.finish(), "");
        // An escaped form that differs from the raw value still pins the cut: the JSON form
        // of "a b" is "a b", but its percent form is "a%20b" and must not be cut in half.
        let escaped = redactor(&["a b"]);
        assert!(escaped.forms.iter().any(|form| form == "a%20b"));
        assert_eq!(escaped.cut_back(b"xxa%20byy", 5), 2);
        // …while unrelated plaintext still leaves at once, whatever the longest form is.
        let long = redactor(&["ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopq"]);
        let mut stream = RedactionStream::new(&long);
        assert_eq!(stream.push("Hello"), "Hello");
    }
}