//! CF-30, SV-13. Decode the JSON token before choosing a safe cut. Only a
//! decoded string can be shown incrementally. A number may still need to
//! become a quoted mask, so wait for its delimiter.
use super::{MARK, MAX_DOCUMENT_HOLD_BYTES, OutputRedactor, merge_ranges};

#[derive(Default, PartialEq)]
enum Expect {
    #[default]
    Root,
    KeyOrEnd, Key, Colon, ValueOrEnd, Value, Separator, Done,
}

#[derive(Default)]
pub(super) struct Arguments {
    expect: Expect,
    closing: Vec<u8>,
    in_string: bool,
    escape: String,
    token: String,
    wire: String,
    value_started: bool,
    ready: String,
    failed: bool,
}

impl Arguments {
    pub(super) fn push(&mut self, r: &OutputRedactor, fragment: &str) -> String {
        if self.failed || fragment.is_empty() { return String::new(); }
        let held = self.token.len().max(self.wire.len()) + self.ready.len() + self.escape.len() + self.closing.len();
        if r.is_blocked() || held + fragment.len() > MAX_DOCUMENT_HOLD_BYTES
            || self.parse(r, fragment).is_err() {
            *self = Self { failed: true, ..Self::default() };
            return MARK.into();
        }
        // Keep the opening shell private when the first value is entirely
        // withheld. No caller needs to guess the value from an empty prefix.
        if self.in_string && matches!(self.expect, Expect::Value | Expect::ValueOrEnd)
            && (!self.token.is_empty() || !self.escape.is_empty()) && !self.value_started {
            return String::new();
        }
        std::mem::take(&mut self.ready)
    }

    pub(super) fn finish(&mut self) -> String {
        let incomplete = !self.failed && !matches!(self.expect, Expect::Root | Expect::Done);
        *self = Self::default();
        if incomplete { MARK.into() } else { String::new() }
    }

    fn after_value(&mut self) {
        self.expect = if self.closing.is_empty() { Expect::Done } else { Expect::Separator };
    }

    fn parse(&mut self, r: &OutputRedactor, fragment: &str) -> Result<(), ()> {
        use Expect::*;
        for c in fragment.chars() {
            if self.in_string {
                if !self.escape.is_empty() || c == '\\' {
                    self.escape.push(c);
                    let n = self.escape.len();
                    if n == 1 || (self.escape.starts_with("\\u") && n < 6) { continue; }
                    if n == 6 && self.escape.starts_with("\\u") {
                        let code = u16::from_str_radix(&self.escape[2..], 16).map_err(|_| ())?;
                        if (0xd800..=0xdbff).contains(&code) { continue; }
                    }
                    if n > 6 && n < 12 { continue; }
                    let decoded: String = serde_json::from_str(&format!("\"{}\"", self.escape)).map_err(|_| ())?;
                    self.wire.push_str(&self.escape);
                    self.token.push_str(&decoded);
                    self.escape.clear();
                } else if c == '"' {
                    self.emit_string(r, true);
                    self.in_string = false;
                    self.ready.push('"');
                    if matches!(self.expect, Key | KeyOrEnd) { self.expect = Colon; }
                    else { self.after_value(); }
                } else if c < ' ' { return Err(()); }
                else { self.wire.push(c); self.token.push(c); }
                continue;
            }
            if !self.token.is_empty() {
                if !matches!(c, ' ' | '\t' | '\n' | '\r' | ',' | '}' | ']') {
                    self.token.push(c);
                    continue;
                }
                match serde_json::from_str::<serde_json::Value>(&self.token).map_err(|_| ())? {
                    serde_json::Value::Number(_) => {
                        let masked = r.literal_mask(&self.token);
                        if masked == self.token { self.ready.push_str(&self.token); }
                        else { self.ready.push_str(&serde_json::to_string(&masked).map_err(|_| ())?); }
                    }
                    serde_json::Value::Null | serde_json::Value::Bool(_) => self.ready.push_str(&self.token),
                    _ => return Err(()),
                }
                self.token.clear();
                self.after_value();
            }
            match (&self.expect, c) {
                (_, ' ' | '\t' | '\n' | '\r') => (),
                (Root | Value | ValueOrEnd, '{') => { self.closing.push(b'}'); self.expect = KeyOrEnd; }
                (Root | Value | ValueOrEnd, '[') => { self.closing.push(b']'); self.expect = ValueOrEnd; }
                (Key | KeyOrEnd | Value | ValueOrEnd, '"') => { self.in_string = true; self.value_started = false; },
                (Colon, ':') => self.expect = Value,
                (Value | ValueOrEnd, '-' | '0'..='9' | 'n' | 't' | 'f') => { self.token.push(c); continue; }
                (Separator, ',') => self.expect = if self.closing.last() == Some(&b'}') { Key } else { Value },
                (KeyOrEnd | ValueOrEnd | Separator, '}' | ']') if self.closing.last() == Some(&(c as u8)) => {
                    self.closing.pop();
                    self.after_value();
                }
                _ => return Err(()),
            }
            self.ready.push(c);
        }
        if self.in_string && matches!(self.expect, Value | ValueOrEnd) { self.emit_string(r, false); }
        Ok(())
    }

    fn emit_string(&mut self, r: &OutputRedactor, complete: bool) {
        let mut cut = if complete { self.token.len() } else { r.safe_cut(&self.token) };
        if cut == 0 { return; }
        if self.token == self.wire {
            self.ready.push_str(&r.literal_mask(&self.token[..cut]));
            self.wire.drain(..cut);
        } else {
            // Preserve the original spelling. Re-encoding e.g. a Unicode escape as
            // a short escape can itself form a secret absent from the input bytes.
            // Both cuts must end on the same complete decoded character.
            let mut wire = 0;
            let mut boundaries = Vec::new();
            for (at, ch) in self.token.char_indices() {
                boundaries.push((at, wire));
                wire += match self.wire.as_bytes()[wire] {
                    b'\\' if self.wire.as_bytes()[wire + 1] == b'u' => 6 * ch.len_utf16(),
                    b'\\' => 2,
                    _ => ch.len_utf8(),
                };
            }
            boundaries.push((self.token.len(), wire));
            let limit = if complete { wire } else { r.safe_cut(&self.wire) };
            let mut end = boundaries.partition_point(|&(d, w)| d <= cut && w <= limit) - 1;
            // Round wire matches out to cover whole escapes. A mask spanning
            // either frontier stays pending in full until both sides are safe.
            let mut ranges: Vec<_> = r.masked_ranges(&self.token, false, false).into_iter().map(|m| {
                boundaries.partition_point(|&(d, _)| d < m.start)..boundaries.partition_point(|&(d, _)| d < m.end)
            }).collect();
            ranges.extend(r.masked_ranges(&self.wire, false, false).into_iter().map(|m| {
                let start = boundaries.partition_point(|&(_, w)| w <= m.start) - 1;
                start..boundaries.partition_point(|&(_, w)| w < m.end)
            }));
            let mut cursor = 0;
            for range in merge_ranges(ranges) {
                if range.end > end { end = end.min(range.start); break; }
                self.ready.push_str(&self.wire[cursor..boundaries[range.start].1]);
                self.ready.push_str(MARK);
                cursor = boundaries[range.end].1;
            }
            let (decoded, encoded) = boundaries[end];
            self.ready.push_str(&self.wire[cursor..encoded]);
            self.wire.drain(..encoded);
            cut = decoded;
        }
        self.value_started |= cut != 0;
        self.token.drain(..cut);
    }
}
