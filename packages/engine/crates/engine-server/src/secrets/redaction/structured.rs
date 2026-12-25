//! Structured JSON / JSONL redaction for declared secrets (CF-29).
//!
//! A tool result is often a JSON object/array or JSONL. The declared plaintext can hide
//! inside a *decoded* string token behind `\uXXXX`, `\/`, `\n` or surrogate-pair escapes,
//! or be a bare number token. A literal substring scan of the raw text misses those (the
//! "raw-hit blind spot"), so this module decodes each token before matching.
//!
//! Guarantees:
//! - Matching is confined to a single decoded token (one string or one number). JSON
//!   syntax/separators are never concatenated into data, so a secret spanning two tokens
//!   is not matched here (it is handled by the literal path on non-JSON text).
//! - Unmatched bytes are preserved verbatim: whitespace, key order, number spelling
//!   (large-integer precision, exponents), and escaping of untouched tokens.
//! - A matched token is replaced by a properly-quoted JSON string, so the result stays
//!   valid JSON and never tears the surrounding shell.
//! - Validation uses serde_json's iterative `IgnoredAny` (no recursion limit, no `Value`
//!   tree); the rewrite is a single linear lexical scan. No unbounded recursion.
//! - Anything that is not a complete JSON object/array (single doc) or JSONL (every
//!   non-empty line a JSON value) falls back to the literal `mask` on the whole input,
//!   preserving cross-line literal semantics. A single-line bare scalar (number / bool /
//!   null) also takes the literal path, per the agreed scope.
//! - A string that cannot be decoded to UTF-8 (lone `\uD800`-`\uDFFF` surrogate) makes the
//!   whole input fall back to the literal path, so no partial/invalid rewrite is emitted.

use serde::de::{Deserialize as _, IgnoredAny};

/// Redact declared-secret plaintext inside complete JSON objects/arrays and JSONL by
/// decoding string and number tokens, while keeping every unmatched byte intact. Non-JSON
/// input is handed to `mask` unchanged (literal path).
pub(super) fn text(input: &str, mask: &impl Fn(&str) -> String) -> String {
    match structured(input, mask) {
        Some(out) => out,
        None => mask(input),
    }
}

/// Iteratively validate that `s` is exactly one JSON value with no trailing content.
/// `IgnoredAny` uses serde_json's iterative `ignore_value`, so deep nesting neither
/// recurses nor hits the 128-level `Value` recursion limit.
fn is_json(s: &str) -> bool {
    let mut de = serde_json::Deserializer::from_str(s);
    if IgnoredAny::deserialize(&mut de).is_err() {
        return false;
    }
    de.end().is_ok()
}

fn is_ws(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r')
}

fn trim_ws(s: &str) -> &str {
    s.trim_matches(|c| matches!(c, ' ' | '\t' | '\n' | '\r'))
}

/// Whether `input` is text this module masks at the decoded-token level: one complete JSON
/// object/array document, or JSONL whose every non-empty line is one JSON value. A stream
/// that carries one JSON value asks this per fragment for the same decision `structured`
/// makes, so a document split across fragments is masked by the same rules.
pub(super) fn is_document(input: &str) -> bool {
    let trimmed = trim_ws(input);
    if trimmed.is_empty() {
        return false;
    }
    if input.contains('\n') {
        let mut all_lines_json = true;
        let mut saw_value = false;
        for line in input.split('\n') {
            let t = trim_ws(line);
            if t.is_empty() {
                continue;
            }
            saw_value = true;
            if !is_json(t) {
                all_lines_json = false;
                break;
            }
        }
        // A pretty-printed document spans lines that are not individually complete; it is
        // still one document and is checked below.
        if saw_value && all_lines_json {
            return true;
        }
    }
    let first = trimmed.as_bytes()[0];
    (first == b'{' || first == b'[') && is_json(trimmed)
}

/// Decide whether `input` is structured and, if so, produce the redacted text. Returns
/// `None` when the caller must use the literal path instead.
fn structured(input: &str, mask: &impl Fn(&str) -> String) -> Option<String> {
    if !is_document(input) {
        return None;
    }
    let trimmed = trim_ws(input);
    // Prefer the line-oriented (JSONL) reading for multi-line input: every non-empty line
    // must be exactly one JSON value. A pretty-printed document spans lines that are not
    // individually complete, so it fails this check and falls through to the whole-document
    // check below. Single-line input is handled by the document / literal branches instead.
    let mut all_lines_json = true;
    let mut saw_value = false;
    if input.contains('\n') {
        for line in input.split('\n') {
            let t = trim_ws(line);
            if t.is_empty() {
                continue;
            }
            saw_value = true;
            if !is_json(t) {
                all_lines_json = false;
                break;
            }
        }
    }
    if saw_value && all_lines_json {
        let mut out = String::with_capacity(input.len());
        let mut first_line = true;
        for line in input.split('\n') {
            if !first_line {
                out.push('\n');
            }
            first_line = false;
            let t = trim_ws(line);
            if t.is_empty() {
                out.push_str(line);
                continue;
            }
            let lead = &line[..line.len() - line.trim_start_matches(|c| matches!(c, ' ' | '\t' | '\n' | '\r')).len()];
            let trail = &line[line.trim_end_matches(|c| matches!(c, ' ' | '\t' | '\n' | '\r')).len()..];
            out.push_str(lead);
            let mut body = String::new();
            if !rewrite(t, mask, &mut body) {
                return None;
            }
            out.push_str(&body);
            out.push_str(trail);
        }
        return Some(out);
    }
    // Not line-oriented: a complete object/array document (possibly pretty-printed).
    let first = trimmed.as_bytes()[0];
    if (first == b'{' || first == b'[') && is_json(trimmed) {
        let mut body = String::new();
        if !rewrite(trimmed, mask, &mut body) {
            return None;
        }
        let lead = &input[..input.len() - input.trim_start_matches(|c| matches!(c, ' ' | '\t' | '\n' | '\r')).len()];
        let trail = &input[input.trim_end_matches(|c| matches!(c, ' ' | '\t' | '\n' | '\r')).len()..];
        let mut full = String::with_capacity(input.len());
        full.push_str(lead);
        full.push_str(&body);
        full.push_str(trail);
        return Some(full);
    }
    // Anything else (bare scalar, non-JSON text): literal path.
    None
}

/// Linear lexical rewrite of one validated JSON value. Copies every byte verbatim except
/// string and number tokens, which are decoded and matched. Returns `false` if a string
/// cannot be safely decoded (lone surrogate), signalling the caller to use the literal path.
fn rewrite(s: &str, mask: &impl Fn(&str) -> String, out: &mut String) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'"' => {
                let start = i;
                i += 1;
                let mut decoded = String::new();
                let mut ok = true;
                while i < b.len() {
                    let c = b[i];
                    if c == b'"' {
                        i += 1;
                        break;
                    }
                    if c == b'\\' {
                        i += 1;
                        if i >= b.len() {
                            ok = false;
                            break;
                        }
                        let e = b[i];
                        i += 1;
                        match e {
                            b'"' => decoded.push('"'),
                            b'\\' => decoded.push('\\'),
                            b'/' => decoded.push('/'),
                            b'b' => decoded.push('\u{0008}'),
                            b'f' => decoded.push('\u{000C}'),
                            b'n' => decoded.push('\n'),
                            b'r' => decoded.push('\r'),
                            b't' => decoded.push('\t'),
                            b'u' => {
                                let Some(cp) = hex4(b, &mut i) else {
                                    ok = false;
                                    break;
                                };
                                if (0xD800..=0xDBFF).contains(&cp) {
                                    // High surrogate: require a paired \u low surrogate.
                                    if i + 1 < b.len() && b[i] == b'\\' && b[i + 1] == b'u' {
                                        i += 2;
                                        let Some(lo) = hex4(b, &mut i) else {
                                            ok = false;
                                            break;
                                        };
                                        if !(0xDC00..=0xDFFF).contains(&lo) {
                                            ok = false;
                                            break;
                                        }
                                        let c = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                                        match char::from_u32(c) {
                                            Some(ch) => decoded.push(ch),
                                            None => {
                                                ok = false;
                                                break;
                                            }
                                        }
                                    } else {
                                        ok = false;
                                        break;
                                    }
                                } else if (0xDC00..=0xDFFF).contains(&cp) {
                                    // Lone low surrogate: not representable as UTF-8.
                                    ok = false;
                                    break;
                                } else {
                                    match char::from_u32(cp) {
                                        Some(ch) => decoded.push(ch),
                                        None => {
                                            ok = false;
                                            break;
                                        }
                                    }
                                }
                            }
                            _ => {
                                ok = false;
                                break;
                            }
                        }
                    } else if c < 0x20 {
                        // Raw control character: invalid JSON (validation already rejected).
                        ok = false;
                        break;
                    } else {
                        // Copy one whole UTF-8 character (input is a valid &str).
                        let ch_len = utf8_len(c);
                        let end = (i + ch_len).min(b.len());
                        decoded.push_str(&s[i..end]);
                        i = end;
                    }
                }
                if !ok {
                    return false;
                }
                let redacted = mask(&decoded);
                if redacted == decoded {
                    // Unmatched: keep the original raw bytes (escapes, spelling) intact.
                    out.push_str(&s[start..i]);
                } else {
                    // Matched: emit a valid JSON string so the shell stays legal.
                    push_json_string(out, &redacted);
                }
            }
            c if c == b'-' || c.is_ascii_digit() => {
                let start = i;
                i += 1;
                while i < b.len() && matches!(b[i], b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-') {
                    i += 1;
                }
                let lexeme = &s[start..i];
                let redacted = mask(lexeme);
                if redacted == lexeme {
                    out.push_str(lexeme);
                } else {
                    push_json_string(out, &redacted);
                }
            }
            _ => {
                // Structural byte (whitespace, {}[]:,) or a literal keyword letter.
                // Copy the whole UTF-8 character to stay on a char boundary.
                let ch_len = utf8_len(b[i]);
                let end = (i + ch_len).min(b.len());
                out.push_str(&s[i..end]);
                i = end;
            }
        }
    }
    true
}

/// Read exactly four hex digits at `*i`, advancing `i`. `None` on malformed escape.
fn hex4(b: &[u8], i: &mut usize) -> Option<u32> {
    if *i + 4 > b.len() {
        return None;
    }
    let mut v = 0u32;
    for k in 0..4 {
        let d = match b[*i + k] {
            c @ b'0'..=b'9' => (c - b'0') as u32,
            c @ b'a'..=b'f' => (c - b'a' + 10) as u32,
            c @ b'A'..=b'F' => (c - b'A' + 10) as u32,
            _ => return None,
        };
        v = v * 16 + d;
    }
    *i += 4;
    Some(v)
}

fn utf8_len(first: u8) -> usize {
    if first < 0x80 {
        1
    } else if first >> 5 == 0b110 {
        2
    } else if first >> 4 == 0b1110 {
        3
    } else if first >> 3 == 0b11110 {
        4
    } else {
        1
    }
}

/// Serialize `value` as a JSON string (with surrounding quotes), escaping per JSON rules.
fn push_json_string(out: &mut String, value: &str) {
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000C}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::text;

    fn redact(input: &str, secret: &str) -> String {
        text(input, &|s| s.replace(secret, "[redacted]"))
    }

    // @proves CF-29
    #[test]
    fn mixed_escapes_are_matched_on_decoded_keys_and_values() {
        let input = r#"{ "a&\/😃": ["pre-a&/😃-post", "a" ] }"#;
        assert_eq!(redact(input, "a&/😃"), r#"{ "[redacted]": ["pre-[redacted]-post", "a" ] }"#);
    }

    // @proves CF-29
    #[test]
    fn numeric_tokens_are_matched_without_rounding_or_reformatting_neighbors() {
        let input = "[ 1e999999, -0.00E+77, 1844674407370955161612345, -0.00E+77 ]";
        assert_eq!(redact(input, "0.00E+7"), "[ 1e999999, \"-[redacted]7\", 1844674407370955161612345, \"-[redacted]7\" ]");
        assert_eq!(redact(input, "no-match"), input);
    }

    // @proves CF-29
    #[test]
    fn json_lines_preserve_crlf_blank_lines_and_no_final_newline() {
        let input = " {\"a\":\"t\\u0065st\"}\r\n\r\n[\"tes\\u0074\"]";
        assert_eq!(redact(input, "test"), " {\"a\":\"[redacted]\"}\r\n\r\n[\"[redacted]\"]");
    }

    // @proves CF-29
    #[test]
    fn invalid_document_uses_the_literal_mask_across_lines() {
        let input = "{ almost\njson: 12 } tail";
        assert_eq!(redact(input, "almost\njson"), "{ [redacted]: 12 } tail");
    }

    // @proves CF-29
    #[test]
    fn nested_arrays_do_not_exhaust_the_call_stack() {
        let open = "[".repeat(4096);
        let close = "]".repeat(4096);
        assert_eq!(redact(&format!("{open}\"t\\u0065st\"{close}"), "test"), format!("{open}\"[redacted]\"{close}"));
    }

    // @proves CF-29
    #[test]
    fn unmatched_tokens_keep_their_original_raw_bytes() {
        // Escapes, spacing and number spelling of untouched tokens are preserved verbatim.
        let input = r#"{ "k": "a\/b\u0041", "n": 1.50e2 }"#;
        assert_eq!(redact(input, "zzz"), input);
    }

    // @proves CF-29
    #[test]
    fn large_integer_precision_is_preserved_when_unmatched() {
        let big = "12345678901234567890123456789012345678901234567890";
        let input = format!("[{big}, 7]");
        assert_eq!(redact(&input, "no-match"), input);
        // A substring hit on the big integer quotes only that token; the neighbor stays raw.
        assert_eq!(redact(&input, "1234567890"), format!("[\"[redacted][redacted][redacted][redacted][redacted]\", 7]"));
    }

    // @proves CF-29
    #[test]
    fn cross_token_syntax_is_not_concatenated_into_data() {
        // The decoded tokens are "a" and "b"; the `","` between them is JSON syntax, not
        // data, so a secret spanning the separator is not matched and nothing changes.
        let input = r#"["a","b"]"#;
        assert_eq!(redact(input, "a\",\"b"), input);
        assert_eq!(redact(input, "a,b"), input);
    }

    // @proves CF-29
    #[test]
    fn pretty_printed_multiline_object_is_one_document() {
        let input = "{\n  \"a\": \"t\\u0065st\",\n  \"b\": [1, 2]\n}";
        assert_eq!(redact(input, "test"), "{\n  \"a\": \"[redacted]\",\n  \"b\": [1, 2]\n}");
    }

    // @proves CF-29
    #[test]
    fn jsonl_bare_scalar_lines_match_numbers_and_keep_bool_null() {
        let input = "123\ntrue\nnull\n\"t\\u0065st\"";
        assert_eq!(redact(input, "123"), "\"[redacted]\"\ntrue\nnull\n\"t\\u0065st\"");
        assert_eq!(redact(input, "test"), "123\ntrue\nnull\n\"[redacted]\"");
    }

    // @proves CF-29
    #[test]
    fn single_line_bare_scalar_uses_literal_path() {
        assert_eq!(redact("12345", "234"), "1[redacted]5");
        assert_eq!(redact("true", "tru"), "[redacted]e");
    }

    // @proves CF-29
    #[test]
    fn lone_surrogate_falls_back_to_literal() {
        // serde's IgnoredAny accepts a lone surrogate, but it cannot be decoded to UTF-8,
        // so the structured rewrite aborts and the literal mask runs on the raw text.
        let input = r#"{ "k": "\ud800" }"#;
        assert_eq!(redact(input, "ud800"), r#"{ "k": "\[redacted]" }"#);
        // No secret present: literal mask is identity, raw bytes (incl. the surrogate) kept.
        assert_eq!(redact(input, "zzz"), input);
    }

    // @proves CF-29
    #[test]
    fn empty_and_whitespace_only_input_is_unchanged() {
        assert_eq!(redact("", "x"), "");
        assert_eq!(redact(" \n\t ", "x"), " \n\t ");
    }

    // @proves CF-29
    #[test]
    fn matched_replacement_stays_valid_json() {
        let input = r#"{ "k": "t\u0065st", "arr": ["tes\u0074", 5] }"#;
        let out = redact(input, "test");
        let parsed: serde_json::Value = serde_json::from_str(&out).expect("output must be valid JSON");
        assert_eq!(parsed["k"], "[redacted]");
        assert_eq!(parsed["arr"][0], "[redacted]");
        assert_eq!(parsed["arr"][1], 5);
    }
}
