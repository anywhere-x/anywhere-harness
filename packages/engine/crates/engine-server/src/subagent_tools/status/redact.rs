//! Preserve safe evidence text and remove credentials before all clipping and chunking.

use serde_json::{Map, Value};
use zeroize::Zeroizing;

use crate::subagent_tools::list::{collect_secrets, credential_key};

pub(super) struct Redactor(Vec<Zeroizing<String>>);

impl Redactor {
    pub(super) fn new<'a>(
        config: &'a Map<String, Value>,
        sources: &[Value],
        records: impl IntoIterator<Item = &'a Map<String, Value>>,
        open: &impl Fn(&Value) -> Option<Zeroizing<String>>,
    ) -> Self {
        let mut secrets = Vec::new();
        for fields in std::iter::once(config).chain(records) {
            for (key, value) in fields {
                collect_secrets(value, credential_key(key), &mut secrets, open);
            }
        }
        for source in sources {
            collect_secrets(source, false, &mut secrets, open);
        }
        secrets.sort_unstable_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.as_str().cmp(b.as_str())));
        secrets.dedup();
        Self(secrets)
    }

    pub(super) fn text(&self, text: &str) -> String {
        let mut safe = Zeroizing::new(text.to_owned());
        for secret in &self.0 {
            if safe.contains(secret.as_str()) {
                *safe = safe.replace(secret.as_str(), "[redacted]");
            }
        }
        let mut output = String::with_capacity(safe.len());
        let mut private_key = false;
        for line in safe.split_inclusive('\n') {
            let lower = line.to_ascii_lowercase();
            let begins_key = lower.contains("-----begin ") && lower.contains("private key-----");
            let ends_key = lower.contains("-----end ") && lower.contains("private key-----");
            let newline = line.ends_with('\n');
            if private_key || begins_key || ends_key {
                if !private_key {
                    output.push_str("[redacted]");
                    if newline { output.push('\n'); }
                }
                private_key = !ends_key;
            } else if credential_line(&lower) {
                output.push_str("[redacted]");
                if newline { output.push('\n'); }
            } else {
                for word in line.split_inclusive(char::is_whitespace) {
                    let tail = word.trim_end_matches(char::is_whitespace).len();
                    let (word, spacing) = word.split_at(tail);
                    output.push_str(if secret_word(word) { "[redacted]" } else { word });
                    output.push_str(spacing);
                }
            }
        }
        output
    }

    pub(super) fn clip(&self, raw: &str, limit: usize) -> (String, bool) {
        let safe = self.text(raw);
        let words = safe.split_whitespace().collect::<Vec<_>>().join(" ");
        if words.chars().take(limit + 1).count() > limit {
            (words.chars().take(limit.saturating_sub(1)).chain(['…']).collect(), true)
        } else {
            (words, false)
        }
    }

    pub(super) fn clean(&self, input: Value) -> Value {
        match input {
            Value::Object(fields) if ["$enc", "$encrypted", "$secret"].iter().any(|key| fields.contains_key(*key)) => {
                Value::String("[redacted]".into())
            }
            Value::Object(fields) => Value::Object(fields.into_iter().filter_map(|(key, value)| {
                if private_field(&key) { return None; }
                let value = if credential_key(&key) { Value::String("[redacted]".into()) } else { self.clean(value) };
                Some((self.text(&key), value))
            }).collect()),
            Value::Array(items) => Value::Array(items.into_iter().map(|item| self.clean(item)).collect()),
            Value::String(text) => Value::String(self.text(&text)),
            value => value,
        }
    }
}

fn credential_line(line: &str) -> bool {
    let mut fields = line.split(|ch: char| ch.is_whitespace() || matches!(ch, '"' | '\'' | '{' | '}' | ','));
    if fields.any(|field| {
        let name = field.split([':', '=']).next().unwrap_or_default();
        (field.contains([':', '=']) && credential_key(name))
            || name.strip_prefix("--").is_some_and(|flag| flag == "user" || credential_key(flag))
    }) {
        return true;
    }
    // Credential declarations can contain whitespace or quotes before the separator.
    for (offset, marker) in line.match_indices([':', '=']) {
        let _ = marker;
        let before = line[..offset].trim_end_matches(|ch: char| ch.is_whitespace() || matches!(ch, '"' | '\''));
        let name = before.rsplit(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')).next().unwrap_or_default();
        if credential_key(name) { return true; }
    }
    let mut words = line.split_whitespace();
    while let Some(word) = words.next() {
        if word == "bearer" || word == "basic" && line.contains("authorization") { return true; }
        if word == "-u" && words.next().is_some_and(|value| value.contains(':')) { return true; }
    }
    false
}

fn secret_word(word: &str) -> bool {
    ["sk-", "ghp_", "github_pat_", "xoxb-", "xoxa-", "xoxp-", "xoxr-", "xoxs-"]
        .iter().any(|prefix| word.contains(prefix))
        || word.contains("eyJ") && word.bytes().filter(|&byte| byte == b'.').count() >= 2
        || (word.contains("https://") || word.contains("http://")) && word.contains(['@', '?', '#'])
}

fn private_field(key: &str) -> bool {
    matches!(key.to_ascii_lowercase().as_str(),
        "reasoning" | "reasoning_content" | "thinking" | "continuation" | "signature"
        | "encrypted_content" | "config" | "metadata" | "source_principal" | "creation_principal"
        | "attachments" | "tool_state_update" | "resolved_paths" | "resolved_file" | "bash_execution" | "device_directories" | "result_seq")
}
