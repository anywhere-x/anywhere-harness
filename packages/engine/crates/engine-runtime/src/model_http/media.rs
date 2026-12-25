//! Attempt-local media read and wire encoding (M-06). The message holds only a Device reference.

use std::collections::HashMap;

use anywhere_engine_core::{Attachment, Message, PortError, PortFuture};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use super::{ModelProtocol, ResponsesConfig};
use crate::{
    model_port::AttemptDispatchCheck,
    run_state::{EffectiveConfig, RunIdentity},
};

/// The assembly binds this port to the authorized Device selection for this Run.
/// On success return the complete file, within `max_bytes`. A failed or partial
/// read returns `None`. Dropping the future abandons the request.
pub trait ModelAttachmentReader: Sync {
    fn read_attachment<'a>(
        &'a self,
        run: &'a RunIdentity,
        config: &'a EffectiveConfig,
        attachment: &'a Attachment,
        max_bytes: usize,
    ) -> PortFuture<'a, Option<Vec<u8>>>;
}

#[derive(Clone, Copy)]
pub(crate) struct AttachmentAccess<'a> {
    pub(crate) reader: &'a dyn ModelAttachmentReader,
    pub(crate) run: &'a RunIdentity,
    pub(crate) config: &'a EffectiveConfig,
}

pub(crate) struct Media<'a> {
    input_types: &'a [String],
    images: HashMap<usize, Vec<u8>>,
}

pub(super) enum Part {
    Text(String),
    Image(Value),
}

impl<'a> Media<'a> {
    pub(super) fn new(input_types: &'a [String]) -> Self {
        Self {
            input_types,
            images: HashMap::new(),
        }
    }

    pub(crate) async fn load(
        config: &'a ResponsesConfig,
        context: &[Message],
        access: Option<AttachmentAccess<'_>>,
    ) -> Self {
        Self::load_with_dispatch(config, context, access, None)
            .await
            .expect("no dispatch check was supplied")
    }

    pub(crate) async fn load_with_dispatch(
        config: &'a ResponsesConfig,
        context: &[Message],
        access: Option<AttachmentAccess<'_>>,
        authorize_read: Option<&AttemptDispatchCheck<'_>>,
    ) -> Result<Self, PortError> {
        let mut media = Self::new(&config.input_types);
        let Some(access) = access else {
            return Ok(media);
        };
        // One declared size, one read. The same device path with another
        // declared size or limit is a different read: a rejection for the
        // first declaration must not answer the second.
        let mut loaded: HashMap<(&str, &str, u64, usize), Option<Vec<u8>>> = HashMap::new();
        for attachment in context.iter().flat_map(attachments) {
            if !media.supports(attachment)
                || attachment.device_id.is_empty()
                || attachment.path.is_empty()
            {
                continue;
            }
            let Ok(size) = usize::try_from(attachment.size) else {
                continue;
            };
            // Old media references can have an unknown size of zero. Keep that
            // read bounded by the normal maximum user image size (SK-11).
            let limit = if size == 0 { 20 * 1024 * 1024 } else { size };
            let file = (
                attachment.device_id.as_str(),
                attachment.path.as_str(),
                attachment.size,
                limit,
            );
            let bytes = match loaded.get(&file) {
                Some(bytes) => bytes.clone(),
                None => {
                    if let Some(authorize_read) = authorize_read {
                        authorize_read().await?;
                    }
                    let bytes = tokio::time::timeout(
                        config.timeout,
                        access
                            .reader
                            .read_attachment(access.run, access.config, attachment, limit),
                    )
                    .await
                    .ok()
                    .flatten()
                    .filter(|bytes| bytes.len() <= limit && (size == 0 || size == bytes.len()));
                    loaded.insert(file, bytes.clone());
                    bytes
                }
            };
            if let Some(bytes) = bytes {
                media.images.insert(key(attachment), bytes);
            }
        }
        Ok(media)
    }

    pub(super) fn parts(
        &self,
        protocol: ModelProtocol,
        attachments: &[Attachment],
        include_path: bool,
    ) -> Vec<Part> {
        let mut parts = Vec::new();
        for attachment in attachments {
            if !self.supports(attachment) {
                let mime = if attachment.mime_type.is_empty() {
                    "unknown type"
                } else {
                    &attachment.mime_type
                };
                let location = if attachment.path.is_empty() {
                    String::new()
                } else {
                    format!(", path {}", attachment.path)
                };
                parts.push(Part::Text(format!(
                    "[Attachment: {} ({mime}){location} did not enter the context: the current model does not support this media type]",
                    attachment.filename,
                )));
            } else if let Some(bytes) = self.images.get(&key(attachment)) {
                if include_path && !attachment.path.is_empty() {
                    parts.push(Part::Text(format!("[Image file: {}]", attachment.path)));
                }
                parts.push(Part::Image(image(protocol, &attachment.mime_type, bytes)));
            } else {
                parts.push(Part::Text(format!(
                    "[Attachment: {} (path {}) could not be read]",
                    attachment.filename, attachment.path
                )));
            }
        }
        parts
    }

    fn supports(&self, attachment: &Attachment) -> bool {
        supports_attachment(&attachment.mime_type, self.input_types)
    }
}

/// An attachment must be serializable by the adapter and allowed by the model.
pub(crate) fn supports_attachment(mime: &str, input_types: &[String]) -> bool {
    matches!(mime, "image/png" | "image/jpeg" | "image/webp" | "image/gif")
        && media_allowed(mime, input_types)
}

fn attachments(message: &Message) -> &[Attachment] {
    match message {
        Message::User(user) => &user.attachments,
        Message::Tool(tool) => &tool.attachments,
        _ => &[],
    }
}

// Used only within the borrowed context of a single outbound request.
fn key(attachment: &Attachment) -> usize {
    std::ptr::from_ref(attachment).addr()
}

fn image(protocol: ModelProtocol, mime: &str, bytes: &[u8]) -> Value {
    let encoded = STANDARD.encode(bytes);
    match protocol {
        ModelProtocol::OpenAiResponses => json!({
            "type":"input_image", "image_url":format!("data:{mime};base64,{encoded}")
        }),
        ModelProtocol::OpenAiChat => json!({
            "type":"image_url", "image_url":{"url":format!("data:{mime};base64,{encoded}")}
        }),
        ModelProtocol::AnthropicMessages => json!({
            "type":"image", "source":{"type":"base64", "media_type":mime, "data":encoded}
        }),
    }
}

/// M-06 capability check shared by media preparation and image-producing tools.
/// MIME patterns use fnmatch syntax. An empty declaration has the text-only default.
pub fn media_allowed(mime: &str, input_types: &[String]) -> bool {
    if input_types.is_empty() {
        return mime == "text/plain";
    }
    !mime.is_empty() && input_types.iter().any(|pattern| fnmatch(mime, pattern))
}

fn fnmatch(mime: &str, pattern: &str) -> bool {
    if !pattern.contains(['*', '?', '[']) {
        return mime == pattern;
    }
    let mime: Vec<_> = mime.chars().collect();
    let pattern: Vec<_> = pattern.chars().collect();
    let mut matched = vec![false; mime.len() + 1];
    matched[0] = true;
    let mut offset = 0;
    while let Some(&current) = pattern.get(offset) {
        offset += 1;
        if current == '*' {
            for index in 1..matched.len() {
                matched[index] |= matched[index - 1];
            }
            continue;
        }
        let class = (current == '[')
            .then(|| parse_class(&pattern[offset..]))
            .flatten();
        for (index, &value) in mime.iter().enumerate().rev() {
            let accepts = match (current, class) {
                ('?', _) => true,
                ('[', Some((items, negated, _))) => class_matches(items, value) != negated,
                _ => current == value,
            };
            matched[index + 1] = matched[index] && accepts;
        }
        matched[0] = false;
        if let Some((_, _, length)) = class {
            offset += length;
        }
        if !matched.iter().any(|&value| value) {
            return false;
        }
    }
    matched[mime.len()]
}

fn parse_class(tail: &[char]) -> Option<(&[char], bool, usize)> {
    let negated = tail.first() == Some(&'!');
    let start = usize::from(negated);
    // A leading `]` inside the class is a literal.
    let closing = start + usize::from(tail.get(start) == Some(&']'));
    let end = closing + tail.get(closing..)?.iter().position(|&ch| ch == ']')?;
    Some((&tail[start..end], negated, end + 1))
}

fn class_matches(mut items: &[char], value: char) -> bool {
    loop {
        match items {
            [start, '-', end, rest @ ..] => {
                if (*start..=*end).contains(&value) {
                    return true;
                }
                items = rest;
            }
            [current, rest @ ..] => {
                if *current == value {
                    return true;
                }
                items = rest;
            }
            [] => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    use std::time::Duration;

    use anywhere_engine_core::{Attachment, Message, UserMessage};

    use super::media_allowed;
    use super::{AttachmentAccess, Media, ModelAttachmentReader, ModelProtocol, Part};
    use crate::model_http::ResponsesConfig;
    use crate::run_state::{EffectiveConfig, RunIdentity};

    // @proves M-06
    #[test]
    fn matches_mime_patterns_and_defaults_to_text() {
        assert!(media_allowed("text/plain", &[]));
        assert!(!media_allowed("image/png", &[]));
        for (pattern, expected) in [
            ("image/p?g", true),
            ("image/*", true),
            ("image/[p-t]ng", true),
            ("image/[!p]ng", false),
            ("image/[!j]ng", true),
            ("image/[p]ng", true),
            ("image/[png", false),
            ("image/*suffix", false),
            ("image/jpeg", false),
        ] {
            assert_eq!(
                media_allowed("image/png", &[pattern.into()]),
                expected,
                "{pattern}"
            );
        }
    }

    const BODY: &[u8] = b"png!";

    struct SizedReader {
        reads: AtomicUsize,
    }

    impl ModelAttachmentReader for SizedReader {
        fn read_attachment<'a>(
            &'a self,
            _: &'a RunIdentity,
            _: &'a EffectiveConfig,
            _: &'a Attachment,
            max_bytes: usize,
        ) -> anywhere_engine_core::PortFuture<'a, Option<Vec<u8>>> {
            Box::pin(async move {
                self.reads.fetch_add(1, Ordering::SeqCst);
                (max_bytes == BODY.len()).then(|| BODY.to_vec())
            })
        }
    }

    fn attachment(size: u64) -> Attachment {
        Attachment {
            uri: None,
            device_id: "device".into(),
            path: "media/same.png".into(),
            mime_type: "image/png".into(),
            filename: "same.png".into(),
            size,
            tokens_estimated: None,
        }
    }

    // A size the device rejects must not be reused for a later declaration of
    // the same path. The matching size is read, and a repeat of that size is not.
    #[tokio::test]
    async fn a_failed_size_does_not_block_a_different_size_of_the_same_path() {
        let reader = SizedReader { reads: AtomicUsize::new(0) };
        let run = RunIdentity {
            product_id: "p".into(),
            session_id: "s".into(),
            agent_id: "m".into(),
            run_id: "r".into(),
        };
        let config = EffectiveConfig {
            source_seq: NonZeroU64::new(1).unwrap(),
            value: Arc::new(serde_json::Map::new()),
        };
        let mut attempt = ResponsesConfig::new(
            "http://127.0.0.1",
            "fixture",
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        attempt.input_types = vec!["image/png".into()];
        let context = vec![Message::User(UserMessage {
            attachments: vec![attachment(99), attachment(BODY.len() as u64), attachment(BODY.len() as u64)],
            ..UserMessage::default()
        })];
        let media = Media::load(
            &attempt,
            &context,
            Some(AttachmentAccess { reader: &reader, run: &run, config: &config }),
        ).await;
        let Message::User(user) = &context[0] else { panic!("user message") };
        let rendered = media.parts(ModelProtocol::OpenAiResponses, &user.attachments, false);
        assert_eq!(reader.reads.load(Ordering::SeqCst), 2, "the wrong size and the matching size are separate reads");
        assert!(matches!(rendered[0], Part::Text(_)), "the rejected size stays unread");
        assert!(matches!(rendered[1], Part::Image(_)), "a different declared size reads again");
        assert!(matches!(rendered[2], Part::Image(_)), "the same declared size reuses that read");
    }
}
