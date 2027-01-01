use super::{FailureReason, ModelFailure};
use crate::model_http::{ModelProtocol, ResponsesConfig};
use reqwest::header::HeaderName;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

const DEFAULT_MAX_RETRIES: u64 = 10;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(120);
const DEFAULT_OUTPUT_IDLE_TIMEOUT: Duration = Duration::from_secs(180);
const API_KEY_FIELD: &str = "model.api_key";
const FIXED_HEADERS_FIELD: &str = "model.extra_headers";
const FORWARDING_FIELD: &str = "model.response_header_forwarding";

/// Safe model identity for Runtime facts. `id` is product metadata (CF-23).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelIdentity {
    pub provider: ModelProtocol,
    pub id: Option<String>,
    pub name: String,
}

/// Shape error in an effective configuration. Only the known field path is exposed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConfigError(&'static str);

impl ConfigError {
    pub const fn field(self) -> &'static str {
        self.0
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid model configuration at {}", self.0)
    }
}

impl std::error::Error for ConfigError {}

/// Trusted resolver of existing engine-side `$secret` envelopes, invoked per attempt.
/// Successful opens of the same envelope at the same field path yield the same value.
pub trait ModelSecretOpener: Send + Sync {
    fn open(&self, field_path: &str, envelope: &Value) -> Result<String, SecretOpenError>;
}

impl<F> ModelSecretOpener for F
where
    F: Fn(&str, &Value) -> Result<String, SecretOpenError> + Send + Sync,
{
    fn open(&self, field_path: &str, envelope: &Value) -> Result<String, SecretOpenError> {
        self(field_path, envelope)
    }
}

/// Secret resolution does not propagate backend diagnostics or plaintext.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SecretOpenError;

#[derive(Clone)]
pub struct EffectiveModel {
    identity: ModelIdentity,
    pub(super) source: Arc<ModelSource>,
    pub(super) rules: Arc<BTreeMap<String, String>>,
    timeout: Duration,
    output_idle_timeout: Duration,
    max_retries: u64,
    body: BodyOptions,
}

#[derive(Clone)]
struct BodyOptions {
    temperature: Option<f64>,
    max_tokens: Option<u64>,
    input_types: Vec<String>,
    supports_custom_tools: bool,
    extra_body: Map<String, Value>,
}

impl BodyOptions {
    fn parse(model: &Map<String, Value>) -> Result<Self, ConfigError> {
        let temperature = model
            .get("temperature")
            .filter(|value| !value.is_null())
            .map(|value| value.as_f64().ok_or(ConfigError("model.temperature")))
            .transpose()?;
        let max_tokens = model
            .get("max_tokens")
            .filter(|value| !value.is_null())
            .map(|value| value.as_u64().ok_or(ConfigError("model.max_tokens")))
            .transpose()?;
        if model.get("supports_custom_tools").is_some_and(|value| !value.is_boolean()) {
            return Err(ConfigError("model.supports_custom_tools"));
        }
        let input_types = model
            .get("input_types")
            .filter(|value| !value.is_null())
            .map(|value| {
                value
                    .as_array()
                    .and_then(|types| {
                        types
                            .iter()
                            .map(|value| value.as_str().map(str::to_owned))
                            .collect()
                    })
                    .ok_or(ConfigError("model.input_types"))
            })
            .transpose()?
            .unwrap_or_default();
        let extra_body = model
            .get("extra_body")
            .filter(|value| !value.is_null())
            .map(|value| {
                value
                    .as_object()
                    .cloned()
                    .ok_or(ConfigError("model.extra_body"))
            })
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            temperature,
            max_tokens,
            input_types,
            supports_custom_tools: crate::model_http::supports_custom_tools(model),
            extra_body,
        })
    }

    fn apply(&self, config: &mut ResponsesConfig) {
        config.temperature = self.temperature;
        config.max_output_tokens = self.max_tokens;
        config.input_types = self.input_types.clone();
        config.supports_custom_tools = self.supports_custom_tools;
        config.extra_body = self.extra_body.clone();
    }
}

fn model_identity(model: &Map<String, Value>) -> Result<ModelIdentity, ConfigError> {
    let provider = match model.get("provider") {
        None | Some(Value::Null) => ModelProtocol::OpenAiChat,
        Some(Value::String(name)) => {
            ModelProtocol::from_name(name).ok_or(ConfigError("model.provider"))?
        }
        _ => return Err(ConfigError("model.provider")),
    };
    let id = model
        .get("id")
        .map(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .ok_or(ConfigError("model.id"))
        })
        .transpose()?;
    let name = required_string(model.get("name"), "model.name")?;
    Ok(ModelIdentity { provider, id, name })
}

/// Reuse the same model and body options without constructing a destination or opening secrets.
pub(crate) fn observation_request(
    value: &Value,
) -> Result<(ModelIdentity, ResponsesConfig), ConfigError> {
    let model = value.as_object().ok_or(ConfigError("model"))?;
    let identity = model_identity(model)?;
    let mut config = ResponsesConfig::new(
        "",
        &identity.name,
        DEFAULT_TIMEOUT,
        DEFAULT_OUTPUT_IDLE_TIMEOUT,
    );
    BodyOptions::parse(model)?.apply(&mut config);
    Ok((identity, config))
}

impl fmt::Debug for EffectiveModel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EffectiveModel")
            .field("provider", &self.identity.provider)
            .field("max_retries", &self.max_retries)
            .field("timeout", &self.timeout)
            .field("output_idle_timeout", &self.output_idle_timeout)
            .field("forwarding_rule_count", &self.rules.len())
            .finish_non_exhaustive()
    }
}

impl EffectiveModel {
    /// Read the effective `model` object after Runtime config intake. Inbound `$enc`
    /// belongs at intake. An API key here must use the engine's `$secret` envelope.
    /// Every protocol requires an explicit destination. An omitted or null provider
    /// uses the baseline `openai-chat` selection.
    pub fn parse(model: &Value) -> Result<Self, ConfigError> {
        let model = model.as_object().ok_or(ConfigError("model"))?;
        let identity = model_identity(model)?;
        let base_url = required_string(model.get("base_url"), "model.base_url")?;
        // The public contract (request-config.schema.json ModelConfig) decides
        // which model options accept null: `timeout_s` is a nullable number, so
        // an explicit null means the default, like temperature and max_tokens.
        // `max_retries` and `output_idle_timeout_s` do not admit null and are
        // rejected here, at configuration load, before any model call is made.
        let max_retries = model
            .get("max_retries")
            .map(|value| value.as_u64().ok_or(ConfigError("model.max_retries")))
            .transpose()?
            .unwrap_or(DEFAULT_MAX_RETRIES);
        let timeout = duration(
            model.get("timeout_s").filter(|value| !value.is_null()),
            DEFAULT_TIMEOUT,
            "model.timeout_s",
        )?;
        let output_idle_timeout = duration(
            model.get("output_idle_timeout_s"),
            DEFAULT_OUTPUT_IDLE_TIMEOUT,
            "model.output_idle_timeout_s",
        )?;
        let body = BodyOptions::parse(model)?;
        let api_key = model
            .get("api_key")
            .filter(|value| !value.is_null())
            .map(|value| sealed(value, API_KEY_FIELD))
            .transpose()?;
        let fixed_headers = parse_fixed(model.get("extra_headers"))?;
        let rules = Arc::new(parse_rules(model.get("response_header_forwarding"))?);
        let source = Arc::new(ModelSource {
            base_url,
            api_key,
            fixed_headers,
        });
        Ok(Self {
            identity,
            source,
            rules,
            timeout,
            output_idle_timeout,
            max_retries,
            body,
        })
    }

    /// RV-01/RV-04. Apply the ordinary model shape and permit only passive
    /// sampling options in the reviewer's extension object.
    pub fn parse_reviewer(model: &Value) -> Result<Self, ConfigError> {
        let parsed = Self::parse(model)?;
        if crate::model_http::parse_http_endpoint(&parsed.source.base_url).is_none() {
            return Err(ConfigError("model.base_url"));
        }
        if parsed.identity.name.len() > 1_024 {
            return Err(ConfigError("model.name"));
        }
        if parsed.body.extra_body.iter().any(|(key, value)| !match key.as_str() {
            "top_p" | "top_k" | "seed" => value.is_number(),
            "reasoning_effort" => matches!(value.as_str(), Some("minimal" | "low" | "medium" | "high")),
            _ => false,
        }) {
            return Err(ConfigError("model.extra_body"));
        }
        Ok(parsed)
    }

    pub fn identity(&self) -> &ModelIdentity {
        &self.identity
    }

    pub const fn max_retries(&self) -> u64 {
        self.max_retries
    }

    pub const fn timeout(&self) -> Duration {
        self.timeout
    }

    pub const fn output_idle_timeout(&self) -> Duration {
        self.output_idle_timeout
    }

    pub(super) fn prepare(
        &self,
        session: &str,
        secrets: Option<&dyn ModelSecretOpener>,
    ) -> Result<ResponsesConfig, ModelFailure> {
        let credentials = self.source.open(secrets)?;
        let mut config = ResponsesConfig::new(
            &self.source.base_url,
            &self.identity.name,
            self.timeout,
            self.output_idle_timeout,
        );
        config.api_key = credentials.api_key;
        config.extra_headers = credentials.fixed_headers;
        config.session_id = Some(session.into());
        self.body.apply(&mut config);
        config.response_header_forwarding = self
            .rules
            .iter()
            .map(|(from, to)| (from.clone(), to.clone()))
            .collect();
        Ok(config)
    }
}

pub(super) struct ModelSource {
    pub base_url: String,
    api_key: Option<Value>,
    fixed_headers: BTreeMap<String, FixedHeader>,
}

struct FixedHeader {
    original_name: String,
    value: HeaderInput,
}

enum HeaderInput {
    Plain(String),
    Sealed(Value),
}

struct OutboundCredentials {
    api_key: Option<String>,
    fixed_headers: Vec<(String, String)>,
}

impl ModelSource {
    fn open(
        &self,
        secrets: Option<&dyn ModelSecretOpener>,
    ) -> Result<OutboundCredentials, ModelFailure> {
        let api_key = self
            .api_key
            .as_ref()
            .map(|value| open(secrets, API_KEY_FIELD, API_KEY_FIELD, value))
            .transpose()?
            .filter(|value| !value.is_empty());
        let fixed_headers = self
            .fixed_headers
            .iter()
            .map(|(name, header)| {
                let value = match &header.value {
                    HeaderInput::Plain(value) => value.clone(),
                    HeaderInput::Sealed(value) => {
                        let path = format!("{FIXED_HEADERS_FIELD}.{}", header.original_name);
                        open(secrets, &path, FIXED_HEADERS_FIELD, value)?
                    }
                };
                Ok((name.clone(), value))
            })
            .collect::<Result<_, ModelFailure>>()?;
        Ok(OutboundCredentials {
            api_key,
            fixed_headers,
        })
    }
}

fn open(
    secrets: Option<&dyn ModelSecretOpener>,
    path: &str,
    field: &'static str,
    value: &Value,
) -> Result<String, ModelFailure> {
    let secrets = secrets
        .ok_or_else(|| ModelFailure::preparation(FailureReason::SecretUnavailable(field)))?;
    secrets
        .open(path, value)
        .map_err(|_| ModelFailure::preparation(FailureReason::SecretOpen(field)))
}

fn sealed(value: &Value, field: &'static str) -> Result<Value, ConfigError> {
    let is_sealed = value
        .as_object()
        .filter(|outer| outer.len() == 1)
        .and_then(|outer| outer.get("$secret"))
        .and_then(Value::as_object)
        .is_some_and(|inner| {
            ["kid", "nonce", "ct"]
                .iter()
                .all(|key| inner.get(*key).is_some_and(Value::is_string))
        });
    if !is_sealed {
        return Err(ConfigError(field));
    }
    Ok(value.clone())
}

fn parse_fixed(value: Option<&Value>) -> Result<BTreeMap<String, FixedHeader>, ConfigError> {
    let mut headers = BTreeMap::new();
    if let Some(value) = value {
        let map = value.as_object().ok_or(ConfigError(FIXED_HEADERS_FIELD))?;
        for (name, value) in map {
            let normalized = header_name(name, FIXED_HEADERS_FIELD)?;
            let value = match value {
                Value::String(value) => HeaderInput::Plain(value.clone()),
                value => HeaderInput::Sealed(sealed(value, FIXED_HEADERS_FIELD)?),
            };
            if headers
                .insert(
                    normalized,
                    FixedHeader {
                        original_name: name.clone(),
                        value,
                    },
                )
                .is_some()
            {
                return Err(ConfigError(FIXED_HEADERS_FIELD));
            }
        }
    }
    Ok(headers)
}

fn parse_rules(value: Option<&Value>) -> Result<BTreeMap<String, String>, ConfigError> {
    let mut rules = BTreeMap::new();
    if let Some(value) = value {
        let map = value.as_object().ok_or(ConfigError(FORWARDING_FIELD))?;
        for (source, target) in map {
            let source = header_name(source, FORWARDING_FIELD)?;
            let target = header_name(
                target.as_str().ok_or(ConfigError(FORWARDING_FIELD))?,
                FORWARDING_FIELD,
            )?;
            if rules.insert(source, target).is_some() {
                return Err(ConfigError(FORWARDING_FIELD));
            }
        }
    }
    Ok(rules)
}

fn header_name(name: &str, field: &'static str) -> Result<String, ConfigError> {
    HeaderName::from_bytes(name.as_bytes())
        .map(|value| value.as_str().to_owned())
        .map_err(|_| ConfigError(field))
}

fn required_string(value: Option<&Value>, field: &'static str) -> Result<String, ConfigError> {
    value
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(str::to_owned)
        .ok_or(ConfigError(field))
}

fn duration(
    value: Option<&Value>,
    default: Duration,
    field: &'static str,
) -> Result<Duration, ConfigError> {
    let Some(value) = value else {
        return Ok(default);
    };
    let duration = value
        .as_f64()
        .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
        .filter(|duration| !duration.is_zero());
    duration.ok_or(ConfigError(field))
}
