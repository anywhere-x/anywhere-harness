//! DO-01..DO-11 product operations through the selected Device.

use anywhere_engine_core::PortFuture;
use anywhere_engine_store::store::ProductSource;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::{
    device_endpoint::{Certainty, DispatchStage, ProductGeneration},
    secrets::SecretCodec,
};

use super::{
    DeviceTools, OpenCredential,
    config::DeviceConfig,
    http::{Connected, DeviceError, WriteResult, identifier},
    local::{LocalDevice, LocalIdentity},
    valid_publication,
};

#[derive(Clone, Copy)]
pub(crate) struct ProductDeviceContext<'a> {
    pub(crate) product: ProductSource<'a>,
    pub(crate) authorization_context_id: &'a str,
}

pub(crate) trait ProductDeviceAuthority: Sync {
    fn authorize<'a>(&'a self, source: ProductSource<'a>) -> PortFuture<'a, bool>;
}

#[derive(Clone, Copy)]
pub(super) struct ProductAdmission<'a> {
    pub(super) context: ProductDeviceContext<'a>,
    pub(super) authority: &'a dyn ProductDeviceAuthority,
}

impl ProductAdmission<'_> {
    pub(super) fn generation(self) -> ProductGeneration {
        let source = self.context.product;
        ProductGeneration {
            id: source.product_id.to_owned(),
            auth_version: source.product_auth_version,
            key_version: source.product_key_version,
        }
    }

    pub(super) fn auth_context(self) -> Value {
        let source = self.context.product;
        json!({
            "kind":"direct_device", "product_id":source.product_id,
            "product_auth_version":source.product_auth_version.to_string(),
            "product_key_version":source.product_key_version.to_string(),
            "authorization_context_id":self.context.authorization_context_id,
        })
    }

    pub(super) async fn check(self) -> Result<(), DeviceError> {
        if self.authority.authorize(self.context.product).await {
            Ok(())
        } else {
            Err(DeviceError::before_send("AUTHORIZATION_REVOKED"))
        }
    }
}

pub(crate) struct ProductConnection<'a> {
    admission: ProductAdmission<'a>,
    device: ProductBinding,
    identity: Value,
    facts: Value,
    root: String,
}

enum ProductBinding {
    Remote(Connected),
    Local(LocalDevice),
}

pub(crate) struct ProductDeviceReply {
    pub(crate) result: Value,
    pub(crate) dispatch_stage: DispatchStage,
    pub(crate) result_certainty: Certainty,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ProductDeviceFailure {
    pub(crate) code: &'static str,
    pub(crate) dispatch_stage: DispatchStage,
    pub(crate) result_certainty: Certainty,
    /// The device returned a validated operation response containing this error.
    pub(crate) receipt_verified: bool,
}

impl From<DeviceError> for ProductDeviceFailure {
    fn from(error: DeviceError) -> Self {
        Self {
            code: error.code,
            dispatch_stage: error.dispatch_stage,
            result_certainty: error.result_certainty,
            receipt_verified: error.receipt_verified,
        }
    }
}

impl DeviceTools {
    pub(crate) async fn connect_product<'a>(
        &self,
        device: &Map<String, Value>,
        context: ProductDeviceContext<'a>,
        request_id: &str,
        probe_sandbox: bool,
        secrets: &SecretCodec,
        authority: &'a dyn ProductDeviceAuthority,
    ) -> Result<ProductConnection<'a>, ProductDeviceFailure> {
        let source = context.product;
        if !identifier(source.product_id)
            || source.product_auth_version <= 0
            || source.product_key_version <= 0
            || !source.expires_at.is_finite()
            || source.expires_at <= 0.0
            || !identifier(context.authorization_context_id)
            || !identifier(request_id)
        {
            return Err(DeviceError::before_send("INVALID_ARGUMENT").into());
        }
        let definition = DeviceConfig::parse(Value::Object(device.clone()))
            .map_err(|_| DeviceError::before_send("INVALID_ARGUMENT"))?;
        let root = definition.root().to_owned();
        let admission = ProductAdmission { context, authority };
        admission.check().await?;
        let (mut device, identity, facts) = match definition {
            DeviceConfig::Http(definition) => {
                let (device, identity, facts) = self
                    .http
                    .product_http(&definition, admission, request_id, || {
                        secrets.open(&definition.token)
                    })
                    .await?;
                (ProductBinding::Remote(device), identity, facts)
            }
            DeviceConfig::Ws(definition) => {
                let client = self
                    .reverse
                    .clone()
                    .ok_or(DeviceError::before_send("DEVICE_UNAVAILABLE"))?;
                let (device, identity, facts) = self
                    .http
                    .product_reverse(client, &definition, admission, request_id, || {
                        secrets.open(&definition.token)
                    })
                    .await?;
                (ProductBinding::Remote(device), identity, facts)
            }
            DeviceConfig::Local { root, .. } => {
                // A product call carries its own Direct context: the
                // authorization context id and, when it has one, the product.
                // It has no Run, so it names none.
                let local_identity = LocalIdentity::for_product(admission);
                let mut device = self
                    .local
                    .as_ref()
                    .and_then(|runtime| runtime.current().bind(&root, local_identity))
                    .ok_or(DeviceError::before_send("DEVICE_UNAVAILABLE"))?;
                device.read_sandbox(&format!("local-sandbox-{request_id}"), false).await?;
                let (identity, facts) = device.product_facts()?;
                (ProductBinding::Local(device), identity, facts)
            }
        };
        if probe_sandbox && let ProductBinding::Remote(device) = &mut device {
            device.prepare_product_sandbox(admission, request_id).await?;
        }
        Ok(ProductConnection {
            admission,
            device,
            identity,
            facts,
            root,
        })
    }
}

impl ProductConnection<'_> {
    pub(crate) fn identity(&self) -> &Value {
        &self.identity
    }

    pub(crate) fn facts(&self) -> &Value {
        &self.facts
    }

    pub(crate) async fn call(
        &self,
        request_id: &str,
        operation: &str,
        params: Map<String, Value>,
    ) -> Result<ProductDeviceReply, ProductDeviceFailure> {
        let operation =
            operation_name(operation).ok_or(DeviceError::before_send("DEVICE_UNSUPPORTED"))?;
        let mut params = params;
        if !identifier(request_id)
            || params.get("root").and_then(Value::as_str) != Some(&self.root)
        {
            return Err(DeviceError::before_send("INVALID_ARGUMENT").into());
        }
        if operation == "exec" {
            let os = match &self.device {
                ProductBinding::Remote(device) => device.os(),
                ProductBinding::Local(device) => device.os(),
            };
            let cwd = params
                .get("cwd")
                .and_then(Value::as_str)
                .and_then(|cwd| os.resolve(&self.root, cwd))
                .ok_or(DeviceError::before_send("INVALID_ARGUMENT"))?;
            params.insert("cwd".into(), json!(cwd));
        }
        let expected_write = if operation == "file.write" {
            if params.get("create_new").and_then(Value::as_bool) == Some(true)
                && self.facts["file_create_new"] != true
            {
                return Err(DeviceError::before_send("DEVICE_UNSUPPORTED").into());
            }
            let bytes = params
                .get("data_b64")
                .and_then(Value::as_str)
                .and_then(|data| STANDARD.decode(data).ok())
                .ok_or(DeviceError::before_send("INVALID_ARGUMENT"))?;
            Some((bytes.len(), format!("{:x}", Sha256::digest(&bytes))))
        } else {
            None
        };
        let result = match &self.device {
            ProductBinding::Remote(device) => {
                device
                    .product_call(self.admission, request_id, operation, params)
                    .await?
            }
            ProductBinding::Local(device) => {
                device
                    .product_call(self.admission, request_id, operation, params)
                    .await?
            }
        };
        if let Some((size, digest)) = expected_write {
            let receipt = serde_json::from_value::<WriteResult>(result.clone());
            if !receipt.is_ok_and(|receipt| valid_publication(&receipt, size, &digest)) {
                return Err(DeviceError::unconfirmed("RESULT_UNKNOWN").into());
            }
        }
        Ok(ProductDeviceReply {
            result,
            dispatch_stage: DispatchStage::Sent,
            result_certainty: Certainty::Known,
        })
    }
}

pub(super) fn device_operation(operation: &'static str, mut params: Value) -> (&'static str, Value) {
    let action = match operation {
        "file.mkdir" => "mkdir",
        "file.delete" => "delete",
        "file.move" => "move",
        _ => return (operation, params),
    };
    let root = params.as_object_mut().and_then(|fields| fields.remove("root")).unwrap_or(Value::Null);
    params["action"] = json!(action);
    ("exec", json!({"root":root,"file_mutation":params}))
}

fn operation_name(operation: &str) -> Option<&'static str> {
    [
        "file.list",
        "file.stat",
        "file.read",
        "file.write",
        "file.mkdir",
        "file.delete",
        "file.move",
        "exec",
    ]
    .into_iter()
    .find(|name| *name == operation)
}
