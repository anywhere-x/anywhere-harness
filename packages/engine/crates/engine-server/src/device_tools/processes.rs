//! Background observers use the registration's workspace under current authority.

use std::sync::Arc;

use anywhere_engine_core::PortFuture;
use anywhere_engine_store::store::background_process::{BackgroundProcess, BackgroundProcessStore};

use crate::{
    device_endpoint::Certainty,
    maintenance::background_process::{
        AuthenticatedDevice, ObservationUnavailable, ProcessDevice, ProcessReceipt, ProcessRequest, ProcessTransport,
        RpcSlot,
    },
    secrets::SecretCodec,
};

use super::{
    DevicePrincipal, DeviceTools,
    config::{DeviceConfig, workspace_in},
    http::{DeviceError, ProcessAdmission, Scope},
    local::LocalIdentity,
};

pub(crate) struct ProcessDevices<S> {
    store: S,
    tools: DeviceTools,
    secrets: Arc<SecretCodec>,
}

impl<S> ProcessDevices<S> {
    pub(crate) fn new(store: S, tools: DeviceTools, secrets: Arc<SecretCodec>) -> Self {
        Self {
            store,
            tools,
            secrets,
        }
    }
}

impl<S: BackgroundProcessStore + 'static> ProcessDevice for ProcessDevices<S> {
    async fn declared_secrets(&self, registered: &BackgroundProcess) -> Vec<zeroize::Zeroizing<String>> {
        let Ok(Some(source)) = self.store.background_process_config(&registered.identity).await else {
            return Vec::new();
        };
        let (values, _blocked) = crate::secrets::redaction::secret_values(&source.value, &|envelope| {
            self.secrets.open_string(envelope).ok().map(zeroize::Zeroizing::new)
        });
        values
    }

    async fn request(
        &self,
        registered: &BackgroundProcess,
        binding: Option<&AuthenticatedDevice>,
        operation: ProcessRequest,
        slot: RpcSlot,
    ) -> Result<ProcessReceipt, ObservationUnavailable> {
        let identity = &registered.identity;
        let workspace = registered
            .workspace_id
            .as_deref()
            .ok_or(ObservationUnavailable)?;
        let source = self
            .store
            .background_process_config(identity)
            .await
            .map_err(|_| ObservationUnavailable)?
            .ok_or(ObservationUnavailable)?;
        let (configured_id, _) =
            workspace_in(&source.value, workspace).map_err(|_| ObservationUnavailable)?;
        if configured_id != identity.device_id {
            return Err(ObservationUnavailable);
        }
        let mut device = DeviceConfig::find_in(&source.value, &configured_id)
            .map_err(|_| ObservationUnavailable)?;
        let original_stable = identity
            .stable_device_id
            .as_deref()
            .or_else(|| binding.map(|binding| binding.stable_device_id.as_str()));
        pin_stable_device(&mut device, original_stable)?;

        let principal: DevicePrincipal = source.provenance.clone().into();
        let scope = Scope {
            principal: &principal,
            session_id: &identity.key.session_id,
            agent_id: &identity.key.agent_id,
        };
        let current = || -> PortFuture<'_, bool> {
            Box::pin(async {
                self.store
                    .background_process_config(identity)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|next| {
                        next.config_seq == source.config_seq
                            && next.provenance == source.provenance
                            && next.value == source.value
                    })
            })
        };
        let request_id = format!("bp-{:032x}", rand::random::<u128>());
        let (route_identity, result) = match &device {
            DeviceConfig::Local { root, .. } => {
                let (name, params) = operation.wire(identity, ProcessTransport::Local);
                // The observation is made for the Run that registered the
                // process, so it carries that Run's identity: the same
                // principal and the same session/agent the route check uses.
                let local_scope = Scope {
                    principal: &principal,
                    session_id: &identity.key.session_id,
                    agent_id: &identity.key.agent_id,
                };
                let local_identity = LocalIdentity::for_run(&local_scope);
                let local_slot = self.tools.local.as_ref().ok_or(ObservationUnavailable)?;
                let local = local_slot.current().bind(root, local_identity)
                    .ok_or(ObservationUnavailable)?;
                let (stable, runtime) = local.process_identity().ok_or(ObservationUnavailable)?;
                let route = authenticated_route(registered, binding, operation, stable, runtime)?;
                if operation == ProcessRequest::Status
                    && let Some(observed) = local_slot.retired_process(&local, identity)
                {
                    return if current().await {
                        Ok(ProcessReceipt::runtime_ended(route, observed))
                    } else {
                        Err(ObservationUnavailable)
                    };
                }
                let result = local
                    .observe_process(name, &request_id, params, current(), slot)
                    .await;
                (route, result)
            }
            DeviceConfig::Http(_) | DeviceConfig::Ws(_) => {
                let (name, params) = operation.wire(identity, ProcessTransport::Network);
                let _slot = slot;
                let admission = ProcessAdmission {
                    scope: &scope,
                    current: &current,
                };
                let remote = self
                    .tools
                    .http
                    .connect_process(
                        &device,
                        self.tools.reverse.clone(),
                        admission,
                        &format!("{request_id}-facts"),
                        self.secrets.as_ref(),
                    )
                    .await
                    .map_err(|_| ObservationUnavailable)?;
                let (stable, runtime) = remote.process_identity();
                let route = authenticated_route(registered, binding, operation, stable, runtime)?;
                let result = remote
                    .observe_process(admission, &request_id, name, params)
                    .await;
                (route, result)
            }
        };
        if !current().await {
            return Err(ObservationUnavailable);
        }
        receipt(route_identity, operation, result)
    }
}

fn pin_stable_device(
    device: &mut DeviceConfig,
    original: Option<&str>,
) -> Result<(), ObservationUnavailable> {
    if let Some(original) = original {
        let expected = match device {
            DeviceConfig::Http(config) => &mut config.device_id,
            DeviceConfig::Ws(config) => &mut config.device_id,
            DeviceConfig::Local { .. } => return Ok(()),
        };
        if expected
            .as_deref()
            .is_some_and(|expected| expected != original)
        {
            return Err(ObservationUnavailable);
        }
        *expected = Some(original.to_owned());
    }
    Ok(())
}

fn authenticated_route(
    registered: &BackgroundProcess,
    binding: Option<&AuthenticatedDevice>,
    operation: ProcessRequest,
    stable: &str,
    runtime: &str,
) -> Result<AuthenticatedDevice, ObservationUnavailable> {
    let original = &registered.identity;
    if original
        .stable_device_id
        .as_deref()
        .is_some_and(|id| id != stable)
        || binding.is_some_and(|old| old.stable_device_id != stable)
    {
        return Err(ObservationUnavailable);
    }
    let route = AuthenticatedDevice {
        device_id: original.device_id.clone(),
        stable_device_id: stable.into(),
        runtime_instance_id: runtime.into(),
    };
    if operation != ProcessRequest::Status && binding != Some(&route) {
        return Err(ObservationUnavailable);
    }
    Ok(route)
}

fn receipt(
    route: AuthenticatedDevice,
    operation: ProcessRequest,
    result: Result<serde_json::Value, DeviceError>,
) -> Result<ProcessReceipt, ObservationUnavailable> {
    match result {
        Ok(result) => ProcessReceipt::completed(route, operation, result),
        Err(error)
            if error.receipt_verified && error.result_certainty == Certainty::NotExecuted =>
        {
            ProcessReceipt::failed(route, error.code)
        }
        Err(_) => Err(ObservationUnavailable),
    }
}
