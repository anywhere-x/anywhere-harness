//! Adapter boundary to the Engine's authenticated reverse Device transport.

use std::{future::Future, sync::Arc};

use anywhere_engine_core::PortFuture;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use tokio::time::Instant;

use crate::device_endpoint::{
    Certainty, DispatchStage, Failure, Generation, OwnerClock, Path, ProductGeneration, Reply,
    SendDeadline, SendGate,
};

use super::http::{DeviceError, code};

/// The broker owns current routes, the connection fence, and transport certainty.
pub(crate) trait ReverseDeviceClient: Send + Sync {
    /// Read the broker's authenticated route registry without contacting a Device.
    fn matches_generation<'a>(
        &'a self,
        _product: &'a ProductGeneration,
        _endpoint: &'a str,
        _generation: &'a Generation,
    ) -> PortFuture<'a, bool> {
        Box::pin(std::future::ready(false))
    }

    fn call<'a>(
        &'a self,
        product: &'a ProductGeneration,
        endpoint: &'a str,
        path: Path,
        body: Option<Map<String, Value>>,
        pinned: Option<&'a Generation>,
        deadline: Option<SendDeadline<'a>>,
        gate: Option<SendGate<'a>>,
    ) -> PortFuture<'a, Result<Reply, Failure>>;
}

pub(super) struct Route {
    client: Arc<dyn ReverseDeviceClient>,
    endpoint: String,
    product: ProductGeneration,
    generation: Generation,
    owner_clock: Option<OwnerClock>,
}

impl Route {
    pub(super) async fn discover<T: DeserializeOwned>(
        client: Arc<dyn ReverseDeviceClient>,
        endpoint: &str,
        product: ProductGeneration,
    ) -> Result<(Self, T), DeviceError> {
        let reply = client
            .call(&product, endpoint, Path::Identity, None, None, None, None)
            .await
            .map_err(transport_failure)?;
        if reply
            .body
            .get("runtime_instance_id")
            .and_then(Value::as_str)
            != Some(&reply.generation.runtime_instance_id)
        {
            return Err(DeviceError::invalid_receipt());
        }
        let identity = serde_json::from_value(Value::Object(reply.body))
            .map_err(|_| DeviceError::invalid_receipt())?;
        let route = Self {
            client,
            endpoint: endpoint.into(),
            product,
            generation: reply.generation,
            owner_clock: reply.owner_clock,
        };
        Ok((route, identity))
    }

    pub(super) fn generation(&self) -> &Generation {
        &self.generation
    }

    pub(super) fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub(super) async fn exchange<
        T: DeserializeOwned,
        F: Future<Output = Result<(), DeviceError>> + Send,
    >(
        &self,
        body: Map<String, Value>,
        deadline: Option<Instant>,
        gate: Option<&(dyn Fn() -> F + Send + Sync)>,
    ) -> Result<T, DeviceError> {
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(DeviceError::before_send("REQUEST_EXPIRED"));
        }
        let send_by = deadline.map(|at| SendDeadline {
            at,
            owner_clock: self.owner_clock.as_ref(),
        });
        // The transport gate adds the send window to the caller's durable
        // authority and projects its refusal onto the wire stage.
        let transport = gate.map(|check| {
            let window = deadline;
            move || -> PortFuture<'_, Result<(), Failure>> {
                Box::pin(async move {
                    if window.is_some_and(|at| Instant::now() >= at) {
                        return Err(Failure::refused("REQUEST_EXPIRED"));
                    }
                    check()
                        .await
                        .map_err(|error| Failure::refused(error.code))?;
                    Ok(())
                })
            }
        });
        let transport = transport.as_ref().map(|gate| gate as SendGate<'_>);
        let reply = self
            .client
            .call(
                &self.product,
                &self.endpoint,
                Path::Operation,
                Some(body),
                Some(&self.generation),
                send_by,
                transport,
            )
            .await
            .map_err(transport_failure)?;
        if reply.generation != self.generation {
            return Err(DeviceError::invalid_receipt());
        }
        serde_json::from_value(Value::Object(reply.body))
            .map_err(|_| DeviceError::invalid_receipt())
    }
}

fn transport_failure(error: Failure) -> DeviceError {
    let code = code(&error.code).unwrap_or("DEVICE_PROTOCOL_VIOLATION");
    match (error.dispatch_stage, error.result_certainty) {
        (DispatchStage::NotSent, Certainty::NotExecuted) => DeviceError::before_send(code),
        (DispatchStage::Sent, certainty) => DeviceError::sent(code, certainty),
        _ => DeviceError::unconfirmed(code),
    }
}
