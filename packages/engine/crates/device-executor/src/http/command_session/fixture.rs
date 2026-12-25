//! Enrollment for the private HTTP STDIO MCP test fixture.

use std::{env, path::PathBuf};

use serde::Deserialize;
use serde_json::Value;

use super::{Invocation, mcp};
use crate::{http::{StartupError, wire::{self, Envelope}}, local_ipc::Fault};

const BOOTSTRAP: &str = "ANYWHERE_PRIVATE_HTTP_STDIO_MCP";
const MAX_BOOTSTRAP_BYTES: usize = 8192;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bootstrap {
    cwd: PathBuf,
    grants: Vec<String>,
    product_id: String,
    sessions: Vec<String>,
}

pub(super) struct FixtureMcp {
    pool: mcp::McpPool,
    product_id: String,
    sessions: Vec<String>,
}

impl FixtureMcp {
    pub(super) fn from_host() -> Result<Option<Self>, StartupError> {
        let value = match env::var(BOOTSTRAP) {
            Ok(value) if value.len() <= MAX_BOOTSTRAP_BYTES => value,
            Err(env::VarError::NotPresent) => return Ok(None),
            _ => return Err(StartupError::Arguments),
        };
        let proof: Bootstrap = serde_json::from_str(&value).map_err(|_| StartupError::Arguments)?;
        if !wire::id(&proof.product_id) || proof.sessions.is_empty() || proof.sessions.iter().any(|id| !wire::id(id)) {
            return Err(StartupError::Arguments);
        }
        let pool = mcp::McpPool::managed().map_err(|_| StartupError::Arguments)?;
        Ok(Some(Self { pool, product_id: proof.product_id, sessions: proof.sessions }))
    }

    pub(super) fn dispatch(
        &self,
        call: Invocation<'_>,
        request: &Envelope,
        namespace: Option<&str>,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let enrolled = request.authorization.product_session().is_some_and(|(product, session)| {
            product == self.product_id && self.sessions.iter().any(|id| id == session)
        });
        if !enrolled {
            return Err(Fault::rejected("PERMISSION_DENIED", "Private MCP fixture caller is not enrolled"));
        }
        self.pool.dispatch(mcp::Invocation {
            runtime_instance_id: call.device.runtime_instance_id(),
            request_id: call.request_id,
            namespace: namespace.ok_or_else(super::denied)?,
            authorization_domain: None,
            operation: call.operation,
            params: call.params,
        }, recheck, cancelled)
    }

    pub(super) fn finish(&self) -> bool {
        self.pool.finish()
    }
}
