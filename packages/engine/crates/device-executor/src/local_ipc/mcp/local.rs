//! A dedicated Local pipe can stand for a single authenticated caller namespace.

use super::super::{Certainty, LocalDevice, Outcome, Request, SessionError, files};
use super::{Invocation, McpPool, OPERATIONS, not_sent};

/// Managed STDIO MCP for a Local Run binding. Every Local Run serves STDIO MCP
/// (DV-02): the shell, the processes and the MCP entry are the same promise, so
/// a device never has to be told to have it. HTTP MCP stays a separate lane,
/// because it is an outbound connection rather than a local launch.
pub(in crate::local_ipc) struct LocalMcp {
    pool: McpPool,
}

impl LocalMcp {
    /// A Local Run always has its managed MCP entry point.
    pub(in crate::local_ipc) fn new() -> Result<Self, SessionError> {
        let pool = McpPool::managed().map_err(|_| SessionError::StartupUnavailable)?;
        Ok(Self { pool })
    }

    pub(in crate::local_ipc) fn dispatch(
        binding: Option<&Self>,
        device: &LocalDevice,
        request: &Request<'_>,
        cancelled: &dyn Fn() -> bool,
    ) -> Outcome {
        let Some(binding) = binding else {
            return files::unsupported("STDIO MCP is unavailable on this Local binding").into();
        };
        if request.page.is_some() {
            return files::invalid("Only Local directory listing allows pagination").into();
        }
        let recheck = || {
            if cancelled() {
                return Err(not_sent());
            }
            device.validate_local_identity(request)
        };
        // The caller's own verified identity is the namespace instances are
        // keyed by: two sessions never reach each other's instances, and no
        // launcher-supplied value has to name it in advance.
        let namespace = match request.subject() {
            Ok(subject) => subject,
            Err(fault) => return fault.into(),
        };
        match binding.pool.dispatch(
            Invocation {
                runtime_instance_id: device.runtime_instance_id(),
                request_id: &request.request_id,
                namespace: &namespace,
                // HTTP MCP instances are bound to the same verified caller
                // identity: one caller's endpoint session is never another's.
                authorization_domain: Some(namespace.as_str()),
                operation: &request.operation,
                params: request.params,
            },
            &recheck,
            cancelled,
        ) {
            Ok(result) => Outcome::Completed {
                result,
                result_certainty: Certainty::Known,
                page: None,
            },
            Err(fault) => fault.into(),
        }
    }

    pub(in crate::local_ipc) fn operations(&self) -> &'static [&'static str] {
        OPERATIONS
    }

    pub(in crate::local_ipc) fn finish(&self) -> bool {
        self.pool.finish()
    }
}
