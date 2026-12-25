//! Product process calls over the same private Runtime binding used at launch.

use super::*;

impl LocalDevice {
    pub(in super::super) async fn terminate_process<F: Future<Output = Result<(), DeviceError>>>(
        &self,
        id: &str,
        params: Value,
        deadline: Instant,
        authorize: impl FnMut() -> F,
    ) -> Result<Value, DeviceError> {
        self.require_process_access("process.terminate")?;
        let slot = tokio::time::timeout_at(deadline, self.runtime.reserve())
            .await
            .map_err(|_| known("REQUEST_EXPIRED"))??;
        self.runtime
            .call_at_head(slot, &self.identity, id, "process.terminate", params, deadline, authorize)
            .await?
            .decode()
    }

    pub(in super::super) async fn process_log_file<F: Future<Output = Result<(), DeviceError>>>(
        &self,
        id: &str,
        path: &str,
        range: Option<(u64, u64)>,
        mut authorize: impl FnMut() -> F,
    ) -> Result<Value, DeviceError> {
        let scope = self.runtime.scope.get().ok_or_else(unavailable)?;
        if !scope.permits("file.read") || !scope.permits("file.stat") {
            return Err(known("PERMISSION_DENIED"));
        }
        self.require_process_access("file.read")?;
        let stat = self
            .stat_fenced(&format!("{id}-stat"), path, PathAccess::Read, &mut authorize)
            .await?;
        if !stat.exists || stat.kind != Some(EntryType::File) {
            return Err(known("PROCESS_LOG_UNAVAILABLE"));
        }
        let Some((offset, length)) = range else {
            return Ok(json!({"size": stat.size.ok_or_else(|| known("DEVICE_PROTOCOL_VIOLATION"))?}));
        };
        let params = json!({
            "root": self.root,
            "path": stat.resolved_path,
            "offset": offset,
            "length": length.min(self.runtime.max_file_bytes as u64),
        });
        let slot = self.runtime.reserve().await?;
        self.runtime
            .call_at_head(
                slot,
                &self.identity,
                id,
                "file.read",
                params,
                Instant::now() + IO_DEADLINE,
                authorize,
            )
            .await?
            .decode()
    }

    pub(super) fn require_process_access(&self, operation: &str) -> Result<(), DeviceError> {
        let runtime = &self.runtime;
        if !runtime.available() {
            return Err(unavailable());
        }
        if runtime
            .scope
            .get()
            .is_none_or(|scope| !scope.permits(operation))
        {
            return Err(known("PERMISSION_DENIED"));
        }
        Ok(())
    }
}
