//! All targets have been authorized. Resolve content one section at a time so
//! later sections see earlier writes, and a failure retains the confirmed prefix.
use super::*;

struct Plan {
    path: String,
    from: Option<String>,
    kind: &'static str,
    before: Prior,
    after: Option<String>,
    destination_before: Option<Prior>,
}

async fn prior(device: &FileBinding, scope: &Scope<'_>, id: &str, path: &str) -> Prior {
    let stat = format!("{id}-stat");
    match device {
        FileBinding::Http(d) => prior_text_http(d, scope, &stat, id, path).await,
        FileBinding::Local(d, _) => prior_text_local(d, &stat, id, path).await,
    }
}

async fn unlink(
    device: &FileBinding,
    scope: &Scope<'_>,
    id: &str,
    path: &str,
    gate: Option<DeviceGate<'_>>,
) -> Result<(), DeviceError> {
    let reply = match device {
        FileBinding::Http(d) => d.unlink(scope, id, path, gate).await,
        FileBinding::Local(d, _) => d.unlink(id, path, gate).await,
    }?;
    if reply != json!({"deleted":true}) {
        return Err(DeviceError::invalid_receipt());
    }
    Ok(())
}

impl Plan {
    fn target(path: String, from: Option<String>, kind: &'static str) -> Self {
        Self {
            path,
            from,
            kind,
            before: Prior::Unreadable,
            after: None,
            destination_before: None,
        }
    }

    // Check target identity again immediately before processing this section.
    async fn prepare(
        &mut self,
        device: &FileBinding,
        scope: &Scope<'_>,
        call: &ToolCall,
        action: Action,
        read_id: &str,
    ) -> Result<(), ToolCompletion> {
        let source = self.from.as_deref().unwrap_or(&self.path);
        for (i, path) in std::iter::once(source)
            .chain(self.from.as_ref().map(|_| self.path.as_str()))
            .enumerate()
        {
            let fact = device
                .stat_for(
                    scope,
                    &format!("{read_id}-target-{i}"),
                    path,
                    PathAccess::Write,
                )
                .await
                .map_err(|err| failed(call, err.code))?;
            if fact.path != path || fact.kind.is_some_and(|kind| kind != EntryType::File) {
                return Err(result(
                    call,
                    "Patch target changed or is not a regular file.",
                    ToolStatus::Failed,
                ));
            }
            if i == 0 && !matches!(action.patch, Patch::Add(_)) && fact.kind.is_none() {
                return Err(failed(call, "PATH_NOT_FOUND"));
            }
        }
        match action.patch {
            Patch::Add(text) => {
                self.before = prior(device, scope, read_id, source).await;
                if !matches!(self.before, Prior::Missing) {
                    self.kind = "modified";
                }
                self.after = Some(text);
            }
            Patch::Delete => {
                self.before = prior(device, scope, read_id, source).await;
                if matches!(self.before, Prior::Missing) {
                    return Err(failed(call, "PATH_NOT_FOUND"));
                }
            }
            Patch::Update(hunks) => {
                let bytes = match device {
                    FileBinding::Http(d) => read_whole_http(d, scope, read_id, source).await,
                    FileBinding::Local(d, _) => d
                        .read_by_axis(read_id, source, 0, MAX_FILE_READ_BYTES, PathAccess::Write)
                        .await
                        .and_then(|reply| {
                            reply
                                .into_inline(0, MAX_FILE_READ_BYTES)
                                .filter(|p| p.eof)
                                .map(|p| p.bytes)
                                .ok_or_else(|| DeviceError::before_send("RESOURCE_EXHAUSTED"))
                        }),
                }
                .map_err(|e| failed(call, e.code))?;
                // Keep the upstream search off the asynchronous scheduler. The slot
                // stays with the CPU work even if the Run stops waiting for it.
                static MATCH_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);
                let slot = MATCH_SLOTS
                    .acquire()
                    .await
                    .expect("patch semaphore stays open");
                let count = hunks.len();
                let original = String::from_utf8(bytes)
                    .ok()
                    .filter(|s| !s.contains('\0'))
                    .ok_or_else(|| result(call, "Expected a UTF-8 file.", ToolStatus::Failed))?;
                let (original, updated) = tokio::task::spawn_blocking(move || {
                    let _slot = slot;
                    let updated = update(&original, &hunks);
                    (original, updated)
                })
                .await
                .map_err(|_| failed(call, "INTERNAL_ERROR"))?;
                self.after = Some(updated.map_err(|why| {
                    result(
                        call,
                        format!(
                            "hunk {}/{}: {}. Read the file and retry with complete lines.",
                            why.chunk, count, why.reason
                        ),
                        ToolStatus::Failed,
                    )
                })?);
                self.before = Prior::Text(original);
                if self.from.is_some() {
                    self.destination_before = Some(
                        prior(device, scope, &format!("{read_id}-destination"), &self.path).await,
                    );
                }
            }
        }
        Ok(())
    }

    async fn publish(
        &self,
        device: &FileBinding,
        scope: &Scope<'_>,
        id: &str,
        gate: Option<DeviceGate<'_>>,
    ) -> Result<(), DeviceError> {
        let path = &self.path;
        if let Some(updated) = &self.after {
            let write_id = format!("{id}-write");
            let reply: WriteResult = match device {
                FileBinding::Http(d) => {
                    d.call_gated(
                        scope,
                        &write_id,
                        "file.write",
                        path,
                        json!({"data_b64":STANDARD.encode(updated),"create_new":false}),
                        gate,
                    )
                    .await?
                }
                FileBinding::Local(d, _) => {
                    let slot = d.reserve().await?;
                    if let Some(check) = gate {
                        check().await?;
                    }
                    d.write(slot, &write_id, path, updated.as_bytes(), false)
                        .await?
                }
            };
            if !valid_publication(
                &reply,
                updated.len(),
                &format!("{:x}", Sha256::digest(updated.as_bytes())),
            ) {
                return Err(DeviceError::invalid_receipt());
            }
        } else if self.kind == "deleted" {
            return unlink(device, scope, id, path, gate).await;
        } else {
            return Err(DeviceError::before_send("INTERNAL_ERROR"));
        }
        Ok(())
    }

    async fn receipt(
        self,
        device: &str,
        outcome: &str,
        remaining: &mut usize,
    ) -> Map<String, Value> {
        let mut change = if outcome == "completed" {
            file_change::calculate(
                &self.path,
                device,
                self.before,
                self.after.unwrap_or_default().into_bytes(),
            )
            .await
        } else {
            None
        }
        .unwrap_or_else(|| {
            Map::from_iter([
                ("path".into(), json!(self.path)),
                ("device_id".into(), json!(device)),
                ("added".into(), Value::Null),
                ("removed".into(), Value::Null),
                ("patch".into(), json!("")),
                ("patch_truncated".into(), json!(true)),
            ])
        });
        change.insert("change".into(), json!(self.kind));
        change.insert("outcome".into(), json!(outcome));
        if let Some(source) = self.from {
            change.insert("from_path".into(), json!(source));
        }
        if let Some(uri) =
            anywhere_engine_store::resource_locator::device_file_uri(device, &self.path)
        {
            change.insert("uri".into(), json!(uri));
        }
        if let Some(Value::String(diff)) = change.get_mut("patch") {
            let truncated = diff.len() > *remaining;
            diff.truncate(diff.floor_char_boundary(*remaining));
            *remaining -= diff.len();
            if truncated {
                change.insert("patch_truncated".into(), json!(true));
            }
        }
        change
    }
}

pub(in crate::device_tools) async fn apply(
    device: &FileBinding,
    scope: &Scope<'_>,
    call: &ToolCall,
    device_id: &str,
    actions: Vec<Action>,
    paths: Vec<String>,
    request_id: impl Fn(&str) -> String + Sync,
    gate: Option<DeviceGate<'_>>,
) -> ToolCompletion {
    let batch = paths.len() > 1;
    let total = actions.len();
    // Scope checks are authorization, not content preflight. Do them for the
    // entire batch before the first publication, including both move endpoints.
    if let FileBinding::Local(d, _) = device {
        for ((_, kind), path) in targets(&actions).zip(&paths) {
            let op = match kind {
                Target::Delete => "file.delete",
                Target::Move => "file.move",
                _ => "file.write",
            };
            if let Err(e) = d.check_patch(op, path) {
                return failed(call, e.code);
            }
            if kind == Target::Move
                && let Err(e) = d.check_patch("file.delete", path)
            {
                return failed(call, e.code);
            }
            if kind == Target::Destination
                && let Err(e) = d.check_patch("file.move", path)
            {
                return failed(call, e.code);
            }
        }
    }
    let mut paths = paths.into_iter();
    let mut changes = Vec::new();
    let mut remaining = file_change::PATCH_LIMIT;
    let mut status = ToolStatus::Completed;
    let mut summary = Vec::new();
    let (mut original_bytes, mut result_bytes) = (0, 0);
    for (i, action) in actions.into_iter().enumerate() {
        let source = paths.next().expect("frozen source");
        let mut plan = if action.destination.is_some() {
            Plan::target(
                paths.next().expect("frozen destination"),
                Some(source),
                "moved",
            )
        } else {
            let kind = match &action.patch {
                Patch::Add(_) => "created",
                Patch::Delete => "deleted",
                Patch::Update(_) => "modified",
            };
            Plan::target(source, None, kind)
        };
        if status != ToolStatus::Completed {
            changes.push(plan.receipt(device_id, "skipped", &mut remaining).await);
            continue;
        }
        let input_path = action.path.clone();
        let id = request_id(&format!("patch-publish-{i}"));
        let attempt = async {
            plan.prepare(
                device,
                scope,
                call,
                action,
                &request_id(&format!("patch-read-{i}")),
            )
            .await?;
            original_bytes += plan.before.before().map_or(0, str::len)
                + plan
                    .destination_before
                    .as_ref()
                    .and_then(Prior::before)
                    .map_or(0, str::len);
            result_bytes += plan.after.as_ref().map_or(0, String::len);
            if original_bytes.max(result_bytes) > MAX_FILE_READ_BYTES as usize {
                return Err(result(
                    call,
                    "Patch exceeds the 16 MiB file budget.",
                    ToolStatus::Failed,
                ));
            }
            plan.publish(device, scope, &id, gate).await.map_err(|e| {
                if e.uncertain() {
                    ToolCompletion::Unknown
                } else {
                    failed(call, e.code)
                }
            })?;
            if let Some(source) = plan.from.as_deref()
                && let Err(e) = unlink(device, scope, &format!("{id}-unlink"), source, gate).await
            {
                // The destination is durable even when the source removal fails.
                let before = plan
                    .destination_before
                    .take()
                    .expect("move destination prior");
                let kind = if matches!(before, Prior::Missing) {
                    "created"
                } else {
                    "modified"
                };
                let mut target = Plan::target(plan.path.clone(), None, kind);
                target.before = before;
                target.after = plan.after.take();
                changes.push(target.receipt(device_id, "completed", &mut remaining).await);
                summary.push(format!("completed: {kind} {}", plan.path));
                plan = Plan::target(source.to_owned(), None, "deleted");
                return Err(if e.uncertain() {
                    ToolCompletion::Unknown
                } else {
                    failed(call, e.code)
                });
            }
            Ok(())
        }
        .await;
        match attempt {
            Ok(()) => summary.push(format!("completed: {} {}", plan.kind, plan.path)),
            Err(error) => {
                if !batch {
                    return match error {
                        ToolCompletion::Result(mut message) => {
                            message.content = format!("file 1/1: {}: {}", input_path, message.content);
                            ToolCompletion::Result(message)
                        }
                        other => other,
                    };
                }
                let reason = match error {
                    ToolCompletion::Result(message) => {
                        status = ToolStatus::Failed;
                        message.content
                    }
                    ToolCompletion::Unknown => {
                        status = ToolStatus::Interrupted;
                        "RESULT_UNKNOWN".to_owned()
                    }
                    other => return other,
                };
                let message = format!("file {}/{}: {}: {}", i + 1, total, input_path, reason);
                summary.push(message);
            }
        }
        if !batch && matches!(plan.before, Prior::Binary | Prior::Unreadable) {
            return result(
                call,
                if plan.kind == "deleted" {
                    "deleted"
                } else {
                    "written"
                },
                ToolStatus::Completed,
            );
        }
        changes.push(
            plan.receipt(device_id, status.as_str(), &mut remaining)
                .await,
        );
    }
    if !batch {
        let mut file_change = changes.pop().expect("single receipt");
        file_change.remove("outcome");
        let notice = match file_change["change"].as_str() {
            Some("created") => "written",
            Some("deleted") => "deleted",
            _ => "edited",
        };
        return ToolCompletion::WithFileChange {
            result: ToolMessage::new(call, notice, status),
            file_change,
        };
    }
    ToolCompletion::WithFileChanges {
        result: ToolMessage::new(call, summary.join("\n"), status),
        file_changes: changes,
    }
}
