//! Build a public interval from its committed changes without another checkout.
use super::projection::CommitPlan;
use crate::store::{
    RunVersion,
    observe::{
        AgentStatus, AgentSummary, CompletedRun, ObserveTarget, TimelineEntry,
        agent::AgentParts,
        decode_public_metadata,
        docs::{CommitDocs, DocsBatch, DocsScope},
    },
};

/// R-06. The session owner and the agent columns the commit leaves unchanged,
/// read by the fence of a main agent's checkpoint. Together with the
/// plan they give the agent document its committed value without another read.
pub(crate) struct Publication {
    pub(crate) product_id: String,
    /// The stored tool source summaries. A text-only final batch discovers no
    /// source, so this is the committed list.
    pub(crate) tool_sources: Option<String>,
    pub(crate) inherited_subagents: Option<String>,
    pub(crate) config: Option<String>,
    pub(crate) config_request_id: Option<String>,
    pub(crate) metadata: Option<String>,
    pub(crate) last_title: Option<String>,
    pub(crate) started_at: Option<f64>,
    pub(crate) last_input_at: Option<f64>,
}

/// R-06. Direct publication is limited to complete, unblocked main-agent
/// checkpoints. The locked row supplies the stable fields, the plan supplies
/// all changes. The worker still checks watch interest and interval coverage.
pub(crate) fn direct_observation(
    publication: Option<&Option<Publication>>,
    target: ObserveTarget<'_>,
    run_id: &str,
    previous: RunVersion,
    plan: &CommitPlan<'_>,
    entries: Option<Vec<TimelineEntry>>,
) -> Option<std::sync::Arc<DocsBatch>> {
    let publication = publication?.as_ref()?;
    let outcome = plan.terminal.as_ref().map(|end| end.outcome);
    let occurred_at = plan.delta.occurred_at;
    // A usage the batch did not complete leaves the context usage to the read
    // path, which alone can estimate it.
    let context_used = plan.delta.context_used?;
    let (from_rev, to_rev) = (
        i64::try_from(previous.revision).ok()?,
        i64::try_from(plan.version.revision).ok()?,
    );
    if plan.delta.workspaces.is_some()
        || plan.delta.context_archive_seq.unwrap_or(0) != 0
        || plan.rows.iter().any(|row| row.background_process.is_some())
    {
        return None;
    }
    let scope = DocsScope::new(target, &publication.product_id);
    let entries = entries?;
    let docs = CommitDocs::capture(scope, from_rev, to_rev, entries.len(), || Some(entries))?;
    let (status, last_completed, tool_call_ids) = match outcome {
        Some("completed") => (
            AgentStatus::Idle,
            Some(CompletedRun {
                run_id: run_id.to_owned(),
                outcome: "completed".to_owned(),
                ended_at: occurred_at,
            }),
            Vec::new(),
        ),
        None => {
            let mut active = Vec::new();
            for tool in plan.open.iter().flat_map(|open| &open.tools) {
                if tool.block.is_some() {
                    return None;
                }
                if let Some(seq) = tool.dispatched
                    && tool.ended.is_none()
                {
                    active.push((seq, tool.call_id.clone()));
                }
            }
            active.sort_unstable_by_key(|(seq, _)| *seq);
            (
                AgentStatus::Running,
                None,
                active.into_iter().map(|(_, id)| id).collect(),
            )
        }
        _ => return None,
    };
    let step = i64::try_from(plan.step).ok()?;
    // The committed read refuses a metadata it cannot decode, and reads an
    // absent one as none; so does this.
    let metadata = match publication.metadata.as_deref() {
        Some(raw) => decode_public_metadata(raw).ok()?,
        None => None,
    };
    let agent = AgentParts {
        model_metrics: plan.model_metrics.as_deref(),
        agent_id: target.agent_id,
        last_input_at: publication.last_input_at,
        summary: AgentSummary {
            // The agent document is versioned by the agent revision, which this
            // batch moved to the session revision.
            rev: to_rev,
            status,
            run_id: Some(run_id.to_owned()),
            suspended: false,
            last_title: publication.last_title.as_deref().map(str::to_owned),
            last_outcome: outcome.map(str::to_owned),
            started_at: publication.started_at,
            finished_at: outcome.map(|_| occurred_at),
            last_completed,
            metadata,
        },
        step,
        tool_call_ids,
        tool_sources: publication.tool_sources.as_deref(),
        inherited_subagents: publication.inherited_subagents.as_deref(),
        config_request_id: publication.config_request_id.as_deref(),
        config: publication.config.as_deref(),
        context_used: Some(context_used),
    }
    .document()
    .ok()?;
    docs.finish(Some(agent))
}
