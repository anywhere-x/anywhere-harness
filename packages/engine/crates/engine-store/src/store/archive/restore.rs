//! Rebuild the supported hot projections from verified archive facts.

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet},
    num::NonZeroU64,
};

use serde::Deserialize;
use serde_json::{Map, Value, value::RawValue};

use crate::store::{
    ActiveContextEntry, ContextCoordinate, RunRowKind, StoreError,
    admission::replay::fold_recorded_config,
    blocking::{
        facts::{decode_end, decode_start},
        projection::BlockPointer,
    },
    commit::{RowDeclaration, projection::stamp_context_message},
    compaction::{
        CompactionArchiveDirectory, CompactionArchiveEntry, facts::COMPACTION_KIND,
        projection::{CutEntry, Publication, retained_at},
    },
    internal_inbox::{BackgroundProcessOrigin, InboxOrigin, InternalInboxKind},
    journal::checked_fields,
    observe::{DispatchRun, RawFields, raw_fields},
    process_reads::{JournalFact, ProcessStart},
    rewind_fork::{ForkOrigin, InheritedSubagent, is_rewind_marker},
    stop::partial::project_interrupted_model_context,
    tool_sources::{
        CatalogueConfig, CatalogueReference, ToolSourceSummaries, catalogue_source_after,
        expand_catalogue_references, read_definition_tools,
    },
};

use super::{ArchiveFact, ArchivePayload};

pub(crate) enum ProcessDirectoryFact {
    Start(ProcessStart),
    Settlement(BackgroundProcessOrigin),
}

pub(crate) fn process_directory_facts(
    payload: &ArchivePayload,
    owner: &str,
    session: &str,
) -> Result<Vec<ProcessDirectoryFact>, StoreError> {
    let copied_through =
        ForkOrigin::from_journal(&payload.rows)?.map_or(0, |origin| origin.copied_to_seq);
    let mut facts = Vec::new();
    // Rewind hides chat history without undoing a Device process launch or exit.
    for fact in payload
        .rows
        .iter()
        .filter(|fact| !fact.imported && fact.seq > copied_through)
    {
        if !matches!(fact.kind.as_str(), "tool.ended" | "input.received") {
            continue;
        }
        let fields = checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
        if fact.kind == "tool.ended" {
            if fields
                .get("background_process")
                .is_none_or(|raw| raw.get() == "null")
            {
                continue;
            }
            let start = ProcessStart::decode(
                owner,
                session,
                JournalFact {
                    agent: fact.agent_id.clone(),
                    seq: fact.seq,
                    occurred_at: fact.occurred_at,
                    version: fact.format_version,
                    content: fact.content.clone(),
                    digest: fact.content_digest.clone(),
                },
            )?;
            facts.push(ProcessDirectoryFact::Start(start));
        } else if fields
            .get("kind")
            .is_some_and(|raw| raw.get() == "\"background_process\"")
            && let Some(origin) = fields.get("origin").filter(|raw| raw.get() != "null")
        {
            let wake = fields
                .get("wake")
                .map(|raw| serde_json::from_str::<bool>(raw.get()))
                .transpose()
                .map_err(|_| StoreError::InconsistentState)?
                .unwrap_or(false);
            facts.push(ProcessDirectoryFact::Settlement(process_settlement(
                origin.get(),
                wake,
            )?));
        }
    }
    for item in payload
        .inbox
        .iter()
        .filter(|item| item.kind == InternalInboxKind::BackgroundProcess.as_str())
    {
        if let Some(origin) = &item.origin {
            facts.push(ProcessDirectoryFact::Settlement(process_settlement(
                origin,
                item.requested_wake.unwrap_or(item.wake),
            )?));
        }
    }
    Ok(facts)
}

fn process_settlement(raw: &str, wake: bool) -> Result<BackgroundProcessOrigin, StoreError> {
    let InboxOrigin::BackgroundProcess(origin) =
        InboxOrigin::decode(InternalInboxKind::BackgroundProcess, wake, raw)?
    else {
        return Err(StoreError::InconsistentState);
    };
    Ok(origin)
}

pub(crate) struct RestoredAgent<'a> {
    pub(crate) model_metrics: String,
    pub(crate) compaction_archives: CompactionArchiveDirectory,
    pub(crate) parent_agent_id: Option<String>,
    pub(crate) parent_call_id: Option<String>,
    pub(crate) definition_name: Option<String>,
    /// BL-30: the agent's own name from `session.created`. `None` on a row
    /// written before the name existed.
    pub(crate) agent_name: Option<String>,
    pub(crate) task_title: Option<String>,
    pub(crate) metadata: Option<&'a str>,
    pub(crate) run_id: Option<&'a str>,
    pub(crate) tool_sources: ToolSourceSummaries,
    pub(crate) inherited_subagents: Vec<InheritedSubagent>,
    pub(crate) step: i64,
    pub(crate) last_step_end: Option<i64>,
    pub(crate) rewind_seq: Option<i64>,
    pub(crate) title: Option<String>,
    pub(crate) subagent_result: Option<String>,
    /// SA-04. The journal sequence of the newest `model.call` that qualifies as
    /// this subagent's answer (completed, no tool calls; an empty answer still
    /// qualifies). It is the durable locator of the public answer card
    /// (`view_timeline` entry `card:<seq>`), so the public reader re-derives
    /// the card from the committed timeline instead of carrying a second copy
    /// of the text. A new Run clears it; a failed or tool-calling `model.call`
    /// is not a candidate and never moves it. `None` until a candidate exists.
    pub(crate) answer_seq: Option<i64>,
    pub(crate) started: Option<f64>,
    pub(crate) finished: Option<f64>,
    dispatch_run: Option<DispatchRun>,
    pub(crate) first_round_started_at: Option<f64>,
    pub(crate) first_round_finished_at: Option<f64>,
    pub(crate) completed: Option<f64>,
    pub(crate) outcome: Option<String>,
    /// SV-10: `last_reason` is `run.ended.stop_reason.text` (R-05) — the
    /// human-readable sentence, never the whole reason object.
    pub(crate) reason: Option<String>,
    pub(crate) config: Option<Map<String, Value>>,
    pub(crate) config_seq: i64,
    pub(crate) mcp_config_source: Option<NonZeroU64>,
    pub(crate) config_request_id: Option<String>,
    pub(crate) config_at: Option<f64>,
    pub(crate) source: Option<&'a str>,
}

impl RestoredAgent<'_> {
    pub(crate) fn encode_dispatch_run(&self) -> Option<String> {
        self.dispatch_run.as_ref().map(|run| {
            serde_json::to_string(run).expect("dispatch Run encodes strings and finite timestamps")
        })
    }

    pub(crate) fn encode_config_sources(&self) -> String {
        match self.mcp_config_source {
            Some(seq) => serde_json::json!({ "mcps": seq }).to_string(),
            None => "{}".to_owned(),
        }
    }

    pub(crate) fn encode_inherited_subagents(&self) -> Result<Option<String>, StoreError> {
        if self.inherited_subagents.is_empty() {
            return Ok(None);
        }
        serde_json::to_string(&self.inherited_subagents)
            .map(Some)
            .map_err(|_| StoreError::InconsistentState)
    }
}

pub(crate) struct RestoredContext<'a> {
    pub(crate) seq: i64,
    pub(crate) idx: i64,
    pub(crate) key: String,
    pub(crate) last_seq: i64,
    /// Folded entries carry their original identity and no body.
    pub(crate) message: Option<Cow<'a, str>>,
}

impl RestoredContext<'_> {
    pub(crate) fn state(&self) -> &'static str {
        if self.message.is_some() {
            "active"
        } else {
            "folded"
        }
    }

    fn coordinate(&self) -> Result<ContextCoordinate, StoreError> {
        Ok(ContextCoordinate {
            seq: u64::try_from(self.seq).map_err(|_| StoreError::InconsistentState)?,
            idx: u64::try_from(self.idx).map_err(|_| StoreError::InconsistentState)?,
        })
    }
}

pub(crate) struct ArchiveProjection<'a> {
    pub(crate) agent: RestoredAgent<'a>,
    pub(crate) context: Vec<RestoredContext<'a>>,
    pub(crate) tool_state: crate::store::ToolState,
    pub(crate) legacy_run_usage: HashMap<String, Value>,
    /// Reapply the usual timeline projector in Journal order.
    pub(crate) visible_facts: Vec<&'a ArchiveFact>,
    /// CF-30. The model-output mask of the step each `visible_facts` entry
    /// belongs to, in the same order: the configuration in force when that
    /// step opened, frozen for the whole step. `None` for a fact outside any
    /// open step, or when that step's configuration declares nothing.
    pub(crate) fact_masks: Vec<Option<crate::store::observe::OutputMask>>,
}

impl ArchiveFact {
    /// Enrich only the projected legacy Run card. Keep the archived fact and digest intact.
    pub(crate) fn timeline_content(&self, usage_by_run: &HashMap<String, Value>) -> Result<Cow<'_, str>, StoreError> {
        if self.kind == "run.ended" && !self.imported
            && let Some(usage) = self.run_id.as_ref().and_then(|id| usage_by_run.get(id))
        {
            let mut content: Value = serde_json::from_str(&self.content).map_err(StoreError::backend)?;
            if content.get("usage").is_none() {
                content.as_object_mut().ok_or(StoreError::InconsistentState)?
                    .insert("usage".into(), usage.clone());
                return Ok(Cow::Owned(content.to_string()));
            }
        }
        Ok(Cow::Borrowed(&self.content))
    }
}

impl<'a> ArchiveProjection<'a> {
    /// [`Self::fold_with_masks`] without a mask builder: for a caller that
    /// replays state only, and for tests.
    #[cfg(test)]
    pub(crate) fn fold(owner: &str, rows: &'a [ArchiveFact]) -> Result<Self, StoreError> {
        Self::fold_with_masks(owner, rows, None)
    }

    /// [`Self::fold`], projecting every public card with the mask of the step
    /// that produced it. `factory` is the deployment's mask builder; without
    /// one (a caller that projects no card, or a test) nothing is masked.
    pub(crate) fn fold_with_masks(
        owner: &str,
        rows: &'a [ArchiveFact],
        factory: Option<&std::sync::Arc<crate::store::step_mask::OutputMaskFactory>>,
    ) -> Result<Self, StoreError> {
        let creation = rows
            .first()
            .filter(|fact| fact.kind == "session.created")
            .ok_or(StoreError::InconsistentState)?;
        let fields = raw_fields(&creation.content)?;
        let parent_agent_id = optional::<String>(&fields, "parent_agent_id")?;
        match optional::<String>(&fields, "product_id")? {
            Some(product) if product == owner => {}
            None if parent_agent_id.is_some() => {}
            _ => return Err(StoreError::InconsistentState),
        }
        let (parent_call_id, definition_name, agent_name, task_title) = if parent_agent_id.is_some() {
            (
                optional::<Option<String>>(&fields, "parent_call_id")?.flatten(),
                optional::<Option<String>>(&fields, "name")?.flatten(),
                optional::<Option<String>>(&fields, "agent_name")?.flatten(),
                optional::<Option<String>>(&fields, "task_title")?.flatten(),
            )
        } else {
            (None, None, None, None)
        };
        let dispatch_run = parent_call_id
            .as_deref()
            .zip(creation.source_key.as_deref())
            .map(|(call, request)| DispatchRun::new(call, request));
        // The source remains part of the session's identity after rewind hides the marker.
        let origin = ForkOrigin::from_journal(rows)?;
        let mut history = crate::store::model_metrics::MetricHistory::default();
        for fact in rows.iter().filter(|f| f.kind == "model.call" && !f.imported) {
            if let Some(id) = &fact.run_id {
                history.replay(id, &fact.content)?;
            }
        }
        let mut projection = Self {
            agent: RestoredAgent {
                model_metrics: history.metrics.encode()?,
                compaction_archives: CompactionArchiveDirectory::default(),
                parent_agent_id,
                parent_call_id,
                definition_name,
                agent_name,
                task_title,
                metadata: fields.get("metadata").map(|value| value.get()),
                run_id: None,
                tool_sources: ToolSourceSummaries::default(),
                inherited_subagents: origin.map_or_else(Vec::new, |origin| origin.inherited),
                step: 0,
                last_step_end: None,
                rewind_seq: rows
                    .iter()
                    .rev()
                    .find(|fact| is_rewind_marker(&fact.kind))
                    .map(|fact| fact.seq),
                title: None,
                subagent_result: None,
                answer_seq: None,
                started: None,
                finished: None,
                dispatch_run,
                first_round_started_at: None,
                first_round_finished_at: None,
                completed: None,
                outcome: None,
                reason: None,
                config: None,
                config_seq: 0,
                mcp_config_source: None,
                config_request_id: None,
                config_at: None,
                source: None,
            },
            context: Vec::new(),
            tool_state: Default::default(),
            legacy_run_usage: history.runs,
            visible_facts: Vec::with_capacity(rows.len()),
            fact_masks: Vec::with_capacity(rows.len()),
        };
        let dead = dead_intervals(rows, creation.seq)?;
        let mut run = RunState::default();
        let mut masks = crate::store::step_mask::StepMask::new(factory);
        for fact in rows {
            let interval = dead.partition_point(|(_, high)| *high <= fact.seq);
            if dead.get(interval).is_some_and(|(low, _)| fact.seq > *low) {
                continue;
            }
            projection.apply(fact, &mut run)?;
            // CF-30: the step's mask is frozen at the step boundary, exactly
            // where the fold itself moves from one step to the next.
            match fact.kind.as_str() {
                "step.started" => masks.step_started()?,
                "step.ended" => masks.step_closed(),
                _ => {}
            }
            // A row that folded a configuration (an input, a completed tool
            // that switched the workspace) feeds the step that opens next. The
            // sequence alone says whether that happened: it changes only when
            // the fold recorded a new configuration, so no row clones one.
            if masks.config_seq() != projection.agent.config_seq {
                masks.config_folded(projection.agent.config.clone(), projection.agent.config_seq);
            }
            projection.visible_facts.push(fact);
            projection.fact_masks.push(
                crate::store::step_mask::is_model_output_fact(&fact.kind)
                    .then(|| masks.current().cloned())
                    .flatten(),
            );
        }
        if run.active || run.open_step {
            return Err(StoreError::InconsistentState);
        }
        Ok(projection)
    }

    fn apply(&mut self, fact: &'a ArchiveFact, run: &mut RunState) -> Result<(), StoreError> {
        let agent = &mut self.agent;
        let fields = raw_fields(&fact.content)?;
        match fact.kind.as_str() {
            "session.created" | "input.received" => {
                if fact.kind == "input.received" {
                    let standalone_config = fact.run_id.is_none()
                        && fact.step.is_none()
                        && optional::<&str>(&fields, "kind")? == Some("config_update");
                    if !standalone_config || run.active {
                        run.require_run(agent, fact)?;
                    }
                    let boundary_source = optional::<&str>(&fields, "source")?
                        .filter(|source| crate::store::BOUNDARY_SOURCES.contains(&source));
                    if let Some(source) = boundary_source {
                        let run_id = fact
                            .run_id
                            .as_deref()
                            .ok_or(StoreError::InconsistentState)?;
                        let step = fact
                            .step
                            .filter(|step| *step == agent.step)
                            .and_then(|step| u64::try_from(step).ok())
                            .ok_or(StoreError::InconsistentState)?;
                        let original = crate::store::boundary_source_key(source, run_id, step);
                        let valid_key = fact.source_key.as_deref() == Some(original.as_str());
                        if run.open_step || !valid_key {
                            return Err(StoreError::InconsistentState);
                        }
                        let content = serde_json::from_str(&fact.content)
                            .map_err(|_| StoreError::InconsistentState)?;
                        let crate::store::commit::RowDeclaration::BoundaryNotice {
                            tool_state_update,
                            ..
                        } = crate::store::commit::RowDeclaration::decode(
                            crate::store::RunRowKind::BoundaryNotice,
                            &content,
                        )
                        .map_err(|_| StoreError::InconsistentState)?
                        else {
                            return Err(StoreError::InconsistentState);
                        };
                        if let Some(updates) = tool_state_update {
                            for change in
                                crate::store::tool_state::tool_state_changes(updates, run_id, step)
                            {
                                change.apply(&mut self.tool_state);
                            }
                        }
                    } else if let Some(raw) = fields.get("tool_state_update") {
                        let update: Value = serde_json::from_str(raw.get())
                            .map_err(|_| StoreError::InconsistentState)?;
                        let updates = crate::store::tool_state::declared_update(Some(&update))
                            .map_err(|_| StoreError::InconsistentState)?
                            .ok_or(StoreError::InconsistentState)?;
                        let run_id = fact
                            .run_id
                            .as_deref()
                            .ok_or(StoreError::InconsistentState)?;
                        let step = fact
                            .step
                            .and_then(|step| u64::try_from(step).ok())
                            .ok_or(StoreError::InconsistentState)?;
                        for change in
                            crate::store::tool_state::tool_state_changes(updates, run_id, step)
                        {
                            change.apply(&mut self.tool_state);
                        }
                    }
                    let previous_mcps = agent
                        .config
                        .as_ref()
                        .and_then(|fields| fields.get("mcps"))
                        .cloned();
                    if let Some(full) =
                        fold_recorded_config(&fields, fact.format_version, &mut agent.config)?
                    {
                        let source_seq =
                            u64::try_from(fact.seq).map_err(|_| StoreError::InconsistentState)?;
                        agent.mcp_config_source = catalogue_source_after(
                            agent.mcp_config_source,
                            previous_mcps.as_ref(),
                            full.get("mcps"),
                            NonZeroU64::new(source_seq)
                                .filter(|_| {
                                    fact.format_version
                                        == crate::store::config_patch::PATCH_FORMAT_VERSION
                                })
                                .map(|seq| (seq, fact.content.len())),
                        );
                        agent.config = Some(full);
                        agent.config_seq = fact.seq;
                        agent.config_request_id = optional(&fields, "request_id")?;
                        agent.config_at = Some(fact.occurred_at);
                        agent.source = fields.get("source_principal").map(|value| value.get());
                    }
                }
                if optional::<bool>(&fields, "into_model_input")? != Some(false)
                    && let Some(messages) = optional::<Vec<&RawValue>>(&fields, "messages")?
                {
                    for (idx, message) in messages.into_iter().enumerate() {
                        let idx = i64::try_from(idx).map_err(|_| StoreError::InconsistentState)?;
                        let mut entry = context_entry(
                            fact.seq,
                            idx,
                            format!("ctx:{}:{idx}", fact.seq),
                            message,
                        )?;
                        if fact.kind == "input.received" {
                            stamp_restored_message(&mut entry, fact.occurred_at)?;
                        }
                        self.context.push(entry);
                    }
                }
            }
            "run.started" => {
                if run.active || run.open_step || fact.run_id.is_none() {
                    return Err(StoreError::InconsistentState);
                }
                let run_id = fact
                    .run_id
                    .as_deref()
                    .ok_or(StoreError::InconsistentState)?;
                agent.run_id = Some(run_id);
                agent.tool_sources = ToolSourceSummaries::default();
                run.active = true;
                agent.title = Some(required(&fields, "title")?);
                agent.subagent_result = None;
                agent.answer_seq = None;
                agent.started = Some(fact.occurred_at);
                if agent.parent_agent_id.is_some() {
                    agent.first_round_started_at.get_or_insert(fact.occurred_at);
                    if let Some(dispatch) = &mut agent.dispatch_run {
                        #[derive(Deserialize)]
                        struct Trigger<'a> {
                            request_id: Option<Cow<'a, str>>,
                        }
                        let trigger =
                            optional::<Option<Trigger<'_>>>(&fields, "trigger")?.flatten();
                        if let Some(request_id) = trigger
                            .as_ref()
                            .and_then(|value| value.request_id.as_deref())
                        {
                            dispatch.start(request_id, run_id, fact.occurred_at);
                        }
                    }
                }
                agent.finished = None;
                agent.outcome = None;
                agent.reason = None;
                agent.step = 0;
                agent.last_step_end = None;
            }
            "tools.resolved" => {
                run.require_run(agent, fact)?;
                if run.open_step || fact.step != Some(agent.step) {
                    return Err(StoreError::InconsistentState);
                }
                let content: Value = serde_json::from_str(&fact.content)
                    .map_err(|_| StoreError::InconsistentState)?;
                let seq = u64::try_from(fact.seq).map_err(|_| StoreError::InconsistentState)?;
                let mut configs = BTreeMap::new();
                let mut definitions = BTreeMap::new();
                if fact.content.len() <= crate::store::observe::MAX_DEBUG_JOURNAL_ROW_BYTES {
                    let sequence = NonZeroU64::new(seq).ok_or(StoreError::InconsistentState)?;
                    let sources = content["sources"]
                        .as_array()
                        .ok_or(StoreError::InconsistentState)?;
                    for source in sources {
                        if source.get("tools").is_some() {
                            let name = source["name"]
                                .as_str()
                                .ok_or(StoreError::InconsistentState)?;
                            definitions.insert(name.to_owned(), sequence);
                        }
                    }
                }
                let content =
                    expand_catalogue_references(content, seq, |reference, kind, name| {
                        let reference_seq = reference.seq();
                        if let CatalogueReference::Config(_) = reference
                            && let Some(config) = configs.get(&reference_seq)
                        {
                            let config: &CatalogueConfig = config;
                            return config
                                .tools
                                .get(name)
                                .cloned()
                                .ok_or(StoreError::InconsistentState);
                        }
                        let reference_seq_sql = i64::try_from(reference_seq.get())
                            .map_err(|_| StoreError::InconsistentState)?;
                        let index = self
                            .visible_facts
                            .binary_search_by_key(&reference_seq_sql, |source| source.seq)
                            .map_err(|_| StoreError::InconsistentState)?;
                        let source = self.visible_facts[index];
                        if source.agent_id != fact.agent_id || source.session_id != fact.session_id
                        {
                            return Err(StoreError::InconsistentState);
                        }
                        match reference {
                            CatalogueReference::Config(seq) => {
                                let config = CatalogueConfig::read(
                                    seq,
                                    &source.kind,
                                    &source.content,
                                    &source.content_digest,
                                    source.format_version,
                                )?;
                                let tools = config
                                    .tools
                                    .get(name)
                                    .cloned()
                                    .ok_or(StoreError::InconsistentState)?;
                                configs.insert(seq, config);
                                Ok(tools)
                            }
                            CatalogueReference::Definition(seq) => {
                                let tools = read_definition_tools(
                                    kind,
                                    name,
                                    &source.kind,
                                    &source.content,
                                    &source.content_digest,
                                    source.format_version,
                                )?;
                                if source.content.len()
                                    <= crate::store::observe::MAX_DEBUG_JOURNAL_ROW_BYTES
                                {
                                    definitions.insert(name.to_owned(), seq);
                                }
                                Ok(tools)
                            }
                        }
                    })?;
                let batch = crate::store::ToolSourceBatch::decode(&content)
                    .map_err(|_| StoreError::InconsistentState)?;
                agent
                    .tool_sources
                    .apply(&batch, |name| definitions.get(name).copied())
                    .map_err(|_| StoreError::InconsistentState)?;
            }
            "step.started" => {
                run.require_run(agent, fact)?;
                let step = agent
                    .step
                    .checked_add(1)
                    .ok_or(StoreError::InconsistentState)?;
                if run.open_step || fact.step != Some(step) {
                    return Err(StoreError::InconsistentState);
                }
                agent.step = step;
                run.open_step = true;
                run.rewrite_candidates.clear();
                run.rewrites.clear();
            }
            "hook.applied" => {
                let content = serde_json::from_str(&fact.content)
                    .map_err(|_| StoreError::InconsistentState)?;
                // HK-04, HK-15: the row's declared shape decides what it
                // replays to. The step coordinate is the row's own, exactly as
                // `record_tool_state` used it when the batch was committed.
                match RowDeclaration::decode(RunRowKind::HookApplied, &content)
                    .map_err(|_| StoreError::InconsistentState)?
                {
                    // An adopted `pre_tool` rewrite: the tool pointer, plus the
                    // state update the same answer carried.
                    RowDeclaration::HookRewrite {
                        call_id,
                        hook_id,
                        arguments,
                        state,
                    } => {
                        run.require_step(agent, fact)?;
                        if fact.call_id.as_deref() != Some(call_id)
                            || !run.rewrite_candidates.remove(call_id)
                            || run
                                .rewrites
                                .insert(call_id.to_owned(), (fact.seq, arguments.clone()))
                                .is_some()
                        {
                            return Err(StoreError::InconsistentState);
                        }
                        if let Some(state) = state {
                            self.record_hook_state(fact, hook_id, state)?;
                        }
                    }
                    // Any other adopted answer: its only durable effect here is
                    // the state replacement it carries. A `step_boundary`
                    // answer is committed before its step opens, so only the
                    // Run has to match; the others belong to the open step.
                    RowDeclaration::HookState { hook_id, state } => {
                        if content["hook_event"] == "step_boundary" {
                            run.require_run(agent, fact)?;
                        } else {
                            run.require_step(agent, fact)?;
                        }
                        if let Some(state) = state {
                            self.record_hook_state(fact, hook_id, state)?;
                        }
                    }
                    _ => return Err(StoreError::InconsistentState),
                }
            }
            "model.call" | "tool.dispatched" | "tool.ended" => {
                run.require_step(agent, fact)?;
                if fact.kind == "model.call" {
                    if let Some(message) = fields.get("message") {
                        let message: Value = serde_json::from_str(message.get())
                            .map_err(|_| StoreError::InconsistentState)?;
                        if agent.parent_agent_id.is_some() {
                            let outcome = optional::<&str>(&fields, "outcome")?;
                            // SA-04: only a qualified candidate (completed, no
                            // tool calls; an empty answer still qualifies) advances
                            // the private fallback and the public locator together.
                            // A failed or tool-calling call is no candidate and
                            // leaves an earlier one in place.
                            if let Some(answer) =
                                crate::store::commit::projection::subagent_answer(outcome, &message)
                            {
                                agent.subagent_result =
                                    Some(crate::store::observe::result_preview(answer).to_owned());
                                agent.answer_seq = Some(fact.seq);
                            }
                        }
                        if let Some(calls) = message["tool_calls"].as_array() {
                            run.rewrite_candidates.extend(
                                calls
                                    .iter()
                                    .filter_map(|call| call["id"].as_str())
                                    .map(str::to_owned),
                            );
                        }
                    }
                } else {
                    run.check_blocked_tool(fact)?;
                }
                if fact.kind == "tool.ended"
                    && fact.format_version >= 3
                    && let Some(raw) = fields.get("workspaces").filter(|raw| raw.get() != "null")
                {
                    let config = agent.config.as_mut().ok_or(StoreError::InconsistentState)?;
                    let value = serde_json::from_str(raw.get())
                        .map_err(|_| StoreError::InconsistentState)?;
                    crate::store::workspace::WorkspaceState::decode(&value)?.apply(config)?;
                }
                if fact.kind == "tool.ended"
                    && let Some(raw) = fields.get("tool_state_update")
                {
                    let update = serde_json::from_str(raw.get())
                        .map_err(|_| StoreError::InconsistentState)?;
                    let outcome: &str = required(&fields, "outcome")?;
                    let updates = crate::store::tool_state::tool_end_update(Some(&update), outcome)
                        .map_err(|_| StoreError::InconsistentState)?
                        .ok_or(StoreError::InconsistentState)?;
                    let run_id = fact
                        .run_id
                        .as_deref()
                        .ok_or(StoreError::InconsistentState)?;
                    let step = fact
                        .step
                        .and_then(|step| u64::try_from(step).ok())
                        .filter(|step| *step > 0)
                        .ok_or(StoreError::InconsistentState)?;
                    for change in
                        crate::store::tool_state::tool_state_changes(updates, run_id, step)
                    {
                        change.apply(&mut self.tool_state);
                    }
                }
                if fact.kind == "tool.ended"
                    && let Some(raw) = fields.get("state")
                {
                    let state = serde_json::from_str(raw.get())
                        .map_err(|_| StoreError::InconsistentState)?;
                    let message: Value = required(&fields, "message")?;
                    let outcome: &str = required(&fields, "outcome")?;
                    let (tool_name, state) = crate::store::tool_state::anywhere_mcp_end_state(
                        &state,
                        outcome,
                        &message,
                        fields.contains_key("tool_state_update"),
                    )
                    .map_err(|_| StoreError::InconsistentState)?;
                    let run_id = fact
                        .run_id
                        .as_deref()
                        .ok_or(StoreError::InconsistentState)?;
                    let step =
                        u64::try_from(agent.step).map_err(|_| StoreError::InconsistentState)?;
                    crate::store::anywhere_mcp_state_change(tool_name, state, run_id, step)
                        .map_err(|_| StoreError::InconsistentState)?
                        .apply(&mut self.tool_state);
                }
                if let Some(message) = fields.get("message") {
                    let mut entry =
                        context_entry(fact.seq, 0, format!("ctx:{}", fact.seq), message)?;
                    if fact.kind == "model.call"
                        && optional::<&str>(&fields, "outcome")? == Some("interrupted")
                    {
                        let content = serde_json::from_str(&fact.content)
                            .map_err(|_| StoreError::InconsistentState)?;
                        if let Some(projected) = project_interrupted_model_context(&content) {
                            entry.message = Some(Cow::Owned(projected.to_string()));
                        }
                    }
                    stamp_restored_message(&mut entry, fact.occurred_at)?;
                    self.context.push(entry);
                }
            }
            "approval.started" | "approval.ended" | "wait.started" | "wait.ended" => {
                run.require_step(agent, fact)?;
                run.apply_block(fact)?;
            }
            "step.ended" => {
                run.require_step(agent, fact)?;
                if !run.blocks.is_empty() {
                    return Err(StoreError::InconsistentState);
                }
                run.open_step = false;
                agent.last_step_end = Some(fact.seq);
            }
            "run.ended" => {
                run.require_run(agent, fact)?;
                if run.open_step {
                    return Err(StoreError::InconsistentState);
                }
                run.active = false;
                agent.finished = Some(fact.occurred_at);
                let outcome: String = required(&fields, "outcome")?;
                if agent.parent_agent_id.is_some() {
                    agent
                        .first_round_finished_at
                        .get_or_insert(fact.occurred_at);
                    if let Some(dispatch) = &mut agent.dispatch_run {
                        dispatch.finish(
                            fact.run_id
                                .as_deref()
                                .ok_or(StoreError::InconsistentState)?,
                            &outcome,
                            fact.occurred_at,
                        );
                    }
                }
                if outcome == "completed" {
                    agent.completed = Some(fact.occurred_at);
                }
                // A Run that did not complete has no answer to show: the private
                // fallback and the public locator are cleared together.
                if outcome != "completed" {
                    agent.subagent_result = None;
                    agent.answer_seq = None;
                }
                agent.outcome = Some(outcome);
                let stop_reason: Value = required(&fields, "stop_reason")?;
                agent.reason = stop_reason["text"].as_str().map(str::to_owned);
                if let Some(message) = fields.get("message") {
                    let mut entry =
                        context_entry(fact.seq, 0, format!("ctx:{}", fact.seq), message)?;
                    stamp_restored_message(&mut entry, fact.occurred_at)?;
                    self.context.push(entry);
                }
            }
            COMPACTION_KIND => {
                run.require_run(agent, fact)?;
                if fact.step.is_some() {
                    return Err(StoreError::InconsistentState);
                }
                self.apply_compaction(fact)?;
            }
            "session.forked" => {
                if let Some(message) = fields.get("message") {
                    self.context.push(context_entry(
                        fact.seq,
                        0,
                        format!("ctx:{}", fact.seq),
                        message,
                    )?);
                }
            }
            "session.archived" | "session.restored" => {}
            kind if is_rewind_marker(kind) => {}
            // A rejected input changes no run fact: no run, step, config, context or tool state.
            // It only re-enters the timeline through the same projector the commit used, so the
            // archived and the live history carry the identical card (views.md event/view table).
            "input.rejected" => {}
            _ => return Err(StoreError::UnsupportedJournalFormat),
        }
        Ok(())
    }

    fn apply_compaction(&mut self, fact: &ArchiveFact) -> Result<(), StoreError> {
        let content =
            serde_json::from_str(&fact.content).map_err(|_| StoreError::InconsistentState)?;
        let Some(publication) = Publication::from_fact(&content)? else {
            return Ok(());
        };
        let seq = u64::try_from(fact.seq).map_err(|_| StoreError::InconsistentState)?;
        if let Some(entry) = CompactionArchiveEntry::from_fact(&content, fact.occurred_at) {
            self.agent.compaction_archives.record(seq, entry)?;
        }
        let mut model_order = Vec::new();
        let mut originals = Vec::new();
        for entry in &self.context {
            let Some(body) = entry.message.as_deref() else {
                continue;
            };
            let active = ActiveContextEntry {
                coordinate: entry.coordinate()?,
                message: serde_json::from_str(body).map_err(|_| StoreError::InconsistentState)?,
            };
            let cut_entry = CutEntry::from_active(&active)?;
            if cut_entry.summary {
                model_order.push(cut_entry);
            } else {
                originals.push(cut_entry);
            }
        }
        model_order.extend(originals);
        let retained = retained_at(&model_order, publication.cut)
            .map_err(|_| StoreError::InconsistentState)?;
        let projection = publication.project(seq, fact.occurred_at, retained)?;
        let kept: HashSet<_> = projection.retained.into_iter().collect();
        for entry in &mut self.context {
            if entry.message.is_some() && !kept.contains(&entry.coordinate()?) {
                entry.message = None;
                entry.last_seq = fact.seq;
            }
        }
        for (kind, active) in [
            ("summary", projection.summary),
            ("notice", projection.reminder),
        ] {
            self.context.push(RestoredContext {
                seq: fact.seq,
                idx: i64::try_from(active.coordinate.idx)
                    .map_err(|_| StoreError::InconsistentState)?,
                key: format!("{kind}:{seq}"),
                last_seq: fact.seq,
                message: Some(Cow::Owned(active.message.to_string())),
            });
        }
        Ok(())
    }

    /// HK-15: replay one adopted answer's state replacement into the restored
    /// tool-state view, under the `hook:{hook_id}` key and the row's own
    /// Run and step coordinates — the same projection `record_tool_state`
    /// made when the batch was committed. An object replaces the handler's
    /// whole state; `null` clears it.
    fn record_hook_state(
        &mut self,
        fact: &ArchiveFact,
        hook_id: &str,
        state: &Value,
    ) -> Result<(), StoreError> {
        let run_id = fact
            .run_id
            .as_deref()
            .ok_or(StoreError::InconsistentState)?;
        let step = fact
            .step
            .and_then(|step| u64::try_from(step).ok())
            .ok_or(StoreError::InconsistentState)?;
        crate::store::hook_state_change(hook_id, state, run_id, step)
            .map_err(|_| StoreError::InconsistentState)?
            .apply(&mut self.tool_state);
        Ok(())
    }
}

#[derive(Default)]
struct RunState {
    active: bool,
    open_step: bool,
    // Validate the same durable facts as a warm BlockCheckpoint. The rebuilt
    // idle agent has no open step or executable checkpoint to install.
    blocks: HashMap<String, BlockPointer>,
    rewrite_candidates: HashSet<String>,
    rewrites: HashMap<String, (i64, Value)>,
}

impl RunState {
    fn apply_block(&mut self, fact: &ArchiveFact) -> Result<(), StoreError> {
        let kind = match fact.kind.as_str() {
            "approval.started" => RunRowKind::ApprovalStarted,
            "approval.ended" => RunRowKind::ApprovalEnded,
            "wait.started" => RunRowKind::WaitStarted,
            "wait.ended" => RunRowKind::WaitEnded,
            _ => return Err(StoreError::InconsistentState),
        };
        // Source rows have already passed the common Journal version and digest check.
        let content =
            serde_json::from_str(&fact.content).map_err(|_| StoreError::InconsistentState)?;
        let seq = u64::try_from(fact.seq).map_err(|_| StoreError::InconsistentState)?;
        let matches_index = |call_id| fact.call_id.as_deref().is_none_or(|id| id == call_id);
        match kind {
            RunRowKind::ApprovalStarted | RunRowKind::WaitStarted => {
                let (block_id, call_id, start) =
                    decode_start(kind, &content).map_err(|_| StoreError::InconsistentState)?;
                self.rewrite_candidates.remove(call_id);
                if let crate::store::BlockStart::Approval { action, .. } = &start
                    && self.rewrites.get(call_id).is_some_and(|(_, arguments)| {
                        arguments.as_object() != Some(&action.arguments)
                    })
                {
                    return Err(StoreError::InconsistentState);
                }
                if !matches_index(call_id)
                    || self.blocks.get(call_id).is_some_and(|previous| {
                        kind == RunRowKind::ApprovalStarted || !previous.approved()
                    })
                {
                    return Err(StoreError::InconsistentState);
                }
                self.blocks.insert(
                    call_id.to_owned(),
                    BlockPointer::new(block_id, call_id, &start, seq),
                );
            }
            _ => {
                let (block_id, call_id, end) =
                    decode_end(kind, &content).map_err(|_| StoreError::InconsistentState)?;
                let block = self
                    .blocks
                    .get_mut(call_id)
                    .ok_or(StoreError::InconsistentState)?;
                if !matches_index(call_id) || seq <= block.started {
                    return Err(StoreError::InconsistentState);
                }
                block
                    .resolve(block_id, &end, seq)
                    .map_err(|_| StoreError::InconsistentState)?;
            }
        }
        Ok(())
    }

    fn check_blocked_tool(&mut self, fact: &ArchiveFact) -> Result<(), StoreError> {
        let content: Value =
            serde_json::from_str(&fact.content).map_err(|_| StoreError::InconsistentState)?;
        let call_id = content["call_id"]
            .as_str()
            .ok_or(StoreError::InconsistentState)?;
        self.rewrite_candidates.remove(call_id);
        let references_approval =
            content.get("block_id").is_some() && fact.kind == "tool.dispatched";
        if fact.kind == "tool.dispatched" && !references_approval {
            let matches = match (content.get("arguments_source"), self.rewrites.get(call_id)) {
                (Some(source), Some((seq, _))) => {
                    RowDeclaration::decode(RunRowKind::ToolDispatched, &content).is_ok()
                        && source["hook_seq"].as_i64() == Some(*seq)
                }
                (Some(source), None) => {
                    source == "model_call"
                        && RowDeclaration::decode(RunRowKind::ToolDispatched, &content).is_ok()
                }
                (None, Some((_, arguments))) => content.get("arguments") == Some(arguments),
                (None, None) => true,
            };
            if !matches {
                return Err(StoreError::InconsistentState);
            }
        }
        let Some(block) = self.blocks.get(call_id) else {
            return if references_approval {
                Err(StoreError::InconsistentState)
            } else {
                Ok(())
            };
        };
        if fact.kind == "tool.dispatched" {
            if !block.permits_dispatch(&content) {
                return Err(StoreError::InconsistentState);
            }
        } else {
            if block.ended.is_none() {
                return Err(StoreError::InconsistentState);
            }
            self.blocks.remove(call_id);
        }
        Ok(())
    }

    fn require_run(&self, agent: &RestoredAgent<'_>, fact: &ArchiveFact) -> Result<(), StoreError> {
        if self.active && fact.run_id.as_deref() == agent.run_id {
            Ok(())
        } else {
            Err(StoreError::InconsistentState)
        }
    }

    fn require_step(
        &self,
        agent: &RestoredAgent<'_>,
        fact: &ArchiveFact,
    ) -> Result<(), StoreError> {
        self.require_run(agent, fact)?;
        if !self.open_step || fact.step != Some(agent.step) {
            return Err(StoreError::InconsistentState);
        }
        Ok(())
    }
}

fn dead_intervals(rows: &[ArchiveFact], creation_seq: i64) -> Result<Vec<(i64, i64)>, StoreError> {
    let mut dead = Vec::new();
    for fact in rows.iter().filter(|fact| is_rewind_marker(&fact.kind)) {
        let mut low = required::<i64>(&raw_fields(&fact.content)?, "to_seq")?;
        if low == 0 {
            // The session start checkpoint includes its creation background.
            low = creation_seq;
        }
        if low < 0 || low >= fact.seq {
            return Err(StoreError::InconsistentState);
        }
        dead.push((low, fact.seq));
    }
    dead.sort_unstable();
    let mut intervals: Vec<(i64, i64)> = Vec::new();
    for (low, high) in dead {
        if let Some(last) = intervals.last_mut()
            && last.1 > low
        {
            last.1 = last.1.max(high);
        } else {
            intervals.push((low, high));
        }
    }
    Ok(intervals)
}

fn context_entry(
    seq: i64,
    idx: i64,
    key: String,
    message: &RawValue,
) -> Result<RestoredContext<'_>, StoreError> {
    if !message.get().starts_with('{') {
        return Err(StoreError::InconsistentState);
    }
    Ok(RestoredContext {
        seq,
        idx,
        key,
        last_seq: seq,
        message: Some(Cow::Borrowed(message.get())),
    })
}

fn stamp_restored_message(
    entry: &mut RestoredContext<'_>,
    occurred_at: f64,
) -> Result<(), StoreError> {
    let raw = entry
        .message
        .as_deref()
        .ok_or(StoreError::InconsistentState)?;
    let mut message = serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
    stamp_context_message(&mut message, occurred_at);
    entry.message = Some(Cow::Owned(message.to_string()));
    Ok(())
}

fn required<'a, T: Deserialize<'a>>(fields: &RawFields<'a>, name: &str) -> Result<T, StoreError> {
    optional(fields, name)?.ok_or(StoreError::InconsistentState)
}

fn optional<'a, T: Deserialize<'a>>(
    fields: &RawFields<'a>,
    name: &str,
) -> Result<Option<T>, StoreError> {
    fields
        .get(name)
        .map(|raw| serde_json::from_str(raw.get()).map_err(|_| StoreError::InconsistentState))
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::journal::JOURNAL_FORMAT_VERSION;
    use crate::store::observe::projection::{TimelineFact, timeline_patches};
    use serde_json::json;

    const OWNER: &str = "product-a";
    const REJECTED: &str = r#"{"request_id":"req-9","received_at":1796026554.5,"kind":"config_update",
        "error":{"code":"INVALID_CONFIG","message":"agent.model_policy.model_id: not found in the model catalogue"}}"#;

    fn fact(seq: i64, kind: &str, key: &str, content: &str) -> ArchiveFact {
        ArchiveFact {
            session_id: "session".into(),
            agent_id: "main".into(),
            seq,
            kind: kind.into(),
            run_id: None,
            step: None,
            source_key: Some(key.into()),
            occurred_at: 100.0 + seq as f64,
            format_version: JOURNAL_FORMAT_VERSION,
            content: content.into(),
            content_digest: crate::store::journal::content_digest(content),
            call_id: None,
            commit_first_seq: None,
            commit_revision: None,
            delivery_digest: None,
            imported: false,
        }
    }

    // @scenario subagent-agent-name@a589833aba8352e3
    // @proves BL-30 SA-02
    #[test]
    fn a_restored_child_keeps_its_agent_name_and_an_older_fact_reads_none() {
        let named_rows = [fact(
            1,
            "session.created",
            "delivery-1",
            r#"{"product_id":"product-a","parent_agent_id":"parent","parent_call_id":"call-1","name":"explore","agent_name":"日志侦探","task_title":"查"}"#,
        )];
        let named = ArchiveProjection::fold("product-a", &named_rows).unwrap().agent;
        assert_eq!(named.definition_name.as_deref(), Some("explore"));
        assert_eq!(named.agent_name.as_deref(), Some("日志侦探"));
        // A fact written before the name existed restores without one.
        let older_rows = [fact(
            1,
            "session.created",
            "delivery-1",
            r#"{"product_id":"product-a","parent_agent_id":"parent","parent_call_id":"call-1","name":"explore"}"#,
        )];
        let older = ArchiveProjection::fold("product-a", &older_rows).unwrap().agent;
        assert_eq!(older.definition_name.as_deref(), Some("explore"));
        assert_eq!(older.agent_name, None);
        // A main agent has no template and no agent name.
        let main_rows = [fact(1, "session.created", "create-1", r#"{"product_id":"product-a"}"#)];
        let main = ArchiveProjection::fold("product-a", &main_rows).unwrap().agent;
        assert_eq!((main.definition_name, main.agent_name), (None, None));
    }

    fn rows() -> Vec<ArchiveFact> {
        vec![
            fact(
                1,
                "session.created",
                "create:1",
                r#"{"product_id":"product-a"}"#,
            ),
            fact(2, "input.rejected", "req-9", REJECTED),
        ]
    }

    #[test]
    fn archived_subagent_keeps_the_dispatch_run_and_the_actual_first_round() {
        let creation = || {
            fact(
                1,
                "session.created",
                "delivery-1",
                r#"{"product_id":"product-a","parent_agent_id":"parent","parent_call_id":"call-1"}"#,
            )
        };
        let start = |seq, run: &str, request: &str| {
            let content = json!({"title":"child", "trigger":{"request_id":request}});
            let mut row = fact(seq, "run.started", run, &content.to_string());
            row.run_id = Some(run.into());
            row
        };
        let finish = |seq, run: &str, outcome: &str| {
            let content = json!({"outcome":outcome, "stop_reason":null});
            let mut row = fact(
                seq,
                "run.ended",
                &format!("{run}:ended"),
                &content.to_string(),
            );
            row.run_id = Some(run.into());
            row
        };
        let rows = [
            creation(),
            start(2, "original", "delivery-1"),
            finish(3, "original", "interrupted"),
            start(4, "later", "delivery-2"),
            finish(5, "later", "completed"),
        ];
        let restored = ArchiveProjection::fold(OWNER, &rows).unwrap().agent;
        assert_eq!(
            restored.dispatch_run,
            Some(DispatchRun {
                parent_call_id: "call-1".into(),
                trigger_request_id: "delivery-1".into(),
                run_id: Some("original".into()),
                outcome: Some("interrupted".into()),
                started_at: Some(102.0),
                finished_at: Some(103.0),
            })
        );
        assert_eq!(
            (
                restored.first_round_started_at,
                restored.first_round_finished_at
            ),
            (Some(102.0), Some(103.0))
        );
        assert_eq!(
            (restored.started, restored.finished),
            (Some(104.0), Some(105.0))
        );

        // A quiet archive can suppress the original wake and allow a later request to start the first Run.
        let rows = [
            creation(),
            start(2, "new", "delivery-new"),
            finish(3, "new", "completed"),
        ];
        let restored = ArchiveProjection::fold(OWNER, &rows).unwrap().agent;
        assert_eq!(
            restored.dispatch_run,
            Some(DispatchRun::new("call-1", "delivery-1"))
        );
        assert_eq!(
            (
                restored.first_round_started_at,
                restored.first_round_finished_at
            ),
            (Some(102.0), Some(103.0))
        );
    }

    #[test]
    fn catalogue_definition_reference_rebuilds_the_archived_projection() {
        let mut archived = vec![fact(
            1,
            "session.created",
            "create:1",
            r#"{"product_id":"product-a"}"#,
        )];
        let mut append = |seq, kind, content: &str| {
            let mut row = fact(seq, kind, &format!("fact:{seq}"), content);
            row.run_id = Some("run".into());
            row.step = (kind == "tools.resolved").then_some(0);
            archived.push(row);
        };
        append(2, "run.started", r#"{"title":"Fixture run"}"#);
        append(
            3,
            "tools.resolved",
            r#"{"mode":"initial","sources":[
            {"kind":"mcp","name":"fixture","status":"ok","tools":[{"name":"fixture.inspect"}]}
        ]}"#,
        );
        append(
            4,
            "tools.resolved",
            r#"{"mode":"delta","sources":[
            {"kind":"mcp","name":"fixture","status":"removed"}
        ]}"#,
        );
        append(
            5,
            "tools.resolved",
            r#"{"mode":"delta","sources":[
            {"kind":"mcp","name":"fixture","status":"ok","definition_seq":3}
        ]}"#,
        );
        append(
            6,
            "run.ended",
            r#"{"outcome":"completed","stop_reason":null}"#,
        );

        let plan = ArchiveProjection::fold(OWNER, &archived).unwrap();
        let summaries = plan.agent.tool_sources.encode().unwrap().unwrap();
        let summaries: Value = serde_json::from_str(&summaries).unwrap();
        assert_eq!(
            summaries["current"]["fixture"]["resolution"]["tools"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(plan.agent.outcome.as_deref(), Some("completed"));
    }

    #[test]
    fn anywhere_mcp_state_replays_through_archived_history() {
        let mut archived = vec![fact(
            1,
            "session.created",
            "create:1",
            r#"{"product_id":"product-a"}"#,
        )];
        let mut append = |seq, kind, step, content: Value| {
            let mut row = fact(seq, kind, &format!("fact:{seq}"), &content.to_string());
            row.run_id = Some("run".into());
            row.step = step;
            archived.push(row);
        };
        append(2, "run.started", None, json!({"title": "Fixture run"}));
        append(3, "step.started", Some(1), json!({}));
        append(
            4,
            "model.call",
            Some(1),
            json!({
                "message": {"role": "assistant", "tool_calls": (["first", "second"].map(|id| json!({
                    "id": id, "name": "source.tool", "arguments": {},
                })))},
            }),
        );
        append(
            5,
            "tool.dispatched",
            Some(1),
            json!({"call_id": "first", "arguments": {}}),
        );
        append(
            6,
            "tool.ended",
            Some(1),
            json!({
                "call_id": "first", "outcome": "completed", "state": {"cursor": null},
                "message": {"role": "tool", "tool_call_id": "first", "tool_name": "source.tool"},
            }),
        );
        append(
            7,
            "tool.dispatched",
            Some(1),
            json!({"call_id": "second", "arguments": {}}),
        );
        append(
            8,
            "tool.ended",
            Some(1),
            json!({
                "call_id": "second", "outcome": "completed", "tool_state_update": {"source.tool": "legacy"},
                "message": {"role": "tool", "tool_call_id": "second", "tool_name": "source.tool"},
            }),
        );
        append(9, "step.ended", Some(1), json!({"outcome": "completed"}));
        append(
            10,
            "run.ended",
            None,
            json!({"outcome": "completed", "stop_reason": null}),
        );

        let plan = ArchiveProjection::fold(OWNER, &archived).unwrap();
        let state = crate::store::anywhere_mcp_state(&plan.tool_state, "source.tool").unwrap();
        assert_eq!(state["cursor"], Value::Null);
        assert_eq!(plan.tool_state["source.tool"].value, "legacy");
    }

    /// HK-04, HK-15: an archived history replays every adopted hook answer to
    /// the same tool-state projection `record_tool_state` made when the batch
    /// was committed — the handler's `hook:{id}` key, the row's own Run and
    /// step coordinates, an object replacing and `null` clearing.
    #[test]
    fn hook_state_replays_through_archived_history() {
        let mut archived = vec![fact(
            1,
            "session.created",
            "create:1",
            r#"{"product_id":"product-a"}"#,
        )];
        let mut append = |seq, kind, step, content: Value, call_id: Option<&str>| {
            let mut row = fact(seq, kind, &format!("fact:{seq}"), &content.to_string());
            row.run_id = Some("run".into());
            row.step = step;
            row.call_id = call_id.map(str::to_owned);
            archived.push(row);
        };
        append(
            2,
            "run.started",
            None,
            json!({"title": "Fixture run"}),
            None,
        );
        // A `step_boundary` answer commits with the intake batch, before its
        // step opens (HK-10, HK-15).
        append(
            3,
            "hook.applied",
            Some(0),
            json!({
                "hook_id": "tracker", "hook_event": "step_boundary", "event_id": "evt-1",
                "action": "pass", "boundary_id": "exec_start",
                "state": {"project_revision": "rev-12", "seen_notes": 1},
            }),
            None,
        );
        append(4, "step.started", Some(1), json!({}), None);
        append(
            5,
            "model.call",
            Some(1),
            json!({
                "message": {"role": "assistant", "tool_calls": [{"id": "read", "name": "source.tool", "arguments": {"path": "/original"}}]},
            }),
            None,
        );
        // HK-04, HK-15: the adopted rewrite, with the state it carries.
        append(
            6,
            "hook.applied",
            Some(1),
            json!({
                "hook_id": "guard", "hook_event": "pre_tool", "event_id": "evt-2",
                "action": "rewrite", "call_id": "read", "arguments": {"path": "/rewritten"},
                "state": {"denied_count": 0},
            }),
            Some("read"),
        );
        // An adopted rewrite without a state update changes no state (HK-04).
        append(
            7,
            "hook.applied",
            Some(1),
            json!({
                "hook_id": "guard", "hook_event": "pre_tool", "event_id": "evt-3",
                "action": "deny", "call_id": "read",
            }),
            Some("read"),
        );
        append(
            8,
            "hook.applied",
            Some(1),
            json!({
                "hook_id": "tracker", "hook_event": "stop", "event_id": "evt-4",
                "action": "veto", "text": "还有未完成的检查。",
                "state": {"project_revision": "rev-13", "seen_notes": 2},
            }),
            None,
        );
        append(
            9,
            "hook.applied",
            Some(1),
            json!({
                "hook_id": "guard", "hook_event": "pre_tool", "event_id": "evt-5",
                "action": "pass", "call_id": "read", "state": null,
            }),
            Some("read"),
        );
        append(
            10,
            "step.ended",
            Some(1),
            json!({"outcome": "completed"}),
            None,
        );
        append(
            11,
            "run.ended",
            None,
            json!({"outcome": "completed", "stop_reason": null}),
            None,
        );

        let plan = ArchiveProjection::fold(OWNER, &archived).unwrap();
        let entry = |key: &str| {
            plan.tool_state
                .get(key)
                .unwrap_or_else(|| panic!("{key} must be restored"))
        };
        assert_eq!(
            entry("hook:tracker").value,
            json!({"project_revision": "rev-13", "seen_notes": 2})
        );
        assert_eq!(
            (
                &*entry("hook:tracker").updated_run,
                entry("hook:tracker").updated_step
            ),
            ("run", 1)
        );
        // The rewrite's state was replaced in fact order, then cleared.
        assert!(
            !plan.tool_state.contains_key("hook:guard"),
            "the later null clears the handler's key"
        );
        // Hook and tool state stay under separate keys for one name.
        assert!(!plan.tool_state.contains_key("tracker"));
    }

    /// HK-15: the replayed projection equals what committing the same facts
    /// would have produced, key for key and coordinate for coordinate.
    #[test]
    fn hook_state_replay_matches_the_commit_projection() {
        let state = json!({"project_revision": "rev-12", "seen_notes": 1});
        let boundary = json!({
            "hook_id": "tracker", "hook_event": "step_boundary", "event_id": "evt-1",
            "action": "pass", "boundary_id": "exec_start", "state": state,
        });
        let archived = [
            fact(
                1,
                "session.created",
                "create:1",
                r#"{"product_id":"product-a"}"#,
            ),
            {
                let mut row = fact(2, "run.started", "run", r#"{"title":"Fixture run"}"#);
                row.run_id = Some("run".into());
                row
            },
            {
                let mut row = fact(
                    3,
                    "hook.applied",
                    "hook:tracker:run:exec_start:applied",
                    &boundary.to_string(),
                );
                row.run_id = Some("run".into());
                row.step = Some(0);
                row
            },
            // An archived history leaves no Run open.
            {
                let mut row = fact(
                    4,
                    "run.ended",
                    "run:ended",
                    r#"{"outcome":"completed","stop_reason":null}"#,
                );
                row.run_id = Some("run".into());
                row
            },
        ];
        let plan = ArchiveProjection::fold(OWNER, &archived).unwrap();
        let mut expected = crate::store::ToolState::new();
        crate::store::hook_state_change("tracker", &state, "run", 0)
            .unwrap()
            .apply(&mut expected);
        assert_eq!(plan.tool_state, expected);
        assert_eq!(
            crate::store::hook_state(
                &plan.tool_state,
                "tracker",
                &["project_revision".to_owned()]
            )
            .unwrap(),
            json!({"project_revision": "rev-12"})
                .as_object()
                .unwrap()
                .clone(),
        );
    }

    /// HK-15: a hook row that names another Run than the one being replayed,
    /// or an in-step row outside the open step, is not a fact of this history.
    #[test]
    fn a_hook_row_outside_its_run_or_step_is_refused() {
        let creation = || {
            fact(
                1,
                "session.created",
                "create:1",
                r#"{"product_id":"product-a"}"#,
            )
        };
        let start = || {
            let mut row = fact(2, "run.started", "run", r#"{"title":"Fixture run"}"#);
            row.run_id = Some("run".into());
            row
        };
        let step_row = |seq: i64, step: Option<i64>, run: &str| {
            let content = json!({
                "hook_id": "guard", "hook_event": "pre_tool", "event_id": "evt-1",
                "action": "pass", "call_id": "read", "state": {"denied_count": 0},
            });
            let mut row = fact(
                seq,
                "hook.applied",
                &format!("fact:{seq}"),
                &content.to_string(),
            );
            row.run_id = Some(run.into());
            row.step = step;
            row
        };
        // An in-step answer before any step opened.
        assert!(
            ArchiveProjection::fold(OWNER, &[creation(), start(), step_row(3, Some(1), "run")])
                .is_err()
        );
        // An in-step answer of another Run, inside the open step.
        let mut opened = fact(3, "step.started", "fact:3", "{}");
        opened.run_id = Some("run".into());
        opened.step = Some(1);
        assert!(
            ArchiveProjection::fold(
                OWNER,
                &[
                    creation(),
                    start(),
                    opened,
                    step_row(4, Some(1), "other-run"),
                ]
            )
            .is_err()
        );
        // A step_boundary answer of another Run.
        let content = json!({
            "hook_id": "tracker", "hook_event": "step_boundary", "event_id": "evt-1",
            "action": "pass", "boundary_id": "exec_start", "state": {},
        });
        let mut foreign = fact(3, "hook.applied", "fact:3", &content.to_string());
        foreign.run_id = Some("other-run".into());
        foreign.step = Some(0);
        assert!(ArchiveProjection::fold(OWNER, &[creation(), start(), foreign]).is_err());
    }

    #[test]
    fn session_rewind_excludes_dead_facts_from_archive_replay() {
        let mut archived = rows();
        archived.push(fact(
            3,
            "session.rewound",
            "rewind-3",
            r#"{"checkpoint_id":"cp-0","to_seq":0,"request_id":"rewind-3"}"#,
        ));
        archived.push(fact(4, "input.rejected", "req-10", REJECTED));
        let projection = ArchiveProjection::fold(OWNER, &archived).unwrap();
        let visible: Vec<_> = projection
            .visible_facts
            .iter()
            .map(|fact| fact.seq)
            .collect();
        assert_eq!(visible, [1, 3, 4]);
    }

    // @scenario agent-device-state@714ea86987a35952
    #[test]
    fn historical_workspace_directory_survives_switching_away_and_rewind() {
        use crate::store::workspace::WorkspaceState;

        let workspace_list = json!([
            {"id":"a","device":"one","path":"/a"},
            {"id":"b","device":"two","path":"/b"},
        ]);
        let select = |id| json!({"workspaces":{"active":id,"list":workspace_list}});
        let change = |seq, id| {
            fact(
                seq,
                "input.received",
                &format!("input-{seq}"),
                &json!({"kind":"config_update","into_model_input":false,"config":select(id)})
                    .to_string(),
            )
        };
        let in_run = |seq, kind, step, content: Value| {
            let mut row = fact(seq, kind, &format!("fact:{seq}"), &content.to_string());
            row.run_id = Some("historical-run".into());
            row.step = step;
            row
        };
        let mut rows = vec![
            fact(
                1,
                "session.created",
                "create:1",
                r#"{"product_id":"product-a"}"#,
            ),
            change(2, "a"),
            in_run(
                3,
                "run.started",
                None,
                json!({"title":"Historical directory change"}),
            ),
            in_run(4, "step.started", Some(1), json!({})),
            in_run(
                5,
                "model.call",
                Some(1),
                json!({
                    "message":{"role":"assistant","tool_calls":[{"id":"change","name":"ChangeDirectory","arguments":{}}]},
                }),
            ),
            in_run(
                6,
                "tool.dispatched",
                Some(1),
                json!({"call_id":"change","arguments":{}}),
            ),
            in_run(
                7,
                "tool.ended",
                Some(1),
                json!({
                    "call_id":"change","outcome":"completed",
                    "message":{"role":"tool","tool_call_id":"change","tool_name":"ChangeDirectory"},
                    "workspaces":{"current_workspace_id":"a","list":[
                        {"id":"a","cwd":"/a/remembered"},{"id":"b","cwd":"/b"}
                    ]},
                }),
            ),
            in_run(8, "step.ended", Some(1), json!({"outcome":"completed"})),
            in_run(
                9,
                "run.ended",
                None,
                json!({"outcome":"completed","stop_reason":null}),
            ),
            change(10, "b"),
        ];
        let location = |rows: &[ArchiveFact]| {
            let plan = ArchiveProjection::fold(OWNER, rows).unwrap();
            WorkspaceState::from_config(plan.agent.config.as_ref().unwrap()).unwrap()
        };
        let on_b = location(&rows);
        assert_eq!(on_b.current_workspace_id, "b");
        assert_eq!(on_b.cwd("b"), Some("/b"));
        let mut return_to_a = fact(
            11,
            "input.received",
            "input-11",
            &json!({
                "kind":"config_update","into_model_input":false,
                "config_patch":{"workspaces":{"active":"a"}},
            })
            .to_string(),
        );
        return_to_a.format_version = crate::store::journal::PATCH_JOURNAL_FORMAT_VERSION;
        rows.push(return_to_a);
        let back_on_a = location(&rows);
        assert_eq!(back_on_a.current_workspace_id, "a");
        assert_eq!(back_on_a.cwd("a"), Some("/a/remembered"));
        rows.push(fact(12, "session.rewound", "rewind-12", r#"{"to_seq":9}"#));
        let rewound = location(&rows);
        assert_eq!(rewound.current_workspace_id, "a");
        assert_eq!(rewound.cwd("a"), Some("/a/remembered"));
    }

    /// A rejected input is a timeline-only fact. Folding archived history that contains one
    /// succeeds (it used to fall into the unsupported-kind arm and fail the whole restore), and it
    /// changes no run fact: no active run, no step, no config, no context entry, no tool state.
    #[test]
    fn a_rejected_input_folds_into_an_archive_without_changing_any_run_fact() {
        let archived = rows();
        let plan = ArchiveProjection::fold(OWNER, &archived).unwrap();
        assert!(plan.agent.run_id.is_none());
        assert_eq!(plan.agent.step, 0);
        assert!(plan.agent.config.is_none());
        assert!(plan.agent.config_request_id.is_none());
        assert!(plan.context.is_empty());
        assert!(plan.tool_state.is_empty());
        let kinds: Vec<&str> = plan
            .visible_facts
            .iter()
            .map(|fact| fact.kind.as_str())
            .collect();
        assert_eq!(kinds, ["session.created", "input.rejected"]);
        // Control: an unknown kind is still refused, so the arm above is specific, not a catch-all.
        let mut unknown = rows();
        unknown[1].kind = "input.unknown".into();
        assert!(matches!(
            ArchiveProjection::fold(OWNER, &unknown),
            Err(StoreError::UnsupportedJournalFormat)
        ));
    }

    /// The archived replay and the live commit produce the identical card. The two sides are fed
    /// from independent sources: the live side from the producer's content string, exactly as the
    /// commit hands it to the projector; the replay side from the fact the archive fold kept in
    /// `visible_facts`, exactly as the restore loop hands it to the same projector. Same key,
    /// kind, request id and payload, and `run_id`-less on both sides.
    #[test]
    fn a_rejected_input_replays_to_the_same_card_the_commit_wrote() {
        let live = timeline_patches(
            TimelineFact {
                session_id: "session",
                agent_id: "main",
                seq: 2,
                rev: 7,
                run_id: None,
                step: None,
                kind: "input.rejected",
                content: REJECTED,
                occurred_at: 102.0,
            },
            None,
            None,
        )
        .unwrap();
        let archived = rows();
        let plan = ArchiveProjection::fold(OWNER, &archived).unwrap();
        let restored = plan
            .visible_facts
            .iter()
            .filter(|fact| fact.kind == "input.rejected")
            .map(|fact| {
                assert_eq!((fact.run_id.as_deref(), fact.step), (None, None));
                timeline_patches(
                    TimelineFact {
                        session_id: &fact.session_id,
                        agent_id: &fact.agent_id,
                        seq: fact.seq as u64,
                        rev: 7,
                        run_id: fact.run_id.as_deref(),
                        step: None,
                        kind: &fact.kind,
                        content: &fact.content,
                        occurred_at: fact.occurred_at,
                    },
                    None,
                    None,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(live.len(), 1);
        assert_eq!(restored.len(), 1);
        let (live, restored) = (&live[0], &restored[0][0]);
        assert_eq!(live.key, "card:2");
        assert_eq!(live.key, restored.key);
        assert_eq!(
            live.kind,
            crate::store::observe::TimelineKind::InputRejected
        );
        assert_eq!(live.kind, restored.kind);
        assert_eq!(live.request_id.as_deref(), Some("req-9"));
        assert_eq!(live.request_id, restored.request_id);
        assert_eq!(live.payload(), restored.payload());
        assert_eq!(
            serde_json::from_str::<Value>(&live.payload()).unwrap(),
            json!({
                "request_id": "req-9",
                "received_at": 1796026554.5,
                "input_kind": "config_update",
                "error": {
                    "code": "INVALID_CONFIG",
                    "message": "agent.model_policy.model_id: not found in the model catalogue",
                },
            })
        );
    }

    // @proves CF-30 SA-04
    // @proves SA-04 CF-30
    // A restored subagent keeps the private `subagent_result` and locates its
    // public answer by `answer_seq`: the journal sequence of the newest
    // qualified `model.call` (completed, no tool calls; an empty answer still
    // qualifies). Only a candidate advances the pair; a non-candidate never
    // clears an earlier one; a new Run and a Run that did not complete clear
    // both. The locator never depends on any public copy of the text.
    #[test]
    fn restored_subagent_advances_its_answer_locator_only_on_qualified_candidates() {
        let child = |seq, kind: &str, step: Option<i64>, content: Value| {
            let mut row = fact(seq, kind, &format!("fact:{seq}"), &content.to_string());
            row.agent_id = "child".into();
            row.run_id = (kind != "session.created").then(|| "run".to_owned());
            row.step = step;
            row
        };
        let creation = || {
            child(
                1,
                "session.created",
                None,
                json!({
                    "product_id": "product-a", "parent_agent_id": "parent", "parent_call_id": "call-1",
                }),
            )
        };
        let answer = |body: &str| {
            json!({
                "outcome": "completed",
                "message": {"role": "assistant", "content": body, "tool_calls": []},
            })
        };
        let run = |model: Value| {
            [
                creation(),
                child(2, "run.started", None, json!({"title": "child"})),
                child(3, "step.started", Some(1), json!({})),
                child(4, "model.call", Some(1), model),
                child(5, "step.ended", Some(1), json!({"outcome": "completed"})),
                child(
                    6,
                    "run.ended",
                    None,
                    json!({"outcome": "completed", "stop_reason": null}),
                ),
            ]
        };

        let mut measured = answer("measured");
        measured["usage"] = json!({"prompt_tokens":80, "cached_tokens":60, "completion_tokens":11});
        let legacy = run(measured);
        let projection = ArchiveProjection::fold(OWNER, &legacy).unwrap();
        let terminal = legacy[5].timeline_content(&projection.legacy_run_usage).unwrap();
        let card: Value = serde_json::from_str(&terminal).unwrap();
        assert_eq!(card["usage"]["cache_hit_rate"], 0.75);
        assert!(!legacy[5].content.contains("usage"));

        // A qualified answer: the locator names its row, the private result is kept.
        let qualified = run(answer("an answer"));
        let restored = ArchiveProjection::fold(OWNER, &qualified).unwrap().agent;
        assert_eq!(restored.subagent_result.as_deref(), Some("an answer"));
        assert_eq!(restored.answer_seq, Some(4));

        // An empty answer is still a qualified candidate: it locates a row.
        let empty = run(answer(""));
        let restored = ArchiveProjection::fold(OWNER, &empty).unwrap().agent;
        assert_eq!(restored.answer_seq, Some(4));
        assert_eq!(restored.subagent_result.as_deref(), Some(""));

        // A failed model.call is no candidate.
        let failed = run(json!({"outcome": "failed", "retries": []}));
        let restored = ArchiveProjection::fold(OWNER, &failed).unwrap().agent;
        assert_eq!(restored.answer_seq, None);
        assert_eq!(restored.subagent_result, None);

        // A tool-calling turn after a qualified candidate is no candidate: the
        // earlier locator stays.
        let kept_across_non_candidate = [
            creation(),
            child(2, "run.started", None, json!({"title": "child"})),
            child(3, "step.started", Some(1), json!({})),
            child(4, "model.call", Some(1), answer("the answer")),
            child(5, "step.ended", Some(1), json!({"outcome": "completed"})),
            child(6, "step.started", Some(2), json!({})),
            child(
                7,
                "model.call",
                Some(2),
                json!({
                    "outcome": "completed",
                    "message": {"role": "assistant", "content": "checking",
                        "tool_calls": [{"id": "c-1", "name": "Read", "arguments": {"path": "x"}}]},
                }),
            ),
            child(
                8,
                "tool.dispatched",
                Some(2),
                json!({
                    "call_id": "c-1", "arguments": {"path": "x"}, "allow_basis": {},
                }),
            ),
            child(
                9,
                "tool.ended",
                Some(2),
                json!({
                    "call_id": "c-1", "outcome": "completed",
                    "message": {"role": "tool", "tool_call_id": "c-1", "tool_name": "Read", "content": "ok"},
                }),
            ),
            child(10, "step.ended", Some(2), json!({"outcome": "completed"})),
            child(
                11,
                "run.ended",
                None,
                json!({"outcome": "completed", "stop_reason": null}),
            ),
        ];
        let restored = ArchiveProjection::fold(OWNER, &kept_across_non_candidate)
            .unwrap()
            .agent;
        assert_eq!(
            restored.answer_seq,
            Some(4),
            "a non-candidate does not move the locator"
        );
        assert_eq!(restored.subagent_result.as_deref(), Some("the answer"));

        // A later qualified candidate moves the locator to its own row.
        let newer = [
            creation(),
            child(2, "run.started", None, json!({"title": "child"})),
            child(3, "step.started", Some(1), json!({})),
            child(4, "model.call", Some(1), answer("older")),
            child(5, "step.ended", Some(1), json!({"outcome": "completed"})),
            child(6, "step.started", Some(2), json!({})),
            child(7, "model.call", Some(2), answer("newer")),
            child(8, "step.ended", Some(2), json!({"outcome": "completed"})),
            child(
                9,
                "run.ended",
                None,
                json!({"outcome": "completed", "stop_reason": null}),
            ),
        ];
        let restored = ArchiveProjection::fold(OWNER, &newer).unwrap().agent;
        assert_eq!(restored.answer_seq, Some(7));
        assert_eq!(restored.subagent_result.as_deref(), Some("newer"));

        // A Run that did not complete has no answer to show: both are cleared.
        let failed_run = [
            creation(),
            child(2, "run.started", None, json!({"title": "child"})),
            child(3, "step.started", Some(1), json!({})),
            child(4, "model.call", Some(1), answer("an answer")),
            child(5, "step.ended", Some(1), json!({"outcome": "completed"})),
            child(
                6,
                "run.ended",
                None,
                json!({"outcome": "failed", "stop_reason": {"text": "err"}}),
            ),
        ];
        let restored = ArchiveProjection::fold(OWNER, &failed_run).unwrap().agent;
        assert_eq!(restored.answer_seq, None);
        assert_eq!(restored.subagent_result, None);

        // A new Run starts with no answer, exactly as the live commit clears it.
        // Its one step only called a tool (no qualified answer), and the
        // locator never falls back to the previous Run's answer.
        let second_run = [
            creation(),
            child(2, "run.started", None, json!({"title": "first"})),
            child(3, "step.started", Some(1), json!({})),
            child(4, "model.call", Some(1), answer("first")),
            child(5, "step.ended", Some(1), json!({"outcome": "completed"})),
            child(
                6,
                "run.ended",
                None,
                json!({"outcome": "completed", "stop_reason": null}),
            ),
            child(7, "run.started", None, json!({"title": "second"})),
            child(8, "step.started", Some(1), json!({})),
            child(
                9,
                "model.call",
                Some(1),
                json!({
                    "outcome": "completed",
                    "message": {"role": "assistant", "content": "checking",
                        "tool_calls": [{"id": "c-9", "name": "Read", "arguments": {"path": "x"}}]},
                }),
            ),
            child(
                10,
                "tool.dispatched",
                Some(1),
                json!({
                    "call_id": "c-9", "arguments": {"path": "x"}, "allow_basis": {},
                }),
            ),
            child(
                11,
                "tool.ended",
                Some(1),
                json!({
                    "call_id": "c-9", "outcome": "completed",
                    "message": {"role": "tool", "tool_call_id": "c-9", "tool_name": "Read", "content": "ok"},
                }),
            ),
            child(12, "step.ended", Some(1), json!({"outcome": "completed"})),
            child(
                13,
                "run.ended",
                None,
                json!({"outcome": "completed", "stop_reason": null}),
            ),
        ];
        let restored = ArchiveProjection::fold(OWNER, &second_run).unwrap().agent;
        assert_eq!(
            restored.answer_seq, None,
            "a new Run clears the locator and never falls back"
        );
        assert_eq!(restored.subagent_result, None);
    }

    // @proves V-11 V-26
    // A restored context keeps the original message of every active entry and
    // drops the body of every entry a compaction folded. No public copy of a
    // message is restored beside it: the public context read is built from the
    // committed timeline card, never from a second copy of the text.
    #[test]
    fn restored_context_keeps_active_bodies_and_drops_folded_ones() {
        let row = |seq, kind: &str, step: Option<i64>, content: Value| {
            let mut item = fact(seq, kind, &format!("fact:{seq}"), &content.to_string());
            item.run_id = (kind != "session.created").then(|| "run".to_owned());
            item.step = step;
            item
        };
        let creation = || {
            row(
                1,
                "session.created",
                None,
                json!({
                    "product_id": "product-a",
                    "messages": [{"role": "assistant", "content": "background", "tool_calls": []}],
                }),
            )
        };
        let history = [
            creation(),
            row(2, "run.started", None, json!({"title": "main"})),
            row(
                3,
                "input.received",
                Some(0),
                json!({"messages": [{"role": "user", "content": "hi"}]}),
            ),
            row(4, "step.started", Some(1), json!({})),
            row(
                5,
                "model.call",
                Some(1),
                json!({
                    "outcome": "completed",
                    "message": {"role": "assistant", "content": "first",
                        "tool_calls": [{"id": "c-1", "name": "Read", "arguments": {"path": "x"}}]},
                }),
            ),
            row(
                6,
                "tool.dispatched",
                Some(1),
                json!({
                    "call_id": "c-1", "arguments": {"path": "x"}, "allow_basis": {},
                }),
            ),
            row(
                7,
                "tool.ended",
                Some(1),
                json!({
                    "call_id": "c-1", "outcome": "completed",
                    "message": {"role": "tool", "tool_call_id": "c-1", "tool_name": "Read", "content": "ok"},
                }),
            ),
            row(8, "step.ended", Some(1), json!({"outcome": "completed"})),
            row(9, "step.started", Some(2), json!({})),
            row(
                10,
                "model.call",
                Some(2),
                json!({
                    "outcome": "completed",
                    "message": {"role": "assistant", "content": "second", "tool_calls": []},
                }),
            ),
            row(11, "step.ended", Some(2), json!({"outcome": "completed"})),
            row(
                12,
                COMPACTION_KIND,
                None,
                json!({
                    "outcome": "completed",
                    "cut": {"seq": 10, "idx": 0},
                    "summary": "earlier turns folded",
                    "message": {
                        "role": "system-reminder", "kind": "context_compacted",
                        "title": "Compacted", "content": "Earlier history was summarized.",
                    },
                }),
            ),
            row(13, "step.started", Some(3), json!({})),
            row(
                14,
                "model.call",
                Some(3),
                json!({
                    "outcome": "completed",
                    "message": {"role": "assistant", "content": "third", "tool_calls": []},
                }),
            ),
            row(15, "step.ended", Some(3), json!({"outcome": "completed"})),
            row(
                16,
                "run.ended",
                None,
                json!({"outcome": "completed", "stop_reason": null}),
            ),
        ];

        let restored = ArchiveProjection::fold(OWNER, &history).unwrap();
        let by_seq = |seq: i64| {
            restored
                .context
                .iter()
                .find(|entry| entry.seq == seq)
                .unwrap()
        };
        // Background, user input, tool result and the folded first model: no body.
        for seq in [1, 3, 5, 7] {
            let entry = by_seq(seq);
            assert_eq!(entry.state(), "folded", "seq {seq}");
            assert!(entry.message.is_none(), "seq {seq}");
        }
        // The retained model.call keeps its original message.
        let retained = by_seq(10);
        assert_eq!(retained.state(), "active");
        let retained_msg: Value =
            serde_json::from_str(retained.message.as_deref().unwrap()).unwrap();
        assert_eq!(retained_msg["content"], "second");
        // Compaction summary & notice are active with their body.
        for entry in restored.context.iter().filter(|entry| entry.seq == 12) {
            assert_eq!(entry.state(), "active");
            assert!(entry.message.is_some());
        }
        let later = by_seq(14);
        assert_eq!(later.state(), "active");
        assert!(later.message.is_some());

        // Without a compaction every entry stays active with its body.
        let active_only = [
            creation(),
            row(2, "run.started", None, json!({"title": "main"})),
            row(
                3,
                "input.received",
                Some(0),
                json!({"messages": [{"role": "user", "content": "hi"}]}),
            ),
            row(
                4,
                "run.ended",
                None,
                json!({"outcome": "completed", "stop_reason": null}),
            ),
        ];
        let active_restored = ArchiveProjection::fold(OWNER, &active_only).unwrap();
        assert!(
            active_restored
                .context
                .iter()
                .all(|entry| entry.state() == "active" && entry.message.is_some())
        );
    }

    /// CF-30. A factory that counts how many times it was asked to build a
    /// mask, i.e. how many times the deployment would open the sealed values
    /// of a configuration.
    struct CountingFactory;

    impl CountingFactory {
        fn new() -> (
            std::sync::Arc<crate::store::step_mask::OutputMaskFactory>,
            std::sync::Arc<std::sync::atomic::AtomicUsize>,
        ) {
            let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counter = std::sync::Arc::clone(&calls);
            let factory = crate::store::step_mask::OutputMaskFactory::new(move |config| {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let term = config
                    .get("model_output_redaction")?
                    .as_array()?
                    .first()?
                    .as_str()?
                    .to_owned();
                Some(crate::store::observe::OutputMask::new(move |text| {
                    text.replace(&term, "[redacted]")
                }))
            });
            (std::sync::Arc::new(factory), calls)
        }
    }

    fn step_fact(seq: i64, run: &str, step: i64, kind: &str, content: &str) -> ArchiveFact {
        let mut row = fact(seq, kind, &format!("{kind}:{seq}"), content);
        row.run_id = Some(run.into());
        row.step = Some(step);
        row
    }

    fn model(seq: i64, run: &str, step: i64, body: &str, calls: &[(&str, &str)]) -> ArchiveFact {
        let content = json!({"attempts":1,"retries":[],"outcome":"completed",
            "message":{"role":"assistant","content":body,"tool_calls":calls.iter().map(|(id, path)|
                json!({"id":id,"name":"Read","arguments":{"path":path}})).collect::<Vec<_>>()}})
        .to_string();
        step_fact(seq, run, step, "model.call", &content)
    }

    fn with_term(term: &str) -> String {
        // A configuration declaration is a `config_update` input (the shape
        // intake records), read at the row's own format version.
        json!({"kind":"config_update","into_model_input":false,"request_id":"cfg",
            "config":{"model_output_redaction":[term]}})
        .to_string()
    }

    /// A two-step history under one configuration version, then a third step
    /// after a mid-run configuration change. Each step has a model answer and a
    /// tool card, plus rows that are not model output at all.
    fn history() -> Vec<ArchiveFact> {
        let mut rows = vec![
            fact(
                1,
                "session.created",
                "create:1",
                r#"{"product_id":"product-a"}"#,
            ),
            fact(2, "input.received", "cfg:1", &with_term("FIRST")),
            step_fact(3, "run-1", 0, "run.started", r#"{"title":"t"}"#),
            // Step 1: a model answer, a tool dispatch, a tool end.
            step_fact(4, "run-1", 1, "step.started", "{}"),
            model(5, "run-1", 1, "say FIRST", &[("c1", "/tmp/FIRST")]),
            step_fact(
                6,
                "run-1",
                1,
                "tool.dispatched",
                r#"{"call_id":"c1","arguments":{"path":"/tmp/FIRST"}}"#,
            ),
            step_fact(
                7,
                "run-1",
                1,
                "tool.ended",
                r#"{"call_id":"c1","outcome":"completed","message":{"role":"tool","tool_call_id":"c1","content":"FIRST"}}"#,
            ),
            step_fact(8, "run-1", 1, "step.ended", r#"{"outcome":"completed"}"#),
            // Step 2, same configuration version: one more model answer.
            step_fact(9, "run-1", 2, "step.started", "{}"),
            model(10, "run-1", 2, "again FIRST", &[]),
            step_fact(11, "run-1", 2, "step.ended", r#"{"outcome":"completed"}"#),
        ];
        // A mid-run configuration change, then step 3 under the new version.
        let mut change = fact(12, "input.received", "cfg:2", &with_term("SECOND"));
        change.run_id = Some("run-1".into());
        change.step = Some(2);
        rows.push(change);
        rows.push(step_fact(13, "run-1", 3, "step.started", "{}"));
        rows.push(model(14, "run-1", 3, "FIRST and SECOND", &[]));
        rows.push(step_fact(
            15,
            "run-1",
            3,
            "step.ended",
            r#"{"outcome":"completed"}"#,
        ));
        rows.push(step_fact(
            16,
            "run-1",
            3,
            "run.ended",
            r#"{"outcome":"completed","stop_reason":{"kind":"model_completed","text":"done"}}"#,
        ));
        rows
    }

    // @proves CF-30
    #[test]
    fn a_replay_builds_one_mask_per_step_and_none_for_facts_without_model_output() {
        let (factory, calls) = CountingFactory::new();
        let rows = history();
        let plan = ArchiveProjection::fold_with_masks(OWNER, &rows, Some(&factory)).unwrap();
        // Three steps opened, so the configuration was opened three times — once
        // per step — and not once per fact, and never for the non-model rows.
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
        let kinds: Vec<&str> = plan
            .visible_facts
            .iter()
            .map(|fact| fact.kind.as_str())
            .collect();
        assert_eq!(
            kinds.len(),
            plan.fact_masks.len(),
            "one mask slot per visible fact"
        );
        for (fact, mask) in plan.visible_facts.iter().zip(&plan.fact_masks) {
            if crate::store::step_mask::is_model_output_fact(&fact.kind) {
                assert!(
                    mask.is_some(),
                    "a model-output fact carries its step's mask: {}",
                    fact.kind
                );
            } else {
                assert!(
                    mask.is_none(),
                    "a fact without model output never builds a mask: {}",
                    fact.kind
                );
            }
        }
    }

    // @proves CF-30
    #[test]
    fn every_fact_of_one_step_shares_the_mask_frozen_at_its_start_and_the_next_step_takes_the_new_configuration()
     {
        let (factory, calls) = CountingFactory::new();
        let rows = history();
        let plan = ArchiveProjection::fold_with_masks(OWNER, &rows, Some(&factory)).unwrap();
        let at = |seq: i64| {
            plan.visible_facts
                .iter()
                .position(|fact| fact.seq == seq)
                .unwrap()
        };
        let mask_of = |seq: i64| {
            plan.fact_masks[at(seq)]
                .as_ref()
                .expect("model-output fact")
        };
        // Step 1: the answer, the dispatch and the end all carry the same mask.
        assert_eq!(mask_of(5).text("say FIRST"), "say [redacted]");
        assert_eq!(mask_of(6).text("/tmp/FIRST"), "/tmp/[redacted]");
        assert_eq!(mask_of(7).text("FIRST"), "[redacted]");
        // Step 2 opened under the same configuration version: the same rules.
        assert_eq!(mask_of(10).text("again FIRST"), "again [redacted]");
        // Step 3 opened after the mid-run change: the new term is masked, the
        // old one is no longer declared and is left as ordinary text.
        let third = mask_of(14);
        assert_eq!(third.text("FIRST and SECOND"), "FIRST and [redacted]");
        // The rows between step 2's end and step 3's start are not model output.
        assert!(plan.fact_masks[at(12)].is_none());
        // The same history folds to the same masks: a replay is deterministic.
        let again = ArchiveProjection::fold_with_masks(OWNER, &rows, Some(&factory)).unwrap();
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            6,
            "three steps per replay, twice"
        );
        for (a, b) in plan.fact_masks.iter().zip(&again.fact_masks) {
            assert_eq!(a.is_some(), b.is_some());
        }
    }

    // @proves CF-30
    #[test]
    fn two_agents_at_the_same_sequence_with_different_configurations_never_share_a_mask() {
        // The same journal coordinates under two agents, each with its own
        // configuration: a fold is per agent, so one agent's term never masks
        // the other agent's cards.
        let first = history();
        let mut second = history();
        for row in &mut second {
            row.agent_id = "child".into();
        }
        second[1].content = with_term("OTHER");
        second[1].content_digest = crate::store::journal::content_digest(&second[1].content);
        let (factory, _) = CountingFactory::new();
        let a = ArchiveProjection::fold_with_masks(OWNER, &first, Some(&factory)).unwrap();
        let b = ArchiveProjection::fold_with_masks(OWNER, &second, Some(&factory)).unwrap();
        let answer = |plan: &ArchiveProjection<'_>, seq: i64| {
            plan.visible_facts
                .iter()
                .position(|f| f.seq == seq)
                .unwrap()
        };
        let a_mask = a.fact_masks[answer(&a, 10)].as_ref().unwrap();
        let b_mask = b.fact_masks[answer(&b, 10)].as_ref().unwrap();
        assert_eq!(a_mask.text("FIRST OTHER"), "[redacted] OTHER");
        assert_eq!(b_mask.text("FIRST OTHER"), "FIRST [redacted]");
        // And the bounded memo keys on the whole identity for the same reason.
        let mut memo = crate::store::step_mask::MaskMemo::new(8);
        memo.put(
            "product-a",
            "session",
            "main",
            2,
            "{\"FIRST\"}",
            Some(a_mask.clone()),
        );
        memo.put(
            "product-a",
            "session",
            "child",
            2,
            "{\"OTHER\"}",
            Some(b_mask.clone()),
        );
        assert_eq!(
            memo.get("product-a", "session", "main", 2, "{\"FIRST\"}")
                .unwrap()
                .unwrap()
                .text("FIRST"),
            "[redacted]"
        );
        assert_eq!(
            memo.get("product-a", "session", "child", 2, "{\"OTHER\"}")
                .unwrap()
                .unwrap()
                .text("FIRST"),
            "FIRST"
        );
    }
}
