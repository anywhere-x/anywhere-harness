CREATE TABLE journal (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq > 0),
    type TEXT NOT NULL,
    run_id TEXT,
    step INTEGER,
    source_key TEXT,
    occurred_at REAL NOT NULL,
    format_version INTEGER NOT NULL,
    content TEXT NOT NULL,
    content_digest TEXT NOT NULL,
    call_id TEXT,
    -- The last fact records the bounds and document revision of an exact commit batch.
    commit_first_seq INTEGER,
    commit_revision INTEGER,
    -- The original, canonical delivery declaration before intake folds the configuration.
    delivery_digest TEXT CHECK (delivery_digest IS NULL OR length(delivery_digest) = 64),
    -- Copies keep their original source keys and do not reserve target retries.
    imported INTEGER NOT NULL DEFAULT 0 CHECK (imported IN (0, 1)),
    PRIMARY KEY (product_id, session_id, agent_id, seq)
);
CREATE UNIQUE INDEX journal_session_sequence ON journal (product_id, session_id, seq);
CREATE UNIQUE INDEX journal_source_key ON journal (product_id, session_id, agent_id, source_key)
    WHERE source_key IS NOT NULL AND imported = 0;
CREATE UNIQUE INDEX session_fork_request ON journal (product_id, json_extract(content, '$.request_id'))
    WHERE type = 'session.forked' AND source_key = 'session-fork:' || session_id;
CREATE INDEX journal_run_boundaries ON journal (product_id, session_id, agent_id, run_id, type)
    WHERE type IN ('run.started', 'run.ended');
CREATE INDEX journal_run_model_step ON journal (product_id, session_id, agent_id, run_id, step)
    WHERE type = 'model.call';
CREATE UNIQUE INDEX journal_tool_result ON journal (product_id, session_id, agent_id, call_id)
    WHERE type = 'tool.ended';
CREATE INDEX journal_compaction_rewind ON journal (product_id, session_id, agent_id, seq)
    WHERE type = 'session.rewound';

CREATE TABLE run_source_identity (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    source_key TEXT NOT NULL,
    run_id TEXT,
    kind TEXT NOT NULL,
    step INTEGER,
    seq INTEGER NOT NULL CHECK (seq > 0),
    block_call_id TEXT,
    block_kind VARCHAR(24),
    consumed_at REAL,
    delivery_digest TEXT,
    creation_digest BLOB CHECK (creation_digest IS NULL OR
        (typeof(creation_digest) = 'blob' AND length(creation_digest) = 32)),
    creation_format_version INTEGER,
    first_seq INTEGER,
    revision INTEGER,
    preceding_seq INTEGER,
    batch_digest BLOB,
    CHECK (
        (batch_digest IS NULL AND first_seq IS NULL AND revision IS NULL AND preceding_seq IS NULL)
        OR (typeof(batch_digest) = 'blob' AND length(batch_digest) = 32
            AND run_id IS NOT NULL AND first_seq IS NOT NULL AND first_seq BETWEEN 1 AND seq
            AND revision IS NOT NULL AND revision >= 0
            AND (preceding_seq IS NULL OR preceding_seq BETWEEN 1 AND first_seq - 1))
    ),
    PRIMARY KEY (product_id, session_id, agent_id, source_key)
) WITHOUT ROWID;
CREATE INDEX run_input_source_position
    ON run_source_identity (product_id, session_id, agent_id, run_id, step)
    WHERE kind = 'input.received';

CREATE TABLE hook_boundary_position (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    input_seq INTEGER NOT NULL CHECK (input_seq >= 0),
    compaction_seq INTEGER NOT NULL CHECK (compaction_seq >= 0),
    PRIMARY KEY (product_id, session_id, agent_id)
) WITHOUT ROWID;

CREATE TABLE completed_tool_call_identity (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, call_id)
) WITHOUT ROWID;

CREATE TABLE compaction_receipt (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    source_key TEXT NOT NULL,
    preceding_seq INTEGER NOT NULL CHECK (preceding_seq > 0),
    revision INTEGER NOT NULL CHECK (revision > 0),
    result_digest BLOB NOT NULL CHECK (typeof(result_digest) = 'blob' AND length(result_digest) = 32),
    PRIMARY KEY (product_id, session_id, agent_id, source_key),
    FOREIGN KEY (product_id, session_id, agent_id, source_key)
        REFERENCES run_source_identity (product_id, session_id, agent_id, source_key) ON DELETE CASCADE
) WITHOUT ROWID;

CREATE TRIGGER journal_record_run_source_identity AFTER INSERT ON journal
    WHEN (NEW.source_key IS NOT NULL AND NEW.imported = 0)
      OR (NEW.type = 'tool.ended' AND NEW.call_id IS NOT NULL)
      OR NEW.type IN ('input.received', 'context.compaction')
BEGIN
    INSERT INTO run_source_identity (product_id, session_id, agent_id, source_key, run_id, kind, step, seq, block_call_id, block_kind, consumed_at, delivery_digest,
                                      creation_format_version)
    SELECT NEW.product_id, NEW.session_id, NEW.agent_id, NEW.source_key, NEW.run_id, NEW.type, NEW.step, NEW.seq,
           CASE WHEN NEW.type IN ('approval.started','wait.started','approval.ended','wait.ended') THEN NEW.call_id END,
           CASE NEW.type
               WHEN 'approval.started' THEN json_extract(NEW.content, '$.reviewer')
               WHEN 'wait.started' THEN json_extract(NEW.content, '$.awaiting')
           END,
           CASE WHEN NEW.type = 'input.received' AND NEW.delivery_digest IS NOT NULL
                THEN json_extract(NEW.content, '$.messages[0].timestamp') END,
           CASE WHEN NEW.type = 'input.received' THEN NEW.delivery_digest END,
           CASE WHEN NEW.type = 'session.created' THEN NEW.format_version END
    WHERE NEW.source_key IS NOT NULL AND NEW.imported = 0;
    INSERT INTO completed_tool_call_identity (product_id, session_id, agent_id, call_id)
    SELECT NEW.product_id, NEW.session_id, NEW.agent_id, NEW.call_id
    WHERE NEW.type = 'tool.ended' AND NEW.call_id IS NOT NULL;
    INSERT INTO hook_boundary_position (product_id, session_id, agent_id, input_seq, compaction_seq)
    SELECT NEW.product_id, NEW.session_id, NEW.agent_id,
           CASE WHEN NEW.type = 'input.received' THEN NEW.seq ELSE 0 END,
           CASE WHEN NEW.type = 'context.compaction' THEN NEW.seq ELSE 0 END
    WHERE NEW.type IN ('input.received', 'context.compaction')
    ON CONFLICT (product_id, session_id, agent_id) DO UPDATE
    SET input_seq = max(input_seq, excluded.input_seq),
        compaction_seq = max(compaction_seq, excluded.compaction_seq);
END;
CREATE TRIGGER journal_remove_run_source_identity AFTER DELETE ON journal
    WHEN (OLD.source_key IS NOT NULL AND OLD.imported = 0)
      OR (OLD.type = 'tool.ended' AND OLD.call_id IS NOT NULL)
BEGIN
    DELETE FROM run_source_identity
    WHERE product_id = OLD.product_id AND session_id = OLD.session_id AND agent_id = OLD.agent_id
      AND source_key = OLD.source_key AND OLD.imported = 0;
    DELETE FROM completed_tool_call_identity
    WHERE product_id = OLD.product_id AND session_id = OLD.session_id AND agent_id = OLD.agent_id
      AND call_id = OLD.call_id AND OLD.type = 'tool.ended';
END;

CREATE TABLE view_agent (
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    parent_agent_id TEXT,
    parent_call_id TEXT,
    definition_name TEXT,
    agent_name TEXT,
    model_metrics TEXT,
    task_title TEXT,
    creation_state TEXT NOT NULL,
    status TEXT NOT NULL,
    metadata TEXT,
    run_id TEXT,
    step INTEGER NOT NULL DEFAULT 0,
    environment_notice_step INTEGER CHECK (environment_notice_step >= 0),
    run_purpose TEXT NOT NULL DEFAULT 'normal' CHECK (run_purpose IN ('normal', 'compaction_only')),
    compaction_count INTEGER NOT NULL DEFAULT 0 CHECK (compaction_count >= 0),
    compaction_intent_seq INTEGER CHECK (compaction_intent_seq > 0),
    reactive_overflow_step INTEGER CHECK (reactive_overflow_step > 0),
    reactive_compaction_outcome TEXT CHECK (reactive_compaction_outcome IN ('completed', 'failed', 'interrupted')),
    context_used INTEGER CHECK (context_used >= 0),
    context_archive_seq INTEGER NOT NULL DEFAULT 0 CHECK (context_archive_seq >= 0),
    open_model_seq INTEGER,
    open_model_outcome TEXT,
    last_model_transport TEXT,
    open_tools TEXT,
    tool_sources TEXT,
    inherited_subagents TEXT,
    blocks TEXT,
    block_deadline REAL,
    block_inbox_wait INTEGER CHECK (block_inbox_wait = 1),
    last_step_end_seq INTEGER,
    rewind_seq INTEGER CHECK (rewind_seq > 0),
    last_title TEXT,
    subagent_result TEXT,
    answer_seq INTEGER CHECK (answer_seq > 0),
    dispatch_run TEXT,
    first_round_started_at REAL,
    first_round_finished_at REAL,
    started_at REAL,
    last_input_at REAL CHECK (last_input_at >= 0),
    finished_at REAL,
    last_outcome TEXT,
    last_reason TEXT,
    last_completed REAL,
    config TEXT,
    config_seq INTEGER NOT NULL DEFAULT 0,
    config_sources TEXT NOT NULL DEFAULT '{}',
    config_request_id TEXT,
    config_occurred_at REAL,
    source_principal TEXT,
    folded_through INTEGER NOT NULL,
    journal_head INTEGER CHECK (journal_head IS NULL OR (journal_head > 0 AND parent_agent_id IS NULL)),
    rev INTEGER NOT NULL,
    agent_rev INTEGER NOT NULL,
    -- Most recent parent observation revision that changed this child row.
    subagent_change_rev INTEGER NOT NULL DEFAULT 0 CHECK (subagent_change_rev >= 0),
    inbox_rev INTEGER NOT NULL,
    processes_rev INTEGER NOT NULL DEFAULT 0,
    process_directory_rev INTEGER NOT NULL DEFAULT 0 CHECK (process_directory_rev >= 0),
    process_directory_generation INTEGER NOT NULL DEFAULT 0 CHECK (process_directory_generation >= 0),
    timeline_reset_rev INTEGER NOT NULL DEFAULT 0,
    -- Next-generation creation identity (`POST /sessions/create`). The request
    -- number the session's own creation fact answers to; a derived locator,
    -- never the identity. NULL for every engine-owned internal row.
    creation_request_id TEXT,
    creation_content_digest BLOB,
    PRIMARY KEY (product_id, session_id, agent_id)
);
CREATE UNIQUE INDEX view_agent_main ON view_agent (product_id, session_id) WHERE parent_agent_id IS NULL;
CREATE INDEX view_agent_local_identity ON view_agent (session_id, agent_id);
-- One live session per (product, creation request). Unique so two concurrent
-- creations of the same request cannot both insert before either commits.
CREATE UNIQUE INDEX view_agent_creation_request ON view_agent (product_id, creation_request_id)
    WHERE parent_agent_id IS NULL AND creation_request_id IS NOT NULL;
CREATE INDEX view_agent_children ON view_agent (product_id, session_id, parent_agent_id, agent_id)
    WHERE parent_agent_id IS NOT NULL;
CREATE INDEX view_agent_child_changes
    ON view_agent (product_id, session_id, parent_agent_id, subagent_change_rev, agent_id)
    WHERE parent_agent_id IS NOT NULL;
CREATE INDEX view_agent_child_active ON view_agent (product_id, session_id, parent_agent_id, agent_id)
    WHERE parent_agent_id IS NOT NULL
      AND (creation_state = 'dispatched' OR status = 'running' OR last_outcome IS NULL);
CREATE INDEX view_agent_child_pending ON view_agent (product_id, session_id, parent_agent_id, agent_id)
    WHERE parent_agent_id IS NOT NULL AND creation_state = 'created' AND blocks IS NOT NULL;
CREATE INDEX view_agent_wake_running ON view_agent (session_id, agent_id, product_id)
    WHERE creation_state = 'created' AND status = 'running';
CREATE INDEX view_agent_block_deadline ON view_agent (block_deadline, session_id, agent_id, product_id)
    WHERE block_deadline IS NOT NULL;
CREATE INDEX view_agent_block_inbox_wait ON view_agent (session_id, agent_id, product_id)
    WHERE block_inbox_wait IS NOT NULL;

-- Rewind can hide a Run card but never frees its identifier.
CREATE TABLE run_identity (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    PRIMARY KEY (product_id, session_id, run_id)
) STRICT, WITHOUT ROWID;

-- Only the open step and the latest closed step can be needed to resume a Run.
CREATE TABLE view_run_step (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq > 0),
    run_id TEXT NOT NULL,
    type TEXT NOT NULL,
    step INTEGER NOT NULL CHECK (step > 0),
    source_key TEXT NOT NULL,
    format_version INTEGER NOT NULL,
    content TEXT NOT NULL,
    content_digest TEXT NOT NULL,
    occurred_at REAL NOT NULL,
    approval_config TEXT,
    approval_config_digest TEXT,
    PRIMARY KEY (product_id, session_id, agent_id, seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE view_timeline (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq > 0),
    idx INTEGER NOT NULL CHECK (idx >= 0),
    entry_key TEXT NOT NULL,
    last_seq INTEGER NOT NULL CHECK (last_seq >= seq),
    rev INTEGER NOT NULL CHECK (rev >= 0),
    run_id TEXT,
    step INTEGER,
    kind TEXT NOT NULL,
    request_id TEXT,
    payload TEXT NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, seq, idx),
    UNIQUE (product_id, session_id, agent_id, entry_key)
);
CREATE INDEX view_timeline_runs ON view_timeline (product_id, session_id, agent_id, seq, idx)
    WHERE kind = 'run';
CREATE INDEX view_timeline_run_items ON view_timeline (product_id, session_id, agent_id, run_id, seq, idx)
    WHERE kind <> 'run';
CREATE INDEX view_timeline_mcp_warnings ON view_timeline (product_id, session_id, agent_id, run_id, seq, idx)
    WHERE kind = 'tools.resolved';
CREATE INDEX view_timeline_latest_work ON view_timeline (product_id, session_id, agent_id, run_id, last_seq DESC, seq DESC, idx DESC)
    WHERE kind IN ('model.call.content','model.call.tool_call','tool.dispatched','tool.ended');
CREATE INDEX view_timeline_run_input ON view_timeline (product_id, session_id, agent_id, run_id, request_id, seq, idx)
    WHERE request_id IS NOT NULL;
CREATE INDEX view_timeline_revision ON view_timeline (product_id, session_id, agent_id, rev);
CREATE INDEX view_timeline_completed ON view_timeline
    (product_id, session_id, agent_id, json_extract(payload, '$.ended_at'), last_seq)
    WHERE kind = 'run' AND json_extract(payload, '$.outcome') = 'completed';

CREATE INDEX view_timeline_compaction ON view_timeline (product_id, session_id, seq)
    WHERE kind = 'context.compaction';

CREATE TABLE view_compaction_input (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq > 0),
    run_id TEXT NOT NULL,
    content TEXT NOT NULL,
    content_digest TEXT NOT NULL,
    format_version INTEGER NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE view_subagent_detail_source (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq > 0),
    run_id TEXT NOT NULL,
    type TEXT NOT NULL,
    call_id TEXT,
    step INTEGER,
    format_version INTEGER NOT NULL,
    content TEXT NOT NULL,
    content_digest TEXT NOT NULL,
    occurred_at REAL NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;
CREATE INDEX view_subagent_detail_arguments
    ON view_subagent_detail_source (product_id, session_id, agent_id, run_id, call_id, seq)
    WHERE call_id IS NOT NULL;

CREATE TABLE view_review_input (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq > 0),
    content TEXT NOT NULL,
    content_digest TEXT NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, run_id, seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE view_input_result (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    request_digest BLOB NOT NULL,
    request_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq > 0),
    rejected INTEGER NOT NULL CHECK (rejected IN (0, 1)),
    PRIMARY KEY (product_id, session_id, agent_id, request_digest),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
);

CREATE TABLE view_tool_state (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_run TEXT NOT NULL,
    updated_step INTEGER NOT NULL CHECK (updated_step >= 0),
    PRIMARY KEY (product_id, session_id, agent_id, key)
);

CREATE TABLE view_context (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    idx INTEGER NOT NULL,
    entry_key TEXT NOT NULL,
    last_seq INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'active',
    message TEXT,
    PRIMARY KEY (product_id, session_id, agent_id, seq, idx),
    UNIQUE (product_id, session_id, agent_id, entry_key)
);
CREATE INDEX view_context_active ON view_context (product_id, session_id, agent_id, seq, idx)
    WHERE state = 'active';

CREATE TABLE inbox (
    arrival INTEGER PRIMARY KEY AUTOINCREMENT,
    received_at REAL NOT NULL DEFAULT (unixepoch('subsec')),
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    source_key TEXT NOT NULL,
    kind TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    wake INTEGER NOT NULL,
    requested_wake INTEGER CHECK (requested_wake IN (0, 1)),
    config TEXT NOT NULL,
    request_id TEXT NOT NULL,
    source_principal TEXT NOT NULL,
    hook_run_id TEXT,
    metadata TEXT,
    origin TEXT CHECK (origin IS NULL OR json_type(origin) = 'object'),
    attachments TEXT,
    compaction_intent INTEGER NOT NULL DEFAULT 0 CHECK (compaction_intent IN (0, 1)),
    into_model_input INTEGER NOT NULL DEFAULT 1 CHECK (into_model_input IN (0, 1)),
    -- Declared protocol generation of the inbox row. 1 marks an engine-owned
    -- internal row (subagent deliveries, background-process notices, hook
    -- injections): it is the column default, carries no product request
    -- identity and is never addressed by a product `request_id`. 2: a pending
    -- product input (random `product-input:` source key). 3: a `config_patch`
    -- product input (same identity; `config` is the patch body).
    input_format INTEGER NOT NULL DEFAULT 1 CHECK (input_format IN (1, 2, 3, 4, 5, 6)),
    CHECK (into_model_input = 1 OR compaction_intent = 1 OR input_format IN (5, 6)),
    CHECK (kind = 'user_message' OR compaction_intent = 0),
    UNIQUE (product_id, session_id, agent_id, source_key),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id)
);
CREATE INDEX inbox_run_intake ON inbox (product_id, session_id, agent_id, arrival);
CREATE INDEX inbox_hook_run ON inbox (product_id, session_id, agent_id, hook_run_id);
CREATE INDEX inbox_compaction_intake ON inbox (product_id, session_id, agent_id, arrival)
    WHERE kind = 'user_message' AND compaction_intent = 1;
CREATE INDEX inbox_wake_user ON inbox (session_id, agent_id, product_id, kind) WHERE wake = 1;
-- Pending-input deduplication: one point lookup per (agent, request_id) in
-- the product-input contract. SQLite's `=` on TEXT is a byte-exact (BINARY)
-- comparison, so the key itself confirms the complete request bytes. Internal
-- rows (input_format = 1) carry their own producer identity and are outside.
CREATE INDEX inbox_pending_request ON inbox (product_id, session_id, agent_id, request_id, arrival)
    WHERE kind = 'user_message' AND input_format IN (2, 3, 4, 5, 6);
CREATE TABLE background_process (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    process_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    stable_device_id TEXT,
    runtime_instance_id TEXT,
    workspace_id TEXT,
    note TEXT NOT NULL,
    command TEXT,
    cwd TEXT,
    registered_at REAL NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, process_id),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE view_process_directory (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    process_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    stable_device_id TEXT,
    runtime_instance_id TEXT,
    workspace_id TEXT,
    note TEXT NOT NULL,
    command TEXT,
    cwd TEXT,
    log_path TEXT,
    start_seq INTEGER NOT NULL CHECK (start_seq > 0),
    registered_at REAL NOT NULL CHECK (registered_at >= 0),
    registered INTEGER NOT NULL CHECK (registered IN (0, 1)),
    outcome TEXT CHECK (outcome IN ('completed', 'failed', 'stopped', 'lost')),
    started_at REAL CHECK (started_at >= 0),
    finished_at REAL CHECK (finished_at >= 0),
    duration_ms REAL CHECK (duration_ms >= 0),
    rev INTEGER NOT NULL CHECK (rev > 0),
    PRIMARY KEY (product_id, session_id, agent_id, process_id, device_id, call_id),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE,
    CHECK (NOT registered OR outcome IS NULL)
) STRICT, WITHOUT ROWID;
CREATE UNIQUE INDEX view_process_directory_start
    ON view_process_directory (product_id, session_id, start_seq);
CREATE UNIQUE INDEX view_process_directory_registered
    ON view_process_directory (product_id, session_id, agent_id, process_id) WHERE registered;
CREATE INDEX view_process_directory_page
    ON view_process_directory (product_id, session_id, registered, start_seq);
CREATE INDEX view_process_directory_changes
    ON view_process_directory (product_id, session_id, rev, start_seq);
CREATE INDEX view_process_directory_log
    ON view_process_directory (product_id, session_id, agent_id, process_id, call_id);
CREATE INDEX view_process_directory_runtime
    ON view_process_directory (product_id, session_id, agent_id, process_id,
                               stable_device_id, runtime_instance_id, start_seq);

CREATE TABLE delivery_outbox (
    recorded_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    delivery_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    source_agent TEXT NOT NULL,
    target_agent TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('create_subagent', 'resume', 'subagent_message', 'return_result', 'stop_subagent')),
    content TEXT NOT NULL CHECK (json_type(content) = 'object'),
    source_principal TEXT,
    recorded_at REAL NOT NULL,
    next_attempt_at REAL NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_failure TEXT CHECK (last_failure IN ('DELIVERY_FAILED', 'WAITING_FOR_PREDECESSOR')),
    claim_token TEXT,
    claim_until REAL,
    CHECK ((claim_token IS NULL) = (claim_until IS NULL)),
    UNIQUE (delivery_id, product_id),
    UNIQUE (delivery_id, claim_token)
) STRICT;
CREATE INDEX delivery_outbox_due ON delivery_outbox (next_attempt_at, recorded_seq);
CREATE INDEX delivery_outbox_group ON delivery_outbox (product_id, session_id, source_agent, target_agent, recorded_seq);
CREATE INDEX delivery_outbox_session ON delivery_outbox (product_id, session_id, recorded_seq);
CREATE INDEX delivery_outbox_wait_in ON delivery_outbox (product_id, session_id, target_agent)
    WHERE kind IN ('resume', 'subagent_message', 'return_result');
CREATE INDEX delivery_outbox_wait_out ON delivery_outbox (product_id, session_id, source_agent)
    WHERE kind = 'create_subagent';

CREATE TABLE products (
    id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    public_key_pem TEXT NOT NULL,
    created_at TEXT NOT NULL,
    rotated_at TEXT,
    status TEXT NOT NULL DEFAULT 'enabled' CHECK (status IN ('enabled', 'disabled')),
    product_auth_version INTEGER NOT NULL DEFAULT 1 CHECK (product_auth_version > 0),
    product_key_version INTEGER NOT NULL DEFAULT 1 CHECK (product_key_version > 0),
    product_revision INTEGER NOT NULL DEFAULT 1 CHECK (product_revision > 0)
) STRICT;

CREATE TABLE product_rotation_receipts (
    product_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    key_version INTEGER NOT NULL CHECK (key_version > 0),
    revision INTEGER NOT NULL CHECK (revision > 0),
    receipt_id TEXT NOT NULL UNIQUE,
    rotated_at TEXT NOT NULL,
    -- The versions the executed request declared it expected. A retry of the
    -- same request number must present the same declaration: the same one
    -- replays the receipt, a different one is a conflict (AM-03).
    expected_auth_version INTEGER NOT NULL CHECK (expected_auth_version > 0),
    expected_key_version INTEGER NOT NULL CHECK (expected_key_version > 0),
    expected_revision INTEGER NOT NULL CHECK (expected_revision > 0),
    PRIMARY KEY (product_id, request_id),
    FOREIGN KEY (product_id) REFERENCES products (id) ON DELETE CASCADE
) STRICT;

CREATE TABLE device_endpoint_bindings (
    endpoint TEXT PRIMARY KEY NOT NULL,
    product_id TEXT,
    binding_kind TEXT NOT NULL DEFAULT 'product',
    reconnect_digest TEXT UNIQUE,
    device_id TEXT NOT NULL,
    created_at REAL NOT NULL,
    CHECK ((binding_kind = 'product' AND product_id IS NOT NULL AND reconnect_digest IS NULL) OR (binding_kind = 'device' AND product_id IS NULL AND reconnect_digest IS NOT NULL AND length(reconnect_digest) = 64)),
    UNIQUE (product_id, device_id)
) STRICT;

CREATE TABLE device_endpoint_connections (
    endpoint TEXT PRIMARY KEY NOT NULL REFERENCES device_endpoint_bindings (endpoint),
    connection_id TEXT NOT NULL,
    runtime_instance_id TEXT NOT NULL,
    owner_node_id TEXT NOT NULL,
    rpc_url TEXT NOT NULL,
    rpc_credential TEXT NOT NULL CHECK (json_valid(rpc_credential)),
    product_auth_version INTEGER CHECK (product_auth_version > 0),
    product_key_version INTEGER CHECK (product_key_version > 0),
    connected_at REAL NOT NULL,
    expires_at REAL NOT NULL
) STRICT;
CREATE INDEX device_endpoint_connections_expiry
    ON device_endpoint_connections (expires_at, endpoint);

CREATE TABLE archive_block (
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    is_main INTEGER NOT NULL DEFAULT 0 CHECK (is_main IN (0, 1)),
    -- Carried from the main row at pack time so a retry still finds an archived
    -- session that exists. Only the main agent's block carries it.
    creation_request_id TEXT,
    creation_content_digest BLOB,
    payload BLOB,
    fork_request_id TEXT,
    retention_until REAL,
    packed_at REAL NOT NULL,
    rev INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (product_id, session_id, agent_id)
);
CREATE INDEX archive_block_expiry ON archive_block (retention_until, session_id, agent_id, product_id)
    WHERE payload IS NOT NULL;
-- A cleared block (payload NULL) is only a purge marker: the session no longer
-- exists, so its request number is free again and must not match here.
CREATE UNIQUE INDEX archive_block_creation_request
    ON archive_block (product_id, creation_request_id)
    WHERE creation_request_id IS NOT NULL AND payload IS NOT NULL;
CREATE UNIQUE INDEX archive_block_fork_request
    ON archive_block (product_id, fork_request_id)
    WHERE fork_request_id IS NOT NULL AND payload IS NOT NULL;

CREATE TABLE lease (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    token TEXT NOT NULL,
    holder TEXT NOT NULL,
    expires_at REAL NOT NULL,
    compaction TEXT CHECK (compaction IS NULL OR json_valid(compaction)),
    PRIMARY KEY (product_id, session_id, agent_id)
) STRICT;
CREATE INDEX lease_wake_expiry ON lease (expires_at, session_id, agent_id, product_id);
CREATE UNIQUE INDEX lease_credential ON lease (session_id, agent_id, token);

-- Administration facts (AM-01/02/05). Exactly one admin_account row exists;
-- sessions and pre-login tokens store digests and deadlines only, and the
-- receipt/audit tables commit in the same transaction as product mutations.
CREATE TABLE admin_account (
    id TEXT PRIMARY KEY NOT NULL,
    username TEXT NOT NULL,
    password_hash TEXT,
    password_state TEXT NOT NULL CHECK (password_state IN ('initial', 'formal')),
    auth_version INTEGER NOT NULL DEFAULT 1 CHECK (auth_version > 0),
    login_window_started_at REAL,
    login_attempts INTEGER NOT NULL DEFAULT 0 CHECK (login_attempts >= 0)
) STRICT;

CREATE TABLE admin_session (
    cookie_digest BLOB PRIMARY KEY NOT NULL,
    csrf_digest BLOB NOT NULL,
    password_state TEXT NOT NULL CHECK (password_state IN ('initial', 'formal')),
    issued_at REAL NOT NULL,
    idle_expires_at REAL NOT NULL,
    absolute_expires_at REAL NOT NULL
) STRICT;

CREATE TABLE admin_prelogin (
    token_digest BLOB PRIMARY KEY NOT NULL,
    expires_at REAL NOT NULL
) STRICT;

CREATE TABLE admin_request (
    actor_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    action TEXT NOT NULL,
    product_id TEXT NOT NULL,
    name TEXT NOT NULL,
    result_code TEXT NOT NULL,
    product_auth_version INTEGER,
    product_key_version INTEGER,
    product_revision INTEGER,
    request_digest TEXT,
    occurred_at REAL NOT NULL,
    PRIMARY KEY (actor_id, request_id)
) STRICT;

CREATE TABLE admin_audit (
    event_id TEXT PRIMARY KEY NOT NULL,
    actor_id TEXT NOT NULL,
    action TEXT NOT NULL,
    target_product_id TEXT,
    request_id TEXT,
    expected_auth_version TEXT,
    expected_key_version TEXT,
    actual_auth_version TEXT,
    actual_key_version TEXT,
    occurred_at REAL NOT NULL,
    result_code TEXT NOT NULL
) STRICT;

-- DB-04: the engine application mark (ANWH) and database structure version.
PRAGMA application_id = 1095653192;
PRAGMA user_version = 5;
