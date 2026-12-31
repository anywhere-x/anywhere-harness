CREATE TABLE IF NOT EXISTS journal (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    type TEXT NOT NULL,
    run_id TEXT,
    step BIGINT,
    source_key TEXT,
    occurred_at DOUBLE PRECISION NOT NULL,
    format_version BIGINT NOT NULL,
    content TEXT COMPRESSION lz4 NOT NULL,
    content_digest TEXT NOT NULL,
    call_id TEXT,
    commit_first_seq BIGINT,
    commit_revision BIGINT,
    delivery_digest TEXT CHECK (delivery_digest IS NULL OR length(delivery_digest) = 64),
    imported BOOLEAN NOT NULL DEFAULT FALSE,
    fork_request_id TEXT,
    CHECK ((type = 'session.forked' AND NOT imported) = (fork_request_id IS NOT NULL)),
    PRIMARY KEY (product_id, session_id, agent_id, seq)
);
CREATE UNIQUE INDEX IF NOT EXISTS journal_session_sequence ON journal (product_id, session_id, seq);
CREATE UNIQUE INDEX IF NOT EXISTS journal_source_key ON journal (product_id, session_id, agent_id, source_key)
    WHERE source_key IS NOT NULL AND NOT imported;
CREATE UNIQUE INDEX IF NOT EXISTS session_fork_request ON journal (
    product_id, sha256(replace(fork_request_id, E'\\', E'\\\\')::bytea)
) WHERE fork_request_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS journal_run_boundaries ON journal (product_id, session_id, agent_id, run_id, type)
    WHERE type IN ('run.started', 'run.ended');
CREATE INDEX IF NOT EXISTS journal_run_model_step ON journal (product_id, session_id, agent_id, run_id, step)
    WHERE type = 'model.call';
CREATE UNIQUE INDEX IF NOT EXISTS journal_tool_result ON journal (product_id, session_id, agent_id, call_id)
    WHERE type = 'tool.ended';
CREATE INDEX IF NOT EXISTS journal_compaction_rewind ON journal (product_id, session_id, agent_id, seq)
    WHERE type = 'session.rewound';

CREATE TABLE IF NOT EXISTS run_source_identity (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    source_key TEXT NOT NULL,
    run_id TEXT,
    kind TEXT NOT NULL,
    step BIGINT,
    seq BIGINT NOT NULL CHECK (seq > 0),
    block_call_id TEXT,
    block_kind VARCHAR(24),
    consumed_at DOUBLE PRECISION,
    delivery_digest TEXT,
    creation_digest BYTEA CHECK (creation_digest IS NULL OR octet_length(creation_digest) = 32),
    creation_format_version BIGINT,
    first_seq BIGINT,
    revision BIGINT,
    preceding_seq BIGINT,
    batch_digest BYTEA,
    CHECK (
        (batch_digest IS NULL AND first_seq IS NULL AND revision IS NULL AND preceding_seq IS NULL)
        OR (batch_digest IS NOT NULL AND octet_length(batch_digest) = 32
            AND run_id IS NOT NULL AND first_seq IS NOT NULL AND first_seq BETWEEN 1 AND seq
            AND revision IS NOT NULL AND revision >= 0
            AND (preceding_seq IS NULL OR preceding_seq BETWEEN 1 AND first_seq - 1))
    ),
    PRIMARY KEY (product_id, session_id, agent_id, source_key)
);
CREATE INDEX IF NOT EXISTS run_input_source_position
    ON run_source_identity (product_id, session_id, agent_id, run_id, step)
    WHERE kind = 'input.received';

CREATE TABLE IF NOT EXISTS hook_boundary_position (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    input_seq BIGINT NOT NULL CHECK (input_seq >= 0),
    compaction_seq BIGINT NOT NULL CHECK (compaction_seq >= 0),
    PRIMARY KEY (product_id, session_id, agent_id)
);

CREATE TABLE IF NOT EXISTS tool_result_identity (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, call_id)
);

CREATE TABLE IF NOT EXISTS compaction_receipt (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    source_key TEXT NOT NULL,
    preceding_seq BIGINT NOT NULL CHECK (preceding_seq > 0),
    revision BIGINT NOT NULL CHECK (revision > 0),
    result_digest BYTEA NOT NULL CHECK (octet_length(result_digest) = 32),
    PRIMARY KEY (product_id, session_id, agent_id, source_key),
    FOREIGN KEY (product_id, session_id, agent_id, source_key)
        REFERENCES run_source_identity (product_id, session_id, agent_id, source_key) ON DELETE CASCADE
);

CREATE OR REPLACE FUNCTION record_run_source_identity() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    INSERT INTO run_source_identity (product_id, session_id, agent_id, source_key, run_id, kind, step, seq, block_call_id, block_kind, consumed_at, delivery_digest,
                                      creation_digest, creation_format_version)
    SELECT product_id, session_id, agent_id, source_key, run_id, type, step, seq,
           CASE WHEN type IN ('approval.started','wait.started','approval.ended','wait.ended') THEN call_id END,
           CASE type
               WHEN 'approval.started' THEN replace(content, chr(92) || 'u0000', chr(92) || 'uFFFD')::json ->> 'reviewer'
               WHEN 'wait.started' THEN replace(content, chr(92) || 'u0000', chr(92) || 'uFFFD')::json ->> 'awaiting'
           END,
           CASE WHEN type = 'input.received' AND delivery_digest IS NOT NULL
                THEN (replace(content, chr(92) || 'u0000', chr(92) || 'uFFFD')::json #>> '{messages,0,timestamp}')::double precision END,
           CASE WHEN type = 'input.received' THEN delivery_digest END,
           CASE WHEN type = 'session.created' THEN pg_catalog.sha256(pg_catalog.convert_to(content, 'UTF8')) END,
           CASE WHEN type = 'session.created' THEN format_version END
    FROM inserted
    WHERE source_key IS NOT NULL AND NOT imported;
    INSERT INTO tool_result_identity (product_id, session_id, agent_id, call_id)
    SELECT product_id, session_id, agent_id, call_id FROM inserted
    WHERE type = 'tool.ended' AND call_id IS NOT NULL;
    INSERT INTO hook_boundary_position (product_id, session_id, agent_id, input_seq, compaction_seq)
    SELECT product_id, session_id, agent_id,
           COALESCE(MAX(seq) FILTER (WHERE type = 'input.received'), 0),
           COALESCE(MAX(seq) FILTER (WHERE type = 'context.compaction'), 0)
    FROM inserted
    WHERE type IN ('input.received', 'context.compaction')
    GROUP BY product_id, session_id, agent_id
    ON CONFLICT (product_id, session_id, agent_id) DO UPDATE
    SET input_seq = GREATEST(hook_boundary_position.input_seq, excluded.input_seq),
        compaction_seq = GREATEST(hook_boundary_position.compaction_seq, excluded.compaction_seq);
    RETURN NULL;
END
$$;
CREATE OR REPLACE TRIGGER journal_record_run_source_identity AFTER INSERT ON journal
    REFERENCING NEW TABLE AS inserted FOR EACH STATEMENT EXECUTE FUNCTION record_run_source_identity();

CREATE OR REPLACE FUNCTION remove_run_source_identity() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    DELETE FROM run_source_identity AS identity USING removed
    WHERE removed.source_key IS NOT NULL AND NOT removed.imported
      AND identity.product_id = removed.product_id AND identity.session_id = removed.session_id
      AND identity.agent_id = removed.agent_id AND identity.source_key = removed.source_key;
    DELETE FROM tool_result_identity AS identity USING removed
    WHERE removed.type = 'tool.ended' AND removed.call_id IS NOT NULL
      AND identity.product_id = removed.product_id AND identity.session_id = removed.session_id
      AND identity.agent_id = removed.agent_id AND identity.call_id = removed.call_id;
    RETURN NULL;
END
$$;
CREATE OR REPLACE TRIGGER journal_remove_run_source_identity AFTER DELETE ON journal
    REFERENCING OLD TABLE AS removed FOR EACH STATEMENT EXECUTE FUNCTION remove_run_source_identity();

CREATE TABLE IF NOT EXISTS view_agent (
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    parent_agent_id TEXT,
    parent_call_id TEXT,
    definition_name TEXT,
    agent_name TEXT,
    model_metrics TEXT,
    task_title BYTEA,
    creation_state TEXT NOT NULL,
    status TEXT NOT NULL,
    metadata TEXT COMPRESSION lz4,
    run_id TEXT,
    step BIGINT NOT NULL DEFAULT 0,
    environment_notice_step BIGINT CHECK (environment_notice_step >= 0),
    run_purpose TEXT NOT NULL DEFAULT 'normal' CHECK (run_purpose IN ('normal', 'compaction_only')),
    compaction_count BIGINT NOT NULL DEFAULT 0 CHECK (compaction_count >= 0),
    compaction_intent_seq BIGINT CHECK (compaction_intent_seq > 0),
    reactive_overflow_step BIGINT CHECK (reactive_overflow_step > 0),
    reactive_compaction_outcome TEXT CHECK (reactive_compaction_outcome IN ('completed', 'failed', 'interrupted')),
    context_used BIGINT CHECK (context_used >= 0),
    context_archive_seq BIGINT NOT NULL DEFAULT 0 CHECK (context_archive_seq >= 0),
    open_model_seq BIGINT,
    open_model_outcome TEXT,
    open_tools TEXT COMPRESSION lz4,
    tool_sources TEXT COMPRESSION lz4,
    inherited_subagents TEXT COMPRESSION lz4,
    blocks TEXT COMPRESSION lz4,
    block_deadline DOUBLE PRECISION,
    block_inbox_wait BOOLEAN CHECK (block_inbox_wait),
    last_step_end_seq BIGINT,
    rewind_seq BIGINT CHECK (rewind_seq > 0),
    last_model_transport TEXT,
    last_title BYTEA,
    subagent_result BYTEA,
    answer_seq BIGINT CHECK (answer_seq > 0),
    dispatch_run JSONB,
    first_round_started_at DOUBLE PRECISION,
    first_round_finished_at DOUBLE PRECISION,
    started_at DOUBLE PRECISION,
    last_input_at DOUBLE PRECISION CHECK (last_input_at IS NULL OR (last_input_at >= 0 AND parent_agent_id IS NULL)),
    finished_at DOUBLE PRECISION,
    last_completed DOUBLE PRECISION,
    last_outcome TEXT,
    last_reason TEXT,
    config TEXT COMPRESSION lz4,
    config_seq BIGINT NOT NULL DEFAULT 0,
    config_sources JSONB NOT NULL DEFAULT '{}'::jsonb,
    config_request_id TEXT,
    config_occurred_at DOUBLE PRECISION,
    source_principal TEXT COMPRESSION lz4,
    folded_through BIGINT NOT NULL,
    -- Session-wide allocation position, carried by the main agent's row only
    -- (parent_agent_id IS NULL). A subject's folded_through stays its own
    -- committed upper bound; this column is where the next session seq comes
    -- from, so subjects sharing a session never collide on (session_id, seq).
    -- Zero on non-main rows, which never allocate from it.
    journal_head BIGINT NOT NULL DEFAULT 0,
    rev BIGINT NOT NULL,
    agent_rev BIGINT NOT NULL,
    inbox_rev BIGINT NOT NULL,
    processes_rev BIGINT NOT NULL DEFAULT 0,
    process_directory_rev BIGINT NOT NULL DEFAULT 0 CHECK (process_directory_rev >= 0),
    process_directory_generation BIGINT NOT NULL DEFAULT 0 CHECK (process_directory_generation >= 0),
    subagent_change_rev BIGINT NOT NULL DEFAULT 0 CHECK (subagent_change_rev >= 0),
    timeline_reset_rev BIGINT NOT NULL DEFAULT 0,
    -- Next-generation creation identity (`POST /sessions/create`): the request
    -- number the session's own creation fact answers to. A derived locator,
    -- never the identity. NULL for every engine-owned internal row.
    creation_request_id TEXT,
    creation_content_digest BYTEA,
    PRIMARY KEY (product_id, session_id, agent_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS view_agent_main ON view_agent (product_id, session_id) WHERE parent_agent_id IS NULL;
CREATE INDEX IF NOT EXISTS view_agent_children ON view_agent (product_id, session_id, parent_agent_id, agent_id COLLATE "C")
    WHERE parent_agent_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS view_agent_subagent_changes
    ON view_agent (product_id, session_id, parent_agent_id, subagent_change_rev, agent_id COLLATE "C")
    WHERE parent_agent_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS view_agent_child_active ON view_agent (product_id, session_id, parent_agent_id, agent_id COLLATE "C")
    WHERE parent_agent_id IS NOT NULL
      AND (creation_state = 'dispatched' OR status = 'running' OR last_outcome IS NULL);
CREATE INDEX IF NOT EXISTS view_agent_child_pending ON view_agent (product_id, session_id, parent_agent_id, agent_id COLLATE "C")
    WHERE parent_agent_id IS NOT NULL AND creation_state = 'created' AND blocks IS NOT NULL;
CREATE INDEX IF NOT EXISTS view_agent_wake_running ON view_agent (session_id, agent_id, product_id)
    WHERE creation_state = 'created' AND status = 'running' AND blocks IS NULL;
-- Every lease claim, wake lookup, stop and delivery route reads the agent's
-- row by (session_id, agent_id) without a product: the claim reads the owner's
-- product back in the same statement. The primary key cannot serve that read
-- (product_id leads), and `view_agent_wake_running` covers only a running row,
-- so this index leads with the local identity. Same key as SQLite and MySQL.
CREATE INDEX IF NOT EXISTS view_agent_local_identity ON view_agent (session_id, agent_id, product_id);
CREATE INDEX IF NOT EXISTS view_agent_block_deadline ON view_agent (block_deadline, session_id, agent_id, product_id)
    WHERE block_deadline IS NOT NULL;
CREATE INDEX IF NOT EXISTS view_agent_block_inbox_wait ON view_agent (product_id, session_id, agent_id)
    WHERE block_inbox_wait IS NOT NULL;
-- Creation retry locator. The request number has no length bound, so the
-- index key is its SHA-256 digest (a constant 32 bytes) rather than the text:
-- a B-tree entry must stay under the page-derived limit however long or how
-- ever incompressible the request number is. A lookup narrows by digest and
-- then confirms the complete bytes from the row. Guarded so this DDL does not
-- itself fail on a database still under the previous layout; `initialize_schema`
-- reports that layout by its identity check instead.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
               WHERE attrelid = 'view_agent'::regclass AND attname = 'creation_request_id' AND NOT attisdropped) THEN
        CREATE UNIQUE INDEX IF NOT EXISTS view_agent_creation_request
            ON view_agent (product_id, sha256(replace(creation_request_id, E'\\', E'\\\\')::bytea))
            WHERE parent_agent_id IS NULL AND creation_request_id IS NOT NULL;
    END IF;
END $$;

-- Rewind can hide a Run card but never frees its identifier.
CREATE TABLE IF NOT EXISTS run_identity (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    run_id TEXT COLLATE "C" NOT NULL,
    PRIMARY KEY (product_id, session_id, run_id)
);

-- Only the open step and the latest closed step can be needed to resume a Run.
CREATE TABLE IF NOT EXISTS view_run_step (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    run_id TEXT NOT NULL,
    type TEXT NOT NULL,
    step BIGINT NOT NULL CHECK (step > 0),
    source_key TEXT NOT NULL,
    format_version BIGINT NOT NULL,
    content TEXT COMPRESSION lz4 NOT NULL,
    content_digest TEXT NOT NULL,
    occurred_at DOUBLE PRECISION NOT NULL,
    approval_config TEXT COMPRESSION lz4,
    approval_config_digest TEXT,
    PRIMARY KEY (product_id, session_id, agent_id, seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS view_timeline (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    idx BIGINT NOT NULL CHECK (idx >= 0),
    entry_key TEXT NOT NULL,
    last_seq BIGINT NOT NULL CHECK (last_seq >= seq),
    rev BIGINT NOT NULL CHECK (rev >= 0),
    run_id TEXT,
    step BIGINT,
    kind TEXT NOT NULL,
    request_id TEXT,
    payload TEXT COMPRESSION lz4 NOT NULL,
    -- Read only the indexed terminal metadata without coercing body JSON to jsonb.
    ended_at DOUBLE PRECISION,
    completed BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (product_id, session_id, agent_id, seq, idx),
    UNIQUE (product_id, session_id, agent_id, entry_key)
);
CREATE INDEX IF NOT EXISTS view_timeline_runs ON view_timeline (product_id, session_id, agent_id, seq, idx)
    WHERE kind = 'run';
CREATE INDEX IF NOT EXISTS view_timeline_run_items ON view_timeline (product_id, session_id, agent_id, run_id, seq, idx)
    WHERE kind <> 'run';
CREATE INDEX IF NOT EXISTS view_timeline_mcp_warnings ON view_timeline (product_id, session_id, agent_id, run_id, seq, idx)
    WHERE kind = 'tools.resolved';
CREATE INDEX IF NOT EXISTS view_timeline_latest_work ON view_timeline (product_id, session_id, agent_id, run_id, last_seq DESC, seq DESC, idx DESC)
    WHERE kind IN ('model.call.content','model.call.tool_call','tool.dispatched','tool.ended');
CREATE INDEX IF NOT EXISTS view_timeline_run_input ON view_timeline (product_id, session_id, agent_id, run_id, request_id, seq, idx)
    WHERE request_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS view_timeline_revision ON view_timeline (product_id, session_id, agent_id, rev);
CREATE INDEX IF NOT EXISTS view_timeline_completed ON view_timeline
    (product_id, session_id, agent_id, ended_at, last_seq) WHERE kind = 'run' AND completed;

CREATE INDEX IF NOT EXISTS view_timeline_compaction ON view_timeline (product_id, session_id, seq)
    WHERE kind = 'context.compaction';

CREATE TABLE IF NOT EXISTS view_compaction_input (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    run_id TEXT NOT NULL,
    content TEXT COMPRESSION lz4 NOT NULL,
    content_digest TEXT NOT NULL,
    format_version BIGINT NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS view_subagent_detail_source (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    run_id TEXT NOT NULL,
    type TEXT NOT NULL,
    call_id TEXT,
    step BIGINT,
    format_version BIGINT NOT NULL,
    content TEXT COMPRESSION lz4 NOT NULL,
    content_digest TEXT NOT NULL,
    occurred_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS view_subagent_detail_arguments
    ON view_subagent_detail_source (product_id, session_id, agent_id, run_id, call_id, seq)
    WHERE call_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS view_review_input (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    content TEXT COMPRESSION lz4 NOT NULL,
    content_digest TEXT NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, run_id, seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS view_input_result (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    request_digest BYTEA NOT NULL,
    request_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    rejected BOOLEAN NOT NULL CHECK (rejected IN (FALSE, TRUE)),
    PRIMARY KEY (product_id, session_id, agent_id, request_digest),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS view_tool_state (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_run TEXT NOT NULL,
    updated_step BIGINT NOT NULL CHECK (updated_step >= 0),
    PRIMARY KEY (product_id, session_id, agent_id, key)
);

CREATE TABLE IF NOT EXISTS view_context (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    idx BIGINT NOT NULL,
    entry_key TEXT NOT NULL,
    last_seq BIGINT NOT NULL,
    state TEXT NOT NULL DEFAULT 'active',
    message TEXT COMPRESSION lz4,
    PRIMARY KEY (product_id, session_id, agent_id, seq, idx),
    UNIQUE (product_id, session_id, agent_id, entry_key)
);

CREATE TABLE IF NOT EXISTS inbox (
    arrival BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    source_key TEXT NOT NULL,
    kind TEXT NOT NULL,
    -- Exact UTF-8 bytes of strings, including U+0000, which TEXT disallows.
    title BYTEA NOT NULL,
    body BYTEA COMPRESSION lz4 NOT NULL,
    wake BOOLEAN NOT NULL,
    requested_wake BOOLEAN,
    config TEXT NOT NULL,
    request_id TEXT NOT NULL,
    -- Pending-input deduplication key: the same SHA-256 the Store computes
    -- over the exact request bytes. A `text::bytea` cast parses bytea input
    -- syntax (a lone backslash is invalid, and `\x41` and `\101` both decode
    -- to `A`), so every backslash is doubled first; this is the byte-faithful,
    -- immutable expression the creation locators already key on.
    request_digest BYTEA GENERATED ALWAYS AS
        (pg_catalog.sha256(replace(request_id, E'\\', E'\\\\')::bytea)) STORED,
    source_principal TEXT NOT NULL,
    hook_run_id TEXT,
    metadata TEXT,
    origin TEXT CHECK (origin IS NULL OR pg_catalog.json_typeof(origin::json) = 'object'),
    attachments TEXT,
    compaction_intent BOOLEAN NOT NULL DEFAULT FALSE,
    into_model_input BOOLEAN NOT NULL DEFAULT TRUE,
    -- Declared protocol generation of the inbox row. 1 marks an engine-owned
    -- internal row (subagent deliveries, background-process notices, hook
    -- injections): it is the column default, carries no product request
    -- identity and is never addressed by a product `request_id`. 2 is a
    -- pending product input whose configuration is a complete declaration
    -- resolved when it is read.
    input_format SMALLINT NOT NULL DEFAULT 1 CHECK (input_format IN (1, 2, 3, 4, 5, 6)),
    CHECK (into_model_input OR compaction_intent OR input_format IN (5, 6)),
    CHECK (kind = 'user_message' OR NOT compaction_intent),
    UNIQUE (product_id, session_id, agent_id, source_key),
    FOREIGN KEY (product_id, session_id, agent_id) REFERENCES view_agent (product_id, session_id, agent_id)
);
-- Pending-input deduplication: one point lookup per (agent, request_id) in
-- the product-input contract. The lookup narrows on the digest and then
-- confirms the complete request bytes from the row. Same name and key shape
-- as the MySQL index.
CREATE INDEX IF NOT EXISTS inbox_input_result_request ON inbox (product_id, session_id, agent_id, request_digest);
CREATE INDEX IF NOT EXISTS inbox_run_intake ON inbox (product_id, session_id, agent_id, arrival)
    WHERE kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process');
CREATE INDEX IF NOT EXISTS inbox_hook_run ON inbox (product_id, session_id, agent_id, hook_run_id);
CREATE INDEX IF NOT EXISTS inbox_compaction_intake ON inbox (product_id, session_id, agent_id, arrival)
    WHERE kind = 'user_message' AND compaction_intent;
CREATE INDEX IF NOT EXISTS inbox_wake_user ON inbox (session_id, agent_id, product_id)
    WHERE wake AND kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process');
CREATE TABLE IF NOT EXISTS inbox_receipt (
    arrival BIGINT PRIMARY KEY REFERENCES inbox (arrival) ON DELETE CASCADE,
    received_at DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS background_process (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    process_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    stable_device_id TEXT,
    runtime_instance_id TEXT,
    workspace_id TEXT,
    note BYTEA NOT NULL,
    command TEXT,
    cwd TEXT,
    registered_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, process_id),
    FOREIGN KEY (product_id, session_id, agent_id) REFERENCES view_agent (product_id, session_id, agent_id)
);

CREATE TABLE IF NOT EXISTS view_process_directory (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    process_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    stable_device_id TEXT,
    runtime_instance_id TEXT,
    workspace_id TEXT,
    note BYTEA NOT NULL,
    command TEXT,
    cwd TEXT,
    log_path BYTEA,
    start_seq BIGINT NOT NULL CHECK (start_seq > 0),
    registered_at DOUBLE PRECISION NOT NULL CHECK (registered_at >= 0),
    registered BOOLEAN NOT NULL,
    outcome TEXT CHECK (outcome IN ('completed', 'failed', 'stopped', 'lost')),
    started_at DOUBLE PRECISION CHECK (started_at >= 0),
    finished_at DOUBLE PRECISION CHECK (finished_at >= 0),
    duration_ms DOUBLE PRECISION CHECK (duration_ms >= 0),
    rev BIGINT NOT NULL CHECK (rev > 0),
    PRIMARY KEY (product_id, session_id, agent_id, process_id, device_id, call_id),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE,
    CHECK (NOT registered OR outcome IS NULL)
);
CREATE UNIQUE INDEX IF NOT EXISTS view_process_directory_start
    ON view_process_directory (product_id, session_id, start_seq);
CREATE UNIQUE INDEX IF NOT EXISTS view_process_directory_registered
    ON view_process_directory (product_id, session_id, agent_id, process_id) WHERE registered;
CREATE INDEX IF NOT EXISTS view_process_directory_page
    ON view_process_directory (product_id, session_id, registered, start_seq);
CREATE INDEX IF NOT EXISTS view_process_directory_changes
    ON view_process_directory (product_id, session_id, rev, start_seq);
CREATE INDEX IF NOT EXISTS view_process_directory_log
    ON view_process_directory (product_id, session_id, agent_id, process_id, call_id);

CREATE TABLE IF NOT EXISTS delivery_outbox (
    recorded_seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    delivery_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    source_agent TEXT NOT NULL,
    target_agent TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('create_subagent', 'resume', 'subagent_message', 'return_result', 'stop_subagent')),
    content TEXT COMPRESSION lz4 NOT NULL CHECK (pg_catalog.json_typeof(content::json) = 'object'),
    source_principal TEXT,
    recorded_at DOUBLE PRECISION NOT NULL,
    next_attempt_at DOUBLE PRECISION NOT NULL,
    attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_failure TEXT CHECK (last_failure IN ('DELIVERY_FAILED', 'WAITING_FOR_PREDECESSOR')),
    claim_token TEXT,
    claim_until DOUBLE PRECISION,
    UNIQUE (delivery_id, product_id),
    CHECK ((claim_token IS NULL) = (claim_until IS NULL))
);
CREATE INDEX IF NOT EXISTS delivery_outbox_due ON delivery_outbox (next_attempt_at, recorded_seq);
CREATE INDEX IF NOT EXISTS delivery_outbox_group
    ON delivery_outbox (product_id, session_id, source_agent, target_agent, recorded_seq);
CREATE INDEX IF NOT EXISTS delivery_outbox_session ON delivery_outbox (product_id, session_id, recorded_seq);
CREATE INDEX IF NOT EXISTS delivery_outbox_wait_in ON delivery_outbox (product_id, session_id, target_agent)
    WHERE kind IN ('resume', 'subagent_message', 'return_result');
CREATE INDEX IF NOT EXISTS delivery_outbox_wait_out ON delivery_outbox (product_id, session_id, source_agent)
    WHERE kind = 'create_subagent';

CREATE TABLE IF NOT EXISTS products (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    public_key_pem TEXT NOT NULL,
    created_at TEXT NOT NULL,
    rotated_at TEXT,
    status TEXT NOT NULL DEFAULT 'enabled' CHECK (status IN ('enabled', 'disabled')),
    product_auth_version BIGINT NOT NULL DEFAULT 1 CHECK (product_auth_version > 0),
    product_key_version BIGINT NOT NULL DEFAULT 1 CHECK (product_key_version > 0),
    product_revision BIGINT NOT NULL DEFAULT 1 CHECK (product_revision > 0)
);

CREATE TABLE IF NOT EXISTS product_rotation_receipts (
    product_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    key_version BIGINT NOT NULL CHECK (key_version > 0),
    revision BIGINT NOT NULL CHECK (revision > 0),
    receipt_id TEXT NOT NULL UNIQUE,
    rotated_at TEXT NOT NULL,
    -- The versions the executed request declared it expected. A retry of the
    -- same request number must present the same declaration: the same one
    -- replays the receipt, a different one is a conflict (AM-03).
    expected_auth_version BIGINT NOT NULL CHECK (expected_auth_version > 0),
    expected_key_version BIGINT NOT NULL CHECK (expected_key_version > 0),
    expected_revision BIGINT NOT NULL CHECK (expected_revision > 0),
    PRIMARY KEY (product_id, request_id),
    FOREIGN KEY (product_id) REFERENCES products (id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS archive_block (
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    is_main BOOLEAN NOT NULL DEFAULT FALSE,
    payload BYTEA,
    retention_until DOUBLE PRECISION,
    packed_at DOUBLE PRECISION NOT NULL,
    rev BIGINT NOT NULL DEFAULT 0,
    -- Carried from the main row at pack time so a creation retry still finds
    -- an archived session that exists. Only the main agent's block carries it.
    -- A cleared block keeps the column for forensics; the locator index below
    -- drops it as soon as the payload is gone, which frees the request number
    -- while the old session ID stays fenced by the cleared row (AR-05).
    creation_request_id TEXT,
    creation_content_digest BYTEA,
    fork_request_id TEXT,
    PRIMARY KEY (product_id, session_id, agent_id)
);
CREATE INDEX IF NOT EXISTS archive_block_expiry ON archive_block (retention_until, session_id, agent_id, product_id)
    WHERE payload IS NOT NULL AND retention_until IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS archive_block_fork_request
    ON archive_block (product_id, sha256(replace(fork_request_id, E'\\', E'\\\\')::bytea))
    WHERE fork_request_id IS NOT NULL AND payload IS NOT NULL;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
               WHERE attrelid = 'archive_block'::regclass AND attname = 'creation_request_id' AND NOT attisdropped) THEN
        CREATE UNIQUE INDEX IF NOT EXISTS archive_block_creation_request
            ON archive_block (product_id, sha256(replace(creation_request_id, E'\\', E'\\\\')::bytea))
            WHERE creation_request_id IS NOT NULL AND payload IS NOT NULL;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS lease (
    product_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    token TEXT NOT NULL,
    holder TEXT NOT NULL,
    expires_at DOUBLE PRECISION NOT NULL,
    compaction TEXT,
    PRIMARY KEY (product_id, session_id, agent_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS lease_token ON lease (token, session_id, agent_id);
CREATE INDEX IF NOT EXISTS lease_wake_expiry ON lease (expires_at, session_id, agent_id, product_id);

-- DB-03. A binding outlives its current routing generation.
CREATE TABLE IF NOT EXISTS device_endpoint_bindings (
    endpoint TEXT COLLATE "C" PRIMARY KEY,
    product_id TEXT COLLATE "C",
    binding_kind TEXT NOT NULL DEFAULT 'product',
    reconnect_digest TEXT UNIQUE,
    device_id TEXT COLLATE "C" NOT NULL,
    created_at DOUBLE PRECISION NOT NULL,
    CHECK ((binding_kind = 'product' AND product_id IS NOT NULL AND reconnect_digest IS NULL) OR (binding_kind = 'device' AND product_id IS NULL AND reconnect_digest IS NOT NULL AND length(reconnect_digest) = 64)),
    UNIQUE (product_id, device_id)
);

CREATE TABLE IF NOT EXISTS device_endpoint_connections (
    endpoint TEXT COLLATE "C" PRIMARY KEY REFERENCES device_endpoint_bindings (endpoint),
    connection_id TEXT COLLATE "C" NOT NULL,
    runtime_instance_id TEXT NOT NULL,
    owner_node_id TEXT NOT NULL,
    rpc_url TEXT NOT NULL,
    rpc_credential TEXT NOT NULL,
    product_auth_version BIGINT CHECK (product_auth_version > 0),
    product_key_version BIGINT CHECK (product_key_version > 0),
    connected_at DOUBLE PRECISION NOT NULL,
    expires_at DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS device_endpoint_connections_expiry
    ON device_endpoint_connections (expires_at, endpoint);

-- AM-01/02/03/05: shared administrator facts.
CREATE TABLE IF NOT EXISTS admin_account (
    id TEXT PRIMARY KEY,
    username TEXT NOT NULL UNIQUE CHECK (username = 'admin'),
    password_hash TEXT,
    password_state TEXT NOT NULL CHECK (password_state IN ('initial', 'formal')),
    auth_version BIGINT NOT NULL DEFAULT 1 CHECK (auth_version > 0),
    login_window_started_at DOUBLE PRECISION,
    login_attempts BIGINT NOT NULL DEFAULT 0 CHECK (login_attempts >= 0)
);

CREATE TABLE IF NOT EXISTS admin_session (
    cookie_digest BYTEA PRIMARY KEY CHECK (octet_length(cookie_digest) = 32),
    csrf_digest BYTEA NOT NULL CHECK (octet_length(csrf_digest) = 32),
    password_state TEXT NOT NULL CHECK (password_state IN ('initial', 'formal')),
    issued_at DOUBLE PRECISION NOT NULL,
    idle_expires_at DOUBLE PRECISION NOT NULL,
    absolute_expires_at DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS admin_session_expiry ON admin_session (absolute_expires_at);

CREATE TABLE IF NOT EXISTS admin_prelogin (
    token_digest BYTEA PRIMARY KEY CHECK (octet_length(token_digest) = 32),
    expires_at DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS admin_prelogin_expiry ON admin_prelogin (expires_at);

CREATE TABLE IF NOT EXISTS admin_request (
    actor_id TEXT COLLATE "C" NOT NULL,
    request_id TEXT COLLATE "C" NOT NULL,
    action TEXT NOT NULL,
    product_id TEXT NOT NULL,
    name TEXT NOT NULL,
    result_code TEXT NOT NULL,
    product_auth_version BIGINT,
    product_key_version BIGINT,
    product_revision BIGINT,
    request_digest TEXT,
    occurred_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (actor_id, request_id)
);

CREATE TABLE IF NOT EXISTS admin_audit (
    event_id TEXT COLLATE "C" PRIMARY KEY,
    actor_id TEXT NOT NULL,
    action TEXT NOT NULL,
    target_product_id TEXT,
    request_id TEXT,
    expected_auth_version TEXT,
    expected_key_version TEXT,
    actual_auth_version TEXT,
    actual_key_version TEXT,
    occurred_at DOUBLE PRECISION NOT NULL,
    result_code TEXT NOT NULL
);

-- DB-04: publish the baseline only after all objects exist.
CREATE TABLE IF NOT EXISTS engine_schema (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    version INTEGER NOT NULL CHECK (version > 0)
);
INSERT INTO engine_schema (singleton, version) VALUES (1, 6);
