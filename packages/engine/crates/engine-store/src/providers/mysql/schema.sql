-- Keep the legacy capacity of 190 UTF-8 characters per indexed identifier.
-- utf8mb4_0900_bin uses NO PAD, so trailing spaces are part of the key.
CREATE TABLE IF NOT EXISTS journal (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    type VARCHAR(190) NOT NULL,
    run_id VARCHAR(190),
    step BIGINT,
    imported BOOLEAN NOT NULL DEFAULT FALSE,
    -- Repeated forks add prefixes to the complete, byte-exact source key.
    source_key LONGTEXT,
    source_key_digest BINARY(32) GENERATED ALWAYS AS
        (CASE WHEN NOT imported THEN UNHEX(SHA2(CAST(source_key AS BINARY), 256)) END) VIRTUAL,
    session_fork_request_digest BINARY(32) GENERATED ALWAYS AS
        (CASE WHEN type = 'session.forked' AND NOT imported THEN
            UNHEX(SHA2(CAST(JSON_UNQUOTE(JSON_EXTRACT(content, '$.request_id')) AS BINARY), 256))
         END) VIRTUAL,
    occurred_at DOUBLE NOT NULL,
    format_version BIGINT NOT NULL,
    content LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    content_digest VARCHAR(190) COLLATE utf8mb4_0900_ai_ci NOT NULL,
    call_id VARCHAR(190),
    -- The last fact carries the bounds and document revision of an exact replay.
    commit_first_seq BIGINT,
    commit_revision BIGINT,
    delivery_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
    tool_result_call_id VARCHAR(190) GENERATED ALWAYS AS
        (CASE WHEN type = 'tool.ended' THEN call_id END) VIRTUAL,
    PRIMARY KEY (product_id, session_id, agent_id, seq),
    UNIQUE KEY journal_session_sequence (product_id, session_id, seq),
    UNIQUE KEY journal_source_key (product_id, session_id, agent_id, source_key_digest),
    UNIQUE KEY session_fork_request (product_id, session_fork_request_digest),
    KEY journal_run_boundaries (product_id, session_id, agent_id, run_id, step),
    KEY journal_compaction_rewind (product_id, session_id, agent_id, type, seq),
    UNIQUE KEY journal_tool_result (product_id, session_id, agent_id, tool_result_call_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS run_source_identity (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    source_key LONGTEXT NOT NULL,
    source_key_digest BINARY(32) GENERATED ALWAYS AS
        (UNHEX(SHA2(CAST(source_key AS BINARY), 256))) VIRTUAL,
    run_id VARCHAR(190),
    kind VARCHAR(190) NOT NULL,
    step BIGINT,
    seq BIGINT NOT NULL CHECK (seq > 0),
    block_call_id VARCHAR(190),
    block_kind VARCHAR(24),
    consumed_at DOUBLE,
    delivery_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
    creation_digest BINARY(32),
    creation_format_version BIGINT,
    first_seq BIGINT,
    revision BIGINT,
    preceding_seq BIGINT,
    batch_digest BINARY(32),
    UNIQUE KEY run_source_identity_key (product_id, session_id, agent_id, source_key_digest),
    KEY run_input_source_position (product_id, session_id, agent_id, run_id, step),
    CHECK (
        (batch_digest IS NULL AND first_seq IS NULL AND revision IS NULL AND preceding_seq IS NULL)
        OR (batch_digest IS NOT NULL AND run_id IS NOT NULL
            AND first_seq IS NOT NULL AND first_seq BETWEEN 1 AND seq
            AND revision IS NOT NULL AND revision >= 0
            AND (preceding_seq IS NULL OR preceding_seq BETWEEN 1 AND first_seq - 1))
    )
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS hook_boundary_position (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    input_seq BIGINT NOT NULL CHECK (input_seq >= 0),
    compaction_seq BIGINT NOT NULL CHECK (compaction_seq >= 0),
    PRIMARY KEY (product_id, session_id, agent_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS compaction_receipt (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    preceding_seq BIGINT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    result_digest BINARY(32) NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, seq),
    CHECK (preceding_seq > 0 AND preceding_seq < seq)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TRIGGER IF NOT EXISTS journal_record_run_source_identity AFTER INSERT ON journal FOR EACH ROW
    IF NEW.source_key IS NOT NULL AND NOT NEW.imported THEN
        INSERT INTO run_source_identity (product_id, session_id, agent_id, source_key, run_id, kind, step, seq, block_call_id, block_kind, consumed_at, delivery_digest,
                                          creation_digest, creation_format_version)
        VALUES (NEW.product_id, NEW.session_id, NEW.agent_id, NEW.source_key, NEW.run_id, NEW.type, NEW.step, NEW.seq,
               CASE WHEN NEW.type IN ('approval.started','wait.started','approval.ended','wait.ended') THEN NEW.call_id END,
               CASE NEW.type
                   WHEN 'approval.started' THEN JSON_UNQUOTE(JSON_EXTRACT(NEW.content, '$.reviewer'))
                   WHEN 'wait.started' THEN JSON_UNQUOTE(JSON_EXTRACT(NEW.content, '$.awaiting'))
               END,
               CASE WHEN NEW.type = 'input.received' AND NEW.delivery_digest IS NOT NULL
                    THEN CAST(JSON_UNQUOTE(JSON_EXTRACT(NEW.content, '$.messages[0].timestamp')) AS DOUBLE) END,
               CASE WHEN NEW.type = 'input.received' THEN NEW.delivery_digest END,
               CASE WHEN NEW.type = 'session.created' THEN UNHEX(SHA2(CAST(NEW.content AS BINARY), 256)) END,
               CASE WHEN NEW.type = 'session.created' THEN NEW.format_version END);
    END IF;

CREATE TRIGGER IF NOT EXISTS journal_record_hook_boundary_position AFTER INSERT ON journal FOR EACH ROW
    IF NEW.type IN ('input.received', 'context.compaction') THEN
        INSERT INTO hook_boundary_position (product_id, session_id, agent_id, input_seq, compaction_seq)
        VALUES (NEW.product_id, NEW.session_id, NEW.agent_id,
               CASE WHEN NEW.type = 'input.received' THEN NEW.seq ELSE 0 END,
               CASE WHEN NEW.type = 'context.compaction' THEN NEW.seq ELSE 0 END)
        ON DUPLICATE KEY UPDATE
            input_seq = GREATEST(input_seq, CASE WHEN NEW.type = 'input.received' THEN NEW.seq ELSE 0 END),
            compaction_seq = GREATEST(compaction_seq, CASE WHEN NEW.type = 'context.compaction' THEN NEW.seq ELSE 0 END);
    END IF;

CREATE TRIGGER IF NOT EXISTS journal_remove_run_source_identity AFTER DELETE ON journal FOR EACH ROW
    IF OLD.source_key IS NOT NULL AND NOT OLD.imported THEN
        DELETE FROM run_source_identity
        WHERE product_id = OLD.product_id
          AND session_id = OLD.session_id AND agent_id = OLD.agent_id
          AND source_key_digest = UNHEX(SHA2(CAST(OLD.source_key AS BINARY), 256)) AND source_key = OLD.source_key;
    END IF;

CREATE TABLE IF NOT EXISTS tool_result_identity (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    call_id VARCHAR(190) NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, call_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TRIGGER IF NOT EXISTS journal_record_tool_result_identity AFTER INSERT ON journal FOR EACH ROW
    IF NEW.type = 'tool.ended' AND NEW.call_id IS NOT NULL THEN
        INSERT INTO tool_result_identity (product_id, session_id, agent_id, call_id)
        VALUES (NEW.product_id, NEW.session_id, NEW.agent_id, NEW.call_id);
    END IF;

CREATE TRIGGER IF NOT EXISTS journal_remove_tool_result_identity AFTER DELETE ON journal FOR EACH ROW
    IF OLD.type = 'tool.ended' AND OLD.call_id IS NOT NULL THEN
        DELETE FROM tool_result_identity
        WHERE product_id = OLD.product_id
          AND session_id = OLD.session_id AND agent_id = OLD.agent_id AND call_id = OLD.call_id;
    END IF;

CREATE TABLE IF NOT EXISTS view_agent (
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    product_id VARCHAR(190) NOT NULL,
    parent_agent_id VARCHAR(190),
    parent_call_id LONGTEXT,
    definition_name LONGTEXT,
    -- BL-30: display-only, never compared, so it takes the text collation.
    agent_name LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    model_metrics LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    task_title LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    creation_state VARCHAR(190) NOT NULL,
    status VARCHAR(190) NOT NULL,
    metadata LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    run_id VARCHAR(190),
    step BIGINT NOT NULL DEFAULT 0,
    environment_notice_step BIGINT CHECK (environment_notice_step >= 0),
    run_purpose VARCHAR(32) NOT NULL DEFAULT 'normal' CHECK (run_purpose IN ('normal', 'compaction_only')),
    compaction_count BIGINT NOT NULL DEFAULT 0 CHECK (compaction_count >= 0),
    compaction_intent_seq BIGINT CHECK (compaction_intent_seq > 0),
    reactive_overflow_step BIGINT CHECK (reactive_overflow_step > 0),
    reactive_compaction_outcome VARCHAR(32) CHECK (reactive_compaction_outcome IN ('completed', 'failed', 'interrupted')),
    context_used BIGINT CHECK (context_used >= 0),
    context_archive_seq BIGINT NOT NULL DEFAULT 0 CHECK (context_archive_seq >= 0),
    open_model_seq BIGINT,
    open_model_outcome VARCHAR(190),
    open_tools LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    tool_sources LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    inherited_subagents LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    blocks LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    block_deadline DOUBLE,
    block_inbox_wait BOOLEAN CHECK (block_inbox_wait = TRUE),
    last_step_end_seq BIGINT,
    -- Non-NULL holds the complete bounded recovery set. Larger steps and approvals use view_run_step.
    step_recovery LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    rewind_seq BIGINT CHECK (rewind_seq > 0),
    last_model_transport LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    last_title LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    subagent_result LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    answer_seq BIGINT CHECK (answer_seq > 0),
    dispatch_run JSON,
    first_round_started_at DOUBLE,
    first_round_finished_at DOUBLE,
    started_at DOUBLE,
    last_input_at DOUBLE,
    finished_at DOUBLE,
    last_completed DOUBLE,
    last_outcome VARCHAR(190),
    last_reason LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    config LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    config_seq BIGINT NOT NULL DEFAULT 0,
    config_sources JSON NOT NULL DEFAULT (JSON_OBJECT()),
    config_request_id LONGTEXT,
    config_occurred_at DOUBLE,
    source_principal LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    folded_through BIGINT NOT NULL,
    -- Session-level allocation watermark: the highest `seq` handed out in this
    -- session, shared by every subject. Only the main row carries it; a subject
    -- row keeps NULL and continues to use its own `folded_through` as its upper
    -- bound and CAS guard. Reserved inside the transaction that writes the facts.
    journal_head BIGINT,
    rev BIGINT NOT NULL,
    subagent_change_rev BIGINT NOT NULL DEFAULT 0 CHECK (subagent_change_rev >= 0),
    agent_rev BIGINT NOT NULL,
    inbox_rev BIGINT NOT NULL,
    processes_rev BIGINT NOT NULL DEFAULT 0,
    process_directory_rev BIGINT NOT NULL DEFAULT 0 CHECK (process_directory_rev >= 0),
    process_directory_generation BIGINT NOT NULL DEFAULT 0 CHECK (process_directory_generation >= 0),
    timeline_reset_rev BIGINT NOT NULL DEFAULT 0,
    main_session_id VARCHAR(190) GENERATED ALWAYS AS
        (CASE WHEN parent_agent_id IS NULL THEN session_id END) VIRTUAL,
    child_directory_active BOOLEAN GENERATED ALWAYS AS
        (creation_state = 'dispatched' OR status = 'running' OR last_outcome IS NULL) VIRTUAL,
    child_directory_pending BOOLEAN GENERATED ALWAYS AS
        (creation_state = 'created' AND blocks IS NOT NULL) VIRTUAL,
    CONSTRAINT view_agent_session_head CHECK (journal_head IS NULL OR (journal_head > 0 AND parent_agent_id IS NULL)),
    CONSTRAINT view_agent_last_input_at CHECK (last_input_at IS NULL OR (last_input_at >= 0 AND parent_agent_id IS NULL)),
    -- Next-generation creation identity (`POST /sessions/create`). The request
    -- number the session's own creation fact answers to; a derived locator,
    -- never the identity. NULL for every engine-owned internal row.
    creation_request_id LONGTEXT,
    creation_content_digest BINARY(32),
    -- MySQL has no partial index. The locator is NULL unless this is a main
    -- row carrying a request number. Its digest keeps the index bounded while
    -- comparisons still use the complete request number.
    creation_product VARCHAR(190) GENERATED ALWAYS AS
        (CASE WHEN parent_agent_id IS NULL AND creation_request_id IS NOT NULL THEN product_id END) VIRTUAL,
    creation_request_digest BINARY(32) GENERATED ALWAYS AS
        (CASE WHEN parent_agent_id IS NULL THEN UNHEX(SHA2(CAST(creation_request_id AS BINARY), 256)) END) VIRTUAL,
    PRIMARY KEY (product_id, session_id, agent_id),
    UNIQUE KEY view_agent_main (product_id, main_session_id),
    -- The session write fence is acquired by local session ID before its product is resolved.
    KEY view_agent_session_fence (main_session_id),
    UNIQUE KEY view_agent_creation_request (creation_product, creation_request_digest),
    KEY view_agent_children (product_id, session_id, parent_agent_id, agent_id),
    KEY view_agent_subagent_changes (product_id, session_id, parent_agent_id, subagent_change_rev, agent_id),
    KEY view_agent_child_active (product_id, session_id, parent_agent_id, child_directory_active, agent_id),
    KEY view_agent_child_pending (product_id, session_id, parent_agent_id, child_directory_pending, agent_id),
    KEY view_agent_wake_running (creation_state, status, session_id, agent_id),
    KEY view_agent_local_identity (session_id, agent_id, product_id),
    KEY view_agent_block_deadline (block_deadline, session_id, agent_id, product_id),
    KEY view_agent_block_inbox_wait (block_inbox_wait, session_id, agent_id, product_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- Rewind can hide a Run card but never frees its identifier.
CREATE TABLE IF NOT EXISTS run_identity (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    run_id VARCHAR(190) NOT NULL,
    PRIMARY KEY (product_id, session_id, run_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- Only the open step and the latest closed step can be needed to resume a Run.
CREATE TABLE IF NOT EXISTS view_run_step (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    run_id VARCHAR(190) NOT NULL,
    type VARCHAR(190) NOT NULL,
    step BIGINT NOT NULL CHECK (step > 0),
    source_key LONGTEXT NOT NULL,
    format_version BIGINT NOT NULL,
    content LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    content_digest VARCHAR(190) COLLATE utf8mb4_0900_ai_ci NOT NULL,
    occurred_at DOUBLE NOT NULL,
    approval_config LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    approval_config_digest VARCHAR(190) COLLATE utf8mb4_0900_ai_ci,
    PRIMARY KEY (product_id, session_id, agent_id, seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS view_timeline (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    idx BIGINT NOT NULL CHECK (idx >= 0),
    -- The longest generated key adds a prefix to a 190-character call ID.
    entry_key VARCHAR(200) NOT NULL,
    entry_key_digest BINARY(32) GENERATED ALWAYS AS
        (UNHEX(SHA2(CAST(entry_key AS BINARY), 256))) VIRTUAL,
    last_seq BIGINT NOT NULL,
    rev BIGINT NOT NULL CHECK (rev >= 0),
    run_id VARCHAR(190),
    step BIGINT,
    kind VARCHAR(32) NOT NULL,
    request_id LONGTEXT,
    request_id_digest BINARY(32) GENERATED ALWAYS AS
        (UNHEX(SHA2(CAST(request_id AS BINARY), 256))) VIRTUAL,
    payload LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    ended_at DOUBLE,
    completed BOOLEAN NOT NULL DEFAULT FALSE,
    CHECK (last_seq >= seq),
    KEY view_timeline_compaction (product_id, session_id, kind, seq),
    PRIMARY KEY (product_id, session_id, agent_id, seq, idx),
    UNIQUE KEY view_timeline_entry (product_id, session_id, agent_id, entry_key_digest),
    KEY view_timeline_runs (product_id, session_id, agent_id, kind, seq, idx),
    KEY view_timeline_run_items (product_id, session_id, agent_id, run_id, seq, idx),
    -- 'tools.' is unique to the warning kind. Keep the index under InnoDB's 3072-byte limit.
    KEY view_timeline_run_kind (product_id, session_id, agent_id, run_id, kind(6)),
    KEY view_timeline_latest_work (product_id, session_id, agent_id, run_id, last_seq DESC, seq DESC, idx DESC),
    KEY view_timeline_run_input (product_id, session_id, agent_id, run_id, request_id_digest),
    KEY view_timeline_revision (product_id, session_id, agent_id, rev),
    KEY view_timeline_completed (product_id, session_id, agent_id, kind, completed, ended_at, last_seq)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS view_compaction_input (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    run_id VARCHAR(190) NOT NULL,
    content LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    content_digest VARCHAR(190) COLLATE utf8mb4_0900_ai_ci NOT NULL,
    format_version BIGINT NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS view_subagent_detail_source (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    run_id VARCHAR(190) NOT NULL,
    type VARCHAR(190) NOT NULL,
    call_id VARCHAR(190),
    step BIGINT,
    format_version BIGINT NOT NULL,
    content LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    content_digest VARCHAR(190) COLLATE utf8mb4_0900_ai_ci NOT NULL,
    occurred_at DOUBLE NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, seq),
    KEY view_subagent_detail_arguments (product_id, session_id, agent_id, call_id, seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS view_review_input (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    run_id VARCHAR(190) NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    content LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    content_digest VARCHAR(190) COLLATE utf8mb4_0900_ai_ci NOT NULL,
    PRIMARY KEY (product_id, session_id, agent_id, run_id, seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS view_input_result (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    request_digest BINARY(32) NOT NULL,
    request_id LONGTEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    rejected BOOLEAN NOT NULL CHECK (rejected IN (FALSE, TRUE)),
    PRIMARY KEY (product_id, session_id, agent_id, request_digest),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS view_tool_state (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    `key` VARCHAR(380) NOT NULL,
    -- The complete four-column UTF-8 key exceeds InnoDB's index limit.
    key_digest BINARY(32) GENERATED ALWAYS AS
        (UNHEX(SHA2(CAST(`key` AS BINARY), 256))) VIRTUAL,
    value LONGTEXT NOT NULL,
    updated_run VARCHAR(190) NOT NULL,
    updated_step BIGINT NOT NULL CHECK (updated_step >= 0),
    UNIQUE KEY view_tool_state_identity (product_id, session_id, agent_id, key_digest)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS view_context (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    seq BIGINT NOT NULL,
    idx INT NOT NULL,
    entry_key VARCHAR(190) NOT NULL,
    last_seq BIGINT NOT NULL,
    state VARCHAR(190) NOT NULL DEFAULT 'active',
    message LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    PRIMARY KEY (product_id, session_id, agent_id, seq, idx),
    UNIQUE KEY view_context_entry (product_id, session_id, agent_id, entry_key)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS inbox (
    arrival BIGINT NOT NULL AUTO_INCREMENT,
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    source_key LONGTEXT NOT NULL,
    source_key_digest BINARY(32) GENERATED ALWAYS AS
        (UNHEX(SHA2(CAST(source_key AS BINARY), 256))) VIRTUAL,
    kind VARCHAR(190) NOT NULL,
    title LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    body LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    wake TINYINT NOT NULL,
    config LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    request_id LONGTEXT NOT NULL,
    request_digest BINARY(32) GENERATED ALWAYS AS
        (UNHEX(SHA2(CAST(request_id AS BINARY), 256))) VIRTUAL,
    source_principal LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    hook_run_id LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    metadata LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    attachments LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    origin LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    requested_wake BOOLEAN CHECK (requested_wake IN (FALSE, TRUE)),
    compaction_intent BOOLEAN NOT NULL DEFAULT FALSE CHECK (compaction_intent IN (FALSE, TRUE)),
    into_model_input BOOLEAN NOT NULL DEFAULT TRUE CHECK (into_model_input IN (FALSE, TRUE)),
    -- Declared protocol generation of the inbox row. 1 marks an engine-owned
    -- internal row (subagent deliveries, background-process notices, hook
    -- injections): it is the column default, carries no product request
    -- identity and is never addressed by a product `request_id`. 2: a pending
    -- product input (random `product-input:` source key). 3: a pending product
    -- input carrying a configuration patch.
    input_format TINYINT NOT NULL DEFAULT 1 CHECK (input_format IN (1, 2, 3, 4, 5, 6)),
    CONSTRAINT inbox_model_or_control_input
        CHECK (into_model_input OR compaction_intent OR input_format IN (5, 6)),
    CHECK (kind = 'user_message' OR NOT compaction_intent),
    PRIMARY KEY (arrival),
    UNIQUE KEY inbox_source (product_id, session_id, agent_id, source_key_digest),
    KEY inbox_hook_run (product_id, session_id, agent_id, hook_run_id(190)),
    KEY inbox_run_intake (product_id, session_id, agent_id, kind, arrival),
    KEY inbox_compaction_intake (product_id, session_id, agent_id, kind, compaction_intent, arrival),
    KEY inbox_wake_user (kind, wake, session_id, agent_id, product_id),
    -- Pending-input deduplication: one point lookup per (agent, request_id) in the
    -- product-input contract. MySQL has no partial index; the query keeps the
    -- `input_format IN (2, 3, 4, 5, 6)` predicate, so internal rows are never matched.
    KEY inbox_input_result_request (product_id, session_id, agent_id, request_digest),
    FOREIGN KEY (product_id, session_id, agent_id) REFERENCES view_agent (product_id, session_id, agent_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS inbox_receipt (
    arrival BIGINT NOT NULL PRIMARY KEY,
    received_at DOUBLE NOT NULL,
    FOREIGN KEY (arrival) REFERENCES inbox (arrival) ON DELETE CASCADE
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS products (
    id VARCHAR(190) NOT NULL PRIMARY KEY,
    name VARCHAR(200) NOT NULL,
    public_key_pem LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    created_at VARCHAR(190) NOT NULL,
    rotated_at VARCHAR(190),
    status VARCHAR(190) NOT NULL DEFAULT 'enabled' CHECK (status IN ('enabled', 'disabled')),
    product_auth_version BIGINT NOT NULL DEFAULT 1 CHECK (product_auth_version > 0),
    product_key_version BIGINT NOT NULL DEFAULT 1 CHECK (product_key_version > 0),
    product_revision BIGINT NOT NULL DEFAULT 1 CHECK (product_revision > 0)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS product_rotation_receipts (
    product_id VARCHAR(190) NOT NULL,
    request_id VARCHAR(128) NOT NULL,
    key_version BIGINT NOT NULL CHECK (key_version > 0),
    revision BIGINT NOT NULL CHECK (revision > 0),
    receipt_id VARCHAR(32) NOT NULL UNIQUE,
    rotated_at VARCHAR(32) NOT NULL,
    -- The versions the executed request declared it expected. A retry of the
    -- same request number must present the same declaration: the same one
    -- replays the receipt, a different one is a conflict (AM-03).
    expected_auth_version BIGINT NOT NULL CHECK (expected_auth_version > 0),
    expected_key_version BIGINT NOT NULL CHECK (expected_key_version > 0),
    expected_revision BIGINT NOT NULL CHECK (expected_revision > 0),
    PRIMARY KEY (product_id, request_id),
    FOREIGN KEY (product_id) REFERENCES products (id) ON DELETE CASCADE
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS archive_block (
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    product_id VARCHAR(190) NOT NULL,
    is_main BOOLEAN NOT NULL DEFAULT FALSE,
    -- Carried from the main row at pack time so a creation retry still finds an
    -- archived session that exists. Only the main agent's block carries it.
    creation_request_id LONGTEXT,
    creation_content_digest BINARY(32),
    payload LONGBLOB,
    fork_request_id LONGTEXT,
    retention_until DOUBLE,
    packed_at DOUBLE NOT NULL,
    rev BIGINT NOT NULL DEFAULT 0,
    -- A cleared block frees the request number while retaining the old session ID (AR-05).
    creation_product VARCHAR(190) GENERATED ALWAYS AS
        (CASE WHEN creation_request_id IS NOT NULL AND payload IS NOT NULL THEN product_id END) VIRTUAL,
    creation_request_digest BINARY(32) GENERATED ALWAYS AS
        (CASE WHEN payload IS NOT NULL THEN UNHEX(SHA2(CAST(creation_request_id AS BINARY), 256)) END) VIRTUAL,
    fork_request_digest BINARY(32) GENERATED ALWAYS AS
        (CASE WHEN payload IS NOT NULL THEN UNHEX(SHA2(CAST(fork_request_id AS BINARY), 256)) END) VIRTUAL,
    PRIMARY KEY (product_id, session_id, agent_id),
    UNIQUE KEY archive_block_creation_request (creation_product, creation_request_digest),
    UNIQUE KEY archive_block_fork_request (product_id, fork_request_digest),
    KEY archive_block_expiry (retention_until, session_id, agent_id, product_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS lease (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    token VARCHAR(190) NOT NULL,
    holder VARCHAR(190) NOT NULL,
    expires_at DOUBLE NOT NULL,
    compaction LONGTEXT COLLATE utf8mb4_0900_ai_ci CHECK (JSON_VALID(compaction)),
    PRIMARY KEY (product_id, session_id, agent_id),
    UNIQUE KEY lease_credential (session_id, agent_id, token),
    KEY lease_wake_expiry (expires_at, session_id, agent_id, product_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS device_endpoint_bindings (
    endpoint VARBINARY(132) NOT NULL PRIMARY KEY,
    product_id VARCHAR(190),
    binding_kind VARCHAR(8) NOT NULL DEFAULT 'product',
    reconnect_digest CHAR(64) UNIQUE,
    device_id VARCHAR(512) NOT NULL,
    created_at DOUBLE NOT NULL,
    -- Full product and device IDs fit in 2808 bytes with utf8mb4.
    CHECK ((binding_kind = 'product' AND product_id IS NOT NULL AND reconnect_digest IS NULL) OR (binding_kind = 'device' AND product_id IS NULL AND reconnect_digest IS NOT NULL AND length(reconnect_digest) = 64)),
    UNIQUE KEY device_endpoint_owner (product_id, device_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS device_endpoint_connections (
    endpoint VARBINARY(132) NOT NULL PRIMARY KEY,
    connection_id VARBINARY(132) NOT NULL,
    runtime_instance_id VARCHAR(512) COLLATE utf8mb4_0900_ai_ci NOT NULL,
    owner_node_id VARCHAR(190) COLLATE utf8mb4_0900_ai_ci NOT NULL,
    rpc_url TEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    rpc_credential JSON NOT NULL,
    product_auth_version BIGINT CHECK (product_auth_version > 0),
    product_key_version BIGINT CHECK (product_key_version > 0),
    connected_at DOUBLE NOT NULL,
    expires_at DOUBLE NOT NULL,
    FOREIGN KEY (endpoint) REFERENCES device_endpoint_bindings (endpoint),
    KEY device_endpoint_connections_expiry (expires_at, endpoint)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- Each session always uses the same counter. Its positions are id, id+32, ... .
-- A scan freezes all committed counters in one read, including empty lanes.
CREATE TABLE IF NOT EXISTS delivery_order (
    id TINYINT NOT NULL PRIMARY KEY CHECK (id BETWEEN 1 AND 32),
    recorded_through BIGINT NOT NULL CHECK (recorded_through >= 0),
    CHECK (recorded_through = 0 OR MOD(recorded_through - 1, 32) + 1 = id)
) ENGINE=InnoDB;
INSERT INTO delivery_order (id, recorded_through) VALUES
    (1,0),(2,0),(3,0),(4,0),(5,0),(6,0),(7,0),(8,0),
    (9,0),(10,0),(11,0),(12,0),(13,0),(14,0),(15,0),(16,0),
    (17,0),(18,0),(19,0),(20,0),(21,0),(22,0),(23,0),(24,0),
    (25,0),(26,0),(27,0),(28,0),(29,0),(30,0),(31,0),(32,0)
    ON DUPLICATE KEY UPDATE id = id;

CREATE TABLE IF NOT EXISTS delivery_outbox (
    recorded_seq BIGINT NOT NULL PRIMARY KEY CHECK (recorded_seq > 0),
    product_id VARCHAR(190) NOT NULL,
    delivery_id LONGTEXT NOT NULL,
    delivery_id_digest BINARY(32) GENERATED ALWAYS AS
        (UNHEX(SHA2(CAST(delivery_id AS BINARY), 256))) VIRTUAL,
    session_id VARCHAR(190) NOT NULL,
    source_agent VARCHAR(190) NOT NULL,
    target_agent VARCHAR(190) NOT NULL,
    kind VARCHAR(32) NOT NULL CHECK (kind IN ('create_subagent', 'resume', 'subagent_message', 'return_result', 'stop_subagent')),
    content LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    source_principal LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    recorded_at DOUBLE NOT NULL,
    next_attempt_at DOUBLE NOT NULL,
    attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_failure VARCHAR(32) CHECK (last_failure IN ('DELIVERY_FAILED', 'WAITING_FOR_PREDECESSOR')),
    claim_token VARCHAR(32),
    claim_until DOUBLE,
    CHECK ((claim_token IS NULL) = (claim_until IS NULL)),
    UNIQUE KEY delivery_identity (delivery_id_digest, product_id),
    KEY delivery_due (next_attempt_at, recorded_seq),
    KEY delivery_predecessor (product_id, session_id, source_agent, target_agent, recorded_seq),
    KEY delivery_incoming (product_id, session_id, target_agent, kind),
    KEY delivery_outgoing (product_id, session_id, source_agent, kind),
    KEY delivery_session (product_id, session_id, recorded_seq)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS background_process (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    process_id VARCHAR(256) NOT NULL,
    process_id_digest BINARY(32) GENERATED ALWAYS AS
        (UNHEX(SHA2(CAST(process_id AS BINARY), 256))) VIRTUAL,
    call_id LONGTEXT NOT NULL,
    device_id LONGTEXT NOT NULL,
    stable_device_id LONGTEXT,
    runtime_instance_id LONGTEXT,
    workspace_id LONGTEXT,
    note LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    command LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    cwd LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    registered_at DOUBLE NOT NULL,
    UNIQUE KEY background_process_identity (product_id, session_id, agent_id, process_id_digest),
    FOREIGN KEY (product_id, session_id, agent_id) REFERENCES view_agent (product_id, session_id, agent_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS view_process_directory (
    product_id VARCHAR(190) NOT NULL,
    session_id VARCHAR(190) NOT NULL,
    agent_id VARCHAR(190) NOT NULL,
    process_id VARCHAR(256) NOT NULL,
    process_id_digest BINARY(32) GENERATED ALWAYS AS
        (UNHEX(SHA2(CAST(process_id AS BINARY), 256))) VIRTUAL,
    device_id LONGTEXT NOT NULL,
    call_id LONGTEXT NOT NULL,
    call_id_digest BINARY(32) GENERATED ALWAYS AS
        (UNHEX(SHA2(CAST(call_id AS BINARY), 256))) VIRTUAL,
    device_id_digest BINARY(32) GENERATED ALWAYS AS
        (UNHEX(SHA2(CAST(device_id AS BINARY), 256))) VIRTUAL,
    stable_device_id LONGTEXT,
    runtime_instance_id LONGTEXT,
    workspace_id LONGTEXT,
    note LONGTEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    command LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    cwd LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    log_path LONGTEXT COLLATE utf8mb4_0900_ai_ci,
    start_seq BIGINT NOT NULL CHECK (start_seq > 0),
    registered_at DOUBLE NOT NULL CHECK (registered_at >= 0),
    registered BOOLEAN NOT NULL,
    registered_process_digest BINARY(32) GENERATED ALWAYS AS
        (CASE WHEN registered THEN UNHEX(SHA2(CAST(process_id AS BINARY), 256)) END) VIRTUAL,
    outcome VARCHAR(16) CHECK (outcome IN ('completed', 'failed', 'stopped', 'lost')),
    started_at DOUBLE CHECK (started_at >= 0),
    finished_at DOUBLE CHECK (finished_at >= 0),
    duration_ms DOUBLE CHECK (duration_ms >= 0),
    rev BIGINT NOT NULL CHECK (rev > 0),
    PRIMARY KEY (product_id, session_id, start_seq),
    UNIQUE KEY view_process_directory_identity
        (product_id, session_id, agent_id, process_id_digest, call_id_digest, device_id_digest),
    UNIQUE KEY view_process_directory_registered
        (product_id, session_id, agent_id, registered_process_digest),
    KEY view_process_directory_page (product_id, session_id, registered, start_seq),
    KEY view_process_directory_changes (product_id, session_id, rev, start_seq),
    FOREIGN KEY (product_id, session_id, agent_id)
        REFERENCES view_agent (product_id, session_id, agent_id) ON DELETE CASCADE,
    CHECK (registered IN (0, 1)),
    CHECK (NOT registered OR outcome IS NULL)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- AM-01/02/03/05: shared administrator facts.
CREATE TABLE IF NOT EXISTS admin_account (
    id VARCHAR(190) PRIMARY KEY,
    username VARCHAR(128) NOT NULL UNIQUE CHECK (username = 'admin'),
    password_hash TEXT,
    password_state VARCHAR(16) NOT NULL CHECK (password_state IN ('initial', 'formal')),
    auth_version BIGINT NOT NULL DEFAULT 1 CHECK (auth_version > 0),
    login_window_started_at DOUBLE,
    login_attempts BIGINT NOT NULL DEFAULT 0 CHECK (login_attempts >= 0)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS admin_session (
    cookie_digest BINARY(32) PRIMARY KEY,
    csrf_digest BINARY(32) NOT NULL,
    password_state VARCHAR(16) NOT NULL CHECK (password_state IN ('initial', 'formal')),
    issued_at DOUBLE NOT NULL,
    idle_expires_at DOUBLE NOT NULL,
    absolute_expires_at DOUBLE NOT NULL,
    KEY admin_session_expiry (absolute_expires_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS admin_prelogin (
    token_digest BINARY(32) PRIMARY KEY,
    expires_at DOUBLE NOT NULL,
    KEY admin_prelogin_expiry (expires_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS admin_request (
    actor_id VARCHAR(190) NOT NULL,
    request_id VARCHAR(190) NOT NULL,
    action VARCHAR(32) NOT NULL,
    product_id VARCHAR(190) NOT NULL,
    name VARCHAR(200) NOT NULL,
    result_code VARCHAR(64) NOT NULL,
    product_auth_version BIGINT,
    product_key_version BIGINT,
    product_revision BIGINT,
    request_digest VARCHAR(64),
    occurred_at DOUBLE NOT NULL,
    PRIMARY KEY (actor_id, request_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS admin_audit (
    event_id VARCHAR(190) PRIMARY KEY,
    actor_id VARCHAR(190) NOT NULL,
    action VARCHAR(32) NOT NULL,
    target_product_id VARCHAR(190),
    request_id VARCHAR(190),
    expected_auth_version VARCHAR(32),
    expected_key_version VARCHAR(32),
    actual_auth_version VARCHAR(32),
    actual_key_version VARCHAR(32),
    occurred_at DOUBLE NOT NULL,
    result_code VARCHAR(64) NOT NULL
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- DB-04: publish the baseline only after all objects exist.
CREATE TABLE IF NOT EXISTS engine_schema (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    version INTEGER NOT NULL CHECK (version > 0)
);
INSERT INTO engine_schema (singleton, version) VALUES (1, 5);
