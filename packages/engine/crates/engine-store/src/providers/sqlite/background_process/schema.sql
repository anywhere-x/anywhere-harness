-- BP-01, BP-02, BP-11. Install together with view_agent.processes_rev INTEGER NOT NULL DEFAULT 0.
CREATE TABLE background_process (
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
    PRIMARY KEY (session_id, agent_id, process_id),
    FOREIGN KEY (session_id, agent_id) REFERENCES view_agent (session_id, agent_id)
) STRICT, WITHOUT ROWID;
