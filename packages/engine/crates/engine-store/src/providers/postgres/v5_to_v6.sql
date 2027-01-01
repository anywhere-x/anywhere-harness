-- The lease claim's owner read, every wake lookup, stop and delivery route find
-- the agent by (session_id, agent_id) with no product to narrow on. The
-- primary key leads with product_id and view_agent_wake_running covers only a
-- running row, so neither serves that read; this index leads with the local
-- identity, with the same key as SQLite and MySQL.
CREATE INDEX IF NOT EXISTS view_agent_local_identity ON view_agent (session_id, agent_id, product_id);
