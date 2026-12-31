-- v5 -> v6 adds PostgreSQL's view_agent_local_identity index (the lease claim's
-- owner read by (session_id, agent_id)). This baseline has carried that index
-- since v1, so the step has nothing to build; it exists so the three dialects
-- release one step together (DB-04). Guarded so a partially applied step or a
-- database that already carries the index does not fail a second time.
CREATE INDEX IF NOT EXISTS view_agent_local_identity ON view_agent (session_id, agent_id);
