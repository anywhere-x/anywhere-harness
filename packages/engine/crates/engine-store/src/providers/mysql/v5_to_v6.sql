-- v5 -> v6 adds PostgreSQL's view_agent_local_identity index (the lease claim's
-- owner read by (session_id, agent_id)). This baseline has carried that index
-- since v1 under its inline KEY, so the step has nothing to build; it exists so
-- the three dialects release one step together (DB-04). Same guard as v3_to_v4:
-- a partially applied step must not fail a second time.
SET @local_identity_ddl = IF(EXISTS(SELECT 1 FROM information_schema.STATISTICS WHERE table_schema=DATABASE()
    AND table_name='view_agent' AND index_name='view_agent_local_identity'), 'SELECT 1',
    'ALTER TABLE view_agent ADD KEY view_agent_local_identity (session_id, agent_id, product_id)');
PREPARE local_identity_upgrade FROM @local_identity_ddl;
EXECUTE local_identity_upgrade;
DEALLOCATE PREPARE local_identity_upgrade;
