-- BL-30 (SA-02): the agent's own name, fixed at dispatch. Display only.
-- NULL on every row written before this version: the name was never declared.
-- Same guard as v1_to_v2: a partially applied step must not fail a second time.
SET @agent_name_ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='view_agent' AND column_name='agent_name'), 'SELECT 1',
    'ALTER TABLE view_agent ADD COLUMN agent_name LONGTEXT COLLATE utf8mb4_0900_ai_ci NULL');
PREPARE agent_name_upgrade FROM @agent_name_ddl;
EXECUTE agent_name_upgrade;
DEALLOCATE PREPARE agent_name_upgrade;
