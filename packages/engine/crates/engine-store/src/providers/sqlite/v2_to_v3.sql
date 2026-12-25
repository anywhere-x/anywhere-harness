-- BL-30 (SA-02): the agent's own name, fixed at dispatch. Display only.
-- NULL on every row written before this version: the name was never declared.
ALTER TABLE view_agent ADD COLUMN agent_name TEXT;
