-- CP-20. The offline upgrade folds visible cards into each agent's directory.
ALTER TABLE view_agent ADD COLUMN compaction_archives TEXT;
-- The v6 model request may have included archives owned by other agents.
UPDATE view_agent SET context_used = NULL, context_archive_seq = 0 WHERE context_archive_seq <> 0;
