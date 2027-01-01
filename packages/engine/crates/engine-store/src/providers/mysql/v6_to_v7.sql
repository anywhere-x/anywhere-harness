-- CP-20. MySQL DDL commits independently. Retry an interrupted upgrade in place.
SET @archives_ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='view_agent' AND column_name='compaction_archives'), 'SELECT 1',
    'ALTER TABLE view_agent ADD COLUMN compaction_archives LONGTEXT COLLATE utf8mb4_0900_ai_ci NULL');
PREPARE archives_upgrade FROM @archives_ddl;
EXECUTE archives_upgrade;
DEALLOCATE PREPARE archives_upgrade;
-- The v6 model request may have included archives owned by other agents.
UPDATE view_agent SET context_used = NULL, context_archive_seq = 0 WHERE context_archive_seq <> 0;
-- The remaining view_timeline_runs index covers the owner, kind and sequence
-- used by the offline fold. Stop indexing the full timeline a second time.
SET @archive_index_ddl = IF(EXISTS(SELECT 1 FROM information_schema.STATISTICS WHERE table_schema=DATABASE()
    AND table_name='view_timeline' AND index_name='view_timeline_compaction'),
    'ALTER TABLE view_timeline DROP INDEX view_timeline_compaction', 'SELECT 1');
PREPARE archive_index_upgrade FROM @archive_index_ddl;
EXECUTE archive_index_upgrade;
DEALLOCATE PREPARE archive_index_upgrade;
