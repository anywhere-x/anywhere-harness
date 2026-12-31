-- SV-09: agent-local measured model usage.
-- Same guard as v1_to_v2: a partially applied step must not fail a second time.
SET @model_metrics_ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='view_agent' AND column_name='model_metrics'), 'SELECT 1',
    'ALTER TABLE view_agent ADD COLUMN model_metrics LONGTEXT COLLATE utf8mb4_0900_ai_ci NULL');
PREPARE model_metrics_upgrade FROM @model_metrics_ddl;
EXECUTE model_metrics_upgrade;
DEALLOCATE PREPARE model_metrics_upgrade;
