-- A wake template. The two idle-wake placeholders are rendered from the
-- provider's one idle-wake predicate (providers/postgres/delivery_intake.rs,
-- idle_wake_input!); no copy of that predicate is written here.
SELECT a.session_id, a.agent_id, a.product_id, a.status = 'idle' AS idle
FROM view_agent AS a
WHERE a.session_id = $1 AND a.agent_id = $2 AND a.product_id = $3
  AND a.creation_state = 'created'
  AND NOT EXISTS (SELECT 1 FROM archive_block AS b
                  WHERE b.product_id = a.product_id AND b.session_id = a.session_id)
  AND NOT EXISTS (
      SELECT 1 FROM lease AS l WHERE l.session_id = a.session_id AND l.agent_id = a.agent_id
        AND l.product_id = a.product_id
        AND l.expires_at > EXTRACT(EPOCH FROM pg_catalog.statement_timestamp())::double precision
  )
  AND ((a.status = 'running' AND a.blocks IS NULL) OR (a.status = 'idle' AND EXISTS (
      SELECT 1 FROM inbox AS i WHERE i.session_id = a.session_id AND i.agent_id = a.agent_id
        AND i.product_id = a.product_id
        AND {idle_wake_row}
        AND {idle_wake_outcome}
  )))
