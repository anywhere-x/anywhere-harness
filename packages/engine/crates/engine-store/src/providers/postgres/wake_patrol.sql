-- Running and idle are disjoint. Trim each stream of distinct agent identities
-- before merging.
-- A wake template. The two idle-wake placeholders are rendered from the
-- provider's one idle-wake predicate (providers/postgres/delivery_intake.rs,
-- idle_wake_input!); no copy of that predicate is written here.
WITH candidates AS MATERIALIZED (
    SELECT session_id, agent_id, product_id FROM (
        (SELECT a.session_id, a.agent_id, a.product_id FROM view_agent AS a
         WHERE a.creation_state = 'created' AND a.status = 'running' AND a.blocks IS NULL
           AND NOT EXISTS (SELECT 1 FROM archive_block AS b
                           WHERE b.product_id = a.product_id AND b.session_id = a.session_id)
           AND NOT EXISTS (
               SELECT 1 FROM lease AS l WHERE l.session_id = a.session_id AND l.agent_id = a.agent_id
                 AND l.product_id = a.product_id
                 AND l.expires_at > EXTRACT(EPOCH FROM pg_catalog.statement_timestamp())::double precision
           )
         ORDER BY a.session_id, a.agent_id, a.product_id LIMIT $1)
        UNION ALL
        (SELECT DISTINCT ON (i.session_id, i.agent_id, i.product_id)
                i.session_id, i.agent_id, i.product_id
         FROM inbox AS i WHERE {idle_wake_row}
           AND EXISTS (
               SELECT 1 FROM view_agent AS a WHERE a.session_id = i.session_id AND a.agent_id = i.agent_id
                 AND a.product_id = i.product_id
                 AND a.creation_state = 'created' AND a.status = 'idle'
                 AND {idle_wake_outcome}
           )
           AND NOT EXISTS (SELECT 1 FROM archive_block AS b
                           WHERE b.product_id = i.product_id AND b.session_id = i.session_id)
           AND NOT EXISTS (
               SELECT 1 FROM lease AS l WHERE l.session_id = i.session_id AND l.agent_id = i.agent_id
                 AND l.product_id = i.product_id
                 AND l.expires_at > EXTRACT(EPOCH FROM pg_catalog.statement_timestamp())::double precision
           )
         ORDER BY i.session_id, i.agent_id, i.product_id LIMIT $1)
    ) AS eligible
    ORDER BY session_id, agent_id, product_id LIMIT $1
)
SELECT session_id, agent_id, product_id FROM candidates
ORDER BY session_id, agent_id, product_id
