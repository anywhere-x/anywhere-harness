-- One ordered result per established reader, including denied requests.
SELECT requested.key, product.id IS NOT NULL, target.rev, target.timeline_reset_rev
FROM json_each(?1) AS requested
LEFT JOIN products AS product ON product.id = (requested.value ->> '$.product')
    AND product.status = 'enabled'
    AND product.product_auth_version = (requested.value ->> '$.auth_version')
    AND product.product_key_version = (requested.value ->> '$.key_version')
LEFT JOIN view_agent AS main ON main.session_id = (requested.value ->> '$.session')
    AND main.parent_agent_id IS NULL AND main.creation_state = 'created'
    AND main.product_id = product.id
LEFT JOIN view_agent AS target ON target.session_id = main.session_id
    AND target.agent_id = (requested.value ->> '$.agent')
    AND target.creation_state = 'created' AND target.product_id = product.id
    AND (target.agent_id = main.agent_id OR target.parent_agent_id = main.agent_id)
    AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = main.session_id AND product_id = product.id)
ORDER BY requested.key
