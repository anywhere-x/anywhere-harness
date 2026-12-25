SELECT target.rev, target.timeline_reset_rev
FROM products AS product
LEFT JOIN view_agent AS main ON main.session_id = ?5
    AND main.parent_agent_id IS NULL AND main.creation_state = 'created'
    AND main.product_id = product.id
LEFT JOIN view_agent AS target ON target.session_id = main.session_id AND target.agent_id = ?6
    AND target.creation_state = 'created' AND target.product_id = product.id
    AND (target.agent_id = main.agent_id OR target.parent_agent_id = main.agent_id)
    AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = ?5 AND product_id = product.id)
WHERE product.id = ?1 AND product.status = 'enabled'
    AND product.product_auth_version = ?2 AND product.product_key_version = ?3
    AND (?4 IS NULL OR unixepoch('subsec') < ?4)
