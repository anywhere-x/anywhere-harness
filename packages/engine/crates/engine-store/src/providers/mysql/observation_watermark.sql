SELECT target.rev, target.timeline_reset_rev
FROM products AS product
LEFT JOIN view_agent AS main ON main.main_session_id = ?
    AND main.creation_state = 'created' AND main.product_id = product.id
LEFT JOIN view_agent AS target ON target.session_id = main.main_session_id AND target.agent_id = ?
    AND target.creation_state = 'created' AND target.product_id = product.id
    AND (target.agent_id = main.agent_id OR target.parent_agent_id = main.agent_id)
    AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = ? AND product_id = product.id)
WHERE product.id = ? AND product.status = 'enabled'
    AND product.product_auth_version = ? AND product.product_key_version = ?
    AND (? IS NULL OR (UNIX_TIMESTAMP(UTC_TIMESTAMP(6)) + 0E0) < ?)
