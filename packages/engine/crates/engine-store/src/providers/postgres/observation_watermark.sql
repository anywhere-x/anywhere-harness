-- Keep the volatile expiry check inside the product lookup.
WITH authorized_product AS MATERIALIZED (
    SELECT product.id
    FROM products AS product
    WHERE product.id = $1 AND product.status = 'enabled'
        AND product.product_auth_version = $2 AND product.product_key_version = $3
        AND ($4::double precision IS NULL OR EXTRACT(EPOCH FROM clock_timestamp()) < $4)
)
SELECT target.agent_id, target.rev, target.timeline_reset_rev
FROM authorized_product AS product
LEFT JOIN view_agent AS main ON main.session_id = $5
    AND main.parent_agent_id IS NULL AND main.creation_state = 'created'
    AND main.product_id = product.id
LEFT JOIN view_agent AS target ON target.session_id = main.session_id AND target.agent_id = COALESCE($6, main.agent_id)
    AND target.creation_state = 'created' AND target.product_id = product.id
    AND (target.agent_id = main.agent_id OR target.parent_agent_id = main.agent_id)
    AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = $5 AND product_id = product.id)
