-- SV-09: only the derived card changes. Bind the same measured totals as live commits.
UPDATE view_timeline SET payload=JSON_SET(payload, '$.usage', CAST(? AS JSON))
WHERE product_id=? AND session_id=? AND agent_id=? AND entry_key=?
  AND kind='run' AND ended_at IS NOT NULL AND JSON_EXTRACT(payload, '$.usage') IS NULL;
