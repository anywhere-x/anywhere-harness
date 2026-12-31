-- SV-09: only the derived card changes. Bind the same measured totals as live commits.
UPDATE view_timeline SET payload=json_set(payload, '$.usage', json(?))
WHERE product_id=? AND session_id=? AND agent_id=? AND entry_key=?
  AND kind='run' AND json_extract(payload, '$.ended_at') IS NOT NULL AND json_extract(payload, '$.usage') IS NULL;
