-- SV-09: only the derived card changes. Bind the same measured totals as live commits.
UPDATE view_timeline SET payload=jsonb_set(payload::jsonb, '{usage}', $1::text::jsonb)::text
WHERE product_id=$2 AND session_id=$3 AND agent_id=$4 AND entry_key=$5
  AND kind='run' AND ended_at IS NOT NULL AND payload::jsonb->'usage' IS NULL;
