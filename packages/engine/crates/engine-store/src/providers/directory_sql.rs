use crate::store::subagent_directory::WORK_KINDS;

/// BL-23. One statement snapshot covers the caller's execution right, the
/// immutable page bound and every card in that page. Even an empty window
/// returns a proof row. Keep the count independent of the pagination cursor
/// and limit the agents before joining any of their potentially large cards.
pub(crate) struct DirectorySql<'a> {
    pub now: &'a str,
    pub fields: &'a str,
    pub id: &'a str,
    pub upper: &'a str,
    pub latest: &'a str,
    pub run_key: &'a str,
    pub args: [&'a str; 9],
}

impl DirectorySql<'_> {
    pub(crate) fn statement(&self) -> String {
        let Self { now, fields, id, upper, latest, run_key, args } = self;
        let [session, agent, product, sequence, token, empty, ceiling, after, limit] = args;
        let children = format!(
            "FROM authorized c JOIN view_agent a
               ON a.product_id=c.product_id AND a.session_id=c.session_id AND a.parent_agent_id=c.agent_id
             WHERE a.creation_state IN ('dispatched','created')
               AND ({empty} IS NULL OR {id} <= {ceiling})"
        );
        format!(
            "WITH authorized AS (
                 SELECT a.product_id, a.session_id, a.agent_id, a.source_principal,
                        p.product_auth_version, p.product_key_version
                 FROM view_agent a
                 JOIN products p ON p.id=a.product_id AND p.status='enabled'
                 JOIN lease l ON l.product_id=a.product_id AND l.session_id=a.session_id AND l.agent_id=a.agent_id
                 WHERE a.session_id={session} AND a.agent_id={agent} AND a.product_id={product}
                   AND a.config_seq={sequence} AND a.parent_agent_id IS NULL
                   AND a.creation_state='created' AND a.source_principal IS NOT NULL
                   AND l.token={token} AND l.expires_at > {now}
             ), bounds AS (
                 SELECT count(*) AS total, max({id}) AS highest {children}
             ), page_agents AS (
                 SELECT a.product_id, a.session_id, a.agent_id, a.definition_name, a.parent_call_id,
                        a.creation_state, a.status, a.run_id, a.last_title, a.task_title, a.last_outcome,
                        a.blocks, a.config, a.agent_name
                 {children} AND {id} > {after}
                 ORDER BY {id} LIMIT {limit}
             )
             SELECT {fields}, run.payload, {latest},
                    latest.step, latest.seq, latest.idx, latest.rev, latest.last_seq, latest.payload,
                    c.source_principal, c.product_auth_version, c.product_key_version, b.total, {upper}
             FROM authorized c CROSS JOIN bounds b LEFT JOIN page_agents a ON true
             LEFT JOIN view_timeline run ON run.product_id=a.product_id AND run.session_id=a.session_id
              AND run.agent_id=a.agent_id AND run.entry_key=a.run_id AND run.run_id=a.run_id
              {run_key} AND run.kind='run'
             LEFT JOIN LATERAL (
                 SELECT entry_key, kind, step, seq, idx, rev, last_seq, payload FROM view_timeline
                 WHERE product_id=a.product_id AND session_id=a.session_id AND agent_id=a.agent_id
                   AND run_id=a.run_id AND {WORK_KINDS}
                 ORDER BY last_seq DESC, seq DESC, idx DESC LIMIT 1
             ) latest ON true
             ORDER BY {id}"
        )
    }
}
