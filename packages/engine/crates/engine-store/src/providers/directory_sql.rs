use crate::store::subagent_directory::WORK_KINDS;

/// Which provider a directory or status statement is rendered for. The three
/// providers share one SQL shape and differ only in placeholder style and in
/// the collations MySQL needs on its identifier columns.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirectoryDialect {
    Sqlite,
    Postgres,
    Mysql,
}

/// The `view_agent` columns a directory page reads, in `AgentRow`'s order.
/// PostgreSQL and SQLite read text as it is stored; MySQL returns a LONGTEXT
/// column with a binary collation (the table default `utf8mb4_0900_bin`, used
/// by `definition_name`) as BLOB on the wire, which does not decode into
/// `String`, so its identifier columns carry the text collation explicitly.
pub(crate) fn agent_fields(dialect: DirectoryDialect) -> &'static str {
    match dialect {
        DirectoryDialect::Sqlite | DirectoryDialect::Postgres => AGENT_FIELDS,
        DirectoryDialect::Mysql => MYSQL_AGENT_FIELDS,
    }
}

const AGENT_FIELDS: &str = "a.agent_id, a.definition_name, a.parent_call_id, a.creation_state,
    a.status, a.run_id, a.last_title, a.task_title, a.last_outcome, a.blocks, a.config,
    a.blocks IS NOT NULL AND NOT EXISTS (SELECT 1 FROM lease l WHERE l.product_id=a.product_id AND l.session_id=a.session_id AND l.agent_id=a.agent_id),
    a.agent_name";
const MYSQL_AGENT_FIELDS: &str = "a.agent_id COLLATE utf8mb4_0900_ai_ci,
    a.definition_name COLLATE utf8mb4_0900_ai_ci, a.parent_call_id COLLATE utf8mb4_0900_ai_ci,
    a.creation_state COLLATE utf8mb4_0900_ai_ci, a.status COLLATE utf8mb4_0900_ai_ci,
    a.run_id COLLATE utf8mb4_0900_ai_ci, a.last_title, a.task_title,
    a.last_outcome COLLATE utf8mb4_0900_ai_ci, a.blocks, a.config,
    a.blocks IS NOT NULL AND NOT EXISTS (SELECT 1 FROM lease l WHERE l.product_id=a.product_id AND l.session_id=a.session_id AND l.agent_id=a.agent_id),
    a.agent_name";

/// BL-23. The child-resume snapshot: the child's refreshable template and
/// permission source, before or after its first configuration read. One shape
/// rendered per provider, so no provider rewrites another's statement text.
///
/// Before the first read the initial configuration is either in the inbox or
/// still in the accepted creation delivery; the effective view wins once the
/// child has read a configuration. Queued follow-ups never supply a template.
pub(crate) struct ChildResumeSql {
    pub dialect: DirectoryDialect,
}

impl ChildResumeSql {
    pub(crate) const fn new(dialect: DirectoryDialect) -> Self {
        Self { dialect }
    }

    /// The statement with the four positional placeholders (`?N` or `?`) the
    /// provider binds, in `ChildResumeRow`'s order: session, parent, product, child.
    pub(crate) fn statement(&self) -> String {
        let (p1, p2, p3, p4) = match self.dialect {
            DirectoryDialect::Sqlite => ("?1", "?2", "?3", "?4"),
            DirectoryDialect::Postgres => ("$1", "$2", "$3", "$4"),
            DirectoryDialect::Mysql => ("?", "?", "?", "?"),
        };
        // MySQL's `definition_name` is stored under the binary collation and
        // comes back as BLOB unless the text collation is named on the column;
        // the other three columns already use `utf8mb4_0900_ai_ci`.
        let definition = match self.dialect {
            DirectoryDialect::Mysql => "a.definition_name COLLATE utf8mb4_0900_ai_ci",
            DirectoryDialect::Sqlite | DirectoryDialect::Postgres => "a.definition_name",
        };
        format!(
            "SELECT {definition},
    COALESCE(a.config, (SELECT i.config FROM inbox i
        WHERE i.session_id=a.session_id AND i.agent_id=a.agent_id AND i.kind='user_message'
        ORDER BY i.arrival LIMIT 1)),
    a.metadata, CASE WHEN a.creation_state='dispatched' THEN (SELECT d.content FROM delivery_outbox d
        WHERE d.session_id=a.session_id AND d.source_agent=a.parent_agent_id
        AND d.target_agent=a.agent_id AND d.kind='create_subagent' LIMIT 1) END
    FROM view_agent a WHERE a.session_id={p1} AND a.parent_agent_id={p2} AND a.product_id={p3}
    AND a.agent_id={p4} AND a.creation_state IN ('dispatched','created')"
        )
    }
}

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
