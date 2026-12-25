---
id: agent-directory
title: The agent directory of dispatch registration and fork isolation
proves: [SA-02, SA-06, F-07, V-03, V-20]
---

English | [中文](agent-directory.zh.md)

## Given

The session has one main agent; subagents are created asynchronously. The parent-child relation is kept on the subagent's own view_agent row, and the main agent keeps no list array.

## When

1. The main agent commits a dispatch fact carrying child_agent_id, and the creation delivery has not yet taken effect.
2. The parent-child relation and the dispatch list are queried, with querying the journal and timeline forbidden.
3. The creation delivery takes effect and the query is repeated; a duplicate effect and a transaction rollback do not change the stable identity.
4. When the subagent starts running, the main agent is rebuilt, then the subagent.
5. The main agent is forked into a new session, and the new session is rebuilt; it then actually dispatches its own subagent.
6. A dispatch whose subagent has not yet been created is rewound, then rebuilt again; archive restore is done for a finished agent.

## Then

- After the dispatch commits, the dispatched relation is found directly, and after the actual creation the same row becomes created.
- The creation stage is separate from idle/running; a dispatched directory row does not prevent the real creation.
- Relation queries read only view_agent, querying an unknown agent creates no row, and sessions and parent agents are isolated.
- Rebuilding the main agent does not override the subagent's run state, and rebuilding the subagent keeps the explicit parent relation.
- The new session does not inherit historical subagents, a new dispatch registers normally, and rebuilding again gives the same result.
- A rollback leaves no ghost relation, a rewind removes an invalidated provisional relation, and the independent facts of a created subagent are not deleted by the parent agent's rebuild.
- SQLite and PostgreSQL behave the same; a relation change advances the corresponding main agent's document revision.
