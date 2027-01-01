-- CP-20. The v6 last measured request could refer to a sibling's archive.
INSERT INTO view_agent (product_id,session_id,agent_id,parent_agent_id,creation_state,
    status,folded_through,rev,agent_rev,inbox_rev,context_used,context_archive_seq)
VALUES ('registered','archive-upgrade','main',NULL,'created','idle',9,1,1,0,100,7),
       ('registered','archive-upgrade','child','main','created','idle',9,1,1,0,101,7),
       ('registered','archive-upgrade','other','main','created','idle',9,1,1,0,102,0);
INSERT INTO view_timeline (product_id,session_id,agent_id,seq,idx,entry_key,last_seq,rev,kind,payload)
VALUES ('registered','archive-upgrade','child',7,0,'c7',7,1,'context.compaction',
            '{"archive_name":"Child","archive_uri":"file://local/tmp/child.md","occurred_at":1.0}'),
       ('registered','archive-upgrade','main',8,0,'c8',8,1,'context.compaction','{"outcome":"failed"}');
