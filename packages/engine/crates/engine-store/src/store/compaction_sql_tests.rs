use rusqlite::{Connection, params};
use serde_json::{Value, json};

use super::{coord, sqlite_projection};
use crate::store::{ContextCoordinate, StoreError};

fn database() -> Connection {
    let connection = Connection::open_in_memory().unwrap();
    connection
        .execute_batch(include_str!("../providers/sqlite/schema.sql"))
        .unwrap();
    connection
}

fn insert(db: &Connection, agent: &str, seq: i64, idx: i64, body: Value) {
    db.execute(
        "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, message, product_id)
         VALUES ('session', ?1, ?2, ?3, ?4, ?2, ?5, 'fixture')",
        params![
            agent,
            seq,
            idx,
            format!("entry:{seq}:{idx}"),
            body.to_string()
        ],
    )
    .unwrap();
}

fn fact(cut: ContextCoordinate, summary: &str) -> Value {
    json!({"outcome":"completed", "cut": cut, "summary":summary,
        "message":{"role":"system-reminder","kind":"context_compacted","title":"上下文已压缩",
            "content":"Continue from the newer messages", "timestamp":0.0, "metadata":{}}})
}

#[test]
fn sqlite_folds_only_the_active_prefix_and_old_summary_with_real_indices() {
    let mut db = database();
    let earlier = json!({"role":"user","content":"folded past"});
    let retained = json!({"role":"user","content":"original text after the cut"});
    let other = json!({"role":"user","content":"another agent's text"});
    insert(&db, "agent", 1, 0, earlier);
    insert(&db, "agent", 1, 1, retained.clone());
    insert(&db, "agent", 4, 0, json!({"role":"user","content":"tail"}));
    insert(&db, "other", 1, 0, other.clone());
    let tx = db.transaction().unwrap();
    let first = sqlite_projection::project(
        &tx,
        "fixture",
        "session",
        "agent",
        7,
        100.0,
        &fact(coord(1, 1), "first"),
    )
    .unwrap()
    .unwrap();
    assert_eq!(first.retained, [coord(1, 1), coord(4, 0)]);
    assert_eq!(first.summary.coordinate, coord(7, 0));
    assert_eq!(first.summary.message["covered_until"], 1);
    assert_eq!(first.reminder.coordinate, coord(7, 1));
    let active = sqlite_projection::read_active(&tx, "fixture", "session", "agent").unwrap();
    assert_eq!(active[1].message, retained);
    assert_eq!(active[0].coordinate, coord(7, 0));
    assert_eq!(active[3].coordinate, coord(7, 1));
    tx.commit().unwrap();

    let tx = db.transaction().unwrap();
    let second = sqlite_projection::project(
        &tx,
        "fixture",
        "session",
        "agent",
        9,
        200.0,
        &fact(coord(4, 0), "second"),
    )
    .unwrap()
    .unwrap();
    assert_eq!(second.retained, [coord(4, 0), coord(7, 1)]);
    tx.commit().unwrap();
    let mut folded = db.prepare(
        "SELECT seq, idx, last_seq, message IS NULL FROM view_context WHERE session_id='session'
         AND agent_id='agent' AND state='folded' ORDER BY seq, idx",
    ).unwrap();
    let folded = folded
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, bool>(3)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(folded, [(1, 0, 7, true), (1, 1, 9, true), (7, 0, 9, true)]);
    let other_message: String = db
        .query_row(
            "SELECT message FROM view_context WHERE agent_id='other'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&other_message).unwrap(),
        other
    );
}

#[test]
fn sqlite_rejects_a_split_tool_pair_and_rolls_back_a_failed_reminder_insert() {
    let mut db = database();
    insert(&db, "agent", 1, 0, json!({"role":"user","content":"prior"}));
    insert(
        &db,
        "agent",
        2,
        0,
        json!({"role":"assistant","tool_calls":[{"id":"tool"}]}),
    );
    insert(
        &db,
        "agent",
        3,
        0,
        json!({"role":"user","content":"intervening"}),
    );
    insert(
        &db,
        "agent",
        4,
        0,
        json!({"role":"tool","tool_call_id":"tool","content":"result"}),
    );
    let before = {
        let tx = db.transaction().unwrap();
        let before = sqlite_projection::read_active(&tx, "fixture", "session", "agent").unwrap();
        assert!(matches!(
            sqlite_projection::project(
                &tx,
                "fixture",
                "session",
                "agent",
                7,
                100.0,
                &fact(coord(3, 0), "split")
            ),
            Err(StoreError::RequestConflict)
        ));
        assert_eq!(
            sqlite_projection::read_active(&tx, "fixture", "session", "agent").unwrap(),
            before
        );
        tx.commit().unwrap();
        before
    };
    db.execute_batch(
        "CREATE TEMP TRIGGER reject_compaction_notice BEFORE INSERT ON view_context
         WHEN NEW.seq=7 AND NEW.idx=1 BEGIN SELECT RAISE(ABORT, 'test rollback'); END;",
    )
    .unwrap();
    {
        let tx = db.transaction().unwrap();
        assert!(
            sqlite_projection::project(
                &tx,
                "fixture",
                "session",
                "agent",
                7,
                100.0,
                &fact(coord(2, 0), "whole")
            )
            .is_err()
        );
        tx.rollback().unwrap();
    }
    let tx = db.transaction().unwrap();
    assert_eq!(
        sqlite_projection::read_active(&tx, "fixture", "session", "agent").unwrap(),
        before
    );
    tx.commit().unwrap();
}
