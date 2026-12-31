//! DB-04. Entry n contains the three SQL scripts for v(n+1) -> v(n+2).
//! Keeping the dialects together prevents releasing a step for only one provider.
use crate::store::StoreError;

pub(crate) struct Step {
    pub from: i32,
    pub sqlite: &'static str,
    pub postgres: &'static str,
    pub mysql: &'static str,
}

// Register include_str! scripts here, not in the startup path. v1 has no predecessor.
pub(crate) const STEPS: &[Step] = &[
    Step {
        from: 1,
        sqlite: include_str!("sqlite/v1_to_v2.sql"),
        postgres: include_str!("postgres/v1_to_v2.sql"),
        mysql: include_str!("mysql/v1_to_v2.sql"),
    },
    // BL-30: `view_agent.agent_name`.
    Step {
        from: 2,
        sqlite: include_str!("sqlite/v2_to_v3.sql"),
        postgres: include_str!("postgres/v2_to_v3.sql"),
        mysql: include_str!("mysql/v2_to_v3.sql"),
    },
    Step {
        from: 3,
        sqlite: include_str!("sqlite/v3_to_v4.sql"),
        postgres: include_str!("postgres/v3_to_v4.sql"),
        mysql: include_str!("mysql/v3_to_v4.sql"),
    },
    // SV-09: parameterized once per measured Run by the offline history fold.
    Step {
        from: 4,
        sqlite: include_str!("sqlite/v4_to_v5.sql"),
        postgres: include_str!("postgres/v4_to_v5.sql"),
        mysql: include_str!("mysql/v4_to_v5.sql"),
    },
    // DB-04: PostgreSQL gains the (session_id, agent_id) view_agent index the
    // lease claim's owner read needs; SQLite and MySQL already carry it.
    Step {
        from: 5,
        sqlite: include_str!("sqlite/v5_to_v6.sql"),
        postgres: include_str!("postgres/v5_to_v6.sql"),
        mysql: include_str!("mysql/v5_to_v6.sql"),
    },
];
pub const VERSION: i32 = 1 + STEPS.len() as i32;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    Start,
    Status,
    Upgrade,
}

pub(crate) fn pending(current: i32, steps: &[Step]) -> Result<&[Step], StoreError> {
    let offset = usize::try_from(current).ok().and_then(|n| n.checked_sub(1));
    let pending = offset
        .and_then(|i| steps.get(i..))
        .ok_or(StoreError::UnsupportedDatabase)?;
    for (i, step) in pending.iter().enumerate() {
        if step.from != current + i as i32
            || [step.sqlite, step.postgres, step.mysql]
                .iter()
                .any(|sql| sql.trim().is_empty())
        {
            return Err(StoreError::UnsupportedDatabase);
        }
    }
    Ok(pending)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn all_dialects_must_cover_every_step_before_any_execution() {
        let step = |from| Step {
            from,
            sqlite: "SELECT 1",
            postgres: "SELECT 1",
            mysql: "SELECT 1",
        };
        assert!(pending(1, STEPS).is_ok());
        assert!(pending(0, STEPS).is_err());
        assert!(pending(VERSION + 1, STEPS).is_err());
        assert!(pending(1, &[step(1), step(3)]).is_err());
        assert!(
            pending(
                1,
                &[Step {
                    mysql: "",
                    ..step(1)
                }]
            )
            .is_err()
        );
        assert_eq!(pending(2, &[step(1), step(2)]).unwrap().len(), 1);
        assert_eq!(pending(1, STEPS).unwrap().len(), 5);
        assert_eq!(pending(2, STEPS).unwrap().len(), 4);
        assert_eq!(pending(5, STEPS).unwrap().len(), 1);
        assert!(pending(VERSION, STEPS).unwrap().is_empty());
    }
}
