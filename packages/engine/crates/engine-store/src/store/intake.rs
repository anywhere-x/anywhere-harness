//! S-05, HK-15. Intake facts share the session allocation head and one revision.
use super::{RunVersion, StoreError};

/// A fact prepared by intake before its database-specific persistence.
pub(crate) struct IntakeFact {
    pub(crate) seq: u64,
    pub(crate) step: Option<u64>,
    pub(crate) kind: &'static str,
    pub(crate) format_version: i64,
    pub(crate) content: String,
    pub(crate) digest: String,
    pub(crate) source_key: Option<String>,
    pub(crate) delivery_digest: Option<String>,
    pub(crate) run_id: Option<String>,
}

/// The input interval follows the session head, including any sibling's facts.
/// An opening reserves its Run fact before the inputs. Hook answers follow them.
pub(crate) struct IntakeRange {
    pub(crate) first_input: u64,
    pub(crate) journal_seq: u64,
    pub(crate) version: RunVersion,
}

impl IntakeRange {
    pub(crate) fn new(
        previous: RunVersion,
        session_head: u64,
        input_count: usize,
        opening: bool,
        applied_count: usize,
    ) -> Result<Self, StoreError> {
        if session_head < previous.journal_seq || input_count == 0 {
            return Err(StoreError::InconsistentState);
        }
        let input_count = u64::try_from(input_count).map_err(|_| StoreError::InconsistentState)?;
        let applied_count =
            u64::try_from(applied_count).map_err(|_| StoreError::InconsistentState)?;
        let first_input = session_head
            .checked_add(1 + u64::from(opening))
            .ok_or(StoreError::InconsistentState)?;
        let journal_seq = first_input
            .checked_add(input_count - 1)
            .ok_or(StoreError::InconsistentState)?;
        let applied_seq = journal_seq
            .checked_add(applied_count)
            .ok_or(StoreError::InconsistentState)?;
        let revision = previous
            .revision
            .checked_add(1)
            .ok_or(StoreError::InconsistentState)?;
        Ok(Self {
            first_input,
            journal_seq,
            version: RunVersion {
                revision,
                journal_seq: applied_seq,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn main_start_reserves_its_run_fact_before_the_inputs() {
        let previous = RunVersion {
            revision: 2,
            journal_seq: 1,
        };
        let range = IntakeRange::new(previous, 1, 2, true, 0).unwrap();
        assert_eq!(range.first_input, 3);
        assert_eq!(range.journal_seq, 4);
        assert_eq!(
            range.version,
            RunVersion {
                revision: 3,
                journal_seq: 4
            }
        );
    }

    #[test]
    fn child_start_preserves_the_siblings_sequence_gap() {
        let previous = RunVersion {
            revision: 3,
            journal_seq: 7,
        };
        let range = IntakeRange::new(previous, 20, 1, true, 0).unwrap();
        assert_eq!(range.first_input, 22);
        assert_eq!(range.journal_seq, 22);
        assert_eq!(
            range.version,
            RunVersion {
                revision: 4,
                journal_seq: 22
            }
        );
    }

    #[test]
    fn hook_answers_follow_inputs_at_the_same_revision() {
        let previous = RunVersion {
            revision: 4,
            journal_seq: 10,
        };
        for opening in [false, true] {
            let range = IntakeRange::new(previous, 15, 2, opening, 3).unwrap();
            let first = 16 + u64::from(opening);
            assert_eq!(range.first_input, first);
            assert_eq!(range.journal_seq, first + 1);
            assert_eq!(
                range.version,
                RunVersion {
                    revision: 5,
                    journal_seq: first + 4
                }
            );
        }
    }

    #[test]
    fn current_head_is_valid_but_reusing_the_old_head_after_intake_is_rejected() {
        let previous = RunVersion {
            revision: 4,
            journal_seq: 10,
        };
        let range = IntakeRange::new(previous, 10, 1, false, 0).unwrap();
        assert_eq!((range.first_input, range.journal_seq), (11, 11));
        assert_eq!(range.version.revision, 5);
        assert!(matches!(
            IntakeRange::new(range.version, 10, 1, false, 0),
            Err(StoreError::InconsistentState)
        ));
        let next = IntakeRange::new(range.version, 11, 1, false, 0).unwrap();
        assert_eq!(next.first_input, 12);
    }

    #[test]
    fn empty_inputs_and_a_head_behind_the_subject_are_rejected() {
        let previous = RunVersion {
            revision: 4,
            journal_seq: 10,
        };
        for (head, count, opening, applied) in
            [(10, 0, false, 0), (10, 0, true, 2), (9, 1, false, 0)]
        {
            assert!(matches!(
                IntakeRange::new(previous, head, count, opening, applied),
                Err(StoreError::InconsistentState)
            ));
        }
    }

    #[test]
    fn all_sequence_and_revision_additions_reject_overflow() {
        let previous = RunVersion {
            revision: 4,
            journal_seq: 10,
        };
        for (head, count, opening, applied) in [
            (u64::MAX, 1, false, 0),
            (u64::MAX - 1, 1, true, 0),
            (u64::MAX - 1, 2, false, 0),
            (u64::MAX - 1, 1, false, 1),
        ] {
            assert!(matches!(
                IntakeRange::new(previous, head, count, opening, applied),
                Err(StoreError::InconsistentState)
            ));
        }
        let exhausted = RunVersion {
            revision: u64::MAX,
            journal_seq: 10,
        };
        assert!(matches!(
            IntakeRange::new(exhausted, 10, 1, false, 0),
            Err(StoreError::InconsistentState)
        ));
        let last = IntakeRange::new(previous, u64::MAX - 2, 1, false, 1).unwrap();
        assert_eq!(last.version.journal_seq, u64::MAX);
    }
}
