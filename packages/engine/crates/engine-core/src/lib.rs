//! The agent kernel and shared model-context rules. This crate only uses `std`.

mod api;
pub mod image;
mod messages;
mod parallel;
mod steps;

pub use api::*;
pub use messages::*;
pub use steps::{INTERRUPTED_TOOL_TEXT, run_steps};

use std::collections::HashMap;

/// A completed tool batch must contain one result for each declared call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolBatchError {
    DuplicateDeclaration,
    UnexpectedResult,
    DuplicateResult,
    MissingResult,
}

/// Arrange a complete batch in declaration order for the next model request.
/// Borrowing the results keeps partial batches available to the caller during recovery.
pub fn order_tool_results<'batch, T>(
    declared: &[&str],
    completed: &'batch [(&str, T)],
) -> Result<Vec<&'batch T>, ToolBatchError> {
    let mut positions = HashMap::with_capacity(declared.len());
    for (position, &call_id) in declared.iter().enumerate() {
        if positions.insert(call_id, position).is_some() {
            return Err(ToolBatchError::DuplicateDeclaration);
        }
    }

    let mut ordered = vec![None; declared.len()];
    for (call_id, result) in completed {
        let &position = positions
            .get(*call_id)
            .ok_or(ToolBatchError::UnexpectedResult)?;
        if ordered[position].is_some() {
            return Err(ToolBatchError::DuplicateResult);
        }
        ordered[position] = Some(result);
    }
    ordered
        .into_iter()
        .map(|result| result.ok_or(ToolBatchError::MissingResult))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{ToolBatchError, order_tool_results};

    #[test]
    fn orders_by_call_identity_and_borrows_payloads() {
        let completed = [
            ("third", String::from("C")),
            ("first", String::from("A")),
            ("second", String::from("B")),
        ];
        assert_eq!(
            order_tool_results(&["first", "second", "third"], &completed),
            Ok(vec![&completed[1].1, &completed[2].1, &completed[0].1]),
        );
    }

    #[test]
    fn rejects_batches_that_do_not_match_declared_calls() {
        assert_eq!(
            order_tool_results(&["a", "a"], &[("a", 1)]),
            Err(ToolBatchError::DuplicateDeclaration),
        );
        assert_eq!(
            order_tool_results(&["a"], &[("b", 1)]),
            Err(ToolBatchError::UnexpectedResult),
        );
        assert_eq!(
            order_tool_results(&["a", "b"], &[("a", 1), ("a", 2)]),
            Err(ToolBatchError::DuplicateResult),
        );
        assert_eq!(order_tool_results::<u8>(&[], &[]), Ok(Vec::new()));
    }

    #[test]
    fn remains_possible_to_complete_a_partial_batch() {
        let mut completed = vec![("b", 2)];
        assert_eq!(
            order_tool_results(&["a", "b"], &completed),
            Err(ToolBatchError::MissingResult),
        );
        completed.push(("a", 1));
        assert_eq!(
            order_tool_results(&["a", "b"], &completed),
            Ok(vec![&1, &2]),
        );
    }
}
