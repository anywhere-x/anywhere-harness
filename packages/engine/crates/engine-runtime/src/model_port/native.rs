//! Same-claim native model continuation. The Journal never contains these values.

use super::{AttemptDispatchCheck, forwarding::Binding};
use crate::model_http::native::{NativeExchange, NativeReply};
use anywhere_engine_core::Message;
use std::collections::BTreeMap;
use std::num::NonZeroU64;

/// The Runtime maps active context slots to committed model rows. Each such
/// row contributes a single assistant message at row-local index zero.
pub(crate) type ModelSlots = BTreeMap<usize, NonZeroU64>;

#[derive(Default)]
pub(crate) struct RunNativeContinuations {
    committed: BTreeMap<NonZeroU64, PendingNative>,
    pub(crate) pending: Option<PendingNative>,
}

/// Opaque same-claim state passed to a model port by the Runtime.
pub struct ModelContinuations<'a> {
    pub(crate) history: &'a mut RunNativeContinuations,
    pub(crate) slots: &'a ModelSlots,
    pub(crate) authorize_dispatch: &'a AttemptDispatchCheck<'a>,
}

pub(crate) struct PendingNative {
    pub(super) binding: Binding,
    pub(super) reply: NativeReply,
}

impl RunNativeContinuations {
    pub(crate) fn prune(&mut self, slots: &ModelSlots) {
        self.pending = None;
        let active: std::collections::HashSet<_> = slots.values().copied().collect();
        self.committed.retain(|seq, _| active.contains(seq));
    }

    pub(crate) fn commit(&mut self, seq: NonZeroU64, pending: PendingNative) {
        self.committed.insert(seq, pending);
    }

    /// Bind the held reply to the sequence this commit's receipt declared.
    /// `None` leaves it held. An earlier reply is not a candidate.
    pub(crate) fn attach_declared(&mut self, seq: Option<NonZeroU64>) -> bool {
        seq.is_some_and(|seq| self.commit_if_absent(seq))
    }

    /// Attach the held native reply to a model row that just became durable.
    pub(crate) fn commit_if_absent(&mut self, seq: NonZeroU64) -> bool {
        if self.pending.is_none() || self.committed.contains_key(&seq) {
            return false;
        }
        if let Some(pending) = self.pending.take() {
            self.committed.insert(seq, pending);
            true
        } else {
            false
        }
    }

    #[cfg(test)]
    pub(crate) fn hold_test_reply(&mut self) {
        self.pending = Some(PendingNative {
            binding: super::forwarding::Binding::test_pair(),
            reply: crate::model_http::native::NativeReply::test_marker("later"),
        });
    }

    #[cfg(test)]
    pub(crate) fn holds_seq(&self, seq: NonZeroU64) -> bool {
        self.committed.contains_key(&seq)
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::RunNativeContinuations;

    #[test]
    fn a_later_continuation_stays_on_the_declared_reply() {
        let earlier = NonZeroU64::new(4).unwrap();
        let declared = NonZeroU64::new(9).unwrap();
        let mut history = RunNativeContinuations::default();
        history.hold_test_reply();
        assert!(history.attach_declared(Some(declared)));
        assert!(history.holds_seq(declared));
        assert!(!history.holds_seq(earlier));
        let mut untouched = RunNativeContinuations::default();
        untouched.hold_test_reply();
        assert!(!untouched.attach_declared(None));
        assert!(!untouched.holds_seq(earlier));
        assert!(untouched.pending.is_some());
    }
}

pub(crate) struct NativeInput<'a> {
    pub(crate) history: &'a RunNativeContinuations,
    pub(crate) slots: &'a ModelSlots,
    pub(crate) system_prefix: usize,
}

impl NativeInput<'_> {
    pub(super) fn exchange(&self, context: &[Message], binding: &Binding) -> NativeExchange<'_> {
        let histories = self
            .slots
            .iter()
            .filter_map(|(&index, seq)| {
                let item = self.history.committed.get(seq)?;
                if item.binding != *binding {
                    return None;
                }
                let message = context.get(index.checked_add(self.system_prefix)?)?;
                matches!(message, Message::Assistant(_))
                    .then(|| (std::ptr::from_ref(message).addr(), &item.reply))
            })
            .collect();
        NativeExchange {
            collect: true,
            histories,
        }
    }
}
