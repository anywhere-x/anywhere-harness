//! Shared first-delivery plan. Occupied sources, incomplete groups and stale
//! heads must roll back and go through individual admission, including replay.
use std::collections::HashSet;

use super::{InternalInboxKind, InternalInboxMessage, InternalInboxReceipt};
use crate::store::{
    InboxReceipt, MessageAdmission, ReceiptVersions, StoreError, WakeTarget,
    journal::canonical_object, start_queue::MAX_GROUP_SIZE,
};

pub(crate) struct DeliveryInput<'a> {
    pub product: &'a str,
    pub session: &'a str,
    pub agent: &'a str,
    pub source: &'a str,
    pub id: &'a str,
    pub kind: &'a str,
    pub message: &'a InternalInboxMessage,
}

pub(crate) struct Payload<'a> {
    pub input: DeliveryInput<'a>,
    pub config: String,
    pub principal: String,
    pub metadata: Option<String>,
    pub origin: String,
}

pub(crate) fn prepare<'a>(
    product: &str,
    inputs: impl ExactSizeIterator<Item = DeliveryInput<'a>>,
) -> Result<Vec<Payload<'a>>, StoreError> {
    if inputs.len() > MAX_GROUP_SIZE {
        return Err(StoreError::RequestConflict);
    }
    let mut sessions = HashSet::with_capacity(inputs.len());
    inputs
        .map(|input| {
            let message = input.message;
            let eligible = match (input.kind, message.kind) {
                ("create_subagent", InternalInboxKind::UserMessage) => {
                    message.source_key.strip_suffix("-inbox") == Some(input.id)
                }
                ("resume", InternalInboxKind::UserMessage)
                | ("subagent_message", InternalInboxKind::SubagentMessage)
                | ("return_result", InternalInboxKind::SubagentResult) => {
                    message.source_key == input.id
                }
                _ => false,
            };
            if !eligible
                || input.product != product
                || !sessions.insert(input.session)
                || message.request_id != input.id
                || message.origin.agent_id() != Some(input.source)
            {
                return Err(StoreError::RequestConflict);
            }
            let origin =
                serde_json::to_value(&message.origin).map_err(|_| StoreError::RequestConflict)?;
            Ok(Payload {
                input,
                config: message
                    .config
                    .as_ref()
                    .map_or_else(|| "{}".into(), canonical_object),
                principal: message
                    .source_principal
                    .as_ref()
                    .map_or_else(|| "{}".into(), canonical_object),
                metadata: message.metadata.as_ref().map(canonical_object),
                origin: canonical_object(origin.as_object().ok_or(StoreError::RequestConflict)?),
            })
        })
        .collect()
}

/// A locked destination and its main agent, in the original request order.
pub(crate) type LockedHead = (i64, i64, Option<String>, Option<i64>);

pub(crate) struct Revision<'a> {
    pub session: &'a str,
    pub agent: &'a str,
    pub parent: Option<&'a str>,
    pub version: ReceiptVersions,
    pub inbox_changed: bool,
    pub directory_rev: Option<i64>,
}

pub(crate) struct AdmissionPlan<'a> {
    pub changes: Vec<Revision<'a>>,
    pub projections: Vec<ReceiptVersions>,
}

fn next(previous: i64) -> Result<ReceiptVersions, StoreError> {
    let committed = previous.checked_add(1).ok_or(StoreError::RequestConflict)?;
    ReceiptVersions::new(previous, committed).map_err(|_| StoreError::RequestConflict)
}

pub(crate) fn plan<'a>(
    payloads: &[Payload<'a>],
    heads: &[LockedHead],
) -> Result<AdmissionPlan<'a>, StoreError> {
    if heads.len() != payloads.len() {
        return Err(StoreError::RequestConflict);
    }
    let mut changes = Vec::with_capacity(2 * heads.len());
    let mut projections = Vec::with_capacity(heads.len());
    for (index, (payload, (ordinal, previous, parent, parent_previous))) in
        payloads.iter().zip(heads).enumerate()
    {
        let input = &payload.input;
        if *ordinal != index as i64 + 1 {
            return Err(StoreError::RequestConflict);
        }
        let version = next(*previous)?;
        let parent_version = match (input.message.kind, parent.as_deref(), *parent_previous) {
            (InternalInboxKind::UserMessage, Some(owner), Some(rev))
                if owner == input.source && owner != input.agent =>
            {
                Some(next(rev)?)
            }
            (
                InternalInboxKind::SubagentMessage | InternalInboxKind::SubagentResult,
                None,
                None,
            ) => None,
            _ => return Err(StoreError::RequestConflict),
        };
        if let Some(version) = parent_version {
            changes.push(Revision {
                session: input.session,
                agent: input.source,
                parent: None,
                version,
                inbox_changed: false,
                directory_rev: None,
            });
        }
        changes.push(Revision {
            session: input.session,
            agent: input.agent,
            parent: parent_version.map(|_| input.source),
            version,
            inbox_changed: true,
            directory_rev: parent_version.map(|v| v.committed),
        });
        projections.push(version);
    }
    Ok(AdmissionPlan {
        changes,
        projections,
    })
}

impl DeliveryInput<'_> {
    pub(crate) fn receipt(
        &self,
        projection: ReceiptVersions,
        arrival: i64,
        received_at: f64,
        runnable: bool,
    ) -> Result<InternalInboxReceipt, StoreError> {
        if arrival <= 0 || !received_at.is_finite() || received_at < 0.0 {
            return Err(StoreError::RequestConflict);
        }
        Ok(InternalInboxReceipt {
            product_id: self.product.to_owned(),
            admission: MessageAdmission::Delivered(InboxReceipt {
                arrival,
                received_at,
            }),
            wake: runnable.then(|| WakeTarget {
                product_id: self.product.to_owned(),
                session_id: self.session.to_owned(),
                agent_id: self.agent.to_owned(),
            }),
            projection: Some(projection),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::delivery::{AcceptedDelivery, ChildProgress};

    // @proves O-03 IB-03 SV-10
    #[test]
    fn delivery_group_rejects_misaligned_replies_and_never_raises_an_unrelated_parent() {
        let action = AcceptedDelivery::ReturnResult(ChildProgress {
            title: "done".into(),
            body: "result".into(),
            wake: true,
        });
        let message = action.message("reply", "child", None).unwrap();
        let input = |session| DeliveryInput {
            product: "owner",
            session,
            agent: "main",
            source: "child",
            id: "reply",
            kind: action.kind().as_str(),
            message: &message,
        };
        assert!(prepare("owner", [input("one"), input("one")].into_iter()).is_err());
        assert!(prepare("foreign", [input("one")].into_iter()).is_err());
        let payloads = prepare("owner", [input("one"), input("two")].into_iter()).unwrap();
        let mut heads = [(1, 4, None, None), (2, 8, None, None)];
        let valid = plan(&payloads, &heads).unwrap();
        assert_eq!(valid.changes.len(), 2);
        assert_eq!(valid.projections[0].committed, 5);
        assert_eq!(valid.projections[1].committed, 9);
        assert!(plan(&payloads, &heads[..1]).is_err());
        heads.swap(0, 1);
        assert!(plan(&payloads, &heads).is_err());
        heads[0] = (1, 8, Some("foreign".into()), Some(9));
        heads[1] = (2, 4, None, None);
        assert!(plan(&payloads, &heads).is_err());
        heads[0] = (1, i64::MAX, None, None);
        assert!(plan(&payloads, &heads).is_err());
    }
}
