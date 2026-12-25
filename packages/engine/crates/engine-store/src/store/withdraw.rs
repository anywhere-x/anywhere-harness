use std::future::Future;

use super::{
    ProductSource, ReceiptVersions, StoreError, admission::VerifiedProduct, valid_identifier,
};

pub trait WithdrawStore: Send + Sync {
    /// Resolve the authorized main agent and remove a still-pending product
    /// input in the session write transaction. Read-in uses the same lock.
    /// Match the original request ID and any expected arrival of pending external product inputs.
    /// Success advances observation without writing a fact.
    fn withdraw_pending_input(
        &self,
        _request: WithdrawPendingInput<'_>,
    ) -> impl Future<Output = Result<WithdrawPendingOutcome, StoreError>> + Send {
        async { Err(StoreError::UnsupportedDatabase) }
    }
}

#[derive(Clone, Copy)]
pub struct WithdrawPendingInput<'a> {
    pub product: ProductSource<'a>,
    pub session_id: &'a str,
    /// The input's original submission ID, distinct from its Store source key.
    pub input_request_id: &'a str,
    /// The observed inbox arrival when withdrawing a specific input.
    pub expected_arrival: Option<i64>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum WithdrawPendingOutcome {
    Withdrawn {
        agent_id: String,
        versions: ReceiptVersions,
    },
    NotFound,
}

pub(crate) struct PendingWithdrawRequest {
    pub(crate) product: VerifiedProduct,
    pub(crate) session_id: String,
    pub(crate) request_id: String,
    pub(crate) expected_arrival: Option<i64>,
}

impl TryFrom<WithdrawPendingInput<'_>> for PendingWithdrawRequest {
    type Error = StoreError;

    fn try_from(request: WithdrawPendingInput<'_>) -> Result<Self, StoreError> {
        let product = request.product;
        if !valid_identifier(request.session_id)
            || request.session_id.trim().is_empty()
            || request.input_request_id.trim().is_empty()
            || request.input_request_id.contains('\0')
            || request
                .expected_arrival
                .is_some_and(|arrival| !(1..=(1_i64 << 53) - 1).contains(&arrival))
            || !valid_identifier(product.product_id)
            || product.product_auth_version <= 0
            || product.product_key_version <= 0
            || !product.expires_at.is_finite()
        {
            return Err(StoreError::InvalidIdentity);
        }
        Ok(Self {
            product: VerifiedProduct {
                id: product.product_id.to_owned(),
                auth_version: product.product_auth_version,
                key_version: product.product_key_version,
                expires_at: product.expires_at,
            },
            session_id: request.session_id.to_owned(),
            request_id: request.input_request_id.to_owned(),
            expected_arrival: request.expected_arrival,
        })
    }
}
