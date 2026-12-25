use anywhere_engine_store::store::device_endpoint::{DeviceEndpointStore, EndpointAccess, EndpointAdmission, EndpointError, IndependentAdmission};

/// Exercise both lost registration receipts and explicit reconnection against real providers.
pub async fn verify<S: DeviceEndpointStore>(a: &S, b: &S, request: impl Fn(u32) -> EndpointAdmission) {
    let product = request(1);
    let access = EndpointAccess::Dispatch {
        auth_version: product.product_auth_version, key_version: product.product_key_version,
    };
    let register = |seq, key, endpoint| {
        let template = request(seq);
        IndependentAdmission {
            proposed_endpoint: template.proposed_endpoint, existing_endpoint: endpoint,
            reconnect_digest: [key; 32], connection_id: template.connection_id,
            device_id: template.device_id, runtime_instance_id: template.runtime_instance_id,
            owner_node_id: template.owner_node_id, rpc_url: template.rpc_url, rpc_credential: template.rpc_credential,
        }
    };
    let first = a.endpoint_admit_independent(register(1, 7, None)).await.unwrap();
    let retry = b.endpoint_admit_independent(register(2, 7, None)).await.unwrap();
    assert_eq!(first.endpoint, retry.endpoint);
    assert_ne!(first.connection_id, retry.connection_id);
    let endpoint = first.endpoint;
    assert!(matches!(a.endpoint_admit_independent(register(3, 8, Some(endpoint.clone()))).await, Err(EndpointError::BindingRejected)));
    let current = a.endpoint_lookup(&endpoint, &product.product_id, access).await.unwrap().unwrap();
    assert_eq!(current.connection_id, retry.connection_id);
    assert!(current.product_id.is_none());
    assert!(b.endpoint_current(&endpoint, &product.product_id).await.unwrap().is_none());
    assert!(b.endpoint_renew(&endpoint, &retry.connection_id).await.unwrap());
    a.endpoint_release(&endpoint, &retry.connection_id).await.unwrap();
    let resumed = a.endpoint_admit_independent(register(4, 7, Some(endpoint.clone()))).await.unwrap();
    assert_eq!(resumed.endpoint, endpoint);
    assert!(!b.endpoint_renew(&endpoint, &retry.connection_id).await.unwrap());
    assert!(b.endpoint_lookup(&endpoint, "unregistered", access).await.unwrap().is_none());
}
