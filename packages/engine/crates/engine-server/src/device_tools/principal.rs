use anywhere_engine_store::store::ConfigProvenance;

/// The durable source attribution for the active configuration (not the latest credentials).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DevicePrincipal {
    pub(crate) product_id: String,
    pub(crate) product_auth_version: i64,
    pub(crate) product_key_version: i64,
}

impl From<ConfigProvenance> for DevicePrincipal {
    fn from(source: ConfigProvenance) -> Self {
        Self {
            product_id: source.product_id,
            product_auth_version: source.product_auth_version,
            product_key_version: source.product_key_version,
        }
    }
}
