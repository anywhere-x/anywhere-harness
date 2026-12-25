ALTER TABLE device_endpoint_connections RENAME TO old_endpoint_connections;
ALTER TABLE device_endpoint_bindings RENAME TO old_endpoint_bindings;
DROP INDEX device_endpoint_connections_expiry;
CREATE TABLE device_endpoint_bindings (
    endpoint TEXT PRIMARY KEY NOT NULL,
    product_id TEXT,
    binding_kind TEXT NOT NULL DEFAULT 'product',
    reconnect_digest TEXT UNIQUE,
    device_id TEXT NOT NULL,
    created_at REAL NOT NULL,
    CHECK ((binding_kind = 'product' AND product_id IS NOT NULL AND reconnect_digest IS NULL) OR (binding_kind = 'device' AND product_id IS NULL AND reconnect_digest IS NOT NULL AND length(reconnect_digest) = 64)),
    UNIQUE (product_id, device_id)
) STRICT;

CREATE TABLE device_endpoint_connections (
    endpoint TEXT PRIMARY KEY NOT NULL REFERENCES device_endpoint_bindings (endpoint),
    connection_id TEXT NOT NULL,
    runtime_instance_id TEXT NOT NULL,
    owner_node_id TEXT NOT NULL,
    rpc_url TEXT NOT NULL,
    rpc_credential TEXT NOT NULL CHECK (json_valid(rpc_credential)),
    product_auth_version INTEGER CHECK (product_auth_version > 0),
    product_key_version INTEGER CHECK (product_key_version > 0),
    connected_at REAL NOT NULL,
    expires_at REAL NOT NULL
) STRICT;
CREATE INDEX device_endpoint_connections_expiry
    ON device_endpoint_connections (expires_at, endpoint);
INSERT INTO device_endpoint_bindings (endpoint, product_id, device_id, created_at)
 SELECT endpoint, product_id, device_id, created_at FROM old_endpoint_bindings;
INSERT INTO device_endpoint_connections SELECT * FROM old_endpoint_connections;
DROP TABLE old_endpoint_connections;
DROP TABLE old_endpoint_bindings;
