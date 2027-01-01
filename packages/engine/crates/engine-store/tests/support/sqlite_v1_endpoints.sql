DROP TABLE device_endpoint_connections;
DROP TABLE device_endpoint_bindings;
CREATE TABLE device_endpoint_bindings (
    endpoint TEXT PRIMARY KEY NOT NULL,
    product_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    created_at REAL NOT NULL,
    UNIQUE (product_id, device_id)
) STRICT;

CREATE TABLE device_endpoint_connections (
    endpoint TEXT PRIMARY KEY NOT NULL REFERENCES device_endpoint_bindings (endpoint),
    connection_id TEXT NOT NULL,
    runtime_instance_id TEXT NOT NULL,
    owner_node_id TEXT NOT NULL,
    rpc_url TEXT NOT NULL,
    rpc_credential TEXT NOT NULL CHECK (json_valid(rpc_credential)),
    product_auth_version INTEGER NOT NULL CHECK (product_auth_version > 0),
    product_key_version INTEGER NOT NULL CHECK (product_key_version > 0),
    connected_at REAL NOT NULL,
    expires_at REAL NOT NULL
) STRICT;
CREATE INDEX device_endpoint_connections_expiry
    ON device_endpoint_connections (expires_at, endpoint);
INSERT INTO device_endpoint_bindings (endpoint,product_id,device_id,created_at)
VALUES ('dep_v1','registered','v1-device',0);
-- A v1 database never had the agent name column (added by v2 -> v3).
CREATE INDEX view_timeline_compaction ON view_timeline (product_id, session_id, seq)
    WHERE kind = 'context.compaction';
ALTER TABLE view_agent DROP COLUMN compaction_archives;
ALTER TABLE view_agent DROP COLUMN model_metrics;
ALTER TABLE view_agent DROP COLUMN agent_name;
PRAGMA user_version = 1;
