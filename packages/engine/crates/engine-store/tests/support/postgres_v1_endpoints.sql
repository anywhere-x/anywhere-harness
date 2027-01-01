DROP TABLE device_endpoint_connections;
DROP TABLE device_endpoint_bindings;
CREATE TABLE IF NOT EXISTS device_endpoint_bindings (
    endpoint TEXT COLLATE "C" PRIMARY KEY,
    product_id TEXT COLLATE "C" NOT NULL,
    device_id TEXT COLLATE "C" NOT NULL,
    created_at DOUBLE PRECISION NOT NULL,
    UNIQUE (product_id, device_id)
);

CREATE TABLE IF NOT EXISTS device_endpoint_connections (
    endpoint TEXT COLLATE "C" PRIMARY KEY REFERENCES device_endpoint_bindings (endpoint),
    connection_id TEXT COLLATE "C" NOT NULL,
    runtime_instance_id TEXT NOT NULL,
    owner_node_id TEXT NOT NULL,
    rpc_url TEXT NOT NULL,
    rpc_credential TEXT NOT NULL,
    product_auth_version BIGINT NOT NULL CHECK (product_auth_version > 0),
    product_key_version BIGINT NOT NULL CHECK (product_key_version > 0),
    connected_at DOUBLE PRECISION NOT NULL,
    expires_at DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS device_endpoint_connections_expiry
    ON device_endpoint_connections (expires_at, endpoint);
INSERT INTO device_endpoint_bindings (endpoint,product_id,device_id,created_at)
VALUES ('dep_v1','registered','v1-device',0);
-- A v1 database never had the agent name column (added by v2 -> v3).
CREATE INDEX IF NOT EXISTS view_timeline_compaction ON view_timeline (product_id, session_id, seq)
    WHERE kind = 'context.compaction';
ALTER TABLE view_agent DROP COLUMN compaction_archives;
ALTER TABLE view_agent DROP COLUMN model_metrics;
ALTER TABLE view_agent DROP COLUMN agent_name;
UPDATE engine_schema SET version = 1;
