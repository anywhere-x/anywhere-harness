DROP TABLE device_endpoint_connections;
DROP TABLE device_endpoint_bindings;
CREATE TABLE IF NOT EXISTS device_endpoint_bindings (
    endpoint VARBINARY(132) NOT NULL PRIMARY KEY,
    product_id VARCHAR(190) NOT NULL,
    device_id VARCHAR(512) NOT NULL,
    created_at DOUBLE NOT NULL,
    -- Full product and device IDs fit in 2808 bytes with utf8mb4.
    UNIQUE KEY device_endpoint_owner (product_id, device_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS device_endpoint_connections (
    endpoint VARBINARY(132) NOT NULL PRIMARY KEY,
    connection_id VARBINARY(132) NOT NULL,
    runtime_instance_id VARCHAR(512) COLLATE utf8mb4_0900_ai_ci NOT NULL,
    owner_node_id VARCHAR(190) COLLATE utf8mb4_0900_ai_ci NOT NULL,
    rpc_url TEXT COLLATE utf8mb4_0900_ai_ci NOT NULL,
    rpc_credential JSON NOT NULL,
    product_auth_version BIGINT NOT NULL CHECK (product_auth_version > 0),
    product_key_version BIGINT NOT NULL CHECK (product_key_version > 0),
    connected_at DOUBLE NOT NULL,
    expires_at DOUBLE NOT NULL,
    FOREIGN KEY (endpoint) REFERENCES device_endpoint_bindings (endpoint),
    KEY device_endpoint_connections_expiry (expires_at, endpoint)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
INSERT INTO device_endpoint_bindings (endpoint,product_id,device_id,created_at)
VALUES ('dep_v1','registered','v1-device',0);
-- A v1 database never had the agent name column (added by v2 -> v3).
CREATE INDEX view_timeline_compaction ON view_timeline (product_id, session_id, kind, seq);
ALTER TABLE view_agent DROP COLUMN compaction_archives;
ALTER TABLE view_agent DROP COLUMN model_metrics;
ALTER TABLE view_agent DROP COLUMN agent_name;
UPDATE engine_schema SET version = 1;
