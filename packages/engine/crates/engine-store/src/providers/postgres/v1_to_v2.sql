ALTER TABLE device_endpoint_bindings ALTER COLUMN product_id DROP NOT NULL,
    ADD COLUMN binding_kind TEXT NOT NULL DEFAULT 'product',
    ADD COLUMN reconnect_digest TEXT UNIQUE,
    ADD CHECK ((binding_kind = 'product' AND product_id IS NOT NULL AND reconnect_digest IS NULL) OR (binding_kind = 'device' AND product_id IS NULL AND reconnect_digest IS NOT NULL AND length(reconnect_digest) = 64));
ALTER TABLE device_endpoint_connections ALTER COLUMN product_auth_version DROP NOT NULL,
    ALTER COLUMN product_key_version DROP NOT NULL;
