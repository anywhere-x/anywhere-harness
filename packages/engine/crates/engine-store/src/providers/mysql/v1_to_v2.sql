ALTER TABLE device_endpoint_connections MODIFY product_auth_version BIGINT NULL,
    MODIFY product_key_version BIGINT NULL;
SET @endpoint_ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='device_endpoint_bindings' AND column_name='binding_kind'), 'SELECT 1',
    'ALTER TABLE device_endpoint_bindings MODIFY product_id VARCHAR(190) NULL,
    ADD COLUMN binding_kind VARCHAR(8) NOT NULL DEFAULT ''product'',
    ADD COLUMN reconnect_digest CHAR(64) UNIQUE, ADD CHECK ((binding_kind = ''product'' AND product_id IS NOT NULL AND reconnect_digest IS NULL) OR (binding_kind = ''device'' AND product_id IS NULL AND reconnect_digest IS NOT NULL AND length(reconnect_digest) = 64))');
PREPARE endpoint_upgrade FROM @endpoint_ddl;
EXECUTE endpoint_upgrade;
DEALLOCATE PREPARE endpoint_upgrade;
