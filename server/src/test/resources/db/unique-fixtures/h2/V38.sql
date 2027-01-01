INSERT INTO uc_catalogs (id, name) VALUES
  ('00000001-0000-0000-0000-000000000000', 'Main'),
  ('00000002-0000-0000-0000-000000000000', 'main'),
  ('00000003-0000-0000-0000-000000000000', 'Other');

INSERT INTO uc_credentials (id, name, purpose, created_at, credential_type, credential) VALUES
  ('00000011-0000-0000-0000-000000000000', 'Cred', 0, '2026-01-01 00:00:00', 'AWS_IAM_ROLE', '{}'),
  ('00000012-0000-0000-0000-000000000000', 'cred', 0, '2026-01-01 00:00:00', 'AWS_IAM_ROLE', '{}');

INSERT INTO uc_external_locations (id, name, url, credential_id) VALUES
  ('00000021-0000-0000-0000-000000000000', 'Loc', 's3://bucket/a', '00000011-0000-0000-0000-000000000000'),
  ('00000022-0000-0000-0000-000000000000', 'loc', 's3://bucket/b', '00000011-0000-0000-0000-000000000000'),
  ('00000023-0000-0000-0000-000000000000', 'Other_loc', 's3://bucket/c', '00000011-0000-0000-0000-000000000000');

-- Sales and sales share a catalog; the third Sales is in another catalog, so it is no duplicate.
INSERT INTO uc_schemas (id, name, catalog_id) VALUES
  ('00000031-0000-0000-0000-000000000000', 'Sales', '00000001-0000-0000-0000-000000000000'),
  ('00000032-0000-0000-0000-000000000000', 'sales', '00000001-0000-0000-0000-000000000000'),
  ('00000033-0000-0000-0000-000000000000', 'Sales', '00000002-0000-0000-0000-000000000000');

-- A table and a view share one name list; the third Orders is in another schema.
INSERT INTO uc_tables (id, name, schema_id, type) VALUES
  ('00000041-0000-0000-0000-000000000000', 'Orders', '00000031-0000-0000-0000-000000000000', 'MANAGED'),
  ('00000042-0000-0000-0000-000000000000', 'orders', '00000031-0000-0000-0000-000000000000', 'VIEW'),
  ('00000043-0000-0000-0000-000000000000', 'Orders', '00000033-0000-0000-0000-000000000000', 'MANAGED');

INSERT INTO uc_volumes (id, name, schema_id) VALUES
  ('00000051-0000-0000-0000-000000000000', 'Vol', '00000031-0000-0000-0000-000000000000'),
  ('00000052-0000-0000-0000-000000000000', 'vol', '00000031-0000-0000-0000-000000000000'),
  ('00000053-0000-0000-0000-000000000000', 'Vol', '00000033-0000-0000-0000-000000000000');

-- Functions and models are unique separately: Shared and shared collide with nothing.
INSERT INTO uc_functions (id, name, schema_id) VALUES
  ('00000061-0000-0000-0000-000000000000', 'Calc', '00000031-0000-0000-0000-000000000000'),
  ('00000062-0000-0000-0000-000000000000', 'calc', '00000031-0000-0000-0000-000000000000'),
  ('00000063-0000-0000-0000-000000000000', 'Shared', '00000031-0000-0000-0000-000000000000');

INSERT INTO uc_registered_models (id, name, schema_id) VALUES
  ('00000071-0000-0000-0000-000000000000', 'Model', '00000031-0000-0000-0000-000000000000'),
  ('00000072-0000-0000-0000-000000000000', 'model', '00000031-0000-0000-0000-000000000000'),
  ('00000073-0000-0000-0000-000000000000', 'shared', '00000031-0000-0000-0000-000000000000');

-- Lower-cased without a key.
INSERT INTO uc_dependencies (id, dependent_id, dependency_catalog, dependency_schema, dependency_name, dependency_type, dependent_type) VALUES
  ('00000081-0000-0000-0000-000000000000', '00000042-0000-0000-0000-000000000000', 'Main', 'Sales', 'Orders', 'TABLE', 'TABLE');

-- Staging tables may share a name on purpose.
INSERT INTO uc_staging_tables (id, name, schema_id, staging_location, num_cleanup_retries, purge_state, stage_committed, accessed_at, created_at) VALUES
  ('00000091-0000-0000-0000-000000000000', 'Orders', '00000031-0000-0000-0000-000000000000', 's3://bucket/s1', 0, 0, false, '2026-01-01 00:00:00', '2026-01-01 00:00:00'),
  ('00000092-0000-0000-0000-000000000000', 'orders', '00000031-0000-0000-0000-000000000000', 's3://bucket/s2', 0, 0, false, '2026-01-01 00:00:00', '2026-01-01 00:00:00');
