-- uc_tables.view_definition is stored as text instead of large objects (see docs/server/upgrades.md).
ALTER TABLE uc_tables ALTER COLUMN view_definition TYPE text USING convert_from(lo_get(view_definition), 'UTF8');
