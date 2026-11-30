-- uc_columns.type_text is stored as text instead of large objects (see docs/server/upgrades.md).
ALTER TABLE uc_columns ALTER COLUMN type_text TYPE text USING convert_from(lo_get(type_text), 'UTF8');
