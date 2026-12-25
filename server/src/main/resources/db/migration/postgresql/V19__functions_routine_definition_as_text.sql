-- uc_functions.routine_definition is stored as text instead of large objects (see docs/server/upgrades.md).
ALTER TABLE uc_functions ALTER COLUMN routine_definition TYPE text USING convert_from(lo_get(routine_definition), 'UTF8');
