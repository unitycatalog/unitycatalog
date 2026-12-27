CREATE TABLE uc_unique_case (
  id BINARY(16) NOT NULL PRIMARY KEY,
  parent_id BINARY(16),
  name VARCHAR(255),
  tag VARCHAR(255),
  label VARCHAR(255),
  CONSTRAINT uc_unique_case_parent_id_name_key UNIQUE (parent_id, name)
);
