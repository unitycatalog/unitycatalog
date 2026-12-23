CREATE TABLE uc_unique_case (
  id UUID NOT NULL PRIMARY KEY,
  parent_id UUID,
  name VARCHAR(255),
  tag VARCHAR(255),
  label VARCHAR(255),
  CONSTRAINT uc_unique_case_parent_id_name_key UNIQUE (parent_id, name)
);
