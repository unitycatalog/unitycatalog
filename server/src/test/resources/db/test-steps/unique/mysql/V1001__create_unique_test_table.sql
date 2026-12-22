CREATE TABLE uc_unique_test (
  id BINARY(16) NOT NULL PRIMARY KEY,
  parent_id BINARY(16),
  name VARCHAR(255),
  tag VARCHAR(255),
  label VARCHAR(255)
);
