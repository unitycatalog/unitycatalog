CREATE TABLE uc_unique_test_new (
  id BINARY(16) NOT NULL PRIMARY KEY,
  name VARCHAR(255),
  CONSTRAINT uc_unique_test_new_name_key UNIQUE (name)
);
