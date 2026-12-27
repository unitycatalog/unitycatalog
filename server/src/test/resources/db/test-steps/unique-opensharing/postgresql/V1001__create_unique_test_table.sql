CREATE TABLE os_unique_test (
  id UUID NOT NULL PRIMARY KEY,
  parent_id UUID,
  name VARCHAR(255),
  tag VARCHAR(255)
);
