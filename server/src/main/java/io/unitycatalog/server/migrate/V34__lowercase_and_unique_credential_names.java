package io.unitycatalog.server.migrate;

/**
 * Lower-cases the names of storage credentials and makes them unique per metastore. A function and
 * a registered model of one schema may share a name: each is unique among its own kind. The old
 * plain indexes on the name columns stay. One key per step: a step that stopped partway on a
 * database without transactional DDL (H2, MySQL) is then one the rerun can finish.
 */
public final class V34__lowercase_and_unique_credential_names extends UniqueKeyMigration {
  public V34__lowercase_and_unique_credential_names() {
    super(ObjectNameKeys.credentials());
  }
}
