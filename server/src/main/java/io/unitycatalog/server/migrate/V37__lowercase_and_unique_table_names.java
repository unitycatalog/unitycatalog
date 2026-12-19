package io.unitycatalog.server.migrate;

/**
 * Lower-cases the names of tables and views together and makes them unique per schema, and
 * lower-cases the names that a view's dependencies and a staging table record, which need no key. A
 * function and a registered model of one schema may share a name: each is unique among its own
 * kind. The old plain indexes on the name columns stay. One key per step: a step that stopped
 * partway on a database without transactional DDL (H2, MySQL) is then one the rerun can finish. The
 * unique key comes last: its committed ALTER is what makes the rerun treat the step as done, so
 * every lower-casing has to come before it.
 */
public final class V37__lowercase_and_unique_table_names extends UniqueKeyMigration {
  public V37__lowercase_and_unique_table_names() {
    super(
        Key.lowercaseOnly(
            "uc_dependencies", "dependency_catalog", "dependency_schema", "dependency_name"),
        Key.lowercaseOnly("uc_staging_tables", "name"),
        ObjectNameKeys.tables());
  }
}
