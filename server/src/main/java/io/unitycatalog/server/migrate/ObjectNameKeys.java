package io.unitycatalog.server.migrate;

import io.unitycatalog.server.migrate.UniqueKeyMigration.Key;
import java.util.List;

/**
 * The unique keys of the object-name lists: the name is lower-cased and unique in its scope, and
 * {@code --fix-duplicates} renames the name column and shows the full name to identify the row.
 */
final class ObjectNameKeys {

  private ObjectNameKeys() {}

  static Key catalogs() {
    return key(
        "uc_catalogs",
        List.of("name"),
        "SELECT 'catalog' AS label, name, created_at FROM uc_catalogs WHERE id = ?");
  }

  static Key credentials() {
    return key(
        "uc_credentials",
        List.of("name"),
        "SELECT 'storage credential' AS label, name, created_at FROM uc_credentials WHERE id = ?");
  }

  static Key externalLocations() {
    return key(
        "uc_external_locations",
        List.of("name"),
        "SELECT 'external location' AS label, name, url, created_at"
            + " FROM uc_external_locations WHERE id = ?");
  }

  static Key schemas() {
    return key(
        "uc_schemas",
        List.of("catalog_id", "name"),
        "SELECT 'schema' AS label, CONCAT(c.name, '.', s.name) AS full_name, s.created_at"
            + " FROM uc_schemas s JOIN uc_catalogs c ON c.id = s.catalog_id WHERE s.id = ?");
  }

  /** Tables and views share one key: a view is a row of {@code uc_tables}. */
  static Key tables() {
    return schemaChild("table or view", "uc_tables");
  }

  static Key volumes() {
    return schemaChild("volume", "uc_volumes");
  }

  /** Functions and registered models are unique separately, so they may share a name. */
  static Key functions() {
    return schemaChild("function", "uc_functions");
  }

  static Key registeredModels() {
    return schemaChild("registered model", "uc_registered_models");
  }

  private static Key schemaChild(String label, String table) {
    return key(
        table,
        List.of("schema_id", "name"),
        "SELECT '%s' AS label, CONCAT(c.name, '.', s.name, '.', t.name) AS full_name,"
                .formatted(label)
            + " t.created_at FROM %s t JOIN uc_schemas s ON s.id = t.schema_id".formatted(table)
            + " JOIN uc_catalogs c ON c.id = s.catalog_id WHERE t.id = ?");
  }

  private static Key key(String table, List<String> columns, String describe) {
    return new Key(table, columns, List.of("name"), "name", "object-name", describe);
  }
}
