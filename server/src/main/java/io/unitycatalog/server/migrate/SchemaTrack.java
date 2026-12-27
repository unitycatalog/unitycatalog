package io.unitycatalog.server.migrate;

import java.util.List;
import java.util.Locale;
import org.flywaydb.core.api.migration.JavaMigration;

/**
 * A set of schema steps with its own schema history, step and effect-file folders and table prefix.
 * Unity Catalog's track always runs. OpenSharing's runs only where {@code
 * server.opensharing.enabled} is set, so a server that never shares data has none of its tables,
 * and its steps are numbered on their own: sharing can be turned on at any Unity Catalog version.
 */
public enum SchemaTrack {
  UNITY_CATALOG("Unity Catalog", "uc_", "db/migration", "schema-effects", "db/unique-keys"),
  OPENSHARING(
      "OpenSharing",
      "os_",
      "db/migration-opensharing",
      "schema-effects-opensharing",
      "db/unique-keys-opensharing");

  private final String displayName;
  private final String tablePrefix;
  private final String stepsFolder;
  private final String effectsFolder;
  private final String uniqueKeysFolder;

  SchemaTrack(
      String displayName,
      String tablePrefix,
      String stepsFolder,
      String effectsFolder,
      String uniqueKeysFolder) {
    this.displayName = displayName;
    this.tablePrefix = tablePrefix;
    this.stepsFolder = stepsFolder;
    this.effectsFolder = effectsFolder;
    this.uniqueKeysFolder = uniqueKeysFolder;
  }

  /** The tracks a server runs: Unity Catalog's first, then OpenSharing's when it is enabled. */
  public static List<SchemaTrack> enabled(boolean openSharingEnabled) {
    return openSharingEnabled ? List.of(UNITY_CATALOG, OPENSHARING) : List.of(UNITY_CATALOG);
  }

  /** As messages name it: "Unity Catalog" or "OpenSharing". */
  public String displayName() {
    return displayName;
  }

  /** The prefix of the names of the track's tables, its schema history's included. */
  String tablePrefix() {
    return tablePrefix;
  }

  /** The table that records the track's applied steps. */
  String historyTable() {
    return tablePrefix + "schema_history";
  }

  /** The resource folder holding a folder of steps per database. */
  String stepsFolder() {
    return stepsFolder;
  }

  /** The resource folder holding a folder of effect files per database. */
  String effectsFolder() {
    return effectsFolder;
  }

  /**
   * The resource folder holding the side files of the track's SQL steps that add a unique key:
   * {@code V<step>.properties} declares what {@code --fix-duplicates} repairs.
   */
  String uniqueKeysFolder() {
    return uniqueKeysFolder;
  }

  /** Whether a table of this name is part of the track's schema: not its schema history. */
  boolean isSchemaTable(String name) {
    String lower = name.toLowerCase(Locale.ROOT);
    return lower.startsWith(tablePrefix) && !lower.equals(historyTable());
  }

  /** The track's steps written in Java, which need runtime catalog lookups. */
  JavaMigration[] javaMigrations() {
    return this == UNITY_CATALOG
        ? new JavaMigration[] {
          new V25__drop_old_function_data_type_check(),
          new V27__drop_old_function_param_type_name_check(),
          new V33__unique_user_email(),
          new V34__lowercase_and_unique_catalog_names(),
          new V35__lowercase_and_unique_credential_names(),
          new V36__lowercase_and_unique_external_location_names(),
          new V37__lowercase_and_unique_schema_names(),
          new V38__lowercase_and_unique_table_names(),
          new V39__lowercase_and_unique_volume_names(),
          new V40__lowercase_and_unique_function_names(),
          new V41__lowercase_and_unique_registered_model_names()
        }
        : new JavaMigration[] {new V9__opensharing_lowercase_shared_object_names()};
  }

  /**
   * Whether a table of this name is one of any track's: moving Unity Catalog to a schema of its own
   * would take it along.
   */
  static boolean isAnyTracksTable(String name) {
    for (SchemaTrack track : values()) {
      if (track.isSchemaTable(name)) {
        return true;
      }
    }
    return false;
  }

  /** What {@code server.opensharing.enabled} adds to a message about this track, or nothing. */
  String requiredBy() {
    return this == OPENSHARING ? " (server.opensharing.enabled needs it)" : "";
  }
}
