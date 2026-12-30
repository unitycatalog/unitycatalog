package io.unitycatalog.server.utils;

import io.unitycatalog.server.migrate.UniqueKeyMigration;

/**
 * How the server lowercases object names and user emails: with the schema steps' own lower-casing
 * ({@link UniqueKeyMigration#lowercase}), so a stored value and a lookup always agree.
 */
public final class Names {

  private Names() {}

  /** {@code value} lowercased, or null for null. */
  public static String lower(String value) {
    return UniqueKeyMigration.lowercase(value);
  }

  /**
   * A dotted name ({@code catalog.schema.table}) with each part lowercased on its own, as the
   * schema steps lowercased each stored name; see {@link UniqueKeyMigration#lowercaseFullName}. A
   * value without a dot is lowercased as {@link #lower} does.
   */
  public static String lowerFullName(String value) {
    return UniqueKeyMigration.lowercaseFullName(value);
  }
}
