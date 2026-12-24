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
}
