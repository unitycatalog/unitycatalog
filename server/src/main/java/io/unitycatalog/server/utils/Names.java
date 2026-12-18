package io.unitycatalog.server.utils;

import java.util.Locale;

/**
 * How the server lowercases object names and user emails. It must match {@code
 * UniqueKeyMigration.lowercase}, which the schema steps use, so both files are frozen by {@code
 * dev/check-migration-steps.sh}. Locale.ROOT keeps a Turkish default locale from turning {@code I}
 * into a dotless {@code ı}; it lowercases non-ASCII letters too ({@code JOSÉ} to {@code josé}).
 */
public final class Names {

  private Names() {}

  /** {@code value} lowercased, or null for null. */
  public static String lower(String value) {
    return value == null ? null : value.toLowerCase(Locale.ROOT);
  }
}
