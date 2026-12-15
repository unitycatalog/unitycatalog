package io.unitycatalog.server.utils;

import java.util.Locale;

/**
 * The single place where object names and user emails are lowercased, as Databricks Unity Catalog
 * does. Locale.ROOT keeps a Turkish default locale from turning {@code I} into a dotless {@code ı};
 * it lowercases non-ASCII letters too ({@code JOSÉ} to {@code josé}).
 */
public final class Names {

  private Names() {}

  /** {@code value} lowercased, or null for null. */
  public static String lower(String value) {
    return value == null ? null : value.toLowerCase(Locale.ROOT);
  }
}
