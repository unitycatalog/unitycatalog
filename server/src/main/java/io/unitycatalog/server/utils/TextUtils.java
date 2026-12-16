package io.unitycatalog.server.utils;

/** Utilities for text lengths used by the server's character limits. */
public final class TextUtils {
  private TextUtils() {}

  /**
   * Returns the number of UTF-16 code units in {@code value}, as counted by {@link String#length}.
   */
  public static int utf16CodeUnitCount(String value) {
    return value.length();
  }
}
