package io.unitycatalog.server.utils;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Locale;
import java.util.regex.Pattern;

public class ValidationUtils {
  // Same blocklist as Databricks: period, space, forward slash, and ASCII control characters
  private static final Pattern INVALID_CHARACTERS = Pattern.compile("[. /\\x00-\\x1F\\x7F]");
  private static final Integer MAX_NAME_LENGTH = 255;
  // A user's email is whatever the IdP sends (the bootstrap admin's is the plain "admin"), so the
  // only rule is that it can be compared: no whitespace or control characters.
  private static final Pattern VALID_EMAIL =
      Pattern.compile("[^\\s\\p{Cntrl}]+", Pattern.UNICODE_CHARACTER_CLASS);

  public static void validateSqlObjectName(String name) {
    if (name == null || name.isEmpty()) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Name cannot be empty");
    }
    if (name.length() > MAX_NAME_LENGTH) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Name cannot be longer than " + MAX_NAME_LENGTH + " characters");
    }
    // A lone UTF-16 surrogate cannot be URL-encoded, so the object could never be read again.
    if (!StandardCharsets.UTF_8.newEncoder().canEncode(name)) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Invalid name: a name must be valid Unicode");
    }
    if (INVALID_CHARACTERS.matcher(name).find()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          String.format(
              "Invalid name '%s': a name cannot contain a period, space, forward slash (/) or"
                  + " control characters",
              name));
    }
  }

  /** Checks a user's email as {@code --fix-duplicates} accepts a new one: the column is 255. */
  public static void validateEmail(String email) {
    if (email == null || email.isEmpty()) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Email cannot be empty");
    }
    validateEmailLength(email);
    if (!VALID_EMAIL.matcher(email).matches()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Email cannot contain whitespace or control characters");
    }
  }

  /** Checks that a stored (lower-cased) email fits its column, which is 255 characters. */
  public static void validateEmailLength(String email) {
    if (email != null && email.length() > MAX_NAME_LENGTH) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Email cannot be longer than " + MAX_NAME_LENGTH + " characters");
    }
  }

  /**
   * Checks that the specified condition is true. If not, throws a BaseException with
   * INVALID_ARGUMENT error code and the specified message.
   *
   * <p>This method is similar to Guava's Preconditions.checkArgument but throws BaseException
   * instead of IllegalArgumentException.
   *
   * @param condition the condition to check
   * @param message the exception message to use if the check fails
   * @throws BaseException with INVALID_ARGUMENT if condition is false
   */
  public static void checkArgument(boolean condition, String message) {
    if (!condition) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, message);
    }
  }

  /**
   * Checks that the specified condition is true. If not, throws a BaseException with
   * INVALID_ARGUMENT error code and a formatted message.
   *
   * @param condition the condition to check
   * @param messageTemplate the template for the exception message with %s placeholders
   * @param messageArgs the arguments to be substituted into the message template
   * @throws BaseException with INVALID_ARGUMENT if condition is false
   */
  public static void checkArgument(
      boolean condition, String messageTemplate, Object... messageArgs) {
    if (!condition) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, String.format(messageTemplate, messageArgs));
    }
  }

  /**
   * Checks that {@code value} is exactly {@code http[s]://host[:port]}, with a port from 1 to 65535
   * if any, and without a path, user info, a query or a fragment, such as a storage service
   * endpoint, and returns it with its scheme and host in lowercase, so that equal endpoints are
   * stored alike.
   *
   * @param value the URL to check
   * @param fieldName the request field holding {@code value}, named in the error message
   * @return {@code value} with its scheme and host in lowercase
   * @throws BaseException with INVALID_ARGUMENT if {@code value} is not an http(s) URL
   */
  public static String normalizeHttpUrl(String value, String fieldName) {
    checkArgument(value != null && !value.isEmpty(), "%s is required.", fieldName);
    URI uri;
    try {
      uri = new URI(value);
    } catch (URISyntaxException e) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid " + fieldName + ": not a URL.");
    }
    // Endpoints are returned to everyone who can read the credential, so they must not carry
    // anything secret. The messages leave the value out, since a rejected one may.
    checkArgument(
        uri.getRawUserInfo() == null && uri.getRawQuery() == null && uri.getRawFragment() == null,
        "Invalid %s: must not contain user info, a query or a fragment.",
        fieldName);
    checkArgument(
        ("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
            && uri.getHost() != null
            // No port is -1; java.net.URI accepts any number.
            && (uri.getPort() == -1 || (uri.getPort() >= 1 && uri.getPort() <= 65535)),
        "Invalid %s: must be an http or https URL with a host (a host name holds only letters,"
            + " digits, '-' and '.') and, if any, a port from 1 to 65535.",
        fieldName);
    // Only the S3 and STS protocols are spoken to the host, at its root, as every engine reaches
    // it: a path, even a lone "/", or an empty port would be joined differently by different
    // clients.
    checkArgument(
        (uri.getRawPath() == null || uri.getRawPath().isEmpty())
            && !uri.getRawAuthority().endsWith(":"),
        "Invalid %s: must be http[s]://host[:port], without a path.",
        fieldName);
    // Without user info, the authority is the host and the port.
    return uri.getScheme().toLowerCase(Locale.ROOT)
        + "://"
        + uri.getRawAuthority().toLowerCase(Locale.ROOT);
  }

  /**
   * Checks that {@code value} is non-null. If null, throws a BaseException with INVALID_ARGUMENT
   * error code and the specified message. Returns the (non-null) value, mirroring Guava's {@code
   * Preconditions.checkNotNull}, so callers can write {@code Foo f = checkNotNull(...)} with the
   * null-check inline.
   *
   * @param value the value to check
   * @param message the exception message to use if {@code value} is null
   * @return {@code value}, guaranteed non-null
   * @throws BaseException with INVALID_ARGUMENT if {@code value} is null
   */
  public static <T> T checkNotNull(T value, String message) {
    if (value == null) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, message);
    }
    return value;
  }

  /**
   * Checks that {@code value} is neither null nor empty. Otherwise, throws a BaseException with
   * INVALID_ARGUMENT error code and the specified message.
   *
   * @return {@code value}, guaranteed non-null and non-empty
   */
  public static String checkNotEmpty(String value, String message) {
    checkArgument(value != null && !value.isEmpty(), message);
    return value;
  }

  /**
   * Splits a dotted full name into exactly {@code expectedParts} non-empty parts. Throws {@code
   * INVALID_ARGUMENT} with {@code errorMessage} otherwise, including when any part is empty (such
   * as {@code a..b} or a trailing dot).
   */
  public static String[] splitFullName(String fullName, int expectedParts, String errorMessage) {
    String[] parts = fullName.split("\\.", -1);
    if (parts.length != expectedParts || Arrays.stream(parts).anyMatch(String::isEmpty)) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, errorMessage);
    }
    return parts;
  }

  /**
   * Returns whether an update renames the object: {@code requested} is set and differs from {@code
   * current}. A rename to the current name changes nothing, as for tables, so it is not checked for
   * a conflict with an existing object.
   */
  public static boolean isRename(String current, String requested) {
    return requested != null && !requested.equals(current);
  }
}
