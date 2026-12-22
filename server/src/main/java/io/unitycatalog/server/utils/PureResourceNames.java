package io.unitycatalog.server.utils;

import java.util.Optional;

/**
 * Parses Pure Resource Names ({@code prn:}) used by some S3-compatible storage.
 *
 * <p>A well-formed PRN has six colon-separated parts: {@code
 * prn:<partition>:<service>:<array>:<account>:<resource>}. Partition, array, and account must not
 * contain IAM policy wildcard or variable characters ({@code *}, {@code ?}, {@code $}), so PRN
 * session policy resources stay as tightly scoped as {@code arn:} policies. For example, {@code
 * prn::iam:array-id/local:obj-account-id/1:role/vend} yields the S3 prefix {@code
 * prn::s3:array-id/local:obj-account-id/1:}.
 */
public final class PureResourceNames {
  private PureResourceNames() {}

  /**
   * Derives the S3 resource prefix for a Pure Resource Name ({@code prn:}) role, or empty if {@code
   * roleArn} is not a well-formed 6-part PRN with non-empty service and resource and without
   * wildcard or variable characters in partition, array, or account.
   *
   * @param roleArn the role identifier to inspect
   * @return the PRN S3 resource prefix ending with {@code :}, or empty if {@code roleArn} is not a
   *     well-formed PRN
   */
  public static Optional<String> s3ResourcePrefix(String roleArn) {
    if (roleArn == null || !roleArn.startsWith("prn:")) {
      return Optional.empty();
    }
    String[] parts = roleArn.split(":", 6);
    if (parts.length < 6
        || parts[2].isEmpty()
        || parts[5].isEmpty()
        || hasPolicyWildcard(parts[1] + parts[3] + parts[4])) {
      return Optional.empty();
    }
    return Optional.of(String.format("prn:%s:s3:%s:%s:", parts[1], parts[3], parts[4]));
  }

  private static boolean hasPolicyWildcard(String value) {
    return value.chars().anyMatch(c -> c == '*' || c == '?' || c == '$');
  }
}
