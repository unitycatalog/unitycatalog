package io.unitycatalog.server.service.credential.azure;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ValidationUtils;
import java.net.URI;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Utilities for parsing and validating Azure Data Lake Storage Gen2 ({@code abfs/abfss}) URLs. */
public class ADLSLocationUtils {
  // Single DNS label: 1 to 63 lowercase alphanumeric characters or hyphens, not starting or ending
  // with a hyphen. Allows 1-character test labels (e.g. "c@a.dfs.core.windows.net") while
  // rejecting multi-label subdomains, empty labels, underscores, colons, and percent-escapes.
  private static final Pattern DNS_LABEL_PATTERN =
      Pattern.compile("^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$");

  // Matches Azure Public Cloud ADLS Gen2 DFS hosts, including DNS zone endpoints
  // (<account>.z<nn>.dfs.storage.azure.net), and captures the storage account name in group 1.
  private static final Pattern ALLOWED_DFS_HOST_PATTERN =
      Pattern.compile(
          "^([a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)"
              + "(?:\\.dfs\\.core\\.windows\\.net|\\.z\\d{2}\\.dfs\\.storage\\.azure\\.net)$");

  /**
   * Parsed components of an ADLS ({@code abfs/abfss}) URL.
   *
   * <p>{@code account} and {@code accountName} preserve their original case so client-facing
   * property keys (such as Iceberg {@code adls.sas-token.<host>}) match the caller's URL host. Use
   * {@link #canonicalAccount()} and {@link #canonicalAccountName()} for internal cache keys,
   * configuration lookups, and Azure HTTPS endpoints.
   *
   * @param scheme URI scheme ({@code abfs} or {@code abfss})
   * @param container ADLS filesystem (container) name, or {@code null} if omitted in basic parsing
   * @param account host portion of the authority in original case (e.g. {@code
   *     MyAcct.dfs.core.windows.net})
   * @param accountName storage account name in original case (first DNS label of {@code account})
   * @param path literal hierarchical path within the container, as storage clients read it
   */
  public record ADLSLocationParts(
      String scheme, String container, String account, String accountName, String path) {
    /** Returns the lowercased host for case-insensitive internal caching and Azure endpoints. */
    public String canonicalAccount() {
      return account.toLowerCase(Locale.ROOT);
    }

    /** Returns the lowercased storage account name for case-insensitive configuration lookup. */
    public String canonicalAccountName() {
      return accountName.toLowerCase(Locale.ROOT);
    }
  }

  /**
   * Performs basic parsing of an ADLS {@code abfs://} or {@code abfss://} location without applying
   * the built-in Azure DFS host allowlist.
   *
   * <p>Accepts container-less authorities and non-standard hosts (such as test-mode buckets, custom
   * credential generator plugins, DNS-zone endpoints, Azure Stack, and OneLake) while preserving
   * the original host case for client-facing property keys.
   *
   * @param location the normalized ADLS location to parse
   * @return parsed location parts with original host case preserved
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} if the location is null or has no
   *     authority
   */
  public static ADLSLocationParts parseLocation(NormalizedURL location) {
    ValidationUtils.checkNotNull(location, "Invalid ADLS location: location must not be null.");
    URI locationUri = location.toUri();

    String authority = locationUri.getAuthority();
    if (authority == null || authority.isEmpty()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Invalid ADLS location, missing authority: " + location);
    }
    String[] authorityParts = authority.split("@");
    if (authorityParts.length > 1) {
      return new ADLSLocationParts(
          locationUri.getScheme(),
          authorityParts[0],
          authorityParts[1],
          authorityParts[1].split("\\.")[0],
          locationUri.getPath());
    } else {
      return new ADLSLocationParts(
          locationUri.getScheme(),
          null,
          authorityParts[0],
          authorityParts[0].split("\\.")[0],
          locationUri.getPath());
    }
  }

  /**
   * Parses and strictly validates an ADLS Gen2 {@code abfs://} or {@code abfss://} location for the
   * built-in {@link AzureCredentialGenerator.DatalakeCredentialGenerator}.
   *
   * <p>Enforces that the URL carries a non-empty container and a strictly lowercase ASCII Azure
   * Public Cloud ADLS Gen2 DFS host ({@code <account>.dfs.core.windows.net} or DNS zone endpoint
   * {@code <account>.z<nn>.dfs.storage.azure.net}). Rejects mixed-case or non-ASCII hosts, embedded
   * credentials, ports, extra {@code @} signs, Blob endpoints, sovereign/arbitrary hosts, queries,
   * fragments, and unnormalized/ambiguous path segments.
   *
   * @param location the normalized ADLS location to parse and validate
   * @return validated location parts with lowercased scheme and validated lowercase ASCII host
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} if the location is not a valid
   *     Azure Public Cloud ADLS Gen2 DFS URL
   */
  public static ADLSLocationParts parseDatalakeLocation(NormalizedURL location) {
    ValidationUtils.checkNotNull(location, "Invalid ADLS location: location must not be null.");
    URI locationUri = location.toUri();

    String rawScheme = locationUri.getScheme();
    if (rawScheme == null
        || !("abfs".equalsIgnoreCase(rawScheme) || "abfss".equalsIgnoreCase(rawScheme))) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Invalid ADLS location, scheme must be abfs or abfss: " + location);
    }
    String scheme = rawScheme.toLowerCase(Locale.ROOT);

    // Inspect the raw authority so percent-encoded '@', ':', or '/' cannot bypass validation.
    String rawAuthority = locationUri.getRawAuthority();
    if (rawAuthority == null || rawAuthority.isEmpty()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Invalid ADLS location, missing authority: " + location);
    }
    if (rawAuthority.indexOf(':') >= 0) {
      // Do not echo rawAuthority: a colon may precede an embedded password (user:pass@host).
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Invalid ADLS location: authority must not contain credentials or a port.");
    }
    if (rawAuthority.indexOf('%') >= 0) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Invalid ADLS location: authority must not contain percent-encoded characters.");
    }

    String[] authorityParts = rawAuthority.split("@", -1);
    if (authorityParts.length == 1) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Invalid ADLS location, missing container in authority: " + location);
    }
    if (authorityParts.length != 2) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Invalid ADLS location: authority must contain a single '@' separating container and"
              + " account host.");
    }

    String container = authorityParts[0];
    if (!DNS_LABEL_PATTERN.matcher(container).matches()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Invalid ADLS location, invalid container name: " + location);
    }

    String account = authorityParts[1];
    if (!account.chars().allMatch(c -> c < 128)
        || !account.equals(account.toLowerCase(Locale.ROOT))) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Invalid ADLS location: storage host must use lowercase ASCII.");
    }

    Matcher hostMatcher = ALLOWED_DFS_HOST_PATTERN.matcher(account);
    if (!hostMatcher.matches()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Invalid ADLS location, host must match <account>.dfs.core.windows.net or"
              + " <account>.z<nn>.dfs.storage.azure.net: "
              + account);
    }
    String accountName = hostMatcher.group(1);

    // Reject queries, fragments and opaque URIs; a %2F in the literal path is part of a name.
    location.validateCloudStoragePath();
    String path = locationUri.getPath();
    if (path != null && path.indexOf('\0') >= 0) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Invalid ADLS location, path contains NUL character.");
    }

    return new ADLSLocationParts(scheme, container, account, accountName, path);
  }

  /**
   * Returns whether {@code url} is an {@code abfss://} path on a valid Azure Public Cloud ADLS Gen2
   * DFS host (see {@link #parseDatalakeLocation}). A URL that does not parse returns {@code false}
   * so the parser's error never leaks a stored URL to a caller.
   *
   * @param url a location URL, as given or as stored
   * @return whether {@code url} is a valid {@code abfss://} ADLS Gen2 DFS path
   */
  public static boolean isAbfssDatalakePath(String url) {
    if (url == null) {
      return false;
    }
    try {
      ADLSLocationParts parts = parseDatalakeLocation(NormalizedURL.from(url));
      return "abfss".equals(parts.scheme());
    } catch (BaseException | IllegalArgumentException e) {
      return false;
    }
  }
}
