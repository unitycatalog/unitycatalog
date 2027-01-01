package io.unitycatalog.server.utils;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Paths;
import java.util.regex.Pattern;
import lombok.EqualsAndHashCode;

/**
 * A type-safe wrapper for normalized URLs that ensures consistent URL formatting across the Unity
 * Catalog system.
 *
 * <p>This class provides automatic normalization of URLs at construction time, guaranteeing that:
 *
 * <ul>
 *   <li>Local file paths are converted to proper file:/// URIs
 *   <li>Local file URIs whose escapes would change the path they name are rejected
 *   <li>Cloud storage URLs (s3://, gs://, abfs://) have consistent formatting
 *   <li>Trailing slashes are removed
 *   <li>Multiple consecutive slashes are collapsed
 * </ul>
 *
 * <p>By using this class instead of plain strings, the type system helps prevent bugs from
 * comparing unnormalized URLs that should be considered equal. For example, "s3://bucket/path/" and
 * "s3://bucket/path" represent the same location and will be normalized to the same form.
 *
 * <p>Usage example:
 *
 * <pre>
 * NormalizedURL url1 = NormalizedURL.from("s3://bucket/path/");
 * NormalizedURL url2 = NormalizedURL.from("s3://bucket/path");
 * assert url1.equals(url2); // true - both normalized to "s3://bucket/path"
 * </pre>
 *
 * <p>This class is immutable and thread-safe.
 *
 * @see UriScheme for supported URI schemes
 */
@EqualsAndHashCode
public final class NormalizedURL {
  // The characters of an S3 bucket name: letters, digits, '.', '_' and '-', starting with a letter
  // or
  // digit. Wider than the AWS rules, so names other S3-compatible storage allows keep working.
  private static final Pattern S3_BUCKET = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]*");

  private final String url;

  /**
   * Creates a normalized URL from the given input path or URI.
   *
   * @param url the input path or URI to normalize
   */
  private NormalizedURL(String url) {
    this.url = normalize(url);
  }

  /**
   * Creates a normalized URL from the given input path or URI. Returns null if the input is null.
   *
   * @param url the input path or URI to normalize
   */
  public static NormalizedURL from(String url) {
    if (url == null) {
      return null;
    } else {
      return new NormalizedURL(url);
    }
  }

  /**
   * Creates a normalized URL from the given URI. Returns null if the input is null. Convenience
   * overload of {@link #from(String)} for callers that already hold a {@link URI}.
   *
   * @param uri the URI to normalize
   */
  public static NormalizedURL from(URI uri) {
    return uri == null ? null : new NormalizedURL(uri.toString());
  }

  /**
   * Returns the normalized URL as a string.
   *
   * @return the normalized URL string, never null
   */
  @Override
  public String toString() {
    return url;
  }

  /**
   * Converts the normalized URL to a URI object.
   *
   * @return the URI representation of this normalized URL
   * @throws IllegalArgumentException if the URL string violates RFC 2396
   */
  public URI toUri() {
    return URI.create(url);
  }

  /**
   * Validates a cloud registration path. Azure escapes retain their stored spelling, except when
   * decoding them would change path segments. Resource lookups do not apply request validation.
   *
   * @throws BaseException with INVALID_ARGUMENT for a query, fragment, or ambiguous Azure path
   */
  public void validateCloudStoragePath() {
    URI uri = toUri();
    UriScheme scheme = UriScheme.fromURI(uri);
    if (scheme != UriScheme.FILE) {
      ValidationUtils.checkArgument(
          uri.getRawQuery() == null && uri.getRawFragment() == null,
          "Cloud storage path ('%s') must not contain a query or a fragment.",
          this);
    }
    if (scheme == UriScheme.ABFS || scheme == UriScheme.ABFSS) {
      ValidationUtils.checkArgument(
          !uri.isOpaque() && !hasEncodedSeparatorOrDotSegment(uri),
          "Azure storage path ('%s') must have a hierarchical path without encoded separators"
              + " or dot segments.",
          this);
    }
  }

  /**
   * Validates a registration root. Azure percent escapes are rejected because credential and
   * cleanup operations decode them; other noncanonical spellings are rejected too.
   *
   * @throws BaseException with INVALID_ARGUMENT for an unsupported cloud path
   */
  public void validateNewCloudStoragePath() {
    URI uri = toUri();
    UriScheme scheme = UriScheme.fromURI(uri);
    if (scheme == UriScheme.ABFS || scheme == UriScheme.ABFSS) {
      ValidationUtils.checkArgument(
          !toString().contains("%"),
          "Azure storage path ('%s') must not contain percent escapes.",
          this);
    }
    validateCloudStoragePath();
    if (scheme == UriScheme.ABFS || scheme == UriScheme.ABFSS) {
      try {
        String canonical = new URI(null, null, uri.getPath(), null).toASCIIString();
        ValidationUtils.checkArgument(
            canonical.equals(uri.getRawPath()),
            "Azure storage path ('%s') must use canonical path escapes.",
            this);
      } catch (URISyntaxException e) {
        throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid Azure storage path.", e);
      }
    }
  }

  /**
   * Returns whether {@code url} is an {@code s3://} path with a valid bucket name (see {@link
   * #getS3Bucket()}). A URL that does not parse, as one an earlier release stored may not, is not,
   * so the parser's error, which names the URL, never reaches a caller.
   *
   * @param url a location URL, as given or as stored
   * @return whether {@code url} is an {@code s3://} path with a valid bucket name
   */
  public static boolean isS3Path(String url) {
    try {
      return s3Bucket(from(url).toUri()) != null;
    } catch (BaseException | IllegalArgumentException e) {
      return false;
    }
  }

  /**
   * Returns whether {@code url} is a {@code gs://} path with a bucket name, without user info or a
   * port; see {@link #isS3Path}.
   *
   * @param url a location URL, as given or as stored
   * @return whether {@code url} is a {@code gs://} path with a bucket
   */
  public static boolean isGsPath(String url) {
    String prefix = UriScheme.GS + "://";
    if (!url.regionMatches(/* ignoreCase= */ true, 0, prefix, 0, prefix.length())) {
      return false;
    }
    URI uri;
    try {
      uri = from(url).toUri();
    } catch (BaseException | IllegalArgumentException e) {
      return false;
    }
    String bucket = uri.getRawAuthority();
    return UriScheme.fromURI(uri) == UriScheme.GS
        && bucket != null
        && !bucket.isEmpty()
        && bucket.indexOf('@') < 0
        && bucket.indexOf(':') < 0;
  }

  /**
   * Returns the bucket name of this {@code s3://} URL, as written: a valid bucket name, such as
   * {@code data.2024} or one with an underscore, is not always a valid host name, so it is not read
   * with {@link URI#getHost()}. Only bucket-name characters are taken, so a {@code *}, an escape,
   * user info or a port never reaches a session policy or a region lookup.
   *
   * @return the bucket name
   * @throws BaseException {@code INVALID_ARGUMENT} if this is not an {@code s3://} URL, or its
   *     authority is not a valid bucket name
   */
  public String getS3Bucket() {
    URI uri = toUri();
    String bucket = s3Bucket(uri);
    if (bucket == null) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Not an s3:// URL with a valid bucket name: " + uri.getRawAuthority() + " in " + url);
    }
    return bucket;
  }

  /** The bucket name of {@code uri} if it is an {@code s3://} URL with a valid one, or null. */
  private static String s3Bucket(URI uri) {
    String bucket = uri.getRawAuthority();
    return UriScheme.fromURI(uri) == UriScheme.S3
            && bucket != null
            && S3_BUCKET.matcher(bucket).matches()
        ? bucket
        : null;
  }

  /**
   * Returns whether this URL identifies an entire cloud storage bucket or container.
   *
   * <p>The decoded path is checked so equivalent root forms such as a trailing slash, normalized
   * dot segments, and encoded slashes are treated consistently.
   */
  public boolean isCloudStorageRoot() {
    URI uri = toUri();
    return switch (UriScheme.fromURI(uri)) {
      case S3, GS, ABFS, ABFSS -> {
        String path = uri.getPath();
        yield path == null || path.chars().allMatch(character -> character == '/');
      }
      default -> false;
    };
  }

  /**
   * Converts a given input path or URI into a standardized URI string. This method ensures that
   * local file paths are correctly formatted as file URIs and that URIs for different storage
   * providers (e.g., S3, Azure, GCS) are handled appropriately.
   *
   * <p>If the input is a valid URI with a recognized scheme (e.g., "file", "s3", "abfs", etc.), the
   * method returns a standardized version of the URI. If the input is not a valid URI, it treats
   * the input as a local file path and converts it to a "file://" URI.
   *
   * @param inputPath the input path or URI to be standardized.
   * @return the standardized URI string.
   * @throws BaseException if the input path has an unsupported URI scheme.
   *     <p>Examples of input and output:
   *     <pre>
   * // Local File System Example:
   * "file:/tmp/myfile"         -> "file:///tmp/myfile"
   *
   * // AWS S3 Example:
   * "s3://my-bucket/my-file"   -> "s3://my-bucket/my-file"
   *
   * // Azure Blob Storage Example:
   * "abfs://my-container@my-storage.dfs.core.windows.net/my-file"
   *                          -> "abfs://my-container@my-storage.dfs.core.windows.net/my-file"
   *
   * // Google Cloud Storage Example:
   * "gs://my-bucket/my-file"   -> "gs://my-bucket/my-file"
   *
   * // Invalid Path Example (treated as a file path):
   * "/local/path/to/file"      -> "file:///local/path/to/file"
   *
   * // Unsupported Scheme Example:
   * "ftp://example.com/file"   -> Throws BaseException with message: "Unsupported URI scheme: ftp"
   * </pre>
   */
  public static String normalize(String inputPath) {
    if (inputPath == null || inputPath.isBlank()) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Path cannot be null or empty");
    }
    if (!inputPath.contains("/")) {
      // A path containing no / is very likely a malformed path or it's intended to be a name.
      // In any case we reject it.
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Ambiguous path: " + inputPath);
    }
    // Check if the path is already a URI with a valid scheme
    URI uri;
    try {
      uri = new URI(inputPath).normalize();
    } catch (URISyntaxException e) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Unsupported path: " + inputPath);
    }
    UriScheme scheme = UriScheme.fromURI(uri);
    return switch (scheme) {
      // It's a local path without file://. Construct a file:// URI using Path.
      case NULL ->
          validateLocalFileURI(
              localFileURIToString(Paths.get(inputPath).toAbsolutePath().toUri().normalize()),
              inputPath);
      // A host is read as the first directory (file://tmp/x is /tmp/x): check after folding it in.
      case FILE -> validateLocalFileURI(localFileURIToString(uri), inputPath);
      case S3, GS, ABFS, ABFSS -> cloudURIToString(uri, inputPath);
    };
  }

  /**
   * Removes the trailing slashes of a cloud URI and rejects one that has nothing else after its
   * scheme: s3:/// would become s3:, which is not a URI.
   */
  private static String cloudURIToString(URI uri, String inputPath) {
    String uriString = removeExtraSlashes(uri.toString());
    if (uriString.endsWith(":")) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Cloud storage location has no bucket or container: " + inputPath);
    }
    return uriString;
  }

  /**
   * Normalizes a local file URI and rejects it if it does not name one plain path. The file system
   * decodes the path, so an encoded '/' or NUL, or an encoded dot segment, would make the server
   * read or write a different path than the one checked: file:///data/root/%2e%2e/etc is /data/etc.
   * A ".." above the root (file:///../etc), a query, a fragment, or an opaque URI (file:a/b) is not
   * a plain path either.
   *
   * @return the URI as a file:/// string
   */
  private static String validateLocalFileURI(String fileUri, String inputPath) {
    URI uri;
    try {
      uri = URI.create(fileUri).normalize();
    } catch (IllegalArgumentException e) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Unsupported local path: " + inputPath, e);
    }
    if (uri.isOpaque()
        || uri.getRawQuery() != null
        || uri.getRawFragment() != null
        || uri.getPath().indexOf('\0') >= 0
        || hasEncodedSeparatorOrDotSegment(uri)) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Unsupported local path: " + inputPath);
    }
    return localFileURIToString(uri);
  }

  private static boolean hasEncodedSeparatorOrDotSegment(URI uri) {
    String[] segments = uri.getPath().split("/", -1);
    // A decoded '/' adds a segment.
    if (segments.length != uri.getRawPath().split("/", -1).length) {
      return true;
    }
    // normalize() collapsed the rest, so a "." or ".." left is escaped or above the root.
    for (String segment : segments) {
      if (segment.equals(".") || segment.equals("..")) {
        return true;
      }
    }
    return false;
  }

  /**
   * This helper function adjusts local file URI that starts with file:/ or file:// but not with
   * file:///. This function makes sure these URIs must begin with file:/// in order to be a valid
   * local file URI.
   */
  private static String localFileURIToString(URI fileUri) {
    String uriString = fileUri.toString();
    // Ensure the URI starts with "file:///" for absolute paths
    if (uriString.startsWith("file:/")) {
      String path = uriString.substring(5);
      uriString = "file://" + removeExtraSlashes(path);
    }
    return uriString;
  }

  /**
   * Removes leading and trailing slashes from a path string, keeping only one leading slash if
   * present.
   *
   * <p>This method normalizes paths by:
   *
   * <ul>
   *   <li>Reducing multiple leading slashes to a single slash
   *   <li>Removing all trailing slashes
   *   <li>Preserving the internal structure of the path
   * </ul>
   *
   * <p>Examples:
   *
   * <ul>
   *   <li>"///a/b///" -> "/a/b"
   *   <li>"///////" -> "/"
   *   <li>"a/b////" -> "a/b"
   *   <li>"" -> ""
   *   <li>null -> null
   * </ul>
   *
   * @param path The path string to normalize, may be null
   * @return The normalized path, or null if input is null
   */
  private static String removeExtraSlashes(String path) {
    if (path == null || path.length() <= 1) {
      return path;
    }

    // 1. find the first non-slash
    int start = 0;
    while (start < path.length() && path.charAt(start) == '/') {
      start++;
    }
    // Keep the first slash if any
    if (start > 0) {
      start--;
    }

    // 2. find the last non-slash. stop before when reaching start.
    int end = path.length() - 1;
    while (end > start && path.charAt(end) == '/') {
      end--;
    }
    // Advance end to point to the first trailing slashes to remove, or path.length() if nothing to
    // remove
    end++;

    return path.substring(start, end);
  }

  public NormalizedURL getStorageBase() {
    URI uri = URI.create(url);
    return NormalizedURL.from(uri.getScheme() + "://" + uri.getAuthority());
  }
}
