package io.unitycatalog.server.utils;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Paths;
import java.util.Objects;
import java.util.regex.Pattern;
import lombok.EqualsAndHashCode;
import org.apache.hadoop.fs.Path;

/**
 * A type-safe wrapper for normalized URLs that ensures consistent URL formatting across the Unity
 * Catalog system.
 *
 * <p>This class provides automatic normalization of URLs at construction time, guaranteeing that:
 *
 * <ul>
 *   <li>Local file paths are converted to proper file:/// URIs
 *   <li>Local file URIs whose escapes would change the path they name are rejected
 *   <li>Cloud storage URLs (s3://, gs://, abfs://) have consistent formatting; their path is not
 *       URI-decoded (a space or '%' is part of an object name), and '?' or '#' is rejected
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
   * Creates a normalized URL from the given URI. Returns null if the input is null. A cloud URI's
   * decoded path is the literal object name.
   *
   * @param uri the URI to normalize
   */
  public static NormalizedURL from(URI uri) {
    if (uri == null) {
      return null;
    }
    return switch (UriScheme.fromURI(uri)) {
      case S3, GS, ABFS, ABFSS -> {
        if (uri.isOpaque()) {
          throw new BaseException(
              ErrorCode.INVALID_ARGUMENT,
              "Cloud storage location must start with scheme://: " + uri);
        }
        rejectControlCharacters(uri.getPath());
        rejectQueryOrFragment(uri.toString());
        yield new NormalizedURL(
            uri.getScheme() + "://" + Objects.toString(uri.getRawAuthority(), "") + uri.getPath());
      }
      case FILE, NULL -> new NormalizedURL(uri.toString());
    };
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
   * @throws IllegalArgumentException if a non-cloud URL string violates RFC 2396
   */
  public URI toUri() {
    URI cloudUri = cloudUri(url);
    return cloudUri != null ? cloudUri : URI.create(url);
  }

  private static URI cloudUri(String location) {
    URI uri;
    try {
      uri = new Path(location).toUri();
    } catch (IllegalArgumentException e) {
      return null;
    }
    return switch (UriScheme.fromURI(uri)) {
      case S3, GS, ABFS, ABFSS -> uri;
      case FILE, NULL -> null;
    };
  }

  /**
   * Returns the path as interpreted by storage clients, with a leading slash when it is nonempty:
   * the literal path for a cloud location, the URI-decoded path for a local file.
   */
  public String getStoragePath() {
    return toUri().getPath();
  }

  /**
   * Validates a cloud registration path. A cloud path is literal, so a percent sequence such as
   * {@code %2F} or {@code %2E%2E} is part of an object name, not a separator or a dot segment. An
   * Azure path must be hierarchical. Resource lookups do not apply request validation.
   *
   * @throws BaseException with INVALID_ARGUMENT for a query, fragment, or opaque Azure path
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
   * Validates a registration root. A new Azure root must not contain {@code %}, and its path must
   * be written as {@code java.net.URI} writes it in ASCII form, so a non-ASCII character such as
   * {@code é} is rejected.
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
   * <p>A cloud root's literal path is empty or only slashes; an encoded {@code %2F} is part of an
   * object name, not a separator.
   */
  public boolean isCloudStorageRoot() {
    URI uri = toUri();
    return switch (UriScheme.fromURI(uri)) {
      case S3, GS, ABFS, ABFSS -> {
        String path = getStoragePath();
        yield path == null || path.chars().allMatch(character -> character == '/');
      }
      default -> false;
    };
  }

  /**
   * Converts a given input path or URI into a standardized location string. This method ensures
   * that local file paths are correctly formatted as file URIs and that URIs for different storage
   * providers (e.g., S3, Azure, GCS) are handled appropriately.
   *
   * <p>A cloud location ("s3", "gs", "abfs", "abfss") is returned as a literal path string. Any
   * other input with a recognized scheme is returned as a standardized URI. If the input is not a
   * valid URI, it treats the input as a local file path and converts it to a "file://" URI.
   *
   * @param inputPath the input path or URI to be standardized.
   * @return the standardized location string.
   * @throws BaseException if the input path has an unsupported URI scheme or is an invalid cloud
   *     location.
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
    URI cloudUri = cloudUri(inputPath);
    if (cloudUri != null) {
      rejectControlCharacters(inputPath);
      rejectQueryOrFragment(inputPath);
      // Hadoop reads "s3://" as scheme s3 with path "/" and no authority, the same as "s3:///".
      // Only the bare scheme is rejected here; a root such as "s3:///" is left to the storage
      // location checks, which refuse a cloud location with no bucket.
      if (cloudUri.getAuthority() == null
          && inputPath.length() == cloudUri.getScheme().length() + "://".length()) {
        throw new BaseException(
            ErrorCode.INVALID_ARGUMENT, "Cloud storage location has no bucket or container");
      }
      String root = cloudUri.getScheme() + "://" + Objects.toString(cloudUri.getAuthority(), "");
      if (cloudUri.getAuthority() != null) {
        try {
          new URI(root);
        } catch (URISyntaxException e) {
          throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Unsupported path: " + inputPath);
        }
      }
      return removeExtraSlashes(root + cloudUri.getPath());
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
      case S3, GS, ABFS, ABFSS -> {
        rejectQueryOrFragment(inputPath);
        yield removeExtraSlashes(uri.toString());
      }
    };
  }

  /**
   * Iceberg's S3 and GCS FileIO cut a path at '?' or '#', so cloud locations can't contain them.
   */
  private static void rejectQueryOrFragment(String location) {
    if (location.indexOf('?') >= 0 || location.indexOf('#') >= 0) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Cloud storage location cannot contain '?' or '#'");
    }
  }

  /** A control character (NUL, newline, tab, ...) is never part of a cloud object path. */
  private static void rejectControlCharacters(String location) {
    if (location.chars().anyMatch(Character::isISOControl)) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Cloud storage location cannot contain control characters");
    }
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
    URI uri = toUri();
    return NormalizedURL.from(uri.getScheme() + "://" + uri.getAuthority());
  }
}
