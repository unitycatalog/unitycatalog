package io.unitycatalog.cli.utils;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;

public class FileOperations {

  /**
   * This helper function adjusts local file URI that starts with file:/ or file:// but not with
   * file:///. This function makes sure these URIs must begin with file:/// in order to be a valid
   * local file URI.
   */
  private static String adjustLocalFileURI(URI fileUri) {
    String uriString = fileUri.toString();
    // Ensure the URI starts with "file:///" for absolute paths
    if (uriString.startsWith("file:/") && !uriString.startsWith("file:///")) {
      uriString = "file://" + uriString.substring(5);
    }
    return uriString;
  }

  private static String toLocalUri(Path path, String inputPath) {
    String localUri = path.toUri().toString();
    if (!inputPath.endsWith("/") && localUri.endsWith("/")) {
      // A special case where the local inputPath is a directory already exist, generated localUri
      // will have an extra trailing slash. Remove it to make it consistent.
      localUri = localUri.substring(0, localUri.length() - 1);
    }
    return localUri;
  }

  /**
   * Rejects a local file URI that does not name one plain path, as the server does. Hadoop decodes
   * the path, so an encoded '/' or NUL or an encoded dot segment would write the Delta log to a
   * path other than the one the server checks. A ".." above the root, a query, a fragment, or an
   * opaque URI is not a plain path either. A host is read as the first directory ({@code
   * file://tmp/x} is {@code /tmp/x}), so the URI is checked after folding it in.
   *
   * @return {@code localUri}, unchanged
   */
  private static String checkLocalFileURI(String localUri, String inputPath) {
    String path = localUri.substring((Constants.URI_SCHEME_FILE + ":").length());
    String folded = path.startsWith("/") ? "file:///" + path.replaceFirst("^/+", "") : localUri;
    URI uri;
    try {
      uri = URI.create(folded).normalize();
    } catch (IllegalArgumentException e) {
      throw new CliException("Unsupported local storage location: " + inputPath, e);
    }
    if (uri.isOpaque()
        || uri.getRawQuery() != null
        || uri.getRawFragment() != null
        || uri.getPath().indexOf('\0') >= 0
        || hasEncodedSeparatorOrDotSegment(uri)) {
      throw new CliException(
          "Storage location must be one plain local path, without an encoded '/', NUL or dot"
              + " segment, a '..' above the root, a query or a fragment: "
              + inputPath);
    }
    return localUri;
  }

  private static boolean hasEncodedSeparatorOrDotSegment(URI uri) {
    String[] segments = uri.getPath().split("/", -1);
    // A decoded '/' adds a segment; normalize() collapsed the rest, so a "." or ".." left is
    // escaped or above the root.
    return segments.length != uri.getRawPath().split("/", -1).length
        || Arrays.stream(segments).anyMatch(s -> s.equals(".") || s.equals(".."));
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
   * @throws CliException if the input path has an unsupported URI scheme.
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
  public static String toStandardizedURIString(String inputPath) {
    try {
      Path path = Paths.get(inputPath);
      if (path.isAbsolute()) {
        return checkLocalFileURI(toLocalUri(path, inputPath), inputPath);
      }
    } catch (InvalidPathException ignored) {
      // Fall through to URI parsing for inputs that are not valid local filesystem paths.
    }
    // Check if the path is already a URI with a valid scheme
    URI uri;
    try {
      uri = new URI(inputPath);
    } catch (URISyntaxException e) {
      throw new CliException(
          "Storage location must be a valid URL or local filesystem path: " + inputPath);
    }
    // If it's a file URI, standardize it
    if (uri.getScheme() != null) {
      if (uri.getScheme().equals(Constants.URI_SCHEME_FILE)) {
        return checkLocalFileURI(adjustLocalFileURI(uri), inputPath);
      } else if (Constants.SUPPORTED_CLOUD_SCHEMES.contains(uri.getScheme())) {
        return uri.toString();
      } else {
        throw new CliException("Unsupported URI scheme: " + uri.getScheme());
      }
    }
    return checkLocalFileURI(toLocalUri(Paths.get(inputPath), inputPath), inputPath);
  }
}
