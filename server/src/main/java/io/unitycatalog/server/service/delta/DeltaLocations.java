package io.unitycatalog.server.service.delta;

import io.unitycatalog.server.auth.decorator.AuthorizeValueExtractor;
import io.unitycatalog.server.delta.model.DeltaCreateTableRequest;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.UriScheme;
import java.net.URI;
import java.net.URISyntaxException;
import org.apache.hadoop.fs.Path;

/** Converts locations at the Delta API boundary. */
public final class DeltaLocations {

  private DeltaLocations() {}

  /** Decodes a location a Delta client sent; returns null if the input is null. */
  public static NormalizedURL fromDelta(String location) {
    NormalizedURL literal = NormalizedURL.from(location);
    if (literal == null || !isCloud(literal)) {
      return literal;
    }
    try {
      return NormalizedURL.from(new URI(location));
    } catch (URISyntaxException e) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Cloud storage location is not a valid URI: " + location);
    }
  }

  /**
   * Decodes the location of a create-table request. A local {@code file:} location is compared in
   * its ASCII URI form, the form stored for a local root given as a plain path, so a client that
   * writes a non-ASCII character such as é unescaped still finds its staging table.
   */
  public static NormalizedURL fromDeltaCreate(String location) {
    try {
      URI uri = new URI(location);
      if ("file".equalsIgnoreCase(uri.getScheme())) {
        return fromDelta(uri.toASCIIString());
      }
    } catch (URISyntaxException e) {
      // Not a URI; fromDelta reports it or reads it as a plain path.
    }
    return fromDelta(location);
  }

  /** Encodes a non-null stored location for a Delta client. */
  public static String toDelta(String location) {
    return NormalizedURL.from(location).toUri().toString();
  }

  /**
   * Formats a non-null stored staging location for a Delta client. Delta passes it to Spark as the
   * table location, and Spark reads that as a Hadoop path, so it is a path, not a URI. A local
   * location keeps the {@code file:///} form the loaded table location and the credential prefix
   * use; Hadoop's {@code Path.toString()} would drop the empty authority.
   */
  static String toDeltaPath(String location) {
    URI uri = NormalizedURL.from(location).toUri();
    Path path = new Path(uri);
    return UriScheme.fromURI(uri) == UriScheme.FILE
        ? "file://" + path.toUri().getPath()
        : path.toString();
  }

  private static boolean isCloud(NormalizedURL url) {
    URI uri;
    try {
      uri = url.toUri();
    } catch (IllegalArgumentException e) {
      // A root such as s3:/// reduces to the bare scheme, which has no URI form.
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Cloud storage location has no bucket or container");
    }
    return switch (UriScheme.fromURI(uri)) {
      case S3, GS, ABFS, ABFSS -> true;
      case FILE, NULL -> false;
    };
  }

  /** The decoded {@code location} of a Delta create-table request, for authorization. */
  public static class CreateTableLocationExtractor implements AuthorizeValueExtractor {

    @Override
    public Object extract(Object body) {
      String location = ((DeltaCreateTableRequest) body).getLocation();
      // A value without '/' is an external location name; leave it as it is.
      return location == null || !location.contains("/")
          ? location
          : fromDeltaCreate(location).toString();
    }
  }
}
