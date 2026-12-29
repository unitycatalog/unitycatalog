package io.unitycatalog.server.persist.utils;

import com.google.cloud.storage.BlobId;
import io.unitycatalog.server.utils.CooperativeDeadline;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.stream.Collectors;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;

/** Deletes one bound location in batches with cooperative cancellation checks. */
public final class InterruptiblePrefixOperations implements SupportsPrefixOperations {
  private static final Logger LOGGER = LoggerFactory.getLogger(InterruptiblePrefixOperations.class);
  private static final int MAX_BATCH_SIZE = 1000;
  private static final int MAX_LOGGED_DELETE_ERRORS = 10;

  private final DelegateFileIO delegate;
  private final String boundPrefix;
  private final CooperativeDeadline deadline;

  /** Creates prefix operations bound to one location and sharing the given deadline. */
  public InterruptiblePrefixOperations(
      DelegateFileIO delegate, String boundPrefix, CooperativeDeadline deadline) {
    this.boundPrefix = Objects.requireNonNull(boundPrefix, "boundPrefix");
    if (!boundPrefix.endsWith("/")) {
      throw new IllegalArgumentException("Bound prefix must end with '/'");
    }
    this.delegate = Objects.requireNonNull(delegate, "delegate");
    this.deadline = Objects.requireNonNull(deadline, "deadline");
  }

  @Override
  public InputFile newInputFile(String path) {
    throw unsupportedOperation();
  }

  @Override
  public OutputFile newOutputFile(String path) {
    throw unsupportedOperation();
  }

  @Override
  public void deleteFile(String path) {
    throw unsupportedOperation();
  }

  /**
   * Returns a lazy listing for the exact bound prefix.
   *
   * @throws IllegalArgumentException if {@code prefix} is not the bound prefix
   * @throws CancellationException if interrupted or the deadline has been reached
   */
  @Override
  public Iterable<FileInfo> listPrefix(String prefix) {
    checkPrefix(prefix);
    deadline.checkCancelled();
    return delegate.listPrefix(prefix);
  }

  /**
   * Deletes objects matching the bound slash-terminated prefix in bounded batches. An object at the
   * prefix without its trailing slash is not included.
   *
   * @throws IllegalArgumentException if {@code prefix} is not the bound prefix
   * @throws CancellationException if interrupted or the deadline has been reached
   */
  @Override
  public void deletePrefix(String prefix) {
    checkPrefix(prefix);
    deadline.checkCancelled();
    Iterator<FileInfo> listing = delegate.listPrefix(prefix).iterator();
    while (true) {
      deadline.checkCancelled();
      List<String> batch = new ArrayList<>(MAX_BATCH_SIZE);
      while (batch.size() < MAX_BATCH_SIZE) {
        deadline.checkCancelled();
        if (!listing.hasNext()) {
          break;
        }
        batch.add(listing.next().location());
      }
      deadline.checkCancelled();
      if (batch.isEmpty()) {
        return;
      }
      if (delegate instanceof S3FileIO s3FileIO) {
        deleteS3Objects(s3FileIO, batch);
      } else if (delegate instanceof GCSFileIO gcsFileIO) {
        deleteGcsObjects(gcsFileIO, batch);
      } else {
        delegate.deleteFiles(batch);
      }
    }
  }

  /**
   * Deletes listed S3 objects by their exact keys. {@link S3FileIO#deleteFiles} parses each
   * location as a URI and cuts the key at the first {@code ?} or {@code #}, but both are valid in
   * the name of a file that a user put in a volume.
   */
  private void deleteS3Objects(S3FileIO s3FileIO, List<String> locations) {
    String bucket = boundBucket();
    List<ObjectIdentifier> objects =
        objectKeys(locations).stream()
            .map(key -> ObjectIdentifier.builder().key(key).build())
            .toList();
    DeleteObjectsResponse response =
        s3FileIO
            .client(boundPrefix)
            .deleteObjects(request -> request.bucket(bucket).delete(d -> d.objects(objects)));
    if (response.hasErrors()) {
      // The exception carries only the count, so log why S3 refused (for example AccessDenied or
      // SlowDown) to make a stuck cleanup possible to diagnose.
      LOGGER.warn(
          "S3 did not delete {} of {} objects under {}; first errors: {}",
          response.errors().size(),
          objects.size(),
          boundPrefix,
          response.errors().stream()
              .limit(MAX_LOGGED_DELETE_ERRORS)
              .map(error -> error.key() + " (" + error.code() + ": " + error.message() + ")")
              .collect(Collectors.joining(", ")));
      throw new BulkDeletionFailureException(response.errors().size());
    }
  }

  /**
   * Deletes listed GCS objects by their exact names. {@link GCSFileIO#deleteFiles} parses a
   * trailing {@code #<digits>} as an object generation, but it is valid in the name of a file that
   * a user put in a volume.
   */
  private void deleteGcsObjects(GCSFileIO gcsFileIO, List<String> locations) {
    String bucket = boundBucket();
    List<BlobId> objects =
        objectKeys(locations).stream().map(key -> BlobId.of(bucket, key)).toList();
    // The result is ignored, as GCSFileIO does: it is also false for an object that is already
    // gone.
    gcsFileIO.client(boundPrefix).delete(objects);
  }

  private String boundBucket() {
    int bucketStart = boundPrefix.indexOf("://") + "://".length();
    return boundPrefix.substring(bucketStart, boundPrefix.indexOf('/', bucketStart));
  }

  /** Cuts the object keys from listed locations, without parsing the locations as URIs. */
  private List<String> objectKeys(List<String> locations) {
    // The listing only returns keys under the bound prefix; check it here as well, since the key
    // is cut from the location below and must not reach outside the prefix being cleaned up.
    for (String location : locations) {
      if (!location.startsWith(boundPrefix)) {
        throw new IllegalArgumentException("Listed location is outside the bound prefix");
      }
    }
    int keyStart = boundPrefix.indexOf('/', boundPrefix.indexOf("://") + "://".length()) + 1;
    return locations.stream().map(location -> location.substring(keyStart)).toList();
  }

  @Override
  public Map<String, String> properties() {
    return delegate.properties();
  }

  @Override
  public void initialize(Map<String, String> properties) {
    throw unsupportedOperation();
  }

  @Override
  public void close() {
    delegate.close();
  }

  /**
   * Rejects any prefix other than the bound prefix. Exact matching prevents an object-store prefix
   * such as {@code .../id/} from reaching a sibling such as {@code .../id2/}.
   */
  private void checkPrefix(String prefix) {
    if (!boundPrefix.equals(prefix)) {
      throw new IllegalArgumentException("Prefix does not match bound prefix");
    }
  }

  private static UnsupportedOperationException unsupportedOperation() {
    return new UnsupportedOperationException("Only bound prefix operations are supported");
  }
}
