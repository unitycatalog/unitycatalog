package io.unitycatalog.server.persist.utils;

import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageException;
import io.unitycatalog.server.utils.CooperativeDeadline;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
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
      throw deletionFailure(
          "S3",
          objects.size(),
          response.errors().stream()
              .map(error -> error.key() + " (" + error.code() + ": " + error.message() + ")")
              .toList());
    }
  }

  /**
   * Deletes listed GCS objects by their exact names. {@link GCSFileIO#deleteFiles} parses a
   * trailing {@code #<digits>} as an object generation, but it is valid in the name of a file that
   * a user put in a volume.
   */
  private void deleteGcsObjects(GCSFileIO gcsFileIO, List<String> locations) {
    String bucket = boundBucket();
    List<String> keys = objectKeys(locations);
    // Storage.delete(Iterable) returns false both for an object that is already gone and for a
    // failed delete. A batch result returns false only for a missing object and throws otherwise.
    StorageBatch batch = gcsFileIO.client(boundPrefix).batch();
    Map<String, StorageBatchResult<Boolean>> results = new LinkedHashMap<>();
    for (String key : keys) {
      results.put(key, batch.delete(BlobId.of(bucket, key)));
    }
    batch.submit();
    List<String> errors = new ArrayList<>();
    results.forEach(
        (key, result) -> {
          try {
            result.get();
          } catch (StorageException e) {
            errors.add(key + " (" + e.getCode() + ": " + e.getMessage() + ")");
          }
        });
    if (!errors.isEmpty()) {
      throw deletionFailure("GCS", keys.size(), errors);
    }
  }

  /**
   * Logs the first errors and returns the exception to throw. The exception carries only the count,
   * so the log is what makes a stuck cleanup possible to diagnose (for example a missing delete
   * permission or throttling).
   */
  private BulkDeletionFailureException deletionFailure(
      String storageName, int requested, List<String> errors) {
    LOGGER.warn(
        "{} did not delete {} of {} objects under {}; first errors: {}",
        storageName,
        errors.size(),
        requested,
        boundPrefix,
        errors.stream().limit(MAX_LOGGED_DELETE_ERRORS).collect(Collectors.joining(", ")));
    return new BulkDeletionFailureException(errors.size());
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
