package io.unitycatalog.server.persist.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.api.client.googleapis.json.GoogleJsonError;
import com.google.api.gax.paging.Page;
import com.google.api.services.storage.model.StorageObject;
import com.google.cloud.NoCredentials;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.spi.v1.RpcBatch;
import com.google.cloud.storage.spi.v1.StorageRpc;
import io.unitycatalog.server.utils.CooperativeDeadline;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.stream.IntStream;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.S3Error;

class InterruptiblePrefixOperationsTest {
  private static final String PREFIX = "s3://bucket/tables/id/";
  private static final String LOCATION = "s3://bucket/tables/id";

  private final DelegateFileIO fileIO = mock(DelegateFileIO.class);
  private final Clock clock = mock(Clock.class);
  private final Instant expiresAt = Instant.parse("2026-01-01T00:00:20Z");
  private final CooperativeDeadline deadline = new CooperativeDeadline(clock, expiresAt);
  private final InterruptiblePrefixOperations operations =
      new InterruptiblePrefixOperations(fileIO, PREFIX, deadline);

  @BeforeEach
  void setUp() {
    when(clock.instant()).thenReturn(expiresAt.minusSeconds(20));
  }

  @Test
  void deletesOneListingInBatchesOfAtMostOneThousand() {
    List<FileInfo> listing =
        IntStream.range(0, 1001).mapToObj(index -> new FileInfo(PREFIX + index, 1, 1)).toList();
    List<String> firstBatch = listing.subList(0, 1000).stream().map(FileInfo::location).toList();
    List<String> secondBatch = List.of(listing.get(1000).location());
    when(fileIO.listPrefix(PREFIX)).thenReturn(listing);

    operations.deletePrefix(PREFIX);

    verify(fileIO).deleteFiles(firstBatch);
    verify(fileIO).deleteFiles(secondBatch);
    verify(fileIO).listPrefix(PREFIX);
    verify(fileIO, never()).deleteFile(any(String.class));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void deletesDirectoryMarkerOnlyWhenListed(boolean hasDirectoryMarker) {
    when(fileIO.listPrefix(PREFIX))
        .thenReturn(hasDirectoryMarker ? List.of(new FileInfo(PREFIX, 0, 1)) : List.of());

    operations.deletePrefix(PREFIX);

    if (hasDirectoryMarker) {
      verify(fileIO).deleteFiles(List.of(PREFIX));
    } else {
      verify(fileIO, never()).deleteFiles(any());
    }
    verify(fileIO, never()).deleteFile(any(String.class));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("unchecked")
  void gcsDeletionUsesObjectKeysAndChecksDeadlineBetweenBatches(boolean expireDeadline) {
    String location = "gs://bucket/tables/id";
    String prefix = location + "/";
    Storage storage = mock(Storage.class);
    Page<Blob> page = mock(Page.class);
    List<Blob> blobs =
        IntStream.range(0, 1001)
            .mapToObj(
                index -> {
                  Blob blob = mock(Blob.class);
                  when(blob.getBucket()).thenReturn("bucket");
                  // GCSFileIO.deleteFiles would read the number as an object generation.
                  when(blob.getName()).thenReturn("tables/id/invoice #" + index);
                  when(blob.getSize()).thenReturn(1L);
                  return blob;
                })
            .toList();
    when(storage.list("bucket", Storage.BlobListOption.prefix("tables/id/"))).thenReturn(page);
    when(page.streamAll()).thenAnswer(ignored -> blobs.stream());
    // An object that is already gone is not a failure.
    FakeGcsBatch batch = new FakeGcsBatch(name -> gcsError(404, "Not Found"));
    Storage batchStorage = batch.storage();
    when(storage.batch())
        .thenAnswer(
            ignored -> {
              if (expireDeadline) {
                when(clock.instant()).thenReturn(expiresAt);
              }
              return batchStorage.batch();
            });
    try (InterruptiblePrefixOperations gcs =
        new InterruptiblePrefixOperations(new GCSFileIO(() -> storage), prefix, deadline)) {
      if (expireDeadline) {
        assertThatThrownBy(() -> gcs.deletePrefix(prefix))
            .isInstanceOf(CancellationException.class);
      } else {
        gcs.deletePrefix(prefix);
      }
    }
    verify(storage, never()).delete(any(BlobId.class));
    assertThat(batch.submitted)
        .containsExactlyElementsOf(
            IntStream.range(0, expireDeadline ? 1000 : 1001)
                .mapToObj(index -> BlobId.of("bucket", "tables/id/invoice #" + index))
                .toList());
  }

  @Test
  void gcsDeletionLogsTheFirstTenErrorsBeforeFailing() {
    String prefix = "gs://bucket/tables/id/";
    FakeGcsBatch batch =
        new FakeGcsBatch(
            name ->
                switch (name) {
                  case "tables/id/0" -> null;
                  case "tables/id/1" -> gcsError(404, "Not Found");
                  case "tables/id/2" -> gcsError(503, "Backend Error");
                  default -> gcsError(403, "Access denied");
                });
    Storage storage = batch.storage();
    GCSFileIO gcsFileIO = mock(GCSFileIO.class);
    when(gcsFileIO.client(prefix)).thenReturn(storage);
    when(gcsFileIO.listPrefix(prefix))
        .thenReturn(
            IntStream.range(0, 13).mapToObj(index -> new FileInfo(prefix + index, 1, 1)).toList());

    String logged;
    try (InterruptiblePrefixOperations gcs =
        new InterruptiblePrefixOperations(gcsFileIO, prefix, deadline)) {
      logged =
          captureWarning(
              () ->
                  assertThatThrownBy(() -> gcs.deletePrefix(prefix))
                      .isInstanceOf(BulkDeletionFailureException.class));
    }

    assertThat(batch.submitted).hasSize(13);
    assertThat(logged)
        .contains("GCS did not delete 11 of 13")
        .contains("tables/id/2 (503: Backend Error)")
        .contains("tables/id/11 (403: Access denied)")
        .doesNotContain("tables/id/0 ")
        .doesNotContain("tables/id/1 ")
        .doesNotContain("tables/id/12");
  }

  @Test
  void gcsDeletionRejectsListedLocationsOutsideTheBoundPrefix() {
    String prefix = "gs://bucket/tables/id/";
    Storage storage = mock(Storage.class);
    GCSFileIO gcsFileIO = mock(GCSFileIO.class);
    when(gcsFileIO.client(prefix)).thenReturn(storage);
    when(gcsFileIO.listPrefix(prefix))
        .thenReturn(
            List.of(
                new FileInfo(prefix + "part-0", 1, 1),
                new FileInfo("gs://bucket/tables/id2/part-0", 1, 1)));

    try (InterruptiblePrefixOperations gcs =
        new InterruptiblePrefixOperations(gcsFileIO, prefix, deadline)) {
      assertThatThrownBy(() -> gcs.deletePrefix(prefix))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Listed location is outside the bound prefix");
    }
    verifyNoInteractions(storage);
    verify(gcsFileIO, never()).deleteFiles(any());
  }

  @Test
  void s3DeletionUsesObjectKeysAndFailsWhenAnObjectIsNotDeleted() {
    S3Client s3 = mock(S3Client.class, CALLS_REAL_METHODS);
    S3FileIO s3FileIO = mock(S3FileIO.class);
    when(s3FileIO.client(PREFIX)).thenReturn(s3);
    when(s3FileIO.listPrefix(PREFIX))
        .thenReturn(
            List.of(new FileInfo(PREFIX + "report #1", 1, 1), new FileInfo(PREFIX + "why?", 1, 1)));
    DeleteObjectsRequest expected =
        DeleteObjectsRequest.builder()
            .bucket("bucket")
            .delete(d -> d.objects(o -> o.key("tables/id/report #1"), o -> o.key("tables/id/why?")))
            .build();
    doReturn(
            DeleteObjectsResponse.builder().build(),
            DeleteObjectsResponse.builder()
                .errors(e -> e.key("tables/id/why?").code("AccessDenied"))
                .build())
        .when(s3)
        .deleteObjects(expected);

    try (InterruptiblePrefixOperations s3Operations =
        new InterruptiblePrefixOperations(s3FileIO, PREFIX, deadline)) {
      s3Operations.deletePrefix(PREFIX);
      assertThatThrownBy(() -> s3Operations.deletePrefix(PREFIX))
          .isInstanceOf(BulkDeletionFailureException.class);
    }
    verify(s3FileIO, never()).deleteFiles(any());
  }

  @Test
  void s3DeletionRejectsListedLocationsOutsideTheBoundPrefix() {
    S3Client s3 = mock(S3Client.class, CALLS_REAL_METHODS);
    S3FileIO s3FileIO = mock(S3FileIO.class);
    when(s3FileIO.client(PREFIX)).thenReturn(s3);
    when(s3FileIO.listPrefix(PREFIX))
        .thenReturn(
            List.of(
                new FileInfo(PREFIX + "part-0", 1, 1),
                new FileInfo("s3://bucket/tables/id2/part-0", 1, 1)));

    try (InterruptiblePrefixOperations s3Operations =
        new InterruptiblePrefixOperations(s3FileIO, PREFIX, deadline)) {
      assertThatThrownBy(() -> s3Operations.deletePrefix(PREFIX))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Listed location is outside the bound prefix");
    }
    verify(s3, never()).deleteObjects(any(DeleteObjectsRequest.class));
    verify(s3FileIO, never()).deleteFiles(any());
  }

  @Test
  void s3DeletionLogsTheFirstTenErrorsBeforeFailing() {
    S3Client s3 = mock(S3Client.class, CALLS_REAL_METHODS);
    S3FileIO s3FileIO = mock(S3FileIO.class);
    when(s3FileIO.client(PREFIX)).thenReturn(s3);
    when(s3FileIO.listPrefix(PREFIX))
        .thenReturn(
            IntStream.range(0, 11).mapToObj(index -> new FileInfo(PREFIX + index, 1, 1)).toList());
    List<S3Error> errors =
        IntStream.range(0, 11)
            .mapToObj(
                index ->
                    S3Error.builder()
                        .key("tables/id/" + index)
                        .code(index == 0 ? "SlowDown" : "AccessDenied")
                        .message("message " + index)
                        .build())
            .toList();
    doReturn(DeleteObjectsResponse.builder().errors(errors).build())
        .when(s3)
        .deleteObjects(any(DeleteObjectsRequest.class));

    String logged;
    try (InterruptiblePrefixOperations s3Operations =
        new InterruptiblePrefixOperations(s3FileIO, PREFIX, deadline)) {
      logged =
          captureWarning(
              () ->
                  assertThatThrownBy(() -> s3Operations.deletePrefix(PREFIX))
                      .isInstanceOf(BulkDeletionFailureException.class));
    }

    assertThat(logged)
        .contains("11 of 11")
        .contains("tables/id/0 (SlowDown: message 0)")
        .contains("tables/id/9 (AccessDenied: message 9)")
        .doesNotContain("tables/id/10");
  }

  @Test
  void clearsInterruptBeforeListingSoThreadCanBeReused() {
    Thread.currentThread().interrupt();
    try {
      assertThatThrownBy(() -> operations.deletePrefix(PREFIX))
          .isInstanceOf(CancellationException.class)
          .hasMessage("Operation interrupted");
      verifyNoInteractions(fileIO);
      assertThat(Thread.currentThread().isInterrupted()).isFalse();

      when(fileIO.listPrefix(PREFIX)).thenReturn(List.of());
      operations.deletePrefix(PREFIX);
      verify(fileIO).listPrefix(PREFIX);
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void stopsBeforeDeletingWhenListingWasInterrupted() {
    when(fileIO.listPrefix(PREFIX))
        .thenReturn(
            () ->
                List.of(new FileInfo(PREFIX + "file", 1, 1)).stream()
                    .peek(ignored -> Thread.currentThread().interrupt())
                    .iterator());

    try {
      assertThatThrownBy(() -> operations.deletePrefix(PREFIX))
          .isInstanceOf(CancellationException.class);
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
    } finally {
      Thread.interrupted();
    }

    verify(fileIO, never()).deleteFiles(any());
  }

  @Test
  void rejectsPrefixesOutsideBoundLocation() {
    assertThatThrownBy(() -> new InterruptiblePrefixOperations(fileIO, null, deadline))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("boundPrefix");
    assertThatThrownBy(
            () -> new InterruptiblePrefixOperations(fileIO, "s3://bucket/tables/id", deadline))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Bound prefix must end with '/'");
    for (String prefix : List.of("s3://bucket/tables/id", "s3://bucket/tables/id2/")) {
      assertThatThrownBy(() -> operations.listPrefix(prefix))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Prefix does not match bound prefix");
      assertThatThrownBy(() -> operations.deletePrefix(prefix))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Prefix does not match bound prefix");
    }
    verifyNoInteractions(fileIO);
  }

  @Test
  void rejectsOperationsOutsideBoundPrefix() {
    for (Runnable operation :
        List.<Runnable>of(
            () -> operations.newInputFile(PREFIX + "file"),
            () -> operations.newOutputFile(PREFIX + "file"),
            () -> operations.deleteFile(PREFIX + "file"),
            () -> operations.initialize(Map.of()))) {
      assertThatThrownBy(operation::run)
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Only bound prefix operations are supported");
    }
    verifyNoInteractions(fileIO);
  }

  @Test
  void stopsAfterOneBatchWhenDeadlineExpires() {
    List<FileInfo> listing =
        IntStream.range(0, 1001).mapToObj(index -> new FileInfo(PREFIX + index, 1, 1)).toList();
    List<String> firstBatch = listing.subList(0, 1000).stream().map(FileInfo::location).toList();
    when(fileIO.listPrefix(PREFIX)).thenReturn(listing);
    doAnswer(
            ignored -> {
              when(clock.instant()).thenReturn(expiresAt);
              return null;
            })
        .when(fileIO)
        .deleteFiles(firstBatch);

    assertThatThrownBy(() -> operations.deletePrefix(PREFIX))
        .isInstanceOf(CancellationException.class)
        .hasMessage("Operation deadline reached");

    verify(fileIO).deleteFiles(firstBatch);
    verify(fileIO, never()).deleteFiles(List.of(listing.get(1000).location()));
    verify(fileIO, never()).deleteFile(LOCATION);
  }

  @Test
  void rejectsExpiredListingBeforeStorageAccess() {
    when(clock.instant()).thenReturn(expiresAt);
    assertThatThrownBy(() -> operations.listPrefix(PREFIX))
        .isInstanceOf(CancellationException.class);
    verifyNoInteractions(fileIO);
  }

  @Test
  void closesDelegate() {
    operations.close();

    verify(fileIO).close();
  }

  /** Runs the action and returns the single warning it logs. */
  private static String captureWarning(Runnable action) {
    List<LogEvent> events = new CopyOnWriteArrayList<>();
    AbstractAppender appender =
        new AbstractAppender("capture", null, null, true, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            events.add(event.toImmutable());
          }
        };
    appender.start();
    Logger logger = (Logger) LogManager.getLogger(InterruptiblePrefixOperations.class);
    Level previousLevel = logger.getLevel();
    Configurator.setLevel(logger.getName(), Level.WARN);
    logger.addAppender(appender);
    try {
      action.run();
    } finally {
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), previousLevel);
      appender.stop();
    }
    assertThat(events).hasSize(1);
    assertThat(events.get(0).getLevel()).isEqualTo(Level.WARN);
    return events.get(0).getMessage().getFormattedMessage();
  }

  private static GoogleJsonError gcsError(int code, String message) {
    GoogleJsonError error = new GoogleJsonError();
    error.setCode(code);
    error.setMessage(message);
    return error;
  }

  /** Answers the deletes of a real GCS client on submit; a null error means success. */
  private static class FakeGcsBatch implements RpcBatch {
    private final Function<String, GoogleJsonError> errorForName;
    private final List<Runnable> queued = new ArrayList<>();
    private final List<BlobId> submitted = new ArrayList<>();

    FakeGcsBatch(Function<String, GoogleJsonError> errorForName) {
      this.errorForName = errorForName;
    }

    Storage storage() {
      StorageRpc rpc = mock(StorageRpc.class);
      when(rpc.createBatch()).thenReturn(this);
      return StorageOptions.newBuilder()
          .setProjectId("project")
          .setCredentials(NoCredentials.getInstance())
          .setServiceRpcFactory(options -> rpc)
          .build()
          .getService();
    }

    @Override
    public void addDelete(
        StorageObject object, Callback<Void> callback, Map<StorageRpc.Option, ?> options) {
      queued.add(
          () -> {
            submitted.add(BlobId.of(object.getBucket(), object.getName(), object.getGeneration()));
            GoogleJsonError error = errorForName.apply(object.getName());
            if (error == null) {
              callback.onSuccess(null);
            } else {
              callback.onFailure(error);
            }
          });
    }

    @Override
    public void addPatch(
        StorageObject object, Callback<StorageObject> callback, Map<StorageRpc.Option, ?> options) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void addGet(
        StorageObject object, Callback<StorageObject> callback, Map<StorageRpc.Option, ?> options) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void submit() {
      queued.forEach(Runnable::run);
      queued.clear();
    }
  }
}
