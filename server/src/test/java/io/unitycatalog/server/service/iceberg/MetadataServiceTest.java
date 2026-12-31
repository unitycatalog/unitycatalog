package io.unitycatalog.server.service.iceberg;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.adobe.testing.s3mock.junit5.S3MockExtension;
import com.amazonaws.util.IOUtils;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.persist.utils.SimpleLocalFileIO;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.CredentialUse;
import io.unitycatalog.server.service.credential.StorageCredentialVendorImpl;
import io.unitycatalog.server.service.iceberg.MetadataService.MetadataCleanupPlan;
import io.unitycatalog.server.utils.IcebergTestUtils;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.io.File;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Stream;
import lombok.SneakyThrows;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

@ExtendWith(S3MockExtension.class)
public class MetadataServiceTest {
  @RegisterExtension
  public static final S3MockExtension S3_MOCK = S3MockExtension.builder().silent().build();

  public static final String TEST_BUCKET = "test-bucket";
  // Matches the table root declared inside the simple-v1-iceberg fixture ("s3://test-bucket/
  // testLocation"), so the metadata file resolves under the persisted table location.
  public static final String TEST_LOCATION = "testLocation";
  public static final String TEST_SIMPLE_ICEBERG_V1_METADATA_FILE_NAME =
      "simple-v1-iceberg.metadata.json";

  private final FileOperations mockFileOperations = mock();
  private final S3Client mockS3Client = S3_MOCK.createS3ClientV2();

  private MetadataService metadataService;

  @SneakyThrows
  @BeforeEach
  public void setUp() {
    metadataService = new MetadataService(mockFileOperations);
  }

  @SneakyThrows
  @Test
  public void testGetTableMetadataFromS3() {
    when(mockFileOperations.getFileIO(any())).thenReturn(new S3FileIO(() -> mockS3Client));
    mockS3Client.createBucket(builder -> builder.bucket(TEST_BUCKET).build());
    String simpleMetadataJson =
        IOUtils.toString(
            Objects.requireNonNull(
                this.getClass()
                    .getResourceAsStream("/" + TEST_SIMPLE_ICEBERG_V1_METADATA_FILE_NAME)));
    mockS3Client.putObject(
        builder ->
            builder
                .bucket(TEST_BUCKET)
                .key(TEST_LOCATION + "/" + TEST_SIMPLE_ICEBERG_V1_METADATA_FILE_NAME)
                .build(),
        RequestBody.fromString(simpleMetadataJson));

    NormalizedURL tableLocation = NormalizedURL.from("s3://" + TEST_BUCKET + "/" + TEST_LOCATION);
    NormalizedURL metadataLocation =
        NormalizedURL.from(
            "s3://"
                + TEST_BUCKET
                + "/"
                + TEST_LOCATION
                + "/"
                + TEST_SIMPLE_ICEBERG_V1_METADATA_FILE_NAME);
    TableMetadata tableMetadata =
        metadataService.readTableMetadata(metadataLocation, tableLocation);
    assertThat(tableMetadata.uuid()).isEqualTo("11111111-2222-3333-4444-555555555555");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "/warehouse"})
  public void registrationUsesChildCloudScope(String prefix) throws Exception {
    String bucket = "registration-" + (prefix.isEmpty() ? "bucket" : "prefix");
    mockS3Client.createBucket(builder -> builder.bucket(bucket));
    NormalizedURL storageRoot = NormalizedURL.from("s3://" + bucket + prefix);
    String tableLocation = storageRoot + "/orders";
    TableMetadata original;
    try (var fileIO = new S3FileIO(S3_MOCK::createS3ClientV2)) {
      var table =
          IcebergTestUtils.createTable(
              tableLocation,
              new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
              Map.of(
                  TableProperties.WRITE_DATA_LOCATION, tableLocation + "/",
                  TableProperties.WRITE_FOLDER_STORAGE_LOCATION, tableLocation,
                  TableProperties.OBJECT_STORE_PATH, tableLocation),
              fileIO);
      GenericRecord record = GenericRecord.create(table.schema());
      record.setField("id", 42L);
      table
          .newFastAppend()
          .appendFile(IcebergTestUtils.writeDataFile(table, "record", record))
          .commit();
      original = table.operations().current();
    }
    CloudCredentialVendor cloudVendor = mock();
    when(cloudVendor.vendCredential(any())).thenReturn(new TemporaryCredentials());
    var vendor =
        new StorageCredentialVendorImpl(
            cloudVendor, mock(ExternalLocationUtils.class), mock(ServerProperties.class));
    when(mockFileOperations.getFileIO(any()))
        .thenAnswer(
            invocation -> {
              vendor.vendCredential(
                  invocation.getArgument(0), CredentialContext.READ_ONLY, CredentialUse.SERVER);
              return new S3FileIO(S3_MOCK::createS3ClientV2);
            });

    TableMetadata registered =
        metadataService.readRegistrationMetadata(
            MetadataService.registrationMetadataLocation(original.metadataFileLocation()),
            storageRoot,
            discoveredLocation -> {},
            mockFileOperations::getFileIO);
    assertThat(registered.uuid()).isEqualTo(original.uuid());
    assertThat(registered.snapshots()).hasSize(1);
    verify(mockFileOperations).getFileIO(NormalizedURL.from(tableLocation));
  }

  @ParameterizedTest
  @CsvSource({
    "data,/data/./record.avro",
    "delete,/data//delete.avro",
    "location,/.",
    "write.data.path,/data?version=1",
    "write.metadata.path,/metadata#fragment"
  })
  public void registrationRejectsNoncanonicalCloudLocations(String kind, String suffix)
      throws Exception {
    String bucket = "registration-canonical-" + kind.replace('.', '-');
    mockS3Client.createBucket(builder -> builder.bucket(bucket));
    String tableLocation = "s3://" + bucket + "/orders";
    String path = tableLocation + suffix;
    String metadataPath = tableLocation + "/metadata/import.metadata.json";
    try (var fileIO = new S3FileIO(S3_MOCK::createS3ClientV2)) {
      var table =
          IcebergTestUtils.createTable(
              tableLocation,
              new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
              Map.of(),
              fileIO);
      if (kind.equals("data")) {
        table
            .newFastAppend()
            .appendFile(
                DataFiles.builder(table.spec())
                    .withPath(path)
                    .withFormat("avro")
                    .withFileSizeInBytes(1)
                    .withRecordCount(1)
                    .build())
            .commit();
      } else if (kind.equals("delete")) {
        table
            .newRowDelta()
            .addDeletes(
                FileMetadata.deleteFileBuilder(table.spec())
                    .ofPositionDeletes()
                    .withPath(path)
                    .withFormat("avro")
                    .withFileSizeInBytes(1)
                    .withRecordCount(1)
                    .build())
            .commit();
      }
      TableMetadata metadata = table.operations().current();
      if (kind.equals("location")) {
        metadata = TableMetadata.buildFrom(metadata).setLocation(path).build();
      } else if (kind.startsWith("write.")) {
        metadata = TableMetadata.buildFrom(metadata).setProperties(Map.of(kind, path)).build();
      }
      TableMetadataParser.write(metadata, fileIO.newOutputFile(metadataPath));
    }
    when(mockFileOperations.getFileIO(any()))
        .thenAnswer(invocation -> new S3FileIO(S3_MOCK::createS3ClientV2));
    assertThatThrownBy(
            () ->
                metadataService.readRegistrationMetadata(
                    NormalizedURL.from(metadataPath),
                    NormalizedURL.from("s3://" + bucket),
                    discoveredLocation -> {},
                    mockFileOperations::getFileIO))
        .isInstanceOfSatisfying(
            BaseException.class,
            failure -> {
              assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
              assertThat(failure)
                  .hasMessageContaining(
                      switch (kind) {
                        case "write.metadata.path", "write.data.path" ->
                            "must not contain a query or a fragment";
                        default -> "canonical cloud object path";
                      },
                      path);
            });
  }

  @ParameterizedTest
  @ValueSource(strings = {"data", "delete"})
  public void registrationRejectsFileAtTableRoot(String kind) throws Exception {
    String bucket = "registration-root-" + kind;
    mockS3Client.createBucket(builder -> builder.bucket(bucket));
    String tableLocation = "s3://" + bucket + "/orders";
    TableMetadata metadata;
    try (var fileIO = new S3FileIO(S3_MOCK::createS3ClientV2)) {
      var table =
          IcebergTestUtils.createTable(
              tableLocation,
              new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
              Map.of(),
              fileIO);
      GenericRecord record = GenericRecord.create(table.schema());
      record.setField("id", 42L);
      var dataFile = IcebergTestUtils.writeDataFile(table, "record", record);
      mockS3Client.copyObject(
          builder ->
              builder
                  .sourceBucket(bucket)
                  .sourceKey("orders/data/record.avro")
                  .destinationBucket(bucket)
                  .destinationKey("orders"));
      if (kind.equals("data")) {
        table
            .newFastAppend()
            .appendFile(
                DataFiles.builder(table.spec()).copy(dataFile).withPath(tableLocation).build())
            .commit();
      } else {
        table
            .newRowDelta()
            .addDeletes(
                FileMetadata.deleteFileBuilder(table.spec())
                    .ofPositionDeletes()
                    .withPath(tableLocation)
                    .withFormat("avro")
                    .withFileSizeInBytes(dataFile.fileSizeInBytes())
                    .withRecordCount(1)
                    .build())
            .commit();
      }
      metadata = table.operations().current();
    }
    when(mockFileOperations.getFileIO(any()))
        .thenAnswer(invocation -> new S3FileIO(S3_MOCK::createS3ClientV2));
    assertThatThrownBy(
            () ->
                metadataService.readRegistrationMetadata(
                    NormalizedURL.from(metadata.metadataFileLocation()),
                    NormalizedURL.from("s3://" + bucket),
                    discoveredLocation -> {},
                    mockFileOperations::getFileIO))
        .isInstanceOfSatisfying(
            BaseException.class,
            failure -> {
              assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
              assertThat(failure).hasMessageContaining("must be strictly below", tableLocation);
            });
    assertThat(
            mockS3Client
                .headObject(builder -> builder.bucket(bucket).key("orders"))
                .contentLength())
        .isPositive();
  }

  @SneakyThrows
  @Test
  public void testGetTableMetadataFromLocalFS(@TempDir Path tableRoot) {
    // Read a real Iceberg metadata fixture from local disk. The fixture's baked table root is
    // rewritten onto a hermetic temp directory, then written under it, so the metadata file
    // resolves inside the persisted table location the two-arg read validates against.
    NormalizedURL tableLocation = NormalizedURL.from(tableRoot.toUri());
    // The FileIO is requested for the table location, not the metadata file.
    when(mockFileOperations.getFileIO(eq(tableLocation)))
        .thenReturn(new SimpleLocalFileIO(tableRoot));
    Path metadataFile = tableRoot.resolve("metadata/v1.metadata.json");
    Files.createDirectories(metadataFile.getParent());
    Files.writeString(metadataFile, fixtureWithTableRoot(tableLocation));
    NormalizedURL metadataLocation = NormalizedURL.from(metadataFile.toUri());

    TableMetadata tableMetadata =
        metadataService.readTableMetadata(metadataLocation, tableLocation);
    assertThat(tableMetadata.uuid()).isEqualTo("55d4dc69-5b14-4483-bfc8-f33b80f99f99");
  }

  /**
   * Loads the local Iceberg metadata fixture with its baked table root rewritten to {@code root}.
   */
  @SneakyThrows
  private String fixtureWithTableRoot(NormalizedURL root) {
    try (InputStream fixture =
        Objects.requireNonNull(this.getClass().getResourceAsStream("/iceberg.metadata.json"))) {
      return new String(fixture.readAllBytes(), StandardCharsets.UTF_8)
          .replace("file:/tmp/uniform_iceberg_table", root.toString());
    }
  }

  @SneakyThrows
  @Test
  public void testPrepareTableLocationThatIsALinkIsRejected(
      @TempDir Path dir, @TempDir Path outside) {
    // A staged create at a table location that is a link: no directory is created in its target.
    Path linkedTable = Files.createSymbolicLink(dir.resolve("table"), outside);
    NormalizedURL tableLocation = NormalizedURL.from(linkedTable.toUri());
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            tableLocation.toString(),
            Map.of());

    assertThatThrownBy(() -> metadataService.prepareTableLocation(tableMetadata, tableLocation))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.PERMISSION_DENIED);
    assertThat(outside.resolve("metadata")).doesNotExist();
    assertThat(outside.resolve("data")).doesNotExist();
  }

  @SneakyThrows
  @Test
  public void testWriteAndDeleteOnLocalFSUseTheTableLocation(
      @TempDir Path tableRoot, @TempDir Path outside) {
    NormalizedURL tableLocation = NormalizedURL.from(tableRoot.toUri());
    // Bound to the table location, so a link under it is refused rather than followed.
    when(mockFileOperations.getFileIO(eq(tableLocation), eq(CredentialContext.READ_WRITE)))
        .thenAnswer(invocation -> new SimpleLocalFileIO(tableRoot));
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            tableLocation.toString(),
            Map.of());
    Files.createSymbolicLink(tableRoot.resolve("metadata"), outside);
    String fileName = "00001-" + UUID.randomUUID() + ".metadata.json";
    NormalizedURL metadataLocation =
        NormalizedURL.from(tableRoot.resolve("metadata").resolve(fileName).toUri());

    assertThatThrownBy(
            () ->
                metadataService.writeTableMetadata(tableMetadata, metadataLocation, tableLocation))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.PERMISSION_DENIED);
    assertThat(outside.resolve(fileName)).doesNotExist();

    // Delete is best effort and only logs a failure, so check the file through the link survives
    // and that both calls asked for a FileIO bound to the table location.
    Files.writeString(outside.resolve(fileName), "keep");
    metadataService.deleteTableMetadata(metadataLocation, tableLocation);
    assertThat(outside.resolve(fileName)).hasContent("keep");
    verify(mockFileOperations, times(2)).getFileIO(tableLocation, CredentialContext.READ_WRITE);
  }

  @SneakyThrows
  @Test
  public void testWriteAndDeleteTableMetadataOnS3() {
    when(mockFileOperations.getFileIO(any())).thenReturn(new S3FileIO(() -> mockS3Client));
    when(mockFileOperations.getFileIO(any(), any())).thenReturn(new S3FileIO(() -> mockS3Client));
    // Dedicated bucket: the S3Mock extension is static and shared across this class's tests.
    String bucket = "metadata-write-test";
    mockS3Client.createBucket(builder -> builder.bucket(bucket).build());

    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    String tableLocation = "s3://" + bucket + "/write-roundtrip";
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            schema, PartitionSpec.unpartitioned(), tableLocation, Map.of());
    NormalizedURL persistedTableLocation = NormalizedURL.from(tableLocation);
    NormalizedURL metadataLocation =
        NormalizedURL.from(
            tableLocation + "/metadata/00000-" + UUID.randomUUID() + ".metadata.json");

    // The metadata is written to S3 through the FileIO and reads back identically.
    metadataService.writeTableMetadata(tableMetadata, metadataLocation, persistedTableLocation);
    assertThat(metadataService.readTableMetadata(metadataLocation, persistedTableLocation).uuid())
        .isEqualTo(tableMetadata.uuid());

    // Delete removes the object, so a subsequent read of that location fails.
    metadataService.deleteTableMetadata(metadataLocation, persistedTableLocation);
    assertThatThrownBy(
            () -> metadataService.readTableMetadata(metadataLocation, persistedTableLocation))
        .isInstanceOf(RuntimeException.class);
  }

  @SneakyThrows
  @Test
  public void writeTableMetadataOnS3WhenHeadOfAMissingKeyIsForbidden() {
    // Dedicated bucket: the S3Mock extension is static and shared across this class's tests.
    String bucket = "metadata-write-head-forbidden";
    mockS3Client.createBucket(builder -> builder.bucket(bucket).build());

    // Some S3-compatible stores answer HEAD of a missing key with 403 under a vended session.
    S3Client headForbidden = spy(mockS3Client);
    S3Exception forbidden =
        (S3Exception) S3Exception.builder().statusCode(403).message("Access Denied").build();
    doThrow(forbidden).when(headForbidden).headObject(any(HeadObjectRequest.class));
    when(mockFileOperations.getFileIO(any(), any())).thenReturn(new S3FileIO(() -> headForbidden));

    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    String tableLocation = "s3://" + bucket + "/write-without-head";
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            schema, PartitionSpec.unpartitioned(), tableLocation, Map.of());
    NormalizedURL persistedTableLocation = NormalizedURL.from(tableLocation);
    String fileName = "00000-" + UUID.randomUUID() + ".metadata.json";
    NormalizedURL metadataLocation = NormalizedURL.from(tableLocation + "/metadata/" + fileName);

    metadataService.writeTableMetadata(tableMetadata, metadataLocation, persistedTableLocation);

    // Read through the un-stubbed client: FileIO reads may HEAD the object too.
    String stored =
        mockS3Client
            .getObjectAsBytes(
                builder ->
                    builder.bucket(bucket).key("write-without-head/metadata/" + fileName).build())
            .asUtf8String();
    assertThat(TableMetadataParser.fromJson(stored).uuid()).isEqualTo(tableMetadata.uuid());
  }

  @Test
  public void acceptsMetadataLocationsUnderPersistedTableLocation() {
    NormalizedURL tableLocation = NormalizedURL.from("s3://bucket/table");
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            tableLocation.toString(),
            Map.of(TableProperties.WRITE_METADATA_LOCATION, tableLocation + "/metadata"));

    assertThatCode(() -> MetadataService.validateTableMetadataLocation(metadata, tableLocation))
        .doesNotThrowAnyException();
    assertThatCode(
            () -> {
              MetadataService.validateMetadataLocation(
                  NormalizedURL.from(tableLocation + "/metadata/v1.metadata.json"), tableLocation);
            })
        .doesNotThrowAnyException();
  }

  @Test
  public void rejectsClientSuppliedMetadataLocationsOutsidePersistedTableLocation() {
    NormalizedURL tableLocation = NormalizedURL.from("s3://bucket/table");
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            tableLocation.toString(),
            Map.of(TableProperties.WRITE_METADATA_LOCATION, "s3://bucket/other-table/metadata"));

    assertThatThrownBy(() -> MetadataService.validateTableMetadataLocation(metadata, tableLocation))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("must be a subpath");
    assertThatThrownBy(
            () ->
                MetadataService.validateMetadataLocation(
                    NormalizedURL.from("s3://bucket/other-table/v1.metadata.json"), tableLocation))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("must be a subpath");

    TableMetadata metadataWithWrongTableRoot =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            "s3://bucket/other-table",
            Map.of());
    assertThatThrownBy(
            () ->
                MetadataService.validateTableMetadataLocation(
                    metadataWithWrongTableRoot, tableLocation))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("must match the persisted table location");
  }

  @ParameterizedTest
  @ValueSource(strings = {"/metadata?x", "/metadata#x", "/metadata?", "/metadata#"})
  public void newMetadataLocationRejectsCloudWriteMetadataPathWithQueryOrFragment(String suffix) {
    NormalizedURL tableLocation = NormalizedURL.from("s3://bucket/table");
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            tableLocation.toString(),
            Map.of(TableProperties.WRITE_METADATA_LOCATION, tableLocation + suffix));

    assertThatThrownBy(() -> MetadataService.newMetadataLocation(metadata, 0, tableLocation))
        .isInstanceOfSatisfying(
            BaseException.class,
            failure -> {
              assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
              assertThat(failure).hasMessageContaining("must not contain a query or a fragment");
            });
  }

  @ParameterizedTest
  @ValueSource(strings = {"?x", "#x"})
  public void writeTableMetadataRejectsCloudMetadataLocationWithQueryOrFragment(String suffix) {
    NormalizedURL tableLocation = NormalizedURL.from("s3://bucket/table");
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            tableLocation.toString(),
            Map.of());
    NormalizedURL metadataLocation =
        NormalizedURL.from(tableLocation + "/metadata/00000-a.metadata.json" + suffix);

    assertThatThrownBy(
            () -> metadataService.writeTableMetadata(metadata, metadataLocation, tableLocation))
        .isInstanceOfSatisfying(
            BaseException.class,
            failure -> {
              assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
              assertThat(failure).hasMessageContaining("must not contain a query or a fragment");
            });
    verify(mockFileOperations, never()).getFileIO(any());
    verify(mockFileOperations, never()).getFileIO(any(), any());
  }

  @ParameterizedTest
  @ValueSource(strings = {"/metadata?x", "/metadata#x", "/metadata?", "/metadata#"})
  public void prepareTableLocationRejectsCloudWriteMetadataPathWithQueryOrFragment(String suffix) {
    NormalizedURL tableLocation = NormalizedURL.from("s3://bucket/table");
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            tableLocation.toString(),
            Map.of(TableProperties.WRITE_METADATA_LOCATION, tableLocation + suffix));

    assertThatThrownBy(() -> metadataService.prepareTableLocation(metadata, tableLocation))
        .isInstanceOfSatisfying(
            BaseException.class,
            failure -> {
              assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
              assertThat(failure).hasMessageContaining("must not contain a query or a fragment");
            });
  }

  @Test
  public void readsStoredUniformPointersWithQueriesAndFragments() throws Exception {
    String bucket = "uniform-stored-pointer";
    mockS3Client.createBucket(builder -> builder.bucket(bucket));
    String table = "s3://" + bucket + "/orders";
    String file = table + "/metadata/00000-a.metadata.json";
    TableMetadata original =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            table,
            Map.of());
    when(mockFileOperations.getFileIO(any()))
        .thenAnswer(ignored -> new S3FileIO(S3_MOCK::createS3ClientV2));
    when(mockFileOperations.getFileIO(any(), any()))
        .thenAnswer(ignored -> new S3FileIO(S3_MOCK::createS3ClientV2));
    metadataService.writeTableMetadata(
        original, NormalizedURL.from(file), NormalizedURL.from(table));
    for (String suffix : List.of("?version=one", "#fragment", "?redirect=/metadata/file.json")) {
      NormalizedURL pointer = NormalizedURL.from(file + suffix);
      io.unitycatalog.server.service.delta.DeltaUniformUtils.requireMetadataLocationSubpath(
          pointer,
          NormalizedURL.from(table),
          io.unitycatalog.server.service.delta.DeltaUniformUtils.FieldNames.DELTA_REST);
      assertThat(metadataService.readTableMetadata(pointer, NormalizedURL.from(table)).uuid())
          .isEqualTo(original.uuid());
      assertThatThrownBy(() -> MetadataService.registrationMetadataLocation(pointer.toString()))
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("must not contain a query or a fragment");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"abfs", "abfss"})
  public void planMetadataCleanupKeepsAzureEntryRetainedUnderOtherScheme(String scheme) {
    String root = scheme + "://container@account.dfs.core.windows.net/t";
    String file = root + "/metadata/00000-a.metadata.json";
    String alias = file.replace(scheme + ":", scheme.equals("abfs") ? "abfss:" : "abfs:");
    assertThat(
            MetadataService.planMetadataCleanup(
                List.of(file, alias), List.of(alias), NormalizedURL.from(root)))
        .isEqualTo(new MetadataCleanupPlan(List.of(), List.of()));
    assertThat(
            MetadataService.planMetadataCleanup(List.of(file), List.of(), NormalizedURL.from(root)))
        .isEqualTo(new MetadataCleanupPlan(List.of(file), List.of()));
  }

  @Test
  public void toIcebergMetadataLocationStripsFileSchemeButKeepsObjectStoreUris() {
    // Local files are handed to Iceberg as filesystem paths (no scheme), so SimpleLocalFileIO's
    // java.nio-based reads/writes resolve them.
    assertThat(
            MetadataService.toIcebergMetadataLocation(
                NormalizedURL.from("file:///tmp/table/metadata/v1.metadata.json")))
        .isEqualTo("/tmp/table/metadata/v1.metadata.json");

    // Object-store locations are passed through verbatim, scheme included.
    String s3Location = "s3://bucket/table/metadata/v1.metadata.json";
    assertThat(MetadataService.toIcebergMetadataLocation(NormalizedURL.from(s3Location)))
        .isEqualTo(s3Location);
  }

  /** A base log, the committed log, and the dropped entries deleted and skipped. */
  static Stream<Arguments> objectStoreCleanupPlans() {
    String file = "s3://bucket/table/metadata/00000-a.metadata.json";
    String other = "s3://bucket/table/metadata/00001-b.metadata.json";
    String dotted = "s3://bucket/table/metadata/./00000-a.metadata.json";
    String parent = "s3://bucket/table/metadata/../metadata/00000-a.metadata.json";
    return Stream.of(
        Arguments.of(List.of(file, other), List.of(other), List.of(file), List.of()),
        Arguments.of(List.of(file, file + "?"), List.of(file + "?"), List.of(), List.of()),
        Arguments.of(List.of(file, file + "#x"), List.of(file + "#x"), List.of(), List.of()),
        Arguments.of(List.of(file, dotted), List.of(dotted), List.of(), List.of()),
        Arguments.of(List.of(dotted, parent), List.of(), List.of(), List.of(dotted, parent)));
  }

  @ParameterizedTest
  @MethodSource("objectStoreCleanupPlans")
  public void planMetadataCleanupComparesObjectStoreEntriesByTheKeyAsLogged(
      List<String> baseLog,
      List<String> committedLog,
      List<String> deletable,
      List<String> skipped) {
    assertThat(
            MetadataService.planMetadataCleanup(
                baseLog, committedLog, NormalizedURL.from("s3://bucket/table")))
        .isEqualTo(new MetadataCleanupPlan(deletable, skipped));
  }

  @Test
  public void planMetadataCleanupComparesLocalEntriesByTheDecodedPath(@TempDir Path tableRoot) {
    NormalizedURL table = NormalizedURL.from(tableRoot.toUri());
    String plain = table + "/metadata/00000-a.metadata.json";
    String encoded = table + "/metadata/00000-%61.metadata.json";
    String dotted = table + "/metadata/./00001-b.metadata.json";

    assertThat(MetadataService.planMetadataCleanup(List.of(plain, dotted), List.of(encoded), table))
        .isEqualTo(
            new MetadataCleanupPlan(List.of(NormalizedURL.from(dotted).toString()), List.of()));
  }

  /** The server logs local metadata files as decoded paths, which a URI would escape. */
  @ParameterizedTest
  @ValueSource(strings = {"a#b", "a?b", "a b", "100%"})
  public void planMetadataCleanupDeletesLocalEntriesWhosePathAUriWouldEscape(
      String directory, @TempDir Path root) {
    assumeFalse(directory.contains("?") && File.separatorChar == '\\', "Windows rejects '?'");
    Path tableRoot = root.resolve(directory);
    NormalizedURL table = NormalizedURL.from(tableRoot.toUri());
    String dropped = tableRoot.resolve("metadata/00000-a.metadata.json").toString();
    String retained = tableRoot.resolve("metadata/00001-b.metadata.json").toString();

    assertThat(
            MetadataService.planMetadataCleanup(
                List.of(dropped, retained), List.of(retained), table))
        .isEqualTo(
            new MetadataCleanupPlan(List.of(table + "/metadata/00000-a.metadata.json"), List.of()));
  }
}
