package io.unitycatalog.server.cleanup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.adobe.testing.s3mock.junit5.S3MockExtension;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CreateExternalLocation;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.S3CompatibleAccessKeyRequest;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.model.VolumeType;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.ManagedResourceType;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StorageCleanupTaskDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.persist.utils.InterruptiblePrefixOperations;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.CooperativeDeadline;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Date;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Integration coverage for the storage cleanup worker's claim/delete/finish cycle: dropping a
 * managed table or volume queues a cleanup task, and the worker reclaims the object prefix while
 * leaving siblings untouched. The local case runs against a real temp directory through the
 * server's own {@link FileOperations}; the S3 cases run against an in-process S3-compatible server
 * (s3mock), most of them stubbing only the {@code getCleanupFileIO} seam to hand {@link S3FileIO}
 * the s3mock client. Those with an external location stub nothing. The repositories, the DB task,
 * and the worker itself are real throughout.
 */
@ExtendWith(S3MockExtension.class)
class StorageCleanupWorkerE2ETest {
  private static final String CATALOG = "catalog";
  private static final String SCHEMA = "schema";
  private static final String CREDENTIAL = "credential";
  private static final String LOCATION = "location";

  @RegisterExtension
  public static final S3MockExtension S3_MOCK = S3MockExtension.builder().silent().build();

  @TempDir Path tempDir;

  private final S3Client s3 = S3_MOCK.createS3ClientV2();
  private final String bucket = "cleanup-e2e-" + UUID.randomUUID();

  private SessionFactory sessionFactory;
  @TempDatabase private TestDatabase testDatabase;
  private Repositories repositories;
  private UUID schemaId;

  @BeforeEach
  void setUp() {
    ServerProperties serverProperties = testServerProperties();
    sessionFactory = testDatabase.sessionFactory();
    repositories = new Repositories(sessionFactory, serverProperties, null);
    schemaId = seedNamespace();
  }

  @Test
  void workerDeletesDroppedManagedVolumeFromLocalStorage() throws Exception {
    UUID volumeId = UUID.randomUUID();
    Path volumeDir = tempDir.resolve("root/volumes").resolve(volumeId.toString());
    Path marker = volumeDir.resolve("data/marker.txt");
    Files.createDirectories(marker.getParent());
    Files.writeString(marker, "x");
    seedManagedVolume("vol", volumeId, volumeDir.toString());

    repositories.getVolumeRepository().deleteVolume(CATALOG + "." + SCHEMA + ".vol");

    assertThat(serverWorker().runOnce()).isTrue();
    assertThat(Files.exists(volumeDir)).isFalse();
    assertThat(findTask(volumeId)).isNull();
  }

  @Test
  void workerDeletesDroppedManagedVolumeFromS3() {
    s3.createBucket(b -> b.bucket(bucket));
    UUID volumeId = UUID.randomUUID();
    String location = "s3://" + bucket + "/root/volumes/" + volumeId;
    seedManagedVolume("vol", volumeId, location);
    // Users name the files in a volume, so their keys can have characters that are special in a
    // URI.
    putObjects(
        "root/volumes/" + volumeId,
        "data/part-0",
        "data/part-1",
        "_meta/index",
        "report #1.csv",
        "why?.csv",
        "100%25.csv",
        "a b+c.csv");
    s3.putObject(b -> b.bucket(bucket).key("root/volumes/other/keep"), RequestBody.fromString("x"));
    // Shares the volume id as a raw key prefix but is NOT under "<id>/": guards against a
    // regression that deletes on ".../volumes/<id>" without the trailing slash and so over-deletes
    // an adjacent volume's storage.
    s3.putObject(
        b -> b.bucket(bucket).key("root/volumes/" + volumeId + "-sibling/keep"),
        RequestBody.fromString("x"));

    repositories.getVolumeRepository().deleteVolume(CATALOG + "." + SCHEMA + ".vol");

    assertThat(s3BackedWorker().runOnce()).isTrue();
    assertThat(remainingKeys())
        .containsExactlyInAnyOrder(
            "root/volumes/other/keep", "root/volumes/" + volumeId + "-sibling/keep");
    assertThat(findTask(volumeId)).isNull();
  }

  @Test
  void workerCompletesWhenManagedVolumeStorageIsAlreadyEmpty() {
    s3.createBucket(b -> b.bucket(bucket));
    UUID volumeId = UUID.randomUUID();
    String location = "s3://" + bucket + "/root/volumes/" + volumeId;
    seedManagedVolume("vol", volumeId, location);
    // No objects under the volume prefix: the storage was already reclaimed (e.g. a retried or
    // duplicate task), so cleanup must still finish cleanly rather than fail on an empty prefix.
    s3.putObject(b -> b.bucket(bucket).key("root/volumes/other/keep"), RequestBody.fromString("x"));

    repositories.getVolumeRepository().deleteVolume(CATALOG + "." + SCHEMA + ".vol");

    assertThat(s3BackedWorker().runOnce()).isTrue();
    assertThat(remainingKeys()).containsExactly("root/volumes/other/keep");
    assertThat(findTask(volumeId)).isNull();
  }

  @Test
  void workerDeletesDroppedManagedTableFromLocalStorage() throws Exception {
    UUID tableId = UUID.randomUUID();
    Path tableDir = tempDir.resolve("root/tables").resolve(tableId.toString());
    Path marker = tableDir.resolve("data/marker.txt");
    Files.createDirectories(marker.getParent());
    Files.writeString(marker, "x");
    seedManagedTable("tbl", tableId, tableDir.toString());

    repositories.getTableRepository().deleteTable(CATALOG, SCHEMA, "tbl");

    assertThat(serverWorker().runOnce()).isTrue();
    assertThat(Files.exists(tableDir)).isFalse();
    assertThat(findTask(tableId)).isNull();
  }

  @Test
  void workerCompletesWhenManagedTableStorageIsAlreadyEmpty() {
    s3.createBucket(b -> b.bucket(bucket));
    UUID tableId = UUID.randomUUID();
    String location = "s3://" + bucket + "/root/tables/" + tableId;
    seedManagedTable("tbl", tableId, location);
    // No objects under the table prefix: the storage was already reclaimed (e.g. a retried or
    // duplicate task), so cleanup must still finish cleanly rather than fail on an empty prefix.
    s3.putObject(b -> b.bucket(bucket).key("root/tables/other/keep"), RequestBody.fromString("x"));

    repositories.getTableRepository().deleteTable(CATALOG, SCHEMA, "tbl");

    assertThat(s3BackedWorker().runOnce()).isTrue();
    assertThat(remainingKeys()).containsExactly("root/tables/other/keep");
    assertThat(findTask(tableId)).isNull();
  }

  @ParameterizedTest
  @CsvSource({"false,true,false", "true,true,false", "false,false,false", "false,true,true"})
  void registeredLocalCleanupUsesOriginalStorageBoundary(
      boolean replaceAncestor, boolean hasBoundary, boolean missingBoundary) throws Exception {
    UUID tableId = UUID.randomUUID();
    Path root = Files.createDirectory(tempDir.resolve("external"));
    Path directory = Files.createDirectories(root.resolve("adopted/table"));
    Files.writeString(directory.resolve("data.txt"), "original");
    sessionFactory.inTransaction(
        session ->
            session.persist(
                TableInfoDAO.builder()
                    .id(tableId)
                    .schemaId(schemaId)
                    .name("registered")
                    .type(TableType.MANAGED.getValue())
                    .dataSourceFormat(DataSourceFormat.ICEBERG.getValue())
                    .url(NormalizedURL.from(directory.toUri()).toString())
                    .registrationStorageRoot(NormalizedURL.from(root.toUri()).toString())
                    .createdAt(new Date())
                    .build()));
    Path outside = Files.createDirectories(tempDir.resolve("outside/table"));
    Path marker = Files.writeString(outside.resolve("keep.txt"), "keep");
    if (replaceAncestor) {
      Files.move(root.resolve("adopted"), root.resolve("original"));
      Files.createSymbolicLink(root.resolve("adopted"), outside.getParent());
    }

    Path unavailable = root.resolveSibling("unavailable");
    if (missingBoundary) {
      Files.move(root, unavailable);
    }
    repositories.getTableRepository().deleteTable(CATALOG, SCHEMA, "registered");
    if (!hasBoundary) {
      sessionFactory.inTransaction(
          session -> session.get(StorageCleanupTaskDAO.class, tableId).setStorageRoot(null));
    }
    assertThat(findTask(tableId).getResourceType()).isEqualTo(ManagedResourceType.REGISTERED_TABLE);
    assertThat(findTask(tableId).getStorageRoot())
        .isEqualTo(hasBoundary ? NormalizedURL.from(root.toUri()).toString() : null);
    assertThat(serverWorker().runOnce()).isTrue();
    assertThat(Files.readString(marker)).isEqualTo("keep");
    StorageCleanupTaskDAO task = findTask(tableId);
    if (replaceAncestor || !hasBoundary || missingBoundary) {
      assertThat(task.getCompletedAt()).isNull();
      assertThat(task.getFailureCount()).isOne();
      Path original =
          missingBoundary
              ? unavailable.resolve("adopted/table")
              : replaceAncestor ? root.resolve("original/table") : directory;
      assertThat(Files.readString(original.resolve("data.txt"))).isEqualTo("original");
      if (missingBoundary) {
        Files.move(unavailable, root);
        sessionFactory.inTransaction(
            session -> session.get(StorageCleanupTaskDAO.class, tableId).setLeaseExpiresAt(null));
        assertThat(serverWorker().runOnce()).isTrue();
        assertThat(findTask(tableId).getCompletedAt()).isNotNull();
        assertThat(directory).doesNotExist();
      }
    } else {
      assertThat(task.getCompletedAt()).isNotNull();
      assertThat(Files.exists(directory)).isFalse();
    }
  }

  @Test
  void workerDeletesDroppedManagedTableFromS3() {
    s3.createBucket(b -> b.bucket(bucket));
    UUID tableId = UUID.randomUUID();
    String location = "s3://" + bucket + "/root/tables/" + tableId;
    seedManagedTable("tbl", tableId, location);
    putObjects("root/tables/" + tableId, "_delta_log/00000000000000000000.json", "part-0.parquet");
    s3.putObject(b -> b.bucket(bucket).key("root/tables/other/keep"), RequestBody.fromString("x"));
    // Shares the table id as a raw key prefix but is NOT under "<id>/": guards against a
    // regression that deletes on ".../tables/<id>" without the trailing slash and so over-deletes
    // an adjacent table's storage.
    s3.putObject(
        b -> b.bucket(bucket).key("root/tables/" + tableId + "-sibling/keep"),
        RequestBody.fromString("x"));

    repositories.getTableRepository().deleteTable(CATALOG, SCHEMA, "tbl");

    assertThat(s3BackedWorker().runOnce()).isTrue();
    assertThat(remainingKeys())
        .containsExactlyInAnyOrder(
            "root/tables/other/keep", "root/tables/" + tableId + "-sibling/keep");
    assertThat(findTask(tableId)).isNull();
  }

  /**
   * The files of a dropped table are deleted although its external location was deleted with force
   * before the cleanup ran. Unlike the other S3 cases this one stubs nothing: the server looks up
   * the credential and builds the S3 client itself, from the location's endpoint and key pair.
   */
  @Test
  void workerDeletesDroppedTableAfterItsExternalLocationIsForceDeleted() {
    UUID tableId = dropTableUnderS3Location();

    repositories.getExternalLocationRepository().deleteExternalLocation(LOCATION, true);

    assertThat(serverWorker().runOnce()).isTrue();
    assertThat(remainingKeys()).containsExactly("root/tables/other/keep");
    assertThat(findTask(tableId)).isNull();
  }

  /** Deleting the credential with force as well abandons the cleanup and leaves the files. */
  @Test
  void forceDeletingTheCredentialTooLeavesTheFiles() {
    UUID tableId = dropTableUnderS3Location();

    repositories.getExternalLocationRepository().deleteExternalLocation(LOCATION, true);
    repositories.getCredentialRepository().deleteCredential(CREDENTIAL, true);

    assertThat(findTask(tableId)).isNull();
    assertThat(serverWorker().runOnce()).isFalse();
    assertThat(remainingKeys())
        .containsExactlyInAnyOrder(
            "root/tables/other/keep", "root/tables/" + tableId + "/part-0.parquet");
  }

  /**
   * A cleanup whose worker crashed is not abandoned when its credential is deleted with force. The
   * attempt after its lease expires abandons it, and leaves the files.
   */
  @Test
  void nextAttemptAbandonsTheCleanupOfADeletedCredential() {
    UUID tableId = dropTableUnderS3Location();
    repositories.getExternalLocationRepository().deleteExternalLocation(LOCATION, true);
    assertThat(
            repositories
                .getStorageCleanupTaskRepository()
                .claim(Duration.ofMinutes(5), Duration.ZERO))
        .isPresent();
    repositories.getCredentialRepository().deleteCredential(CREDENTIAL, true);
    assertThat(findTask(tableId)).isNotNull();
    sessionFactory.inTransaction(
        session ->
            session.find(StorageCleanupTaskDAO.class, tableId).setLeaseExpiresAt(new Date(0)));

    assertThat(serverWorker().runOnce()).isTrue();

    assertThat(findTask(tableId)).isNull();
    assertThat(remainingKeys())
        .containsExactlyInAnyOrder(
            "root/tables/other/keep", "root/tables/" + tableId + "/part-0.parquet");
  }

  @ParameterizedTest(name = "nested model cleanup: modelFirst={0}")
  @ValueSource(booleans = {true, false})
  void workerCompletesNestedModelCleanupInEitherOrder(boolean modelFirst) throws Exception {
    UUID modelId = UUID.randomUUID();
    UUID versionId = UUID.randomUUID();
    Path modelsDir =
        tempDir.resolve("root").resolve(ManagedResourceType.REGISTERED_MODEL.pathSegment());
    Path modelDir = modelsDir.resolve(modelId.toString());
    Path versionDir =
        modelDir
            .resolve(ManagedResourceType.MODEL_VERSION.pathSegment())
            .resolve(versionId.toString());
    Path siblingDir = modelsDir.resolve(UUID.randomUUID().toString());
    Files.createDirectories(versionDir);
    Files.createDirectories(siblingDir);
    Path modelMarker = Files.writeString(modelDir.resolve("model.txt"), "model data");
    Files.writeString(versionDir.resolve("version.txt"), "version data");
    Path siblingMarker = Files.writeString(siblingDir.resolve("keep.txt"), "sibling data");

    // Distinct, eligible timestamps make claim order deterministic without sleeps.
    persist(
        StorageCleanupTaskDAO.builder()
            .id(modelId)
            .name("model")
            .resourceType(ManagedResourceType.REGISTERED_MODEL)
            .storageLocation(modelDir.toUri().toString())
            .deletedAt(new Date(modelFirst ? 1 : 2))
            .build());
    persist(
        StorageCleanupTaskDAO.builder()
            .id(versionId)
            .name("1")
            .resourceType(ManagedResourceType.MODEL_VERSION)
            .storageLocation(versionDir.toUri().toString())
            .deletedAt(new Date(modelFirst ? 2 : 1))
            .build());

    try (StorageCleanupWorker worker = serverWorker()) {
      assertThat(worker.runOnce()).isTrue();
      assertThat(findTask(modelFirst ? modelId : versionId)).isNull();
      StorageCleanupTaskDAO pending = findTask(modelFirst ? versionId : modelId);
      assertThat(pending).isNotNull();
      assertThat(pending.getFailureCount()).isZero();
      assertThat(pending.getLeaseToken()).isNull();
      assertThat(versionDir).doesNotExist();
      if (modelFirst) {
        assertThat(modelDir).doesNotExist();
      } else {
        assertThat(Files.readString(modelMarker)).isEqualTo("model data");
      }
      assertThat(Files.readString(siblingMarker)).isEqualTo("sibling data");

      // Each task must finish on its first attempt, even if its directory is already gone.
      assertThat(worker.runOnce()).isTrue();
      assertThat(findTask(modelId)).isNull();
      assertThat(findTask(versionId)).isNull();
      assertThat(modelDir).doesNotExist();
      assertThat(Files.readString(siblingMarker)).isEqualTo("sibling data");
      assertThat(worker.runOnce()).isFalse();
    }
  }

  /**
   * Creates an external location on s3mock with its credential, then stores and drops a managed
   * table under it.
   */
  private UUID dropTableUnderS3Location() {
    s3.createBucket(b -> b.bucket(bucket));
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
      repositories
          .getCredentialRepository()
          .addCredential(
              new CreateCredentialRequest()
                  .name(CREDENTIAL)
                  .purpose(CredentialPurpose.STORAGE)
                  .s3CompatibleAccessKey(
                      new S3CompatibleAccessKeyRequest()
                          .accessKeyId("test-key")
                          .secretAccessKey("test-secret")));
      repositories
          .getExternalLocationRepository()
          .addExternalLocation(
              new CreateExternalLocation()
                  .name(LOCATION)
                  .url("s3://" + bucket + "/root")
                  .credentialName(CREDENTIAL)
                  .endpoint("http://localhost:" + S3_MOCK.getHttpPort())
                  .pathStyleAccess(true));
    }
    UUID tableId = UUID.randomUUID();
    seedManagedTable("tbl", tableId, "s3://" + bucket + "/root/tables/" + tableId);
    putObjects("root/tables/" + tableId, "part-0.parquet");
    putObjects("root/tables/other", "keep");
    repositories.getTableRepository().deleteTable(CATALOG, SCHEMA, "tbl");
    return tableId;
  }

  /**
   * Real FileOperations: local (file://) cleanup resolves to SimpleLocalFileIO, no credentials, and
   * S3 cleanup uses the credential that the server finds for the path.
   */
  private StorageCleanupWorker serverWorker() {
    return new StorageCleanupWorker(
        repositories.getStorageCleanupTaskRepository(),
        repositories.getFileOperations(),
        Clock.systemUTC(),
        workerProperties(),
        UnityCatalogMetrics.noop());
  }

  /** Stubbed FileOperations that points the cleanup S3FileIO at the s3mock client. */
  private StorageCleanupWorker s3BackedWorker() {
    FileOperations fileOperations = mock(FileOperations.class);
    when(fileOperations.getCleanupFileIO(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              NormalizedURL location = invocation.getArgument(0);
              return new InterruptiblePrefixOperations(
                  new S3FileIO(() -> s3), location + "/", CooperativeDeadline.NO_DEADLINE);
            });
    return new StorageCleanupWorker(
        repositories.getStorageCleanupTaskRepository(),
        fileOperations,
        Clock.systemUTC(),
        workerProperties(),
        UnityCatalogMetrics.noop());
  }

  private void putObjects(String prefix, String... suffixes) {
    for (String suffix : suffixes) {
      String key = prefix + "/" + suffix;
      s3.putObject(b -> b.bucket(bucket).key(key), RequestBody.fromString("x"));
    }
  }

  private List<String> remainingKeys() {
    return s3.listObjectsV2(b -> b.bucket(bucket)).contents().stream().map(o -> o.key()).toList();
  }

  private StorageCleanupTaskDAO findTask(UUID resourceId) {
    return StorageCleanupTestSupport.findTask(sessionFactory, resourceId);
  }

  private UUID seedNamespace() {
    UUID catalogId = UUID.randomUUID();
    UUID newSchemaId = UUID.randomUUID();
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          session.persist(
              CatalogInfoDAO.builder().id(catalogId).name(CATALOG).createdAt(new Date()).build());
          session.persist(
              SchemaInfoDAO.builder()
                  .id(newSchemaId)
                  .catalogId(catalogId)
                  .name(SCHEMA)
                  .createdAt(new Date())
                  .build());
          return null;
        },
        "seed namespace",
        /* readOnly= */ false);
    return newSchemaId;
  }

  private void seedManagedVolume(String name, UUID volumeId, String location) {
    persist(
        VolumeInfoDAO.builder()
            .id(volumeId)
            .schemaId(schemaId)
            .name(name)
            .volumeType(VolumeType.MANAGED.getValue())
            .storageLocation(location)
            .createdAt(new Date())
            .build());
  }

  private void seedManagedTable(String name, UUID tableId, String location) {
    persist(
        TableInfoDAO.builder()
            .id(tableId)
            .schemaId(schemaId)
            .name(name)
            .type(TableType.MANAGED.getValue())
            .dataSourceFormat(DataSourceFormat.DELTA.getValue())
            .url(location)
            .createdAt(new Date())
            .build());
  }

  private void persist(Object dao) {
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          session.persist(dao);
          return null;
        },
        "seed resource",
        /* readOnly= */ false);
  }

  private static ServerProperties testServerProperties() {
    Properties properties = new Properties();
    properties.setProperty("server.env", "test");
    properties.setProperty(
        Property.CREDENTIAL_ENCRYPTION_KEY.getKey(), TestUtils.CREDENTIAL_ENCRYPTION_KEY);
    return new ServerProperties(properties);
  }

  private static ServerProperties workerProperties() {
    ServerProperties serverProperties = mock(ServerProperties.class);
    when(serverProperties.getStorageCleanupPollInterval()).thenReturn(Duration.ofMinutes(1));
    when(serverProperties.getStorageCleanupLeaseDuration()).thenReturn(Duration.ofMinutes(5));
    when(serverProperties.getStorageCleanupAttemptTimeout()).thenReturn(Duration.ofSeconds(20));
    when(serverProperties.getStorageCleanupInitialDelay()).thenReturn(Duration.ZERO);
    when(serverProperties.getStorageCleanupRetryBackoff()).thenReturn(Duration.ofMinutes(1));
    return serverProperties;
  }
}
