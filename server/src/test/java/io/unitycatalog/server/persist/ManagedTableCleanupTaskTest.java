package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.auth.AllowingAuthorizer;
import io.unitycatalog.server.cleanup.StorageCleanupTestSupport;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsIamRoleRequest;
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CreateExternalLocation;
import io.unitycatalog.server.model.CreateTable;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.GcpOauthToken;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.ColumnInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StorageCleanupTaskDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.IcebergRestCatalogService;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.iceberg.MetadataService;
import io.unitycatalog.server.service.iceberg.TableConfigService;
import io.unitycatalog.server.testdatabase.SupportedDatabase;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ObjectName;
import io.unitycatalog.server.utils.ServerProperties;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.function.Consumer;
import java.util.function.Function;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

class ManagedTableCleanupTaskTest {
  private static final String CATALOG = "catalog";
  private static final String SCHEMA = "schema";

  @TempDir Path tempDir;

  private SessionFactory sessionFactory;
  @TempDatabase private TestDatabase testDatabase;
  private Repositories repositories;
  private ServerProperties serverProperties;
  private UUID schemaId;

  @BeforeEach
  void setUp() {
    Properties properties = new Properties();
    properties.setProperty("server.env", "test");
    StorageCleanupTestSupport.captureAuditRecords(properties);
    serverProperties = new ServerProperties(properties);
    sessionFactory = testDatabase.sessionFactory();
    repositories = StorageCleanupTestSupport.auditedRepositories(sessionFactory, serverProperties);

    UUID catalogId = UUID.randomUUID();
    schemaId = UUID.randomUUID();
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          session.persist(
              CatalogInfoDAO.builder().id(catalogId).name(CATALOG).createdAt(new Date()).build());
          session.persist(
              SchemaInfoDAO.builder()
                  .id(schemaId)
                  .catalogId(catalogId)
                  .name(SCHEMA)
                  .createdAt(new Date())
                  .build());
          return null;
        },
        "Failed to create test namespace",
        /* readOnly= */ false);
  }

  @AfterEach
  void tearDown() {
    // Every test here, including the rolled-back and cascading drops, records exactly its tasks.
    StorageCleanupTestSupport.assertQueueCleanupRecordsMatchTasks(sessionFactory);
  }

  @ParameterizedTest
  @ValueSource(strings = {"schema", "catalog"})
  void namespaceDeletionWaitsForRegisteredTableInsertion(String kind) throws Exception {
    UUID id = UUID.randomUUID();
    String boundary = NormalizedURL.from(tempDir.toUri()).toString();
    TableInfoDAO table =
        TableInfoDAO.builder()
            .id(id)
            .schemaId(schemaId)
            .name("registering")
            .type("MANAGED")
            .dataSourceFormat("ICEBERG")
            .url(boundary + "/adopted")
            .registrationStorageRoot(boundary)
            .createdAt(new Date())
            .build();
    Consumer<Session> insert =
        session -> {
          UUID catalogId = session.get(SchemaInfoDAO.class, schemaId).getCatalogId();
          RepositoryUtils.getForUpdate(session, CatalogInfoDAO.class, catalogId);
          RepositoryUtils.getForUpdate(session, SchemaInfoDAO.class, schemaId);
          session.persist(table);
        };
    if (kind.equals("schema")) {
      assertThatThrownBy(
              () ->
                  testDatabase.runBlockedByHeldWrite(
                      insert,
                      () ->
                          repositories
                              .getSchemaRepository()
                              .deleteSchema(CATALOG + "." + SCHEMA, false)))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION));
      assertThat(findTable(id)).isNotNull();
      assertThat(findTask(id)).isNull();
    } else {
      testDatabase.runBlockedByHeldWrite(
          insert, () -> repositories.getCatalogRepository().deleteCatalog(CATALOG, true));
      assertThat(findTable(id)).isNull();
      StorageCleanupTaskDAO task = findTask(id);
      assertThat(task).isNotNull();
      assertThat(task.getResourceType()).isEqualTo(ManagedResourceType.REGISTERED_TABLE);
      assertThat(task.getStorageRoot()).isEqualTo(boundary);
    }
  }

  @Test
  void cancelledRegistrationRollsBackAfterWaitingForAllocationLock() {
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    UUID catalogId;
    try (Session session = sessionFactory.openSession()) {
      catalogId = session.get(SchemaInfoDAO.class, schemaId).getCatalogId();
    }
    NormalizedURL boundary = NormalizedURL.from(tempDir.toUri());
    var storage =
        new ExternalLocationUtils.RegistrationStorage(
            boundary, catalogId, schemaId, Optional.empty(), Optional.empty());
    ServiceRequestContext context = ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/"));
    assertThatThrownBy(
            () ->
                testDatabase.runBlockedByHeldWrite(
                    ExternalLocationUtils::lockStorageAllocation,
                    () -> {
                      context.cancel();
                      context.whenRequestCancelled().join();
                    },
                    () -> {
                      try (SafeCloseable ignored = context.push()) {
                        return repositories
                            .getTableRepository()
                            .registerTableForIceberg(
                                new CreateTable()
                                    .catalogName(CATALOG)
                                    .schemaName(SCHEMA)
                                    .name("cancelled")
                                    .tableType(TableType.MANAGED)
                                    .dataSourceFormat(DataSourceFormat.ICEBERG)
                                    .columns(List.of())
                                    .storageLocation(boundary + "/adopted"),
                                NormalizedURL.from(boundary + "/adopted/metadata/v1.metadata.json"),
                                storage);
                      }
                    }))
        .isInstanceOf(BaseException.class)
        .hasCauseInstanceOf(CancellationException.class);
    try (Session session = sessionFactory.openSession()) {
      assertThat(session.createSelectionQuery("FROM TableInfoDAO", TableInfoDAO.class).list())
          .isEmpty();
    }
  }

  @Test
  void localAndCloudManagedDropsCreateTasksThroughBothRepositoryEntryPoints() throws Exception {
    TableInfoDAO local =
        createTable(
            "local_table",
            TableType.MANAGED,
            id -> tempDir.resolve("__unitystorage/tables").resolve(id.toString()).toString());
    Path localData = Path.of(local.getUrl()).resolve("part-00000");
    Files.createDirectories(localData.getParent());
    Files.writeString(localData, "data");
    Date beforeDrop = databaseNow();
    repositories.getTableRepository().deleteTable(CATALOG + "." + SCHEMA + ".local_table");
    assertDroppedWithTask(local, beforeDrop);
    assertThat(localData).exists();

    TableInfoDAO s3 =
        createTable(
            "s3_table", TableType.MANAGED, id -> "s3://bucket/root/unused/../tables/" + id + "///");
    beforeDrop = databaseNow();
    repositories.getTableRepository().deleteTable(CATALOG, SCHEMA, "s3_table");
    assertDroppedWithTask(s3, beforeDrop);

    TableInfoDAO gcs =
        createTable("gcs_table", TableType.MANAGED, id -> "gs://bucket/root/tables/" + id);
    beforeDrop = databaseNow();
    repositories.getTableRepository().deleteTable(CATALOG, SCHEMA, "gcs_table");
    assertDroppedWithTask(gcs, beforeDrop);

    for (String scheme : List.of("abfs", "abfss")) {
      TableInfoDAO adls =
          createTable(
              scheme + "_table",
              TableType.MANAGED,
              id -> scheme + "://container@account.dfs.core.windows.net/root/tables/" + id);
      beforeDrop = databaseNow();
      repositories.getTableRepository().deleteTable(CATALOG, SCHEMA, adls.getName());
      assertDroppedWithTask(adls, beforeDrop);
    }
  }

  @Test
  void externalTableDropsDoNotCreateTasks() {
    TableInfoDAO external =
        createTable(
            "external_table",
            TableType.EXTERNAL,
            id -> tempDir.resolve("external").resolve(id.toString()).toString());

    repositories.getTableRepository().deleteTable(CATALOG, SCHEMA, external.getName());

    // findTask == null is the real guard: an external drop queues no cleanup task, so the worker
    // never touches its files. (No synchronous delete happens for any drop, managed or external.)
    assertThat(findTable(external.getId())).isNull();
    assertThat(findTask(external.getId())).isNull();
  }

  @Test
  void cascadingSchemaDropQueuesCleanupForManagedTablesOnly() {
    TableInfoDAO managed =
        createTable(
            "managed_cascade",
            TableType.MANAGED,
            id -> tempDir.resolve("__unitystorage/tables").resolve(id.toString()).toString());
    TableInfoDAO external =
        createTable(
            "external_cascade",
            TableType.EXTERNAL,
            id -> tempDir.resolve("external").resolve(id.toString()).toString());
    Date beforeDrop = databaseNow();

    // A force schema drop cascades each child through TableRepository.deleteTable(session, ...),
    // the same entry point a direct drop uses, so managed children still queue a cleanup task and
    // external children still queue none.
    repositories.getSchemaRepository().deleteSchema(CATALOG + "." + SCHEMA, /* force= */ true);

    assertDroppedWithTask(managed, beforeDrop);
    assertThat(findTable(external.getId())).isNull();
    assertThat(findTask(external.getId())).isNull();
    // Exactly one task: the managed child queued one, the external child queued none. Guards
    // against a future change queueing a second task with a different id (the resource_id primary
    // key only blocks a duplicate id).
    assertThat(allTasks()).hasSize(1);
  }

  @Test
  void taskInsertFailureRollsBackTableDeletion() {
    TableInfoDAO table =
        createTable("rollback_table", TableType.MANAGED, id -> "s3://bucket/root/tables/" + id);
    String existingTaskLocation = "s3://bucket/existing/tables/" + table.getId();
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          repositories
              .getStorageCleanupTaskRepository()
              .create(
                  session,
                  ManagedResourceType.TABLE,
                  table.getId(),
                  table.getName(),
                  existingTaskLocation);
          return null;
        },
        "Failed to create existing cleanup task",
        /* readOnly= */ false);

    assertThatThrownBy(
            () -> repositories.getTableRepository().deleteTable(CATALOG, SCHEMA, table.getName()))
        .isInstanceOf(BaseException.class);

    // The rollback is what these assertions prove: the table delete and the duplicate task insert
    // share one transaction, so the insert failure must undo both writes. The table row is still
    // present, and the pre-existing task keeps its original location.
    assertThat(findTable(table.getId())).isNotNull();
    assertThat(findTask(table.getId()).getStorageLocation()).isEqualTo(existingTaskLocation);
  }

  @Test
  void dropBlockedByCommitLockIsUnavailable() {
    TableInfoDAO table = createTableWithColumn("locked_table");
    TableRepository impatientTables = impatientRepositories().getTableRepository();

    try (Session commit = sessionFactory.openSession()) {
      Transaction tx = commit.beginTransaction();
      lockAndReplaceColumns(commit, table);
      // The drop stops at the table lock and fails as UNAVAILABLE, which every API reports as a
      // retriable 503 (see ErrorCodeTest). A drop that deleted the columns before taking the lock
      // would block on the column rows this commit replaced and fail as INTERNAL instead.
      assertThatThrownBy(() -> impatientTables.deleteTable(CATALOG, SCHEMA, table.getName()))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE));
      tx.rollback();
    }
    assertThat(findTable(table.getId())).isNotNull();
  }

  @Test
  void forceSchemaDeleteBlockedByCommitLockDeletesNothing() {
    TableInfoDAO table = createTableWithColumn("locked_table");
    SchemaRepository impatientSchemas = impatientRepositories().getSchemaRepository();

    try (Session commit = sessionFactory.openSession()) {
      Transaction tx = commit.beginTransaction();
      lockAndReplaceColumns(commit, table);
      // One locked table fails the whole force delete, which runs in a single transaction.
      assertThatThrownBy(() -> impatientSchemas.deleteSchema(CATALOG + "." + SCHEMA, true))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE));
      tx.rollback();
    }
    assertThat(findTable(table.getId())).isNotNull();
    try (Session session = sessionFactory.openSession()) {
      assertThat(session.get(SchemaInfoDAO.class, schemaId)).isNotNull();
    }
  }

  @Test
  void unregisterReadsCloudMetadataWithOneDatabaseConnection() throws Exception {
    TableInfoDAO table =
        createTable("cloud_unregister", TableType.MANAGED, id -> "gs://bucket/tables/" + id);
    String metadataLocation = table.getUrl() + "/metadata/00000.metadata.json";
    setIcebergState(table, TableType.MANAGED, DataSourceFormat.ICEBERG, metadataLocation);
    Path metadataFile = tempDir.resolve("00000.metadata.json");
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            table.getUrl(),
            Map.of());
    TableMetadataParser.write(
        metadata, org.apache.iceberg.Files.localOutput(metadataFile.toFile()));
    InputFile input = spy(org.apache.iceberg.Files.localInput(metadataFile.toFile()));
    doReturn(metadataLocation).when(input).location();
    CloudCredentialVendor cloudVendor = mock();
    when(cloudVendor.vendCredential(any()))
        .thenReturn(
            new TemporaryCredentials().gcpOauthToken(new GcpOauthToken().oauthToken("test-token")));
    Properties poolProperties = testDatabase.hibernateProperties();
    poolProperties.setProperty("hibernate.hikari.maximumPoolSize", "1");
    poolProperties.setProperty("hibernate.hikari.minimumIdle", "1");
    poolProperties.setProperty("hibernate.hikari.connectionTimeout", "500");
    SessionFactory singleConnection =
        testDatabase.openHibernateConfigurator(poolProperties).getSessionFactory();
    Repositories cloudRepositories =
        new Repositories(
            singleConnection,
            serverProperties,
            cloudVendor,
            operations -> {
              FileOperations decorated = spy(operations);
              doAnswer(
                      invocation -> {
                        // Keep credential lookup and FileIO construction real; only file reads stay
                        // local.
                        FileIO fileIO = spy((FileIO) invocation.callRealMethod());
                        doReturn(input).when(fileIO).newInputFile(metadataLocation);
                        return fileIO;
                      })
                  .when(decorated)
                  .getFileIO(NormalizedURL.from(table.getUrl()), CredentialContext.READ_ONLY);
              return decorated;
            });
    FileOperations operations = cloudRepositories.getFileOperations();
    IcebergRestCatalogService service =
        new IcebergRestCatalogService(
            new AllowingAuthorizer(),
            new TableConfigService(operations),
            new MetadataService(operations),
            cloudRepositories,
            serverProperties);

    LoadTableResponse response =
        service.unregisterTable(
            ObjectName.of(CATALOG), ObjectName.of(SCHEMA), ObjectName.of(table.getName()));

    assertThat(response.metadataLocation()).isEqualTo(metadataLocation);
    assertThat(response.tableMetadata().uuid()).isEqualTo(metadata.uuid());
    assertThat(findTable(table.getId())).isNull();
    assertThat(allTasks()).isEmpty();
    verify(cloudVendor, atLeastOnce()).vendCredential(any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void registrationBuildsCloudFileIOAndResponseWithOneConnection(boolean externalLocation)
      throws Exception {
    String root =
        externalLocation
            ? "gs://bucket/warehouse/orders"
            : "gs://bucket/warehouse/__unitystorage/orders";
    String metadataLocation = root + "/metadata/00000.metadata.json";
    Path metadataFile = tempDir.resolve("00000.metadata.json");
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            root,
            Map.of());
    TableMetadataParser.write(
        metadata, org.apache.iceberg.Files.localOutput(metadataFile.toFile()));
    InputFile input = spy(org.apache.iceberg.Files.localInput(metadataFile.toFile()));
    doReturn(metadataLocation).when(input).location();
    byte[] original = Files.readAllBytes(metadataFile);
    Properties poolProperties = testDatabase.hibernateProperties();
    poolProperties.setProperty("hibernate.hikari.maximumPoolSize", "1");
    poolProperties.setProperty("hibernate.hikari.minimumIdle", "1");
    poolProperties.setProperty("hibernate.hikari.connectionTimeout", "500");
    SessionFactory singleConnection =
        testDatabase.openHibernateConfigurator(poolProperties).getSessionFactory();
    CloudCredentialVendor cloudVendor = mock();
    when(cloudVendor.vendCredential(any()))
        .thenReturn(
            new TemporaryCredentials().gcpOauthToken(new GcpOauthToken().oauthToken("test-token")));
    Properties properties = new Properties();
    properties.setProperty("server.env", "test");
    properties.setProperty("storage-root.tables", "gs://bucket/warehouse");
    ServerProperties cloudProperties = new ServerProperties(properties);
    Repositories cloudRepositories =
        new Repositories(
            singleConnection,
            cloudProperties,
            cloudVendor,
            operations -> {
              FileOperations decorated = spy(operations);
              doAnswer(
                      invocation -> {
                        FileIO fileIO = spy((FileIO) invocation.callRealMethod());
                        doReturn(input).when(fileIO).newInputFile(metadataLocation);
                        return fileIO;
                      })
                  .when(decorated)
                  .getFileIO(any(), any(), any());
              return decorated;
            });
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
      cloudRepositories.getMetastoreRepository().initMetastoreIfNeeded();
      if (externalLocation) {
        cloudRepositories
            .getCredentialRepository()
            .addCredential(
                new CreateCredentialRequest()
                    .name("storage")
                    .purpose(CredentialPurpose.STORAGE)
                    .awsIamRole(
                        new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/storage")));
        cloudRepositories
            .getExternalLocationRepository()
            .addExternalLocation(
                new CreateExternalLocation()
                    .name("warehouse")
                    .url("gs://bucket/warehouse")
                    .credentialName("storage"));
      }
      FileOperations operations = cloudRepositories.getFileOperations();
      IcebergRestCatalogService service =
          new IcebergRestCatalogService(
              new AllowingAuthorizer(),
              new TableConfigService(operations),
              new MetadataService(operations),
              cloudRepositories,
              cloudProperties);
      LoadTableResponse response =
          service.registerTable(
              ObjectName.of(CATALOG),
              ObjectName.of(SCHEMA),
              ImmutableRegisterTableRequest.builder()
                  .name("registered")
                  .metadataLocation(metadataLocation)
                  .build());
      assertThat(response.tableMetadata().uuid()).isEqualTo(metadata.uuid());
      assertThat(response.config()).containsEntry("gcs.oauth2.token", "test-token");
      assertThat(
              cloudRepositories
                  .getTableRepository()
                  .getTable(CATALOG + "." + SCHEMA + ".registered")
                  .getStorageLocation())
          .isEqualTo(root);
    }
    ArgumentCaptor<CredentialContext> contexts = ArgumentCaptor.forClass(CredentialContext.class);
    verify(cloudVendor, times(2)).vendCredential(contexts.capture());
    assertThat(contexts.getAllValues())
        .allSatisfy(
            context -> {
              assertThat(context.getCredentialDAO().isPresent()).isEqualTo(externalLocation);
              assertThat(context.getLocations())
                  .containsExactly(NormalizedURL.from(metadata.location()));
            });
    assertThat(Files.readAllBytes(metadataFile)).isEqualTo(original);
  }

  @Test
  void unregisterWaitingForCommitRejectsStaleMetadataThenSucceedsOnRetry() throws Exception {
    TableInfoDAO table = createTableWithColumn("unregister");
    setIcebergState(table, TableType.MANAGED, DataSourceFormat.ICEBERG, "metadata-before.json");
    TableRepository tables = repositories.getTableRepository();
    TableRepository.IcebergTableState before =
        tables.getManagedIcebergTableState(CATALOG, SCHEMA, table.getName());
    assertThatThrownBy(
            () ->
                testDatabase.runBlockedByHeldWrite(
                    commit -> {
                      lockAndReplaceColumns(commit, table);
                      commit
                          .get(TableInfoDAO.class, table.getId())
                          .setIcebergMetadataLocation("metadata-final.json");
                    },
                    () ->
                        tables.unregisterManagedIcebergTable(
                            CATALOG,
                            SCHEMA,
                            table.getName(),
                            before.tableId(),
                            before.metadataLocation())))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE))
        .hasMessage(
            "Table changed while reading metadata: catalog.schema.unregister; retry unregister.");
    assertThat(findTable(table.getId()).getIcebergMetadataLocation())
        .isEqualTo("metadata-final.json");
    assertThat(allTasks()).isEmpty();

    TableRepository.IcebergTableState current =
        tables.getManagedIcebergTableState(CATALOG, SCHEMA, table.getName());
    TableInfoDAO unregistered =
        tables.unregisterManagedIcebergTable(
            CATALOG, SCHEMA, table.getName(), current.tableId(), current.metadataLocation());

    assertThat(unregistered.getIcebergMetadataLocation()).isEqualTo("metadata-final.json");
    assertThat(findTable(table.getId())).isNull();
    assertThat(allTasks()).isEmpty();
  }

  @Test
  void unregisterRejectsAReplacementTableWithTheSameMetadataPointer() {
    TableInfoDAO original = createTableWithColumn("replaced");
    setIcebergState(original, TableType.MANAGED, DataSourceFormat.ICEBERG, "metadata.json");
    TableRepository tables = repositories.getTableRepository();
    tables.unregisterManagedIcebergTable(
        CATALOG, SCHEMA, original.getName(), original.getId(), "metadata.json");
    TableInfoDAO replacement = createTableWithColumn(original.getName());
    setIcebergState(replacement, TableType.MANAGED, DataSourceFormat.ICEBERG, "metadata.json");

    assertThatThrownBy(
            () ->
                tables.unregisterManagedIcebergTable(
                    CATALOG, SCHEMA, original.getName(), original.getId(), "metadata.json"))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE))
        .hasMessage(
            "Table changed while reading metadata: catalog.schema.replaced; retry unregister.");
    assertThat(findTable(replacement.getId())).isNotNull();
    assertThat(allTasks()).isEmpty();
  }

  @Test
  void unregisterRejectsOtherTypesAndMissingMetadata() {
    TableInfoDAO table = createTableWithColumn("unsupported");
    TableRepository tables = repositories.getTableRepository();
    for (TableType type : List.of(TableType.MANAGED, TableType.EXTERNAL)) {
      for (DataSourceFormat format : List.of(DataSourceFormat.ICEBERG, DataSourceFormat.DELTA)) {
        if (type == TableType.MANAGED && format == DataSourceFormat.ICEBERG) {
          continue;
        }
        setIcebergState(table, type, format, "metadata.json");
        for (Runnable operation :
            List.<Runnable>of(
                () -> tables.getManagedIcebergTableState(CATALOG, SCHEMA, table.getName()),
                () ->
                    tables.unregisterManagedIcebergTable(
                        CATALOG, SCHEMA, table.getName(), table.getId(), "metadata.json"))) {
          assertThatThrownBy(operation::run)
              .isInstanceOfSatisfying(
                  BaseException.class,
                  e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
              .hasMessage(
                  "Only managed Iceberg tables can be unregistered: catalog.schema.unsupported");
        }
        assertThat(findTable(table.getId())).isNotNull();
      }
    }
    setIcebergState(table, TableType.MANAGED, DataSourceFormat.ICEBERG, null);
    assertThatThrownBy(() -> tables.getManagedIcebergTableState(CATALOG, SCHEMA, table.getName()))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.TABLE_NOT_FOUND))
        .hasMessage("Table not found: " + table.getName());
    for (String name : List.of(table.getName(), "missing")) {
      assertThatThrownBy(
              () ->
                  tables.unregisterManagedIcebergTable(
                      CATALOG, SCHEMA, name, table.getId(), "metadata.json"))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.TABLE_NOT_FOUND))
          .hasMessage("Table not found: " + name);
    }
    assertThat(findTable(table.getId())).isNotNull();
    assertThat(allTasks()).isEmpty();
  }

  @Test
  void commitReadBeforeUnregisterCannotCommitAfterIt() {
    TableInfoDAO table = createTableWithColumn("unregistered");
    setIcebergState(table, TableType.MANAGED, DataSourceFormat.ICEBERG, "metadata.json");
    TableRepository tables = spy(repositories.getTableRepository());
    doAnswer(
            invocation -> {
              TableInfoDAO read = (TableInfoDAO) invocation.callRealMethod();
              assertThat(read.getId()).isEqualTo(table.getId());
              repositories
                  .getTableRepository()
                  .unregisterManagedIcebergTable(
                      CATALOG, SCHEMA, table.getName(), table.getId(), "metadata.json");
              return read;
            })
        .when(tables)
        .findBySchemaIdAndName(any(), eq(schemaId), eq(table.getName()));

    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
      assertThatThrownBy(
              () ->
                  tables.commitIcebergTable(
                      CATALOG,
                      SCHEMA,
                      table.getName(),
                      "metadata.json",
                      NormalizedURL.from(table.getUrl() + "/metadata-final.json"),
                      List.of(),
                      Map.of()))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.TABLE_NOT_FOUND))
          .hasMessage("Table not found: catalog.schema.unregistered");
    }
    assertThat(findTable(table.getId())).isNull();
    assertThat(allTasks()).isEmpty();
  }

  private void setIcebergState(
      TableInfoDAO table, TableType type, DataSourceFormat format, String metadataLocation) {
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TableInfoDAO dao = session.get(TableInfoDAO.class, table.getId());
          dao.setType(type.getValue());
          dao.setDataSourceFormat(format.getValue());
          dao.setIcebergMetadataLocation(metadataLocation);
          return null;
        },
        "Failed to set test Iceberg table state",
        /* readOnly= */ false);
  }

  @Test
  void commitOnATableDroppedAfterItWasReadIsNotFound() {
    TableInfoDAO table = createTableWithColumn("dropped_table");
    String fullName = CATALOG + "." + SCHEMA + "." + table.getName();

    try (Session commit = sessionFactory.openSession()) {
      Transaction tx = commit.beginTransaction();
      TableInfoDAO read = commit.get(TableInfoDAO.class, table.getId());
      // The drop commits before this commit takes the lock; reading takes no lock, so it does not
      // wait.
      repositories.getTableRepository().deleteTable(CATALOG, SCHEMA, table.getName());
      assertThatThrownBy(
              () ->
                  RepositoryUtils.lockTableForCommit(
                      commit,
                      read,
                      read.getId(),
                      Optional.of(fullName),
                      ErrorCode.UPDATE_REQUIREMENT_CONFLICT))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.TABLE_NOT_FOUND))
          .hasMessage("Table not found: " + fullName);
      tx.rollback();
    }
  }

  /**
   * Repositories on this database whose connections give up waiting for a lock quickly (50 ms; 1 s
   * on MySQL, its minimum).
   */
  private Repositories impatientRepositories() {
    Properties impatient = testDatabase.hibernateProperties();
    impatient.setProperty("hibernate.hbm2ddl.auto", "none");
    // Set on the URL, not with SET: a PostgreSQL SET is undone when its transaction rolls back.
    impatient.setProperty(
        "hibernate.connection.url",
        testDatabase.jdbcUrl()
            + switch (SupportedDatabase.selected()) {
              case H2 -> ";LOCK_TIMEOUT=50";
              case POSTGRES_18 -> "?options=-c%20lock_timeout%3D50";
              case MYSQL_8 -> "?sessionVariables=innodb_lock_wait_timeout=1";
            });
    return StorageCleanupTestSupport.auditedRepositories(
        testDatabase.openHibernateConfigurator(impatient).getSessionFactory(), serverProperties);
  }

  /** Takes the table lock in {@code commit} and, like a commit, replaces the table's columns. */
  private static void lockAndReplaceColumns(Session commit, TableInfoDAO table) {
    TableInfoDAO locked = commit.get(TableInfoDAO.class, table.getId());
    RepositoryUtils.lockTableForCommit(
        commit, locked, locked.getId(), Optional.empty(), ErrorCode.UPDATE_REQUIREMENT_CONFLICT);
    locked.getColumns().clear();
    commit.flush();
    locked.getColumns().add(column(locked, "replacement"));
    commit.flush();
  }

  private TableInfoDAO createTableWithColumn(String name) {
    TableInfoDAO table =
        createTable(
            name,
            TableType.EXTERNAL,
            id -> tempDir.resolve("external").resolve(id.toString()).toString());
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          session.persist(column(session.get(TableInfoDAO.class, table.getId()), "original"));
          return null;
        },
        "Failed to add test column",
        /* readOnly= */ false);
    return table;
  }

  private static ColumnInfoDAO column(TableInfoDAO table, String name) {
    return ColumnInfoDAO.builder()
        .id(UUID.randomUUID())
        .name(name)
        .table(table)
        .ordinalPosition((short) 0)
        .typeText("int")
        .typeJson("{\"name\":\"" + name + "\",\"type\":\"integer\",\"nullable\":true}")
        .typeName("INT")
        .nullable(true)
        .build();
  }

  private TableInfoDAO createTable(
      String name, TableType tableType, Function<UUID, String> location) {
    UUID tableId = UUID.randomUUID();
    TableInfoDAO table =
        TableInfoDAO.builder()
            .id(tableId)
            .schemaId(schemaId)
            .name(name)
            .type(tableType.getValue())
            .dataSourceFormat(DataSourceFormat.DELTA.getValue())
            .url(location.apply(tableId))
            .createdAt(new Date())
            .build();
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          session.persist(table);
          return table;
        },
        "Failed to create test table",
        /* readOnly= */ false);
  }

  private void assertDroppedWithTask(TableInfoDAO table, Date beforeDrop) {
    StorageCleanupTaskDAO task = findTask(table.getId());
    assertThat(findTable(table.getId())).isNull();
    assertThat(task).isNotNull();
    assertThat(task.getId()).isEqualTo(table.getId());
    assertThat(task.getName()).isEqualTo(table.getName());
    assertThat(task.getResourceType()).isEqualTo(ManagedResourceType.TABLE);
    assertThat(task.getStorageLocation()).isEqualTo(NormalizedURL.normalize(table.getUrl()));
    assertThat(task.getDeletedAt().getTime())
        .isBetween(beforeDrop.getTime(), databaseNow().getTime());
  }

  private TableInfoDAO findTable(UUID id) {
    try (var session = sessionFactory.openSession()) {
      return session.get(TableInfoDAO.class, id);
    }
  }

  private Date databaseNow() {
    return StorageCleanupTestSupport.databaseNow(sessionFactory);
  }

  private StorageCleanupTaskDAO findTask(UUID id) {
    return StorageCleanupTestSupport.findTask(sessionFactory, id);
  }

  private List<StorageCleanupTaskDAO> allTasks() {
    return StorageCleanupTestSupport.allTasks(sessionFactory);
  }
}
