package io.unitycatalog.server.service;

import static io.unitycatalog.server.utils.TestUtils.assertIcebergApiException;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.CatalogsApi;
import io.unitycatalog.client.api.CredentialsApi;
import io.unitycatalog.client.api.ExternalLocationsApi;
import io.unitycatalog.client.api.RegisteredModelsApi;
import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.api.VolumesApi;
import io.unitycatalog.client.delta.api.DeltaTablesApi;
import io.unitycatalog.client.delta.model.DeltaCreateTableRequest;
import io.unitycatalog.client.delta.model.DeltaPrimitiveType;
import io.unitycatalog.client.delta.model.DeltaProtocol;
import io.unitycatalog.client.delta.model.DeltaStructField;
import io.unitycatalog.client.delta.model.DeltaStructFieldMetadata;
import io.unitycatalog.client.delta.model.DeltaStructType;
import io.unitycatalog.client.delta.model.DeltaTableType;
import io.unitycatalog.client.model.AwsIamRoleRequest;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateCredentialRequest;
import io.unitycatalog.client.model.CreateExternalLocation;
import io.unitycatalog.client.model.CreateRegisteredModel;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.CreateVolumeRequestContent;
import io.unitycatalog.client.model.CredentialPurpose;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.UpdateCatalog;
import io.unitycatalog.client.model.UpdateSchema;
import io.unitycatalog.client.model.VolumeType;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.cleanup.StorageCleanupTestSupport;
import io.unitycatalog.server.cleanup.StorageCleanupWorker;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.ManagedResourceType;
import io.unitycatalog.server.persist.StorageCleanupTaskRepository;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.dao.StorageCleanupTaskDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.persist.utils.SimpleLocalFileIO;
import io.unitycatalog.server.utils.IcebergRestClient;
import io.unitycatalog.server.utils.IcebergTestUtils;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import lombok.SneakyThrows;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.avro.PlannedDataReader;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.RESTSessionCatalog;
import org.apache.iceberg.rest.auth.OAuth2Properties;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.types.Types;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.stubbing.Answer;

/** In-place registration, persisted state, overlap exclusion, and managed storage cleanup. */
public class IcebergRegisterTableTest extends BaseServerTest {
  private static final String CATALOG = TestUtils.CATALOG_NAME;
  private static final String NAMESPACE = TestUtils.SCHEMA_NAME;
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

  private IcebergRestClient client;
  private CatalogsApi catalogs;
  private SchemasApi schemas;
  private TablesApi tables;
  private Path externalRoot;
  private FileOperations fileOperations;

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(
        ServerProperties.Property.MODEL_STORAGE_ROOT.getKey(),
        testDirectoryRoot.resolve("external/model_root").toString());
  }

  @Override
  protected FileOperations decorateFileOperations(FileOperations operations) {
    fileOperations = spy(operations);
    return fileOperations;
  }

  @BeforeEach
  @Override
  @SneakyThrows
  public void setUp() {
    super.setUp();
    var api = TestUtils.createApiClient(serverConfig);
    catalogs = new CatalogsApi(api);
    schemas = new SchemasApi(api);
    tables = new TablesApi(api);
    client = new IcebergRestClient(serverConfig);
    catalogs.createCatalog(new CreateCatalog().name(CATALOG));
    schemas.createSchema(new CreateSchema().catalogName(CATALOG).name(NAMESPACE));
    externalRoot = testDirectoryRoot.resolve("external");
    new CredentialsApi(api)
        .createCredential(
            new CreateCredentialRequest()
                .name("storage")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(
                    new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/storage")));
    new ExternalLocationsApi(api)
        .createExternalLocation(
            new CreateExternalLocation()
                .name("warehouse")
                .url(externalRoot.toUri().toString())
                .credentialName("storage"));
  }

  @Test
  public void registerWithMixedCasePathAndBodyNamesReachesLockRegistrationNamespace()
      throws Exception {
    Path directory = testDirectoryRoot.resolve("__unitystorage").resolve("orders");
    var source = IcebergTestUtils.createTable(directory, SCHEMA);
    Path file;
    try (var ignored = source.io()) {
      file =
          Path.of(
              io.unitycatalog.server.service.iceberg.MetadataService.registrationMetadataLocation(
                      source.operations().current().metadataFileLocation())
                  .toUri());
    }
    var response =
        client.registerTable(
            CATALOG.toUpperCase(),
            NAMESPACE.toUpperCase(),
            request("Orders", file.toUri().toString()));
    assertThat(response.metadataLocation()).isEqualTo(file.toString());
    assertThat(tables.getTable(CATALOG + "." + NAMESPACE + ".orders", null, null, null).getName())
        .isEqualTo("orders");
  }

  @ParameterizedTest
  @ValueSource(strings = {"external", "catalog", "schema", "default"})
  public void registersAndDropsManagedTableInPlace(String storage) throws Exception {
    String catalog = CATALOG;
    String namespace = NAMESPACE;
    Path root = externalRoot;
    if (storage.equals("catalog")) {
      catalog = "managed_catalog";
      var created =
          catalogs.createCatalog(
              new CreateCatalog().name(catalog).storageRoot(root.toUri().toString()));
      root = Path.of(NormalizedURL.from(created.getStorageLocation()).toUri());
      schemas.createSchema(new CreateSchema().catalogName(catalog).name(namespace));
    } else if (storage.equals("schema")) {
      namespace = "managed_schema";
      var created =
          schemas.createSchema(
              new CreateSchema()
                  .catalogName(catalog)
                  .name(namespace)
                  .storageRoot(root.toUri().toString()));
      root = Path.of(NormalizedURL.from(created.getStorageLocation()).toUri());
    } else if (storage.equals("default")) {
      root = testDirectoryRoot.resolve("__unitystorage");
    }
    Path directory = root.resolve(storage.equals("external") ? "orders data" : "orders");
    var source = IcebergTestUtils.createTable(directory, SCHEMA);
    TableMetadata original;
    try (var ignored = source.io()) {
      for (long id : List.of(10L, 20L)) {
        GenericRecord record = GenericRecord.create(SCHEMA);
        record.setField("id", id);
        source
            .newFastAppend()
            .appendFile(IcebergTestUtils.writeDataFile(source, "record" + id, record))
            .commit();
      }
      original = source.operations().current();
    }
    Path file =
        Path.of(
            io.unitycatalog.server.service.iceberg.MetadataService.registrationMetadataLocation(
                    original.metadataFileLocation())
                .toUri());
    String json = Files.readString(file);
    List<Path> originalFiles;
    try (var files = Files.list(file.getParent())) {
      originalFiles = files.toList();
    }
    Path sibling = root.resolve("orders-sibling/keep");
    Files.createDirectories(sibling.getParent());
    Files.writeString(sibling, "keep");

    var response =
        client.registerTable(
            catalog,
            namespace,
            request(
                "orders", storage.equals("external") ? file.toString() : file.toUri().toString()));
    assertThat(response.metadataLocation()).isEqualTo(file.toString());
    assertThat(response.tableMetadata().snapshots()).hasSize(2);
    assertThat(response.tableMetadata().previousFiles()).hasSize(2);
    assertThat(response.tableMetadata().uuid()).isEqualTo(original.uuid());
    assertThat(Files.readString(file)).isEqualTo(json);
    try (var files = Files.list(file.getParent())) {
      assertThat(files.toList()).containsExactlyInAnyOrderElementsOf(originalFiles);
    }
    var table = tables.getTable(catalog + "." + namespace + ".orders", null, null, null);
    assertThat(table.getTableType()).isEqualTo(TableType.MANAGED);
    assertThat(table.getDataSourceFormat()).isEqualTo(DataSourceFormat.ICEBERG);
    assertThat(table.getColumns()).extracting(column -> column.getName()).containsExactly("id");
    assertThat(table.getProperties()).containsAllEntriesOf(response.tableMetadata().properties());
    UUID id = UUID.fromString(table.getTableId());
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      TableInfoDAO row = session.get(TableInfoDAO.class, id);
      assertThat(row.getIcebergMetadataLocation())
          .isEqualTo(NormalizedURL.from(file.toUri()).toString());
      assertThat(row.getUrl()).isEqualTo(NormalizedURL.from(directory.toUri()).toString());
      assertThat(row.getRegistrationStorageRoot())
          .isEqualTo(NormalizedURL.from(root.toUri()).toString());
    }
    assertThat(client.listTables(catalog, namespace).identifiers())
        .containsExactly(TableIdentifier.of(namespace, "orders"));
    assertThat(client.loadTable(catalog, namespace, "orders").metadataLocation())
        .isEqualTo(file.toString());
    client.dropTable(catalog, namespace, "orders");
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      var task = session.get(StorageCleanupTaskDAO.class, id);
      assertThat(task.getResourceType()).isEqualTo(ManagedResourceType.REGISTERED_TABLE);
      assertThat(task.getStorageRoot()).isEqualTo(NormalizedURL.from(root.toUri()).toString());
      assertThat(task.getStorageLocation())
          .isEqualTo(NormalizedURL.from(directory.toUri()).toString());
    }
    awaitStorageCleanup(id, directory);
    assertThat(directory).doesNotExist();
    assertThat(sibling).hasContent("keep");
    assertThat(
            StorageCleanupTestSupport.findTask(hibernateConfigurator.getSessionFactory(), id)
                .getCompletedAt())
        .isNotNull();
    Path recreated = writeMetadata(directory);
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request("reused", recreated.toString())),
        400,
        "retired registered directory");
  }

  @Test
  public void unregisterPreservesAdoptedFilesAndAllowsRegistrationAgain() throws Exception {
    Path file = writeMetadata(externalRoot.resolve("adopted"));
    byte[] contents = Files.readAllBytes(file);
    var registered = client.registerTable(CATALOG, NAMESPACE, request("adopted", file.toString()));
    UUID id =
        UUID.fromString(
            tables.getTable(CATALOG + "." + NAMESPACE + ".adopted", null, null, null).getTableId());

    var unregistered = client.unregisterTable(CATALOG, NAMESPACE, "adopted");

    assertThat(unregistered.tableMetadata().uuid()).isEqualTo(registered.tableMetadata().uuid());
    assertThat(NormalizedURL.from(unregistered.metadataLocation()))
        .isEqualTo(NormalizedURL.from(registered.metadataLocation()));
    assertThat(Files.readAllBytes(file)).isEqualTo(contents);
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.get(TableInfoDAO.class, id)).isNull();
    }
    assertThat(StorageCleanupTestSupport.findTask(hibernateConfigurator.getSessionFactory(), id))
        .isNull();
    client.registerTable(CATALOG, NAMESPACE, request("adopted", file.toString()));
    assertThat(
            tables.getTable(CATALOG + "." + NAMESPACE + ".adopted", null, null, null).getTableId())
        .isNotEqualTo(id.toString());
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  public void icebergClientCanRegisterAndCommit(int formatVersion) throws Exception {
    var source =
        IcebergTestUtils.createTable(
            externalRoot.resolve("client_table"),
            SCHEMA,
            Map.of(TableProperties.FORMAT_VERSION, Integer.toString(formatVersion)));
    Path file;
    try (var ignored = source.io()) {
      GenericRecord record = GenericRecord.create(SCHEMA);
      record.setField("id", 42L);
      source
          .newFastAppend()
          .appendFile(IcebergTestUtils.writeDataFile(source, "record", record))
          .commit();
      file =
          Path.of(NormalizedURL.from(source.operations().current().metadataFileLocation()).toUri());
    }
    if (formatVersion == 1) {
      String original = Files.readString(file);
      ObjectNode json = (ObjectNode) new ObjectMapper().readTree(original);
      json.remove("table-uuid");
      String withoutUuid = json.toString();
      Files.writeString(file, withoutUuid);
      assertIcebergApiException(
          () -> client.registerTable(CATALOG, NAMESPACE, request("client_table", file.toString())),
          400,
          "must contain table-uuid");
      assertThat(file).hasContent(withoutUuid);
      try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
        assertThat(session.createSelectionQuery("FROM TableInfoDAO", TableInfoDAO.class).list())
            .isEmpty();
      }
      Files.writeString(file, original);
    }
    try (RESTCatalog catalog =
        new RESTCatalog() {
          @Override
          protected RESTSessionCatalog newSessionCatalog(
              Function<Map<String, String>, RESTClient> clientBuilder) {
            return new RESTSessionCatalog(
                clientBuilder, (context, properties) -> new SimpleLocalFileIO(externalRoot));
          }
        }) {
      catalog.initialize(
          "uc",
          Map.of(
              CatalogProperties.URI,
              serverConfig.getServerUrl() + "/api/2.1/unity-catalog/iceberg",
              CatalogProperties.WAREHOUSE_LOCATION,
              CATALOG,
              OAuth2Properties.TOKEN,
              serverConfig.getAuthToken()));
      var table =
          catalog.registerTable(TableIdentifier.of(NAMESPACE, "client_table"), file.toString());
      try (var tasks = table.newScan().planFiles()) {
        var files = tasks.iterator();
        assertThat(files.hasNext()).isTrue();
        var task = files.next();
        try (var rows =
            Avro.read(table.io().newInputFile(task.file().location()))
                .project(table.schema())
                .createResolvingReader(PlannedDataReader::create)
                .<GenericRecord>build()) {
          assertThat(rows).extracting(row -> row.getField("id")).containsExactly(42L);
        }
        assertThat(files.hasNext()).isFalse();
      }
      table.updateProperties().set("registered", "true").commit();
      TableMetadata committed =
          client.loadTable(CATALOG, NAMESPACE, "client_table").tableMetadata();
      assertThat(committed.formatVersion()).isEqualTo(formatVersion);
      assertThat(committed.properties()).containsEntry("registered", "true");
    }
    assertThat(file).exists();
  }

  @Test
  public void rejectsDuplicateNamesOverlapsAndOverwrite() throws Exception {
    Path directory = externalRoot.resolve("orders");
    Path file = writeMetadata(directory);
    RegisterTableRequest request = request("orders", file.toString());
    client.registerTable(CATALOG, NAMESPACE, request);
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request), 409, "already exists");
    assertIcebergApiException(
        () ->
            client.registerTable(
                CATALOG,
                NAMESPACE,
                ImmutableRegisterTableRequest.builder().from(request).overwrite(true).build()),
        400,
        "overwrite=true");
    for (Path overlap : List.of(directory, directory.resolve("child"), externalRoot)) {
      Path overlapFile = writeMetadata(overlap);
      assertIcebergApiException(
          () ->
              client.registerTable(CATALOG, NAMESPACE, request("overlap", overlapFile.toString())),
          400,
          overlap.equals(externalRoot) ? "must be a subpath" : "overlaps");
    }
    assertIcebergApiException(
        () ->
            client.createTable(
                CATALOG,
                NAMESPACE,
                CreateTableRequest.builder()
                    .withName("external_alias")
                    .withSchema(SCHEMA)
                    .withLocation(directory.toString())
                    .build()),
        400,
        "overlaps");
    client.dropTable(CATALOG, NAMESPACE, "orders");
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request), 400, "pending storage cleanup");
    assertIcebergApiException(
        () ->
            client.createTable(
                CATALOG,
                NAMESPACE,
                CreateTableRequest.builder()
                    .withName("pending_alias")
                    .withSchema(SCHEMA)
                    .withLocation(directory.toString())
                    .build()),
        400,
        "pending storage cleanup");
    assertThat(file).exists();
  }

  @Test
  public void rejectsVolumeOverlapBeforeAndAfterRegistration() throws Exception {
    VolumesApi volumes = new VolumesApi(TestUtils.createApiClient(serverConfig));
    Path directory = externalRoot.resolve("volume");
    var volume =
        new CreateVolumeRequestContent()
            .catalogName(CATALOG)
            .schemaName(NAMESPACE)
            .name("volume")
            .volumeType(VolumeType.EXTERNAL)
            .storageLocation(directory.toString());
    volumes.createVolume(volume);
    Path file = writeMetadata(directory);
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request("table", file.toString())),
        400,
        "overlaps");
    volumes.deleteVolume(CATALOG + "." + NAMESPACE + ".volume");
    client.registerTable(CATALOG, NAMESPACE, request("table", file.toString()));
    UUID id =
        UUID.fromString(
            tables.getTable(CATALOG + "." + NAMESPACE + ".table", null, null, null).getTableId());
    for (boolean retired : List.of(false, true)) {
      if (retired) {
        client.dropTable(CATALOG, NAMESPACE, "table");
        awaitStorageCleanup(id, directory);
      }
      assertThatThrownBy(() -> volumes.createVolume(volume))
          .isInstanceOfSatisfying(
              ApiException.class,
              e -> {
                assertThat(e.getCode()).isEqualTo(400);
                assertThat(e.getResponseBody()).contains("INVALID_ARGUMENT", "overlaps");
              });
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void nativeExternalTableCreatesRejectRegisteredStorage(boolean retired) throws Exception {
    Path directory = externalRoot.resolve("registered");
    Path original = writeMetadata(directory);
    client.registerTable(CATALOG, NAMESPACE, request("registered", original.toString()));
    if (retired) {
      UUID id =
          UUID.fromString(
              tables
                  .getTable(CATALOG + "." + NAMESPACE + ".registered", null, null, null)
                  .getTableId());
      client.dropTable(CATALOG, NAMESPACE, "registered");
      awaitStorageCleanup(id, directory);
      original = writeMetadata(directory);
    }
    byte[] contents = Files.readAllBytes(original);
    var delta = new DeltaTablesApi(TestUtils.createApiClient(serverConfig));
    for (String location : List.of(directory.toString(), directory.resolve("child").toString())) {
      for (boolean deltaApi : List.of(false, true)) {
        assertThatThrownBy(
                () -> {
                  if (deltaApi) {
                    delta.createTable(
                        CATALOG,
                        NAMESPACE,
                        new DeltaCreateTableRequest()
                            .name("overlap")
                            .location(location)
                            .tableType(DeltaTableType.EXTERNAL)
                            .columns(
                                new DeltaStructType()
                                    .type("struct")
                                    .fields(
                                        List.of(
                                            new DeltaStructField()
                                                .name("id")
                                                .type(new DeltaPrimitiveType().type("long"))
                                                .metadata(new DeltaStructFieldMetadata())
                                                .nullable(false))))
                            .protocol(new DeltaProtocol().minReaderVersion(1).minWriterVersion(2))
                            .lastCommitTimestampMs(0L));
                  } else {
                    tables.createTable(
                        new CreateTable()
                            .catalogName(CATALOG)
                            .schemaName(NAMESPACE)
                            .name("overlap")
                            .tableType(TableType.EXTERNAL)
                            .dataSourceFormat(DataSourceFormat.DELTA)
                            .storageLocation(location));
                  }
                })
            .isInstanceOfSatisfying(
                ApiException.class,
                e -> {
                  assertThat(e.getCode()).isEqualTo(400);
                  assertThat(e.getResponseBody()).contains("overlap");
                });
      }
    }
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(
              session
                  .createSelectionQuery(
                      "FROM TableInfoDAO WHERE name='overlap'", TableInfoDAO.class)
                  .list())
          .isEmpty();
    }
    assertThat(Files.readAllBytes(original)).isEqualTo(contents);
  }

  @Test
  public void registrationCredentialFailureLeavesNoTable() throws Exception {
    Path file = writeMetadata(externalRoot.resolve("orders"));
    byte[] contents = Files.readAllBytes(file);
    doAnswer(
            invocation -> {
              throw new io.unitycatalog.server.exception.BaseException(
                  io.unitycatalog.server.exception.ErrorCode.UNAVAILABLE, "vend failed");
            })
        .when(fileOperations)
        .getFileIOConfig(any(), any(), any(), any());
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request("orders", file.toString())),
        503,
        "vend failed");
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.createSelectionQuery("FROM TableInfoDAO", TableInfoDAO.class).list())
          .isEmpty();
    }
    assertThat(Files.readAllBytes(file)).isEqualTo(contents);
  }

  @ParameterizedTest
  @ValueSource(strings = {"metadata", "credentials"})
  public void registrationRejectsRemovedStorageLocation(String phase) throws Exception {
    Path metadata = writeMetadata(externalRoot.resolve("orders"));
    byte[] original = Files.readAllBytes(metadata);
    AtomicInteger opens = new AtomicInteger();
    Answer<Object> removeLocation =
        invocation -> {
          if (opens.incrementAndGet() == 1) {
            new ExternalLocationsApi(TestUtils.createApiClient(serverConfig))
                .deleteExternalLocation("warehouse", false);
          }
          return invocation.callRealMethod();
        };
    if (phase.equals("metadata")) {
      doAnswer(removeLocation).when(fileOperations).getFileIO(any(), any(), any());
    } else {
      doAnswer(removeLocation).when(fileOperations).getFileIOConfig(any(), any(), any(), any());
    }
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request("orders", metadata.toString())),
        503,
        "registration storage boundary changed");
    assertThat(client.listTables(CATALOG, NAMESPACE).identifiers()).isEmpty();
    assertThat(Files.readAllBytes(metadata)).isEqualTo(original);
  }

  @ParameterizedTest
  @CsvSource({
    "catalog,metadata,true",
    "catalog,credentials,true",
    "schema,metadata,true",
    "schema,credentials,true",
    "catalog,metadata,false",
    "catalog,credentials,false",
    "schema,metadata,false",
    "schema,credentials,false"
  })
  public void registrationRejectsNamespaceNameReuse(String kind, String phase, boolean recreate)
      throws Exception {
    Path metadata = writeMetadata(externalRoot.resolve("orders"));
    byte[] original = Files.readAllBytes(metadata);
    AtomicInteger opens = new AtomicInteger();
    Answer<Object> replaceNamespace =
        invocation -> {
          if (opens.incrementAndGet() == 1) {
            if (kind.equals("catalog")) {
              catalogs.updateCatalog(CATALOG, new UpdateCatalog().newName("moved"));
              if (recreate) {
                catalogs.createCatalog(new CreateCatalog().name(CATALOG));
              }
            } else {
              schemas.updateSchema(CATALOG + "." + NAMESPACE, new UpdateSchema().newName("moved"));
            }
            if (recreate) {
              schemas.createSchema(new CreateSchema().catalogName(CATALOG).name(NAMESPACE));
            }
          }
          return invocation.callRealMethod();
        };
    if (phase.equals("metadata")) {
      doAnswer(replaceNamespace).when(fileOperations).getFileIO(any(), any(), any());
    } else {
      doAnswer(replaceNamespace).when(fileOperations).getFileIOConfig(any(), any(), any(), any());
    }

    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request("orders", metadata.toString())),
        503,
        phase.equals("metadata")
            ? "registration storage boundary changed"
            : "registration namespace changed");
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.createSelectionQuery("FROM TableInfoDAO", TableInfoDAO.class).list())
          .isEmpty();
    }
    assertThat(Files.readAllBytes(metadata)).isEqualTo(original);
  }

  @ParameterizedTest
  @ValueSource(ints = {255, 256})
  public void registrationChecksPropertyKeyLength(int keyLength) throws Exception {
    Path root = externalRoot.resolve("properties");
    Path file = writeMetadata(root);
    var json =
        (com.fasterxml.jackson.databind.node.ObjectNode)
            new com.fasterxml.jackson.databind.ObjectMapper().readTree(Files.readString(file));
    String key = "k".repeat(keyLength);
    json.putObject("properties").put(key, "value");
    Files.writeString(file, json.toString());
    byte[] original = Files.readAllBytes(file);
    if (keyLength == 255) {
      client.registerTable(CATALOG, NAMESPACE, request("properties", file.toString()));
      assertThat(
              tables
                  .getTable(CATALOG + "." + NAMESPACE + ".properties", null, null, null)
                  .getProperties())
          .containsEntry(key, "value");
    } else {
      assertIcebergApiException(
          () -> client.registerTable(CATALOG, NAMESPACE, request("properties", file.toString())),
          400,
          "Property keys cannot be longer than 255 characters");
      assertThat(client.listTables(CATALOG, NAMESPACE).identifiers()).isEmpty();
    }
    assertThat(Files.readAllBytes(file)).isEqualTo(original);
  }

  @ParameterizedTest
  @ValueSource(strings = {"catalog", "schema"})
  public void rejectsNamespaceAllocationInRegisteredStorage(String kind) throws Exception {
    Path directory = externalRoot.resolve("orders");
    Path file = writeMetadata(directory);
    client.registerTable(CATALOG, NAMESPACE, request("orders", file.toString()));
    for (boolean dropped : List.of(false, true)) {
      if (dropped) {
        client.dropTable(CATALOG, NAMESPACE, "orders");
      }
      assertThatThrownBy(
              () -> {
                if (kind.equals("catalog")) {
                  catalogs.createCatalog(
                      new CreateCatalog().name("nested").storageRoot(directory.toString()));
                } else {
                  schemas.createSchema(
                      new CreateSchema()
                          .catalogName(CATALOG)
                          .name("nested")
                          .storageRoot(directory.toString()));
                }
              })
          .isInstanceOfSatisfying(
              ApiException.class,
              e -> {
                assertThat(e.getCode()).isEqualTo(400);
                assertThat(e.getResponseBody()).contains("INVALID_ARGUMENT", "overlaps");
              });
      try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
        assertThat(
                session
                    .createSelectionQuery(
                        "FROM CatalogInfoDAO WHERE name='nested'", CatalogInfoDAO.class)
                    .getResultList())
            .isEmpty();
        assertThat(
                session
                    .createSelectionQuery(
                        "FROM SchemaInfoDAO WHERE name='nested'", SchemaInfoDAO.class)
                    .getResultList())
            .isEmpty();
      }
      assertThat(file).exists();
    }
    // A shared raw root is valid when the assigned namespace directory is disjoint.
    schemas.createSchema(
        new CreateSchema()
            .catalogName(CATALOG)
            .name("sibling")
            .storageRoot(externalRoot.toString()));
    new RegisteredModelsApi(TestUtils.createApiClient(serverConfig))
        .createRegisteredModel(
            new CreateRegisteredModel().catalogName(CATALOG).schemaName("sibling").name("model"));
  }

  @Test
  public void rejectsRegistrationContainingDefaultModelStorage() throws Exception {
    Path directory = externalRoot.resolve("model_root");
    Path file = writeMetadata(directory);
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request("orders", file.toString())),
        400,
        "must not contain or equal a shared managed storage directory");
    assertThat(client.listTables(CATALOG, NAMESPACE).identifiers()).isEmpty();
    assertThat(file).exists();
    RegisteredModelsApi models = new RegisteredModelsApi(TestUtils.createApiClient(serverConfig));
    var model =
        models.createRegisteredModel(
            new CreateRegisteredModel().catalogName(CATALOG).schemaName(NAMESPACE).name("model"));
    assertThat(model.getStorageLocation())
        .startsWith(NormalizedURL.from(directory.toUri()) + "/__unitystorage/models/");
  }

  @Test
  public void rejectsUnknownStorageAndOtherManagedNamespaces() throws Exception {
    Path unknown = writeMetadata(testDirectoryRoot.resolve("unregistered/orders"));
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request("unknown", unknown.toString())),
        403,
        "must be inside an external location");
    var other =
        schemas.createSchema(
            new CreateSchema()
                .catalogName(CATALOG)
                .name("other")
                .storageRoot(externalRoot.toUri().toString()));
    Path file =
        writeMetadata(
            Path.of(NormalizedURL.from(other.getStorageLocation()).toUri()).resolve("orders"));
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request("other", file.toString())),
        403,
        "another catalog or schema");
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, "missing", request("other", file.toString())),
        404,
        "Schema not found");
    assertThat(client.listTables(CATALOG, NAMESPACE).identifiers()).isEmpty();
  }

  @Test
  public void rejectsExistingExternalTableAndSharedManagedDirectories() throws Exception {
    Path parent = externalRoot.resolve("existing");
    Path occupied = parent.resolve("table");
    client.createTable(
        CATALOG,
        NAMESPACE,
        CreateTableRequest.builder()
            .withName("existing")
            .withSchema(SCHEMA)
            .withLocation(occupied.toString())
            .build());
    for (Path overlap : List.of(parent, occupied, occupied.resolve("child"))) {
      Path file = writeMetadata(overlap);
      assertIcebergApiException(
          () -> client.registerTable(CATALOG, NAMESPACE, request("overlap", file.toString())),
          400,
          "overlaps");
    }
    for (String segment : List.of("tables", "volumes", "models", "catalogs", "schemas")) {
      Path shared = testDirectoryRoot.resolve("__unitystorage").resolve(segment);
      for (Path directory : List.of(shared, shared.resolve(UUID.randomUUID().toString()))) {
        Path file = writeMetadata(directory);
        assertIcebergApiException(
            () -> client.registerTable(CATALOG, NAMESPACE, request("shared", file.toString())),
            400,
            "shared managed storage directory");
      }
    }
    assertThat(client.listTables(CATALOG, NAMESPACE).identifiers())
        .containsExactly(TableIdentifier.of(NAMESPACE, "existing"));
  }

  @Test
  public void rejectsMissingInvalidAndOutOfBoundaryMetadata() throws Exception {
    Path directory = externalRoot.resolve("orders");
    Path file = directory.resolve("metadata/v1.metadata.json");
    Files.createDirectories(file.getParent());
    RegisterTableRequest request = request("orders", file.toString());
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request),
        400,
        "Cannot read Iceberg metadata");
    for (String json : List.of("{", "{}")) {
      Files.writeString(file, json);
      assertIcebergApiException(
          () -> client.registerTable(CATALOG, NAMESPACE, request),
          400,
          "Cannot read Iceberg metadata");
    }
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            testDirectoryRoot.resolve("outside").toUri().toString(),
            Map.of());
    Files.writeString(file, TableMetadataParser.toJson(metadata));
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request), 400, "must be a subpath");
    assertThat(client.listTables(CATALOG, NAMESPACE).identifiers()).isEmpty();
    writeMetadata(directory);
    assertIcebergApiException(
        () ->
            client.registerTable(
                CATALOG,
                NAMESPACE,
                request("alias", file.toUri().toString().replace("v1.metadata", "%761.metadata"))),
        400,
        "unneeded escapes");
    client.registerTable(CATALOG, NAMESPACE, request);
  }

  @ParameterizedTest
  @ValueSource(strings = {"table", "volume"})
  public void nativeAllocationRetainsLocalUrlContract(String kind) throws Exception {
    String alias = externalRoot.resolve("alias").toUri().toString().replace("alias", "%61lias");
    UUID id = createNativeExternal(kind, alias);
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      String stored =
          kind.equals("table")
              ? session.get(TableInfoDAO.class, id).getUrl()
              : session.get(VolumeInfoDAO.class, id).getStorageLocation();
      assertThat(stored).isEqualTo(NormalizedURL.from(alias).toString());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"table", "volume"})
  public void registrationRejectsLegacyLocalAliases(String kind) throws Exception {
    Path directory = externalRoot.resolve("legacy");
    String canonical = NormalizedURL.from(directory.toUri()).toString();
    UUID id = createNativeExternal(kind, canonical);
    // Registration must also detect an occupied directory stored with another URL spelling.
    String stored = canonical.replace("legacy", "l%65gacy");
    hibernateConfigurator
        .getSessionFactory()
        .inTransaction(
            session -> {
              if (kind.equals("table")) {
                session.get(TableInfoDAO.class, id).setUrl(stored);
              } else {
                session.get(VolumeInfoDAO.class, id).setStorageLocation(stored);
              }
            });
    Path file = writeMetadata(directory);
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request("imported", file.toString())),
        400,
        "storage alias");
    Path sibling = writeMetadata(externalRoot.resolve("legacy-sibling"));
    client.registerTable(CATALOG, NAMESPACE, request("sibling", sibling.toString()));
    assertThat(file).exists();
  }

  private UUID createNativeExternal(String kind, String location) throws ApiException {
    if (kind.equals("table")) {
      return UUID.fromString(
          tables
              .createTable(
                  new CreateTable()
                      .catalogName(CATALOG)
                      .schemaName(NAMESPACE)
                      .name("native")
                      .tableType(TableType.EXTERNAL)
                      .dataSourceFormat(DataSourceFormat.PARQUET)
                      .storageLocation(location))
              .getTableId());
    }
    return UUID.fromString(
        new VolumesApi(TestUtils.createApiClient(serverConfig))
            .createVolume(
                new CreateVolumeRequestContent()
                    .catalogName(CATALOG)
                    .schemaName(NAMESPACE)
                    .name("native")
                    .volumeType(VolumeType.EXTERNAL)
                    .storageLocation(location))
            .getVolumeId());
  }

  @ParameterizedTest
  @ValueSource(strings = {"table", "volume"})
  public void registrationRejectsCaseAliasesOfOccupiedLocalStorage(String kind) throws Exception {
    Path directory = externalRoot.resolve("CaseTable");
    Path file = writeMetadata(directory);
    Path alias = externalRoot.resolve("casetable");
    assumeTrue(
        Files.exists(alias) && Files.isSameFile(directory, alias),
        "Requires a case-insensitive filesystem");
    createNativeExternal(kind, directory.toUri().toString());
    byte[] original = Files.readAllBytes(file);
    assertIcebergApiException(
        () ->
            client.registerTable(
                CATALOG,
                NAMESPACE,
                request("imported", alias.resolve("metadata/v1.metadata.json").toString())),
        400,
        "storage alias");
    assertThat(Files.readAllBytes(file)).isEqualTo(original);
    assertThat(client.listTables(CATALOG, NAMESPACE).identifiers())
        .doesNotContain(TableIdentifier.of(NAMESPACE, "imported"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "register",
        "table",
        "staging",
        "external-staging",
        "volume",
        "catalog",
        "schema",
        "model"
      })
  public void allocationWaitsForRegistrationStorageLock(String operation) throws Exception {
    Path original = writeMetadata(externalRoot.resolve("first_table"));
    client.registerTable(CATALOG, NAMESPACE, request("first", original.toString()));
    UUID firstId =
        UUID.fromString(
            tables.getTable(CATALOG + "." + NAMESPACE + ".first", null, null, null).getTableId());
    Path directory =
        operation.equals("staging")
            ? testDirectoryRoot.resolve("__unitystorage")
            : externalRoot.resolve(operation.equals("model") ? "model_root" : "orders");
    Path file = writeMetadata(directory);
    var api = TestUtils.createApiClient(serverConfig);
    int status =
        runBlockedByHeldWrite(
            session -> {
              ExternalLocationUtils.lockStorageAllocation(session);
              TableInfoDAO table = session.get(TableInfoDAO.class, firstId);
              table.setUrl(NormalizedURL.from(directory.toUri()).toString());
              table.setIcebergMetadataLocation(NormalizedURL.from(file.toUri()).toString());
            },
            () -> {
              try {
                switch (operation) {
                  case "table" ->
                      client.createTable(
                          CATALOG,
                          NAMESPACE,
                          CreateTableRequest.builder()
                              .withName("second")
                              .withSchema(SCHEMA)
                              .withLocation(directory.toString())
                              .build());
                  case "staging", "external-staging" ->
                      client.createTable(
                          CATALOG,
                          NAMESPACE,
                          CreateTableRequest.builder()
                              .withName("second")
                              .withSchema(SCHEMA)
                              .withLocation(
                                  operation.equals("staging") ? null : directory.toString())
                              .stageCreate()
                              .build());
                  case "volume" ->
                      new VolumesApi(api)
                          .createVolume(
                              new CreateVolumeRequestContent()
                                  .catalogName(CATALOG)
                                  .schemaName(NAMESPACE)
                                  .name("second")
                                  .volumeType(VolumeType.EXTERNAL)
                                  .storageLocation(directory.toString()));
                  case "catalog" ->
                      catalogs.createCatalog(
                          new CreateCatalog().name("second").storageRoot(directory.toString()));
                  case "schema" ->
                      schemas.createSchema(
                          new CreateSchema()
                              .catalogName(CATALOG)
                              .name("second")
                              .storageRoot(directory.toString()));
                  case "model" ->
                      new RegisteredModelsApi(api)
                          .createRegisteredModel(
                              new CreateRegisteredModel()
                                  .catalogName(CATALOG)
                                  .schemaName(NAMESPACE)
                                  .name("second"));
                  default ->
                      client.registerTable(CATALOG, NAMESPACE, request("second", file.toString()));
                }
                return 200;
              } catch (ApiException e) {
                assertThat(e.getResponseBody()).contains("overlap");
                return e.getCode();
              }
            });
    assertThat(status).isEqualTo(400);
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      long count = 0;
      for (String entity :
          List.of(
              "TableInfoDAO",
              "VolumeInfoDAO",
              "SchemaInfoDAO",
              "CatalogInfoDAO",
              "RegisteredModelInfoDAO",
              "StagingTableDAO")) {
        count +=
            session
                .createSelectionQuery(
                    "SELECT count(*) FROM " + entity + " WHERE name IN ('first', 'second')",
                    Long.class)
                .getSingleResult();
      }
      assertThat(count).isEqualTo(1);
      assertThat(session.get(TableInfoDAO.class, firstId).getUrl())
          .isEqualTo(NormalizedURL.from(directory.toUri()).toString());
    }
    assertThat(file).exists();
  }

  @ParameterizedTest
  @CsvSource({"1,spec", "2,spec", "3,spec", "1,sort-order", "2,sort-order", "3,sort-order"})
  public void registrationRejectsUnknownDefaultIdBeforePersisting(int version, String kind)
      throws Exception {
    Path directory = externalRoot.resolve("invalid_default");
    Path file = directory.resolve("metadata/v1.metadata.json");
    Files.createDirectories(file.getParent());
    TableMetadata metadata =
        TableMetadata.buildFromEmpty(version)
            .setLocation(NormalizedURL.from(directory.toUri()).toString())
            .setCurrentSchema(SCHEMA, SCHEMA.highestFieldId())
            .setDefaultPartitionSpec(PartitionSpec.unpartitioned())
            .setDefaultSortOrder(org.apache.iceberg.SortOrder.unsorted())
            .build();
    ObjectNode json =
        (ObjectNode) new ObjectMapper().readTree(TableMetadataParser.toJson(metadata));
    json.put("default-" + kind + "-id", 7);
    Files.writeString(file, json.toString());
    byte[] original = Files.readAllBytes(file);

    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request("invalid_default", file.toString())),
        400,
        "unknown default " + (kind.equals("spec") ? "partition spec" : "sort order") + " 7");
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.createSelectionQuery("FROM TableInfoDAO", TableInfoDAO.class).list())
          .isEmpty();
    }
    assertThat(Files.readAllBytes(file)).isEqualTo(original);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void externalCreatesRejectRegisteredStorageBeforeWriting(boolean retired)
      throws Exception {
    Path registered = externalRoot.resolve("registered");
    Path original = writeMetadata(registered);
    client.registerTable(CATALOG, NAMESPACE, request("registered", original.toString()));
    if (retired) {
      UUID id =
          UUID.fromString(
              tables
                  .getTable(CATALOG + "." + NAMESPACE + ".registered", null, null, null)
                  .getTableId());
      client.dropTable(CATALOG, NAMESPACE, "registered");
      awaitStorageCleanup(id, registered);
      original = writeMetadata(registered);
    }
    byte[] contents = Files.readAllBytes(original);
    AtomicInteger outputOpens = new AtomicInteger();
    doAnswer(
            invocation -> {
              FileIO fileIO = spy((FileIO) invocation.callRealMethod());
              doAnswer(
                      output -> {
                        outputOpens.incrementAndGet();
                        return output.callRealMethod();
                      })
                  .when(fileIO)
                  .newOutputFile(any(String.class));
              return fileIO;
            })
        .when(fileOperations)
        .getFileIO(any(), any());
    for (boolean stage : List.of(false, true)) {
      var builder =
          CreateTableRequest.builder()
              .withName("overlap")
              .withSchema(SCHEMA)
              .withLocation(registered.toString());
      if (stage) {
        builder.stageCreate();
      }
      assertIcebergApiException(
          () -> client.createTable(CATALOG, NAMESPACE, builder.build()), 400, "overlap");
      assertThat(Files.readAllBytes(original)).isEqualTo(contents);
      assertThat(registered.resolve("data")).doesNotExist();
      assertThat(outputOpens.get()).as("metadata output files opened").isZero();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void externalCreatesRejectBucketRootsBeforeWriting(boolean stage) throws Exception {
    AtomicInteger outputOpens = new AtomicInteger();
    FileIO storage = mock(FileIO.class);
    doAnswer(
            invocation -> {
              outputOpens.incrementAndGet();
              throw new IllegalStateException("Invalid cloud location reached metadata output");
            })
        .when(storage)
        .newOutputFile(any(String.class));
    doReturn(storage).when(fileOperations).getFileIO(any(), any());
    AtomicInteger credentialRequests = new AtomicInteger();
    doAnswer(
            invocation -> {
              credentialRequests.incrementAndGet();
              return Map.of();
            })
        .when(fileOperations)
        .getFileIOConfig(any(), any(), any());
    String bucketRoot = "must include a non-empty path prefix";
    for (var invalid :
        Map.of(
                "s3://bucket", bucketRoot,
                "gs://bucket", bucketRoot,
                "abfs://c@a.dfs.core.windows.net", bucketRoot,
                "abfss://c@a.dfs.core.windows.net", bucketRoot)
            .entrySet()) {
      var builder =
          CreateTableRequest.builder()
              .withName("invalid_cloud")
              .withSchema(SCHEMA)
              .withLocation(invalid.getKey());
      if (stage) {
        builder.stageCreate();
      }
      assertIcebergApiException(
          () -> client.createTable(CATALOG, NAMESPACE, builder.build()), 400, invalid.getValue());
      assertThat(outputOpens.get()).as("metadata output files opened").isZero();
      assertThat(credentialRequests.get()).as("credential requests").isZero();
      try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
        assertThat(session.createSelectionQuery("FROM TableInfoDAO", TableInfoDAO.class).list())
            .isEmpty();
        assertThat(
                session.createSelectionQuery("FROM StagingTableDAO", StagingTableDAO.class).list())
            .isEmpty();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"staging", "model"})
  public void registrationRejectsExistingStagingAndModelDirectories(String kind) throws Exception {
    Path directory;
    if (kind.equals("staging")) {
      directory =
          Path.of(
              NormalizedURL.from(
                      client
                          .createTable(
                              CATALOG,
                              NAMESPACE,
                              CreateTableRequest.builder()
                                  .withName("staged")
                                  .withSchema(SCHEMA)
                                  .stageCreate()
                                  .build())
                          .tableMetadata()
                          .location())
                  .toUri());
    } else {
      var model =
          new RegisteredModelsApi(TestUtils.createApiClient(serverConfig))
              .createRegisteredModel(
                  new CreateRegisteredModel()
                      .catalogName(CATALOG)
                      .schemaName(NAMESPACE)
                      .name("model"));
      directory = Path.of(NormalizedURL.from(model.getStorageLocation()).toUri());
    }
    Path file = writeMetadata(directory);
    byte[] contents = Files.readAllBytes(file);
    assertIcebergApiException(
        () -> client.registerTable(CATALOG, NAMESPACE, request("imported", file.toString())),
        400,
        "overlap");
    assertThat(Files.readAllBytes(file)).isEqualTo(contents);
  }

  @ParameterizedTest
  @ValueSource(strings = {"catalog", "schema"})
  public void forcedNamespaceDeleteQueuesRegisteredDirectoryCleanup(String kind) throws Exception {
    Path directory = externalRoot.resolve("orders");
    Path file = writeMetadata(directory);
    client.registerTable(CATALOG, NAMESPACE, request("orders", file.toString()));
    UUID id =
        UUID.fromString(
            tables.getTable(CATALOG + "." + NAMESPACE + ".orders", null, null, null).getTableId());
    if (kind.equals("catalog")) {
      catalogs.deleteCatalog(CATALOG, true);
    } else {
      schemas.deleteSchema(CATALOG + "." + NAMESPACE, true);
    }
    var task = StorageCleanupTestSupport.findTask(hibernateConfigurator.getSessionFactory(), id);
    assertThat(task.getResourceType()).isEqualTo(ManagedResourceType.REGISTERED_TABLE);
    assertThat(task.getStorageRoot())
        .isEqualTo(NormalizedURL.from(externalRoot.toUri()).toString());
    assertThat(task.getStorageLocation())
        .isEqualTo(NormalizedURL.from(directory.toUri()).toString());
    assertThat(file).exists();
  }

  @Test
  public void externalDropPreservesFilesForRegistration() throws Exception {
    Path directory = externalRoot.resolve("external_table");
    client.createTable(
        CATALOG,
        NAMESPACE,
        CreateTableRequest.builder()
            .withName("external_table")
            .withSchema(SCHEMA)
            .withLocation(directory.toString())
            .build());
    String pointer = client.loadTable(CATALOG, NAMESPACE, "external_table").metadataLocation();
    Path file = Path.of(NormalizedURL.from(pointer).toUri());
    byte[] contents = Files.readAllBytes(file);
    client.dropTable(CATALOG, NAMESPACE, "external_table");
    client.registerTable(CATALOG, NAMESPACE, request("imported", pointer));
    assertThat(Files.readAllBytes(file)).isEqualTo(contents);
    assertThat(
            tables
                .getTable(CATALOG + "." + NAMESPACE + ".imported", null, null, null)
                .getTableType())
        .isEqualTo(TableType.MANAGED);
  }

  @Test
  public void externalLocationDeleteWaitsForRegistrationAndSeesItsUsage() throws Exception {
    Path directory = externalRoot.resolve("orders");
    Path file = writeMetadata(directory);
    ExternalLocationsApi locations =
        new ExternalLocationsApi(TestUtils.createApiClient(serverConfig));
    UUID locationId = UUID.fromString(locations.getExternalLocation("warehouse", null).getId());
    UUID schemaId =
        UUID.fromString(schemas.getSchema(CATALOG + "." + NAMESPACE, null).getSchemaId());
    int status =
        runBlockedByHeldWrite(
            session -> {
              io.unitycatalog.server.persist.utils.RepositoryUtils.getForUpdate(
                  session, ExternalLocationDAO.class, locationId);
              TableInfoDAO table =
                  TableInfoDAO.builder()
                      .id(UUID.randomUUID())
                      .name("registered")
                      .schemaId(schemaId)
                      .type("MANAGED")
                      .dataSourceFormat("ICEBERG")
                      .url(NormalizedURL.from(directory.toUri()).toString())
                      .icebergMetadataLocation(NormalizedURL.from(file.toUri()).toString())
                      .build();
              session.persist(table);
            },
            () -> {
              try {
                locations.deleteExternalLocation("warehouse", false);
                return 200;
              } catch (ApiException e) {
                assertThat(e.getResponseBody()).contains("still used by");
                return e.getCode();
              }
            });
    assertThat(status).isEqualTo(400);
    assertThat(locations.getExternalLocation("warehouse", null).getId())
        .isEqualTo(locationId.toString());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void nativeManagedIcebergDropRemovesCleanupTask(boolean staged) throws Exception {
    var builder = CreateTableRequest.builder().withName("native_table").withSchema(SCHEMA);
    if (staged) {
      builder.stageCreate();
    }
    TableMetadata metadata =
        client.createTable(CATALOG, NAMESPACE, builder.build()).tableMetadata();
    if (staged) {
      client.updateTable(
          CATALOG,
          NAMESPACE,
          "native_table",
          new UpdateTableRequest(
              List.of(new UpdateRequirement.AssertTableDoesNotExist()),
              List.of(
                  new MetadataUpdate.AssignUUID(metadata.uuid()),
                  new MetadataUpdate.UpgradeFormatVersion(metadata.formatVersion()),
                  new MetadataUpdate.AddSchema(metadata.schema()),
                  new MetadataUpdate.SetCurrentSchema(-1),
                  new MetadataUpdate.AddPartitionSpec(metadata.spec()),
                  new MetadataUpdate.SetDefaultPartitionSpec(-1),
                  new MetadataUpdate.AddSortOrder(metadata.sortOrder()),
                  new MetadataUpdate.SetDefaultSortOrder(-1),
                  new MetadataUpdate.SetLocation(metadata.location()))));
    }
    UUID id =
        UUID.fromString(
            tables
                .getTable(CATALOG + "." + NAMESPACE + ".native_table", null, null, null)
                .getTableId());
    client.dropTable(CATALOG, NAMESPACE, "native_table");
    var task = StorageCleanupTestSupport.findTask(hibernateConfigurator.getSessionFactory(), id);
    assertThat(task.getResourceType()).isEqualTo(ManagedResourceType.TABLE);
    awaitStorageCleanup(id, Path.of(NormalizedURL.from(metadata.location()).toUri()));
    assertThat(StorageCleanupTestSupport.findTask(hibernateConfigurator.getSessionFactory(), id))
        .isNull();
  }

  private static RegisterTableRequest request(String name, String location) {
    return ImmutableRegisterTableRequest.builder().name(name).metadataLocation(location).build();
  }

  private void awaitStorageCleanup(UUID id, Path directory) throws Exception {
    Properties cleanupProperties = new Properties();
    cleanupProperties.putAll(serverProperties);
    StorageCleanupTestSupport.configureFastCleanup(cleanupProperties);
    try (var worker =
        new StorageCleanupWorker(
            new StorageCleanupTaskRepository(hibernateConfigurator.getSessionFactory()),
            fileOperations,
            Clock.systemUTC(),
            new ServerProperties(cleanupProperties),
            UnityCatalogMetrics.noop())) {
      worker.start();
      StorageCleanupTestSupport.awaitCleanup(
          hibernateConfigurator.getSessionFactory(), id, Duration.ofSeconds(10), directory);
    }
  }

  private static Path writeMetadata(Path directory) throws Exception {
    Path file = directory.resolve("metadata/v1.metadata.json");
    Files.createDirectories(file.getParent());
    Files.writeString(
        file,
        TableMetadataParser.toJson(
            TableMetadata.newTableMetadata(
                SCHEMA,
                PartitionSpec.unpartitioned(),
                NormalizedURL.from(directory.toUri()).toString(),
                Map.of("test", "value"))));
    return file;
  }
}
