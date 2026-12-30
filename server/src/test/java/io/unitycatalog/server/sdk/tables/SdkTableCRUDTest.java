package io.unitycatalog.server.sdk.tables;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.RegisteredModelsApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.api.VolumesApi;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateRegisteredModel;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateStagingTable;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.CreateVolumeRequestContent;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.ListTablesResponse;
import io.unitycatalog.client.model.StagingTableInfo;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.UpdateTable;
import io.unitycatalog.client.model.VolumeType;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.base.table.BaseTableCRUDTest;
import io.unitycatalog.server.base.table.TableOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.ManagedResourceType;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.RegisteredModelInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.dao.StorageCleanupTaskDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.service.delta.DeltaConsts.TableProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.hibernate.Session;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class SdkTableCRUDTest extends BaseTableCRUDTest {

  private final List<ColumnInfo> columns =
      List.of(
          new ColumnInfo()
              .name("test_column")
              .typeText("INTEGER")
              .typeJson(
                  "{\"name\":\"test_column\",\"type\":\"integer\","
                      + "\"nullable\":true,\"metadata\":{}}")
              .typeName(ColumnTypeName.INT)
              .position(0)
              .nullable(true));

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig config) {
    return new SdkCatalogOperations(TestUtils.createApiClient(config));
  }

  @Override
  protected SchemaOperations createSchemaOperations(ServerConfig config) {
    return new SdkSchemaOperations(TestUtils.createApiClient(config));
  }

  @Override
  protected TableOperations createTableOperations(ServerConfig config) {
    localTablesApi = new TablesApi(TestUtils.createApiClient(config));
    return new SdkTableOperations(TestUtils.createApiClient(config));
  }

  /**
   * The SDK tests elide the `Response` object and directly return the model object. However,
   * clients can interact with the REST API directly, so its signature needs to be tested as well.
   *
   * <p>The tests below use a direct `TableAPI` client to inspect the response object.
   */
  private TablesApi localTablesApi;

  private StagingTableDAO getStagingTable(String tableId) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      return session.get(StagingTableDAO.class, UUID.fromString(tableId));
    }
  }

  @Test
  public void testLongestMultiByteNamesFitTheRequestLine() throws Exception {
    // Each part URL-encodes to 2,295 bytes, so the full name alone exceeds Netty's default limits.
    String name = "中".repeat(255);
    catalogOperations.createCatalog(new CreateCatalog().name(name));
    schemaOperations.createSchema(new CreateSchema().name(name).catalogName(name));
    TableInfo created =
        localTablesApi.createTable(
            createTableRequest(name, columns).catalogName(name).schemaName(name));
    String path =
        "/api/2.1/unity-catalog/tables/"
            + URLEncoder.encode(name + "." + name + "." + name, StandardCharsets.UTF_8);

    // Raw HTTP/1.1, so the request line is what carries the path
    HttpResponse<String> get = TestUtils.sendRawGet(serverConfig, path);
    assertThat(get.statusCode()).isEqualTo(200);
    assertThat(get.body()).contains(created.getTableId());
    assertThat(TestUtils.sendRaw(serverConfig, "DELETE", path, Optional.empty()).statusCode())
        .isEqualTo(200);
    TestUtils.assertHttpApiException(
        TestUtils.sendRawGet(serverConfig, path), ErrorCode.TABLE_NOT_FOUND, name);
  }

  @Test
  public void testRawSemicolonInPathIsRejected() throws Exception {
    TableInfo prefixTable = createExternalTable("a");
    TableInfo semicolonTable = createExternalTable("a;b");
    String prefixPath = "/api/2.1/unity-catalog/tables/" + TestUtils.SCHEMA_FULL_NAME + ".a";

    // Armeria would drop ";b" and delete table "a"
    TestUtils.assertHttpApiException(
        TestUtils.sendRaw(serverConfig, "DELETE", prefixPath + ";b", Optional.empty()),
        ErrorCode.INVALID_ARGUMENT,
        "must be encoded as %3B");
    assertThat(TestUtils.sendRawGet(serverConfig, prefixPath).body())
        .contains(prefixTable.getTableId());
    assertThat(TestUtils.sendRawGet(serverConfig, prefixPath + "%3Bb").body())
        .contains(semicolonTable.getTableId());

    assertThat(
            TestUtils.sendRaw(serverConfig, "DELETE", prefixPath + "%3Bb", Optional.empty())
                .statusCode())
        .isEqualTo(200);
    assertThat(TestUtils.sendRawGet(serverConfig, prefixPath).body())
        .contains(prefixTable.getTableId());
    TestUtils.assertHttpApiException(
        TestUtils.sendRawGet(serverConfig, prefixPath + "%3Bb"), ErrorCode.TABLE_NOT_FOUND, "a;b");
  }

  @Test
  public void testCreateExternalTablePreservesPercentKeys() throws Exception {
    for (String scheme : List.of("s3", "gs")) {
      String location = scheme + "://bucket/sales%20data/value=%2F%25";
      TableInfo created =
          localTablesApi.createTable(
              new CreateTable()
                  .name("percent_key_" + scheme)
                  .catalogName(TestUtils.CATALOG_NAME)
                  .schemaName(TestUtils.SCHEMA_NAME)
                  .columns(columns)
                  .tableType(TableType.EXTERNAL)
                  .dataSourceFormat(DataSourceFormat.DELTA)
                  .storageLocation(location));
      try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
        assertThat(session.get(TableInfoDAO.class, UUID.fromString(created.getTableId())).getUrl())
            .isEqualTo(location);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"s3,catalog", "s3,schema", "gs,catalog", "gs,schema"})
  public void testStoredPercentRootsAllowChildAllocation(String scheme, String namespace)
      throws Exception {
    String rawRoot = scheme + "://bucket/data%20lake/value=%2F%25";
    String managedRoot;
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      session.beginTransaction();
      SchemaInfoDAO schema = session.get(SchemaInfoDAO.class, UUID.fromString(schemaId));
      CatalogInfoDAO catalog = session.get(CatalogInfoDAO.class, schema.getCatalogId());
      UUID namespaceId = namespace.equals("catalog") ? catalog.getId() : schema.getId();
      managedRoot = rawRoot + "/__unitystorage/" + namespace + "s/" + namespaceId;
      // Seed the stored locations directly to exercise roots accepted before an upgrade.
      if (namespace.equals("catalog")) {
        catalog.setStorageRoot(rawRoot);
        catalog.setStorageLocation(managedRoot);
      } else {
        schema.setStorageRoot(rawRoot);
        schema.setStorageLocation(managedRoot);
      }
      session.getTransaction().commit();
    }

    StagingTableInfo staging =
        localTablesApi.createStagingTable(
            new CreateStagingTable()
                .name("percent_staging")
                .catalogName(TestUtils.CATALOG_NAME)
                .schemaName(TestUtils.SCHEMA_NAME));
    var client = TestUtils.createApiClient(serverConfig);
    var volume =
        new VolumesApi(client)
            .createVolume(
                new CreateVolumeRequestContent()
                    .name("percent_volume")
                    .catalogName(TestUtils.CATALOG_NAME)
                    .schemaName(TestUtils.SCHEMA_NAME)
                    .volumeType(VolumeType.MANAGED));
    var model =
        new RegisteredModelsApi(client)
            .createRegisteredModel(
                new CreateRegisteredModel()
                    .name("percent_model")
                    .catalogName(TestUtils.CATALOG_NAME)
                    .schemaName(TestUtils.SCHEMA_NAME));
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(
              session
                  .get(StagingTableDAO.class, UUID.fromString(staging.getId()))
                  .getStagingLocation())
          .isEqualTo(managedRoot + "/tables/" + staging.getId());
      assertThat(
              session
                  .get(VolumeInfoDAO.class, UUID.fromString(volume.getVolumeId()))
                  .getStorageLocation())
          .isEqualTo(managedRoot + "/volumes/" + volume.getVolumeId());
      assertThat(session.get(RegisteredModelInfoDAO.class, UUID.fromString(model.getId())).getUrl())
          .isEqualTo(managedRoot + "/models/" + model.getId());
    }
  }

  @Test
  public void testCreateExternalTableRejectsCloudStorageRoot() {
    CreateTable request =
        new CreateTable()
            .name("root_location_table")
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .columns(columns)
            .tableType(TableType.EXTERNAL)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .storageLocation("s3://bucket/");

    assertThatExceptionOfType(ApiException.class)
        .isThrownBy(() -> localTablesApi.createTable(request))
        .satisfies(
            exception ->
                assertThat(exception.getCode())
                    .isEqualTo(ErrorCode.INVALID_ARGUMENT.getHttpStatus().code()))
        .withMessageContaining("must include a non-empty path prefix")
        .withMessageContaining("s3://bucket/");
  }

  /** Properties the database cannot store are a 400, and create no table. */
  @Test
  public void testCreateTableRejectsUnstorableProperties() throws Exception {
    ObjectMapper mapper = TestUtils.createApiClient(serverConfig).getObjectMapper();
    ObjectNode create =
        mapper.valueToTree(
            new CreateTable()
                .name(TestUtils.TABLE_NAME)
                .catalogName(TestUtils.CATALOG_NAME)
                .schemaName(TestUtils.SCHEMA_NAME)
                .columns(columns)
                .tableType(TableType.EXTERNAL)
                .dataSourceFormat(DataSourceFormat.DELTA)
                .storageLocation("s3://bucket/unstorable_properties"));
    for (TestUtils.UnstorableProperties unstorable : TestUtils.UNSTORABLE_PROPERTIES) {
      create.set("properties", mapper.readTree(unstorable.json()));
      TestUtils.assertHttpApiException(
          TestUtils.sendRaw(
              serverConfig,
              "POST",
              "/api/2.1/unity-catalog/tables",
              Optional.of(mapper.writeValueAsString(create))),
          ErrorCode.INVALID_ARGUMENT,
          unstorable.message());
      assertThatExceptionOfType(ApiException.class)
          .isThrownBy(() -> tableOperations.getTable(TestUtils.TABLE_FULL_NAME));
    }
  }

  @Test
  public void testListTablesWithNoNextPageTokenShouldReturnNull() throws Exception {
    TableInfo testingTable =
        createTestingTable(
            TestUtils.TABLE_NAME,
            TableType.EXTERNAL,
            Optional.of(Files.createTempDirectory(testDirectoryRoot, "table").toString()),
            tableOperations);
    ListTablesResponse resp =
        localTablesApi.listTables(
            testingTable.getCatalogName(),
            testingTable.getSchemaName(),
            100,
            null,
            /* includeBrowse= */ false);
    assertThat(resp.getNextPageToken()).isNull();
    assertThat(resp.getTables())
        .hasSize(1)
        .first()
        .usingRecursiveComparison()
        .ignoringFields("columns", "storageLocation")
        .isEqualTo(testingTable);

    // With authorization disabled, include_browse must keep full metadata.
    TableInfo fullTable = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    assertThat(fullTable).isEqualTo(testingTable);
    assertThat(fullTable.getBrowseOnly()).isNull();
    assertThat(
            localTablesApi.getTable(
                TestUtils.TABLE_FULL_NAME,
                /* readStreamingTableAsManaged= */ true,
                /* readMaterializedViewAsManaged= */ true,
                /* includeBrowse= */ true))
        .isEqualTo(fullTable);
    assertThat(
            localTablesApi.listTables(
                testingTable.getCatalogName(),
                testingTable.getSchemaName(),
                100,
                null,
                /* includeBrowse= */ true))
        .isEqualTo(resp);
  }

  @Test
  public void testListTablesWithNextPageTokenShouldReturnNextPageToken() throws Exception {
    List<TableInfo> testingTables = createMultipleTestingTables(11);
    ListTablesResponse resp =
        localTablesApi.listTables(
            testingTables.get(0).getCatalogName(),
            testingTables.get(0).getSchemaName(),
            10,
            null,
            /* includeBrowse= */ false);
    assertThat(resp.getNextPageToken()).isNotNull();
    assertThat(resp.getTables()).hasSize(10);
    // Check the next page has the last table
    ListTablesResponse nextPageResp =
        localTablesApi.listTables(
            testingTables.get(0).getCatalogName(),
            testingTables.get(0).getSchemaName(),
            10,
            resp.getNextPageToken(),
            /* includeBrowse= */ false);
    assertThat(nextPageResp.getNextPageToken()).isNull();
    assertThat(nextPageResp.getTables()).hasSize(1);
  }

  @Test
  public void testCreateTableRejectsInvalidColumnTypeJson() throws Exception {
    assertCreateTableWithInvalidTypeJson("missing_type_json", null);
    assertCreateTableWithInvalidTypeJson("invalid_type_json", "not json at all");
    assertCreateTableWithInvalidTypeJson("short_type_json", "\"integer\"");
    assertCreateTableWithInvalidTypeJson(
        "missing_metadata_type_json",
        "{\"name\":\"bad_column\",\"type\":\"integer\",\"nullable\":true}");
  }

  private void assertCreateTableWithInvalidTypeJson(String tableName, String typeJson)
      throws Exception {
    CreateTable createTableRequest =
        new CreateTable()
            .name(tableName)
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .columns(
                List.of(
                    new ColumnInfo()
                        .name("bad_column")
                        .typeText("INTEGER")
                        .typeJson(typeJson)
                        .typeName(ColumnTypeName.INT)
                        .position(0)
                        .nullable(true)))
            .tableType(TableType.EXTERNAL)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .storageLocation(Files.createTempDirectory(testDirectoryRoot, "table").toString());

    assertThatExceptionOfType(ApiException.class)
        .isThrownBy(() -> localTablesApi.createTable(createTableRequest))
        .satisfies(
            ex ->
                assertThat(ex.getCode())
                    .isEqualTo(ErrorCode.INVALID_ARGUMENT.getHttpStatus().code()))
        .withMessageContaining("Invalid type_json for column bad_column");
  }

  @Test
  public void testCreateTableRejectsMissingRequiredField() throws Exception {
    List<ColumnInfo> columns = List.of(validColumn("id", 0));
    assertCreateTableRejected(
        createTableRequest("missing_table_type", columns).tableType(null),
        "table_type is required.");
    assertCreateTableRejected(
        createTableRequest("external_missing_location", columns).storageLocation(null),
        "storage_location is required for table_type EXTERNAL.");
    assertCreateTableRejected(
        createTableRequest("managed_missing_location", columns)
            .tableType(TableType.MANAGED)
            .storageLocation(null),
        "storage_location is required for table_type MANAGED.");
    assertCreateTableRejectsColumns(
        "missing_type_text",
        List.of(validColumn("id", 0).typeText(null)),
        "type_text is required for column id");
    assertCreateTableRejectsColumns(
        "missing_type_name",
        List.of(validColumn("id", 0).typeName(null)),
        "type_name is required for column id");
    assertCreateTableRejectsColumns(
        "missing_position",
        List.of(validColumn("id", 0).position(null)),
        "position is required for column id");
    assertCreateTableRejectsColumns(
        "second_column_missing_position",
        List.of(validColumn("id", 0), validColumn("id2", 1).position(null)),
        "position is required for column id2");
  }

  @Test
  public void testCreateTableChecksColumnsBeforeTableExists() throws Exception {
    // The column check runs before the existence check, so this is a 400, not a 409.
    localTablesApi.createTable(createTableRequest("existing_table", List.of(validColumn("id", 0))));
    CreateTable duplicateRequest =
        createTableRequest("existing_table", List.of(validColumn("id", 0).position(null)));
    TestUtils.assertApiException(
        () -> localTablesApi.createTable(duplicateRequest),
        ErrorCode.INVALID_ARGUMENT,
        "position is required for column id");
  }

  private static ColumnInfo validColumn(String name, int position) {
    return new ColumnInfo()
        .name(name)
        .typeText("int")
        .typeJson(
            "{\"name\":\"" + name + "\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}")
        .typeName(ColumnTypeName.INT)
        .position(position)
        .nullable(true);
  }

  private CreateTable createTableRequest(String tableName, List<ColumnInfo> columns)
      throws Exception {
    return new CreateTable()
        .name(tableName)
        .catalogName(TestUtils.CATALOG_NAME)
        .schemaName(TestUtils.SCHEMA_NAME)
        .columns(columns)
        .tableType(TableType.EXTERNAL)
        .dataSourceFormat(DataSourceFormat.DELTA)
        .storageLocation(Files.createTempDirectory(testDirectoryRoot, "table").toString());
  }

  private void assertCreateTableRejectsColumns(
      String tableName, List<ColumnInfo> columns, String expectedMessage) throws Exception {
    assertCreateTableRejected(createTableRequest(tableName, columns), expectedMessage);
  }

  private void assertCreateTableRejected(CreateTable request, String expectedMessage)
      throws Exception {
    TestUtils.assertApiException(
        () -> localTablesApi.createTable(request), ErrorCode.INVALID_ARGUMENT, expectedMessage);
    assertThat(
            tableOperations.listTables(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, Optional.empty()))
        .extracting(TableInfo::getName)
        .doesNotContain(request.getName());
  }

  @Test
  public void testCreateTableKeepsColumnTypeTextCase() throws Exception {
    String typeText = "STRUCT<UserId:INT,Tags:ARRAY<STRING>>";
    ColumnInfo structColumn =
        new ColumnInfo()
            .name("s")
            .typeText(typeText)
            .typeJson(
                "{\"name\":\"s\",\"type\":{\"type\":\"struct\",\"fields\":["
                    + "{\"name\":\"UserId\",\"type\":\"integer\","
                    + "\"nullable\":true,\"metadata\":{}},"
                    + "{\"name\":\"Tags\",\"type\":{\"type\":\"array\","
                    + "\"elementType\":\"string\",\"containsNull\":true},"
                    + "\"nullable\":true,\"metadata\":{}}]},"
                    + "\"nullable\":true,\"metadata\":{}}")
            .typeName(ColumnTypeName.STRUCT)
            .position(0)
            .nullable(true);
    ColumnInfo intColumn =
        new ColumnInfo()
            .name("n")
            .typeText("INT")
            .typeJson("{\"name\":\"n\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}")
            .typeName(ColumnTypeName.INT)
            .position(1)
            .nullable(true);
    List<ColumnInfo> columns = List.of(structColumn, intColumn);
    TableInfo created =
        tableOperations.createTable(
            new CreateTable()
                .name(TestUtils.TABLE_NAME)
                .catalogName(TestUtils.CATALOG_NAME)
                .schemaName(TestUtils.SCHEMA_NAME)
                .columns(columns)
                .tableType(TableType.MANAGED)
                .dataSourceFormat(DataSourceFormat.DELTA));

    assertThat(created.getColumns()).isEqualTo(columns);
    assertThat(tableOperations.getTable(TestUtils.TABLE_FULL_NAME).getColumns()).isEqualTo(columns);
    assertThat(
            tableOperations.listTables(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, Optional.empty()))
        .singleElement()
        .extracting(TableInfo::getColumns)
        .isEqualTo(columns);
  }

  /**
   * Deleting a schema, or its catalog, removes the schema's staging tables. An uncommitted staging
   * table's location is queued for storage cleanup; a committed one is cleaned up as its table.
   */
  @ParameterizedTest
  @CsvSource({"false, false", "true, false", "true, true"})
  public void testDeleteSchemaRemovesItsStagingTables(boolean force, boolean deleteCatalog)
      throws Exception {
    StagingTableInfo uncommitted =
        localTablesApi.createStagingTable(
            new CreateStagingTable()
                .catalogName(TestUtils.CATALOG_NAME)
                .schemaName(TestUtils.SCHEMA_NAME)
                .name("uncommitted"));
    // A committed table blocks a delete without force, so only the force cases commit one.
    Optional<StagingTableInfo> committed = Optional.empty();
    if (force) {
      StagingTableInfo staging =
          localTablesApi.createStagingTable(
              new CreateStagingTable()
                  .catalogName(TestUtils.CATALOG_NAME)
                  .schemaName(TestUtils.SCHEMA_NAME)
                  .name("committed"));
      localTablesApi.createTable(
          new CreateTable()
              .name("committed")
              .catalogName(TestUtils.CATALOG_NAME)
              .schemaName(TestUtils.SCHEMA_NAME)
              .columns(columns)
              .tableType(TableType.MANAGED)
              .dataSourceFormat(DataSourceFormat.DELTA)
              .storageLocation(staging.getStagingLocation())
              .properties(Map.of(TableProperties.UC_TABLE_ID, staging.getId())));
      committed = Optional.of(staging);
    }
    // A staging table in another schema, in another catalog when the catalog is deleted.
    String survivorCatalog = deleteCatalog ? TestUtils.CATALOG_NAME2 : TestUtils.CATALOG_NAME;
    if (deleteCatalog) {
      catalogOperations.createCatalog(new CreateCatalog().name(survivorCatalog));
    }
    schemaOperations.createSchema(
        new CreateSchema().name(TestUtils.SCHEMA_NAME2).catalogName(survivorCatalog));
    StagingTableInfo survivor =
        localTablesApi.createStagingTable(
            new CreateStagingTable()
                .catalogName(survivorCatalog)
                .schemaName(TestUtils.SCHEMA_NAME2)
                .name("survivor"));

    if (deleteCatalog) {
      catalogOperations.deleteCatalog(TestUtils.CATALOG_NAME, Optional.of(force));
    } else {
      schemaOperations.deleteSchema(TestUtils.SCHEMA_FULL_NAME, Optional.of(force));
    }

    assertThat(getStagingTable(uncommitted.getId())).isNull();
    StorageCleanupTaskDAO uncommittedTask = getCleanupTask(uncommitted.getId());
    assertThat(uncommittedTask).isNotNull();
    assertThat(uncommittedTask.getResourceType()).isEqualTo(ManagedResourceType.STAGING_TABLE);
    assertThat(uncommittedTask.getStorageLocation()).isEqualTo(uncommitted.getStagingLocation());
    if (committed.isPresent()) {
      assertThat(getStagingTable(committed.get().getId())).isNull();
      StorageCleanupTaskDAO task = getCleanupTask(committed.get().getId());
      assertThat(task).isNotNull();
      assertThat(task.getResourceType()).isEqualTo(ManagedResourceType.TABLE);
    }
    assertThat(getStagingTable(survivor.getId())).isNotNull();
    assertThat(getCleanupTask(survivor.getId())).isNull();
  }

  private StorageCleanupTaskDAO getCleanupTask(String resourceId) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      return session.get(StorageCleanupTaskDAO.class, UUID.fromString(resourceId));
    }
  }

  /**
   * Test the complete flow of creating a staging table and then creating a managed table using that
   * staging table's location.
   */
  @Test
  public void testStagingTableCreationAndManagedTableFromStagingLocation() throws Exception {
    String stagingTableName = "staging_test_table";

    // Step 1: Create a staging table
    CreateStagingTable createStagingTableRequest =
        new CreateStagingTable()
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .name(stagingTableName);

    StagingTableInfo stagingTableInfo =
        localTablesApi.createStagingTable(createStagingTableRequest);

    // Verify staging table info
    assertThat(stagingTableInfo).isNotNull();
    assertThat(stagingTableInfo.getName()).isEqualTo(stagingTableName);
    assertThat(stagingTableInfo.getCatalogName()).isEqualTo(TestUtils.CATALOG_NAME);
    assertThat(stagingTableInfo.getSchemaName()).isEqualTo(TestUtils.SCHEMA_NAME);
    assertThat(stagingTableInfo.getId()).isNotNull();
    assertThat(stagingTableInfo.getStagingLocation()).isNotNull();
    assertThat(stagingTableInfo.getStagingLocation())
        .isEqualTo(tableStorageRoot + "/__unitystorage/tables/" + stagingTableInfo.getId());

    // Step 2: Create a managed table that's not DELTA
    CreateTable createTableRequestNotDelta =
        new CreateTable()
            .name(stagingTableName)
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .columns(columns)
            .tableType(TableType.MANAGED)
            .dataSourceFormat(DataSourceFormat.PARQUET)
            .storageLocation(stagingTableInfo.getStagingLocation())
            .comment("Table created from staging location");
    // This should fail with INVALID_ARGUMENT
    assertThatExceptionOfType(ApiException.class)
        .isThrownBy(() -> localTablesApi.createTable(createTableRequestNotDelta))
        .satisfies(
            ex ->
                assertThat(ex.getCode())
                    .isEqualTo(ErrorCode.INVALID_ARGUMENT.getHttpStatus().code()))
        .withMessageContaining(
            "Managed table creation is only supported for Delta and Iceberg formats");

    // Step 3: Create a managed table using the staging location
    CreateTable createTableRequest =
        new CreateTable()
            .name(stagingTableName)
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .columns(columns)
            .tableType(TableType.MANAGED)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .storageLocation(stagingTableInfo.getStagingLocation())
            .properties(Map.of(TableProperties.UC_TABLE_ID, stagingTableInfo.getId()))
            .comment("Table created from staging location");

    TableInfo tableInfo = localTablesApi.createTable(createTableRequest);

    // Verify the table was created successfully
    assertThat(tableInfo).isNotNull();
    assertThat(tableInfo.getName()).isEqualTo(stagingTableName);
    assertThat(tableInfo.getTableType()).isEqualTo(TableType.MANAGED);
    assertThat(tableInfo.getDataSourceFormat()).isEqualTo(DataSourceFormat.DELTA);
    assertThat(tableInfo.getStorageLocation()).isEqualTo(stagingTableInfo.getStagingLocation());
    assertThat(tableInfo.getTableId()).isEqualTo(stagingTableInfo.getId());

    // Also verify that the staging table has been commited
    StagingTableDAO commitedStagingTableDAO = getStagingTable(tableInfo.getTableId());
    assertThat(commitedStagingTableDAO).isNotNull();
    assertThat(commitedStagingTableDAO.getStagingLocation()).isNotNull();
    assertThat(commitedStagingTableDAO.getStagingLocation())
        .isEqualTo(tableStorageRoot + "/__unitystorage/tables/" + stagingTableInfo.getId());
    assertThat(commitedStagingTableDAO.isStageCommitted()).isEqualTo(true);

    // Clean up
    tableOperations.deleteTable(
        TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + "." + stagingTableName);

    // Step 4: Try to create another table using the same (now committed) staging location
    String secondTableName = "second_table_same_staging";
    CreateTable secondCreateTableRequest =
        new CreateTable()
            .name(secondTableName)
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .columns(columns)
            .tableType(TableType.MANAGED)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .storageLocation(stagingTableInfo.getStagingLocation())
            .comment("Second table from same staging location - should fail");

    // This should fail with FAILED_PRECONDITION (already committed)
    assertThatExceptionOfType(ApiException.class)
        .isThrownBy(() -> localTablesApi.createTable(secondCreateTableRequest))
        .satisfies(
            ex ->
                assertThat(ex.getCode())
                    .isEqualTo(ErrorCode.FAILED_PRECONDITION.getHttpStatus().code()))
        .withMessageContaining("already committed");
  }

  /**
   * Test that attempting to create a managed table from a location different from what's returned
   * from server.
   */
  @Test
  public void testManagedTableCreationFromAlternatedStagingLocation() throws Exception {
    String stagingTableName = "staging_test_table";
    // Step 1: Create a staging table
    CreateStagingTable createStagingTableRequest =
        new CreateStagingTable()
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .name(stagingTableName);
    StagingTableInfo stagingTableInfo =
        localTablesApi.createStagingTable(createStagingTableRequest);
    String stagingLocation = stagingTableInfo.getStagingLocation();

    // Step 2: Create a table using a fake staging location that doesn't exist. It should fail.
    String fakeLocationUuid = "00000000-0000-0000-0000-000000000000";
    String fakeStagingLocation = tableStorageRoot + "/tables/" + fakeLocationUuid;

    CreateTable createTableRequest =
        new CreateTable()
            .name(stagingTableName)
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .columns(columns)
            .tableType(TableType.MANAGED)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .storageLocation(fakeStagingLocation)
            .properties(Map.of(TableProperties.UC_TABLE_ID, stagingTableInfo.getId()));

    // This should fail with NOT_FOUND
    assertThatExceptionOfType(ApiException.class)
        .isThrownBy(() -> localTablesApi.createTable(createTableRequest))
        .satisfies(
            ex -> assertThat(ex.getCode()).isEqualTo(ErrorCode.NOT_FOUND.getHttpStatus().code()))
        .withMessageContaining("not found");

    // Step 3: Create a table using the correct storage location but with only a single slash like
    // file:/tmp/... It's not exactly the same storage location returned but this is the behavior
    // of Delta Spark and should be tolerated.
    assertThat(stagingLocation).contains("file:///");
    String stagingLocationSingleSlash = stagingLocation.replace("file:///", "file:/");
    assertThat(stagingLocationSingleSlash).doesNotContain("file:///");
    createTableRequest.setStorageLocation(stagingLocationSingleSlash);

    TableInfo tableInfo = localTablesApi.createTable(createTableRequest);
    assertThat(tableInfo).isNotNull();
    assertThat(tableInfo.getStorageLocation()).contains("file:///");
    assertThat(tableInfo.getStorageLocation()).isEqualTo(stagingLocation);
  }

  /**
   * Test that attempting to create a staging table duplicate with existing table (not staging
   * table) fails with ALREADY_EXISTS error. But creating multiple staging tables with the same name
   * is allowed.
   */
  @Test
  public void testDuplicateStagingTableCreation() throws Exception {
    // Create the first staging table
    String stagingTableName = "duplicate_staging_table";
    CreateStagingTable createStagingTableRequest =
        new CreateStagingTable()
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .name(stagingTableName);
    StagingTableInfo stagingTableInfo =
        localTablesApi.createStagingTable(createStagingTableRequest);
    assertThat(stagingTableInfo).isNotNull();
    assertThat(stagingTableInfo.getStagingLocation()).isNotNull();

    // Create a 2nd staging table with the same name should return a different staging location
    StagingTableInfo stagingTableInfo2 =
        localTablesApi.createStagingTable(createStagingTableRequest);
    assertThat(stagingTableInfo2).isNotNull();
    assertThat(stagingTableInfo2.getStagingLocation()).isNotNull();
    assertThat(stagingTableInfo2.getStagingLocation())
        .isNotEqualTo(stagingTableInfo.getStagingLocation());

    // Create a table using the 1st staging table. The 2nd staging table becomes useless.
    CreateTable createTableRequest =
        new CreateTable()
            .name(stagingTableName)
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .columns(columns)
            .tableType(TableType.MANAGED)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .storageLocation(stagingTableInfo.getStagingLocation())
            .properties(Map.of(TableProperties.UC_TABLE_ID, stagingTableInfo.getId()));
    TableInfo tableInfo = localTablesApi.createTable(createTableRequest);
    assertThat(tableInfo).isNotNull();
    assertThat(tableInfo.getStorageLocation()).isEqualTo(stagingTableInfo.getStagingLocation());
    assertThat(tableInfo.getTableId()).isEqualTo(stagingTableInfo.getId());

    // Create a 3rd staging table with the same name, and now it fails with TABLE_ALREADY_EXISTS
    // because the table has already been created using that name.
    assertThatExceptionOfType(ApiException.class)
        .isThrownBy(() -> localTablesApi.createStagingTable(createStagingTableRequest))
        .satisfies(
            ex ->
                assertThat(ex.getCode())
                    .isEqualTo(ErrorCode.TABLE_ALREADY_EXISTS.getHttpStatus().code()))
        .withMessageContaining("already exists");
  }

  /**
   * Test that creating multiple staging tables with different names works correctly and each gets a
   * unique staging location.
   */
  @Test
  public void testMultipleStagingTableCreation() throws Exception {
    String stagingTable1 = "staging_table_1";
    String stagingTable2 = "staging_table_2";

    // Create first staging table
    CreateStagingTable request1 =
        new CreateStagingTable()
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .name(stagingTable1);
    StagingTableInfo stagingInfo1 = localTablesApi.createStagingTable(request1);

    // Create second staging table
    CreateStagingTable request2 =
        new CreateStagingTable()
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .name(stagingTable2);
    StagingTableInfo stagingInfo2 = localTablesApi.createStagingTable(request2);

    // Verify staging tables have unique IDs and locations
    assertThat(stagingInfo1.getId()).isNotEqualTo(stagingInfo2.getId());
    assertThat(stagingInfo1.getStagingLocation()).isNotEqualTo(stagingInfo2.getStagingLocation());
  }

  /** Test that staging table creation fails when the schema doesn't exist. */
  @Test
  public void testStagingTableCreationWithNonExistentSchemaShouldFail() throws Exception {
    CreateStagingTable createStagingTableRequest =
        new CreateStagingTable()
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName("nonexistent_schema")
            .name("staging_table");

    // This should fail with NOT_FOUND
    assertThatExceptionOfType(ApiException.class)
        .isThrownBy(() -> localTablesApi.createStagingTable(createStagingTableRequest))
        .satisfies(
            ex -> assertThat(ex.getCode()).isEqualTo(ErrorCode.NOT_FOUND.getHttpStatus().code()))
        .withMessageContaining("not found");
  }

  /** Test that staging table creation fails when the catalog doesn't exist. */
  @Test
  public void testStagingTableCreationWithNonExistentCatalogShouldFail() {
    CreateStagingTable createStagingTableRequest =
        new CreateStagingTable()
            .catalogName("nonexistent_catalog")
            .schemaName(TestUtils.SCHEMA_NAME)
            .name("staging_table");

    // This should fail with NOT_FOUND
    assertThatExceptionOfType(ApiException.class)
        .isThrownBy(() -> localTablesApi.createStagingTable(createStagingTableRequest))
        .satisfies(
            ex -> assertThat(ex.getCode()).isEqualTo(ErrorCode.NOT_FOUND.getHttpStatus().code()))
        .withMessageContaining("not found");
  }

  @Test
  public void testRenameTableThroughUpdateTable() throws Exception {
    String prefix = TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".";
    TableInfo delta =
        createTestingTable("rename_delta", TableType.MANAGED, Optional.empty(), tableOperations);
    TableInfo parquet =
        createTestingTable(
            "rename_parquet",
            TableType.EXTERNAL,
            Optional.of(Files.createTempDirectory(testDirectoryRoot, "parquet").toString()),
            DataSourceFormat.PARQUET,
            tableOperations);
    TableInfo view =
        localTablesApi.createTable(
            new CreateTable()
                .name("rename_view")
                .catalogName(TestUtils.CATALOG_NAME)
                .schemaName(TestUtils.SCHEMA_NAME)
                .columns(columns)
                .tableType(TableType.VIEW)
                .viewDefinition("SELECT 1 AS test_column"));

    // Any table type or format is renamed in place: same id and location under the new name.
    for (TableInfo source : List.of(delta, parquet, view)) {
      String newName = source.getName() + "_renamed";
      TableInfo renamed =
          localTablesApi.updateTable(prefix + source.getName(), new UpdateTable().newName(newName));
      assertThat(renamed.getName()).isEqualTo(newName);
      assertThat(renamed.getUpdatedAt()).isNotNull();
      TableInfo fetched = tableOperations.getTable(prefix + newName);
      assertThat(fetched.getTableId()).isEqualTo(source.getTableId());
      assertThat(fetched.getTableType()).isEqualTo(source.getTableType());
      assertThat(fetched.getStorageLocation()).isEqualTo(source.getStorageLocation());
      TestUtils.assertApiException(
          () -> tableOperations.getTable(prefix + source.getName()),
          ErrorCode.TABLE_NOT_FOUND,
          "Table not found");
    }

    String deltaName = prefix + "rename_delta_renamed";
    TableInfo before = tableOperations.getTable(deltaName);
    // Renaming to the current name changes nothing.
    assertThat(
            localTablesApi
                .updateTable(deltaName, new UpdateTable().newName("rename_delta_renamed"))
                .getUpdatedAt())
        .isEqualTo(before.getUpdatedAt());
    TestUtils.assertApiException(
        () ->
            localTablesApi.updateTable(
                deltaName, new UpdateTable().newName("rename_parquet_renamed")),
        ErrorCode.TABLE_ALREADY_EXISTS,
        "Table already exists: rename_parquet_renamed");
    TestUtils.assertApiException(
        () -> localTablesApi.updateTable(deltaName, new UpdateTable().newName("bad.name")),
        ErrorCode.INVALID_ARGUMENT,
        "Invalid name 'bad.name': a name cannot contain a period");
    TestUtils.assertApiException(
        () -> localTablesApi.updateTable(prefix + "missing", new UpdateTable().newName("x")),
        ErrorCode.TABLE_NOT_FOUND,
        "Table not found");
    assertThat(tableOperations.getTable(deltaName)).isEqualTo(before);
  }
}
