package io.unitycatalog.cli.table;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.COMMENT;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.TABLE_FULL_NAME;
import static io.unitycatalog.server.utils.TestUtils.TABLE_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;
import static org.assertj.core.api.Assertions.tuple;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Table;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.unitycatalog.cli.catalog.CliCatalogOperations;
import io.unitycatalog.cli.delta.DeltaKernelReadUtils;
import io.unitycatalog.cli.delta.DeltaKernelUtils;
import io.unitycatalog.cli.schema.CliSchemaOperations;
import io.unitycatalog.cli.utils.CliException;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateStagingTable;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.StagingTableInfo;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.service.delta.DeltaConsts;
import io.unitycatalog.server.utils.TestUtils;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

public class CliTableCreationTest extends BaseServerTest {

  private CatalogOperations catalogOperations;
  private SchemaOperations schemaOperations;
  private CliTableOperations tableOperations;

  private static final List<ColumnInfo> COLUMNS =
      List.of(
          new ColumnInfo().name("id").typeName(ColumnTypeName.INT).comment("id"),
          new ColumnInfo().name("name").typeName(ColumnTypeName.STRING).comment("name"));

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    catalogOperations = new CliCatalogOperations(serverConfig);
    schemaOperations = new CliSchemaOperations(serverConfig);
    tableOperations = new CliTableOperations(serverConfig);
    try {
      CreateCatalog createCatalog = new CreateCatalog().name(CATALOG_NAME).comment(COMMENT);
      catalogOperations.createCatalog(createCatalog);
      schemaOperations.createSchema(
          new CreateSchema().name(SCHEMA_NAME).catalogName(CATALOG_NAME).comment(COMMENT));
    } catch (Exception e) {
      fail("Setup failed: " + e.getMessage());
    }
  }

  @AfterEach
  public void cleanUp() {
    try {
      catalogOperations.deleteCatalog(CATALOG_NAME, Optional.of(true));
    } catch (Exception e) {
      // Ignore
    }
  }

  @Test
  public void testCreateTableLocalDirectoryDoesNotExist() throws IOException, ApiException {
    String tablePath = testDirectoryRoot.resolve("table").toString();
    createTableAndAssertReadTableSucceeds(TableType.EXTERNAL, Optional.of(tablePath), COLUMNS);
  }

  @Test
  public void testCreateTableLocalDirectoryExistsWithoutDeltaLog()
      throws IOException, ApiException {
    Path dir = testDirectoryRoot.resolve("table");
    Files.createDirectory(dir);
    createTableAndAssertReadTableSucceeds(TableType.EXTERNAL, Optional.of(dir.toString()), COLUMNS);
  }

  @Test
  public void testCreateTableLocalDirectoryExistsWithDeltaLog() throws ApiException, IOException {
    // First create a table with delta log
    Path tableDir = testDirectoryRoot.resolve("table");
    String tablePath = tableDir.toString();
    assertThatCode(
            () ->
                // null tableId/serverUrl/authToken = external table (no UC commit coordination)
                DeltaKernelUtils.createDeltaTable(
                    tableDir.toUri().toString(), COLUMNS, null, null, null, null, null))
        .doesNotThrowAnyException();
    assertThat(tableDir.resolve("_delta_log")).isDirectory();
    createTableAndAssertReadTableSucceeds(TableType.EXTERNAL, Optional.of(tablePath), COLUMNS);
  }

  @ParameterizedTest
  @EnumSource(
      value = DataSourceFormat.class,
      names = {"PARQUET", "JSON"})
  public void testCreateExternalNonDeltaTableLeavesDirectoryUnchanged(DataSourceFormat format)
      throws IOException, ApiException {
    Path tableDir = testDirectoryRoot.resolve("table");
    Files.createDirectory(tableDir);
    Files.writeString(tableDir.resolve("part-00000"), "1,a");

    TableInfo tableInfo = createTableWithFormatArg(tableDir, format.name());

    assertThat(listFileNames(tableDir)).containsExactly("part-00000");
    assertThat(tableInfo.getDataSourceFormat()).isEqualTo(format);
    assertThat(tableOperations.getTable(TABLE_FULL_NAME).getDataSourceFormat()).isEqualTo(format);
  }

  @Test
  public void testCreateExternalNonDeltaTableDoesNotCreateStorageDirectory()
      throws IOException, ApiException {
    Path tableDir = testDirectoryRoot.resolve("table");

    TableInfo tableInfo = createTableWithFormatArg(tableDir, "CSV");

    assertThat(tableDir).doesNotExist();
    assertThat(tableInfo.getDataSourceFormat()).isEqualTo(DataSourceFormat.CSV);
  }

  @Test
  public void testCreateExternalNonDeltaTableLeavesExistingDeltaLogUnchanged()
      throws IOException, ApiException {
    Path tableDir = testDirectoryRoot.resolve("table");
    Path commit = tableDir.resolve("_delta_log").resolve("00000000000000000000.json");
    Files.createDirectories(commit.getParent());
    Files.writeString(commit, "existing");

    TableInfo tableInfo = createTableWithFormatArg(tableDir, "PARQUET");

    assertThat(tableInfo.getDataSourceFormat()).isEqualTo(DataSourceFormat.PARQUET);
    assertThat(listFileNames(tableDir)).containsExactly("_delta_log");
    assertThat(listFileNames(commit.getParent())).containsExactly("00000000000000000000.json");
    assertThat(commit).hasContent("existing");
  }

  @Test
  public void testCreateExternalIcebergTableRejectedWithoutWritingDeltaLog() throws IOException {
    Path tableDir = testDirectoryRoot.resolve("table");
    Files.createDirectory(tableDir);

    assertThatThrownBy(() -> createTableWithFormatArg(tableDir, "ICEBERG"))
        .isInstanceOf(ApiException.class)
        .hasMessageContaining("UNSUPPORTED_TABLE_FORMAT")
        .hasMessageContaining("cannot create native ICEBERG tables");

    assertThat(listFileNames(tableDir)).isEmpty();
  }

  @Test
  public void testCreateExternalTableWithLowercaseDeltaFormatWritesDeltaLog()
      throws IOException, ApiException {
    Path tableDir = testDirectoryRoot.resolve("table");

    TableInfo tableInfo = createTableWithFormatArg(tableDir, "delta");

    assertThat(tableInfo.getDataSourceFormat()).isEqualTo(DataSourceFormat.DELTA);
    assertThat(tableDir.resolve("_delta_log").resolve("00000000000000000000.json")).isRegularFile();
  }

  @Test
  public void testCreateExternalGeoDeltaTableWritesDeltaLogAndIsReadable()
      throws IOException, ApiException {
    Path tableDir = testDirectoryRoot.resolve("geo_table");

    io.unitycatalog.cli.TestUtils.executeCliCommandForOutput(
        serverConfig,
        List.of(
            "table",
            "create",
            "--full_name",
            TABLE_FULL_NAME,
            "--columns",
            "id INT, bare_geom GEOMETRY, location GEOMETRY(EPSG:4326), bare_geog GEOGRAPHY,"
                + " algo_geog GEOGRAPHY(vincenty), area GEOGRAPHY(OGC:CRS84, SPHERICAL)",
            "--storage_location",
            tableDir.toUri().toString()));

    TableInfo tableInfo = tableOperations.getTable(TABLE_FULL_NAME);
    assertThat(tableInfo.getDataSourceFormat()).isEqualTo(DataSourceFormat.DELTA);
    assertThat(tableInfo.getColumns())
        .extracting(ColumnInfo::getName, ColumnInfo::getTypeName, ColumnInfo::getTypeText)
        .containsExactly(
            tuple("id", ColumnTypeName.INT, "int"),
            tuple("bare_geom", ColumnTypeName.GEOMETRY, "geometry"),
            tuple("location", ColumnTypeName.GEOMETRY, "geometry(EPSG:4326)"),
            tuple("bare_geog", ColumnTypeName.GEOGRAPHY, "geography"),
            tuple("algo_geog", ColumnTypeName.GEOGRAPHY, "geography(vincenty)"),
            tuple("area", ColumnTypeName.GEOGRAPHY, "geography(OGC:CRS84, spherical)"));
    assertThat(tableDir.resolve("_delta_log").resolve("00000000000000000000.json")).isRegularFile();
    Engine engine = DeltaKernelUtils.getEngine(tableDir.toUri(), null);
    Snapshot snapshot =
        Table.forPath(engine, tableDir.toUri().toString()).getLatestSnapshot(engine);
    assertThat(snapshot.getSchema())
        .isEqualTo(
            new StructType()
                .add("id", IntegerType.INTEGER)
                .add("bare_geom", GeometryType.ofDefault())
                .add("location", GeometryType.ofCRS("EPSG:4326"))
                .add("bare_geog", GeographyType.ofDefault())
                .add("algo_geog", GeographyType.ofAlgorithm("vincenty"))
                .add("area", new GeographyType("OGC:CRS84", "spherical")));
    assertThatCode(
            () ->
                DeltaKernelUtils.readDeltaTable(
                    tableInfo, null, 100, serverConfig.getServerUrl(), serverConfig.getAuthToken()))
        .doesNotThrowAnyException();
  }

  @Test
  public void testCreateManagedTable() throws IOException, ApiException {
    createTableAndAssertReadTableSucceeds(TableType.MANAGED, Optional.empty(), COLUMNS);

    // Verify CCv2 (catalog-managed) properties are persisted on the server via direct RPC call
    TablesApi tablesApi = new TablesApi(TestUtils.createApiClient(serverConfig));
    TableInfo table = tablesApi.getTable(TABLE_FULL_NAME, true, true, /* includeBrowse= */ false);
    Map<String, String> props = table.getProperties();
    assertThat(props).isNotNull();
    assertThat(props).containsEntry("delta.feature.catalogManaged", "supported");
    assertThat(props).containsEntry("delta.feature.vacuumProtocolCheck", "supported");
    assertThat(props).containsEntry("io.unitycatalog.tableId", table.getTableId());
    assertThat(props).containsEntry("delta.minReaderVersion", "3");
    assertThat(props).containsEntry("delta.minWriterVersion", "7");
    assertThat(props).containsEntry("delta.lastUpdateVersion", "0");
  }

  @Test
  public void testCreateTableWithDecimalColumns() throws IOException, ApiException {
    Path tableDir = testDirectoryRoot.resolve("table");
    List<ColumnInfo> columns =
        List.of(
            new ColumnInfo()
                .name("price")
                .typeName(ColumnTypeName.DECIMAL)
                .typePrecision(10)
                .typeScale(2),
            new ColumnInfo().name("amount").typeName(ColumnTypeName.DECIMAL));
    tableOperations.createTable(
        new CreateTable()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name(TABLE_NAME)
            .tableType(TableType.EXTERNAL)
            .storageLocation(tableDir.toUri().toString())
            .columns(columns));

    List<ColumnInfo> created = tableOperations.getTable(TABLE_FULL_NAME).getColumns();
    assertThat(created)
        .extracting(
            ColumnInfo::getName,
            ColumnInfo::getTypeText,
            ColumnInfo::getTypePrecision,
            ColumnInfo::getTypeScale)
        .containsExactly(
            tuple("price", "decimal(10,2)", 10, 2), tuple("amount", "decimal(10,0)", 10, 0));
    assertThat(created.get(0).getTypeJson()).contains("\"type\":\"decimal(10,2)\"");

    ObjectMapper mapper = new ObjectMapper();
    JsonNode metaData = null;
    for (String line :
        Files.readAllLines(tableDir.resolve("_delta_log").resolve("00000000000000000000.json"))) {
      JsonNode action = mapper.readTree(line);
      if (action.has("metaData")) {
        metaData = action.get("metaData");
      }
    }
    assertThat(metaData).isNotNull();
    JsonNode fields = mapper.readTree(metaData.get("schemaString").asText()).get("fields");
    assertThat(fields)
        .extracting(field -> field.get("name").asText(), field -> field.get("type").asText())
        .containsExactly(tuple("price", "decimal(10,2)"), tuple("amount", "decimal(10,0)"));
  }

  @Test
  public void testWriteTableAndReadBackSupportedColumnTypes() throws IOException, ApiException {
    Path tableDir = testDirectoryRoot.resolve("table");
    tableOperations.createTable(
        new CreateTable()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name(TABLE_NAME)
            .tableType(TableType.EXTERNAL)
            .storageLocation(tableDir.toUri().toString())
            .columns(
                List.of(
                    new ColumnInfo().name("id").typeName(ColumnTypeName.INT),
                    new ColumnInfo().name("b").typeName(ColumnTypeName.BYTE),
                    new ColumnInfo().name("s").typeName(ColumnTypeName.SHORT),
                    new ColumnInfo().name("l").typeName(ColumnTypeName.LONG),
                    new ColumnInfo().name("f").typeName(ColumnTypeName.FLOAT),
                    new ColumnInfo().name("d").typeName(ColumnTypeName.DOUBLE),
                    new ColumnInfo().name("str").typeName(ColumnTypeName.STRING))));

    tableOperations.writeTable(TABLE_FULL_NAME);

    String storageLocation = tableOperations.getTable(TABLE_FULL_NAME).getStorageLocation();
    Engine engine = DeltaKernelUtils.getEngine(URI.create(storageLocation), null);
    Snapshot snapshot = Table.forPath(engine, storageLocation).getLatestSnapshot(engine);
    StructType schema = snapshot.getSchema();
    assertThat(schema.fields())
        .extracting(StructField::getName, StructField::getDataType)
        .containsExactly(
            tuple("id", IntegerType.INTEGER),
            tuple("b", ByteType.BYTE),
            tuple("s", ShortType.SHORT),
            tuple("l", LongType.LONG),
            tuple("f", FloatType.FLOAT),
            tuple("d", DoubleType.DOUBLE),
            tuple("str", StringType.STRING));
    List<List<String>> rows =
        DeltaKernelReadUtils.readData(
                engine, schema, snapshot.getScanBuilder().withReadSchema(schema).build(), 100)
            .stream()
            .map(
                row ->
                    IntStream.range(0, schema.length())
                        .mapToObj(col -> DeltaKernelReadUtils.getValue(row, col))
                        .toList())
            .toList();

    assertThat(rows)
        .extracting(row -> row.get(0))
        .containsExactlyInAnyOrderElementsOf(
            IntStream.rangeClosed(1, 15).mapToObj(String::valueOf).toList());
    for (List<String> row : rows) {
      assertThat(row).doesNotContainNull();
      assertThat(Byte.parseByte(row.get(1))).isNotNegative();
      assertThat(Short.parseShort(row.get(2))).isNotNegative();
      assertThat(Long.parseLong(row.get(3))).isNotNegative();
      assertThat(Float.parseFloat(row.get(4))).isNotNegative();
      assertThat(Double.parseDouble(row.get(5))).isNotNegative();
      assertThat(row.get(6)).hasSize(10);
    }
  }

  @Test
  public void testWriteManagedTableAndReadBack() throws ApiException {
    tableOperations.createTable(
        new CreateTable()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name(TABLE_NAME)
            .tableType(TableType.MANAGED)
            .columns(COLUMNS));

    // Each write appends 15 rows, committed through Unity Catalog. More writes than Unity Catalog
    // keeps unpublished commits for, so a write that does not publish them first fails.
    for (int i = 0; i < 12; i++) {
      tableOperations.writeTable(TABLE_FULL_NAME);
    }

    assertThat(readTableRowCount(TABLE_FULL_NAME)).isEqualTo(12 * 15);
  }

  @Test
  public void testWriteManagedTableKeepsCatalogProperties() throws ApiException {
    tableOperations.execute(
        TableInfo.class,
        "create",
        List.of(
            "--full_name",
            TABLE_FULL_NAME,
            "--columns",
            "id INT, name STRING",
            "--table_type",
            "MANAGED",
            "--properties",
            "{\"" + DeltaConsts.TableProperties.ENABLE_ROW_TRACKING + "\": \"true\"}"));
    TablesApi tablesApi = new TablesApi(TestUtils.createApiClient(serverConfig));

    // A write on a row-tracking table moves its row id high water mark, which Unity Catalog keeps.
    tableOperations.writeTable(TABLE_FULL_NAME);
    assertThat(tablesApi.getTable(TABLE_FULL_NAME, true, true, false).getProperties())
        .containsEntry("delta.feature.catalogManaged", "supported")
        .containsEntry("delta.feature.vacuumProtocolCheck", "supported")
        .containsEntry(DeltaConsts.TableProperties.ENABLE_ROW_TRACKING, "true")
        .containsEntry(DeltaConsts.TableProperties.ROW_TRACKING_ROW_ID_HIGH_WATER_MARK, "14");

    // A metadata change by another writer, then a CLI write, keep the table catalog-managed.
    TableInfo table = tablesApi.getTable(TABLE_FULL_NAME, true, true, false);
    Engine engine = DeltaKernelUtils.getEngine(URI.create(table.getStorageLocation()), null);
    DeltaKernelUtils.loadLatestSnapshot(
            engine, table, serverConfig.getServerUrl(), serverConfig.getAuthToken())
        .buildUpdateTableTransaction("test", Operation.MANUAL_UPDATE)
        .withTablePropertiesAdded(Map.of("cli.test.property", "1"))
        .build(engine)
        .commit(engine, CloseableIterable.emptyIterable());
    tableOperations.writeTable(TABLE_FULL_NAME);

    assertThat(tablesApi.getTable(TABLE_FULL_NAME, true, true, false).getProperties())
        .containsEntry("delta.feature.catalogManaged", "supported")
        .containsEntry("cli.test.property", "1")
        .containsEntry(DeltaConsts.TableProperties.ROW_TRACKING_ROW_ID_HIGH_WATER_MARK, "29");
    assertThat(readTableRowCount(TABLE_FULL_NAME)).isEqualTo(30);
  }

  @Test
  public void testWriteFollowsTheDeltaSchema() throws Exception {
    // The Delta table has a column that the table registered in Unity Catalog does not.
    Path tableDir = testDirectoryRoot.resolve("table");
    DeltaKernelUtils.createDeltaTable(
        tableDir.toUri().toString(),
        List.of(
            COLUMNS.get(0),
            COLUMNS.get(1),
            new ColumnInfo().name("extra").typeName(ColumnTypeName.LONG)),
        null,
        null,
        null,
        null,
        null);
    // The CLI registers a table at a path that already has a Delta log, with the given columns.
    tableOperations.createTable(
        new CreateTable()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name(TABLE_NAME)
            .tableType(TableType.EXTERNAL)
            .storageLocation(tableDir.toUri().toString())
            .columns(COLUMNS));
    assertThat(tableOperations.getTable(TABLE_FULL_NAME).getColumns())
        .extracting(ColumnInfo::getName)
        .containsExactly("id", "name");

    tableOperations.writeTable(TABLE_FULL_NAME);

    Engine engine = DeltaKernelUtils.getEngine(tableDir.toUri(), null);
    Snapshot snapshot =
        Table.forPath(engine, tableDir.toUri().toString()).getLatestSnapshot(engine);
    assertThat(snapshot.getSchema().fieldNames()).containsExactly("id", "name", "extra");
    assertThat(readTableRowCount(TABLE_FULL_NAME)).isEqualTo(15);
  }

  @Test
  public void testWriteFilesystemManagedTableAndReadBack() throws Exception {
    // A managed table from before catalog-managed commits, as the sample marksheet table is: its
    // Delta log is committed by path, and it has no catalogManaged table feature.
    TablesApi tablesApi = new TablesApi(TestUtils.createApiClient(serverConfig));
    StagingTableInfo staging =
        tablesApi.createStagingTable(
            new CreateStagingTable()
                .catalogName(CATALOG_NAME)
                .schemaName(SCHEMA_NAME)
                .name(TABLE_NAME));
    DeltaKernelUtils.createDeltaTable(
        staging.getStagingLocation(), COLUMNS, null, null, null, null, null);
    tablesApi.createTable(
        new CreateTable()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name(TABLE_NAME)
            .tableType(TableType.MANAGED)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .storageLocation(staging.getStagingLocation())
            .columns(
                List.of(
                    new ColumnInfo()
                        .name("id")
                        .typeName(ColumnTypeName.INT)
                        .typeText("int")
                        .typeJson(
                            "{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}")
                        .position(0),
                    new ColumnInfo()
                        .name("name")
                        .typeName(ColumnTypeName.STRING)
                        .typeText("string")
                        .typeJson(
                            "{\"name\":\"name\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}")
                        .position(1)))
            .properties(Map.of(DeltaConsts.TableProperties.UC_TABLE_ID, staging.getId())));

    tableOperations.writeTable(TABLE_FULL_NAME);

    assertThat(readTableRowCount(TABLE_FULL_NAME)).isEqualTo(15);
  }

  @Test
  public void testCreateExternalTablesOnS3() throws ApiException {
    // A Parquet table only registers the files already at its location, so the CLI requests no
    // credentials and touches no storage.
    tableOperations.createTable(
        new CreateTable()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name(TABLE_NAME)
            .tableType(TableType.EXTERNAL)
            .dataSourceFormat(DataSourceFormat.PARQUET)
            .storageLocation("s3://cli-bucket/parquet")
            .columns(COLUMNS));
    assertThat(tableOperations.getTable(TABLE_FULL_NAME).getStorageLocation())
        .isEqualTo("s3://cli-bucket/parquet");

    // A Delta table gets its transaction log written there, so the CLI requests path credentials
    // first. The server has no credential for the bucket, so it refuses them and nothing is
    // created.
    String deltaTable = TABLE_FULL_NAME + "_delta";
    assertThatThrownBy(
            () ->
                tableOperations.createTable(
                    new CreateTable()
                        .catalogName(CATALOG_NAME)
                        .schemaName(SCHEMA_NAME)
                        .name(TABLE_NAME + "_delta")
                        .tableType(TableType.EXTERNAL)
                        .storageLocation("s3://cli-bucket/delta")
                        .columns(COLUMNS)))
        .isInstanceOf(ApiException.class)
        .hasMessageContaining("generateTemporaryPathCredentials")
        .hasMessageContaining("FAILED_PRECONDITION")
        .hasMessageContaining("S3 bucket configuration not found");
    assertThatThrownBy(() -> tableOperations.getTable(deltaTable)).isInstanceOf(ApiException.class);
  }

  @Test
  public void testCreateExternalDeltaTableOnOtherCloudStorageFails() throws ApiException {
    // The CLI writes a Delta log only to S3 or a local path, so it asks for no credentials for
    // another cloud's path; a vend here would fail first, since no credential covers the path.
    for (String location : List.of("gs://cli-bucket/delta", "abfss://c@account.example/delta")) {
      assertThatThrownBy(
              () ->
                  tableOperations.createTable(
                      new CreateTable()
                          .catalogName(CATALOG_NAME)
                          .schemaName(SCHEMA_NAME)
                          .name(TABLE_NAME)
                          .tableType(TableType.EXTERNAL)
                          .storageLocation(location)
                          .columns(COLUMNS)))
          .as(location)
          .isInstanceOf(CliException.class)
          .hasMessageContaining("Failed to create Delta table at " + location)
          .hasRootCauseMessage("Unsupported URI scheme: " + URI.create(location).getScheme());
    }
    assertThatThrownBy(() -> tableOperations.getTable(TABLE_FULL_NAME))
        .isInstanceOf(ApiException.class);
  }

  @Test
  public void testCreateExternalParquetTableWithSpacesInLocalPath()
      throws IOException, ApiException {
    Path tableDir = testDirectoryRoot.resolve("sales data");
    Files.createDirectory(tableDir);
    String localPath = tableDir.toString();

    TableInfo created =
        tableOperations.createTable(
            new CreateTable()
                .catalogName(CATALOG_NAME)
                .schemaName(SCHEMA_NAME)
                .name(TABLE_NAME)
                .tableType(TableType.EXTERNAL)
                .dataSourceFormat(DataSourceFormat.PARQUET)
                .storageLocation(localPath)
                .columns(COLUMNS));

    String expectedUri = Paths.get(localPath).toUri().toString();
    assertThat(expectedUri).endsWith("/");
    expectedUri = expectedUri.substring(0, expectedUri.length() - 1);

    assertThat(created.getStorageLocation()).isEqualTo(expectedUri);
    assertThat(tableOperations.getTable(TABLE_FULL_NAME).getStorageLocation())
        .isEqualTo(expectedUri);
  }

  @ParameterizedTest
  @CsvSource({"sales data, false", "sales data, true", "100% sales, false"})
  public void testDeltaTableWithSpecialCharactersInLocalPathWritesAtRegisteredLocation(
      String dirName, boolean asEncodedUri) throws IOException, ApiException {
    Path tableDir = testDirectoryRoot.resolve(dirName);
    String location = asEncodedUri ? tableDir.toUri().toString() : tableDir.toString();

    TableInfo created =
        tableOperations.execute(
            TableInfo.class,
            "create",
            List.of(
                "--full_name",
                TABLE_FULL_NAME,
                "--columns",
                "id INT, name STRING",
                "--storage_location",
                location,
                "--format",
                "DELTA"));
    tableOperations.writeTable(TABLE_FULL_NAME);

    assertThat(Paths.get(URI.create(created.getStorageLocation()))).isEqualTo(tableDir);
    assertThat(tableDir.resolve("_delta_log").resolve("00000000000000000001.json")).isRegularFile();
    assertThat(listFileNames(tableDir)).anyMatch(name -> name.endsWith(".parquet"));
    // Nothing was written to a sibling named after the encoded location, such as sales%20data.
    String encodedName = Paths.get(tableDir.toUri().getRawPath()).getFileName().toString();
    assertThat(encodedName).isNotEqualTo(dirName);
    assertThat(testDirectoryRoot.resolve(encodedName)).doesNotExist();
    assertThat(readTableRowCount(TABLE_FULL_NAME)).isEqualTo(15);
  }

  @ParameterizedTest
  @CsvSource({
    "read, false",
    "write, false",
    "create, false",
    "create through .., false",
    "write, true",
    "create, true"
  })
  public void testOperationFailsWhenLogIsAtEncodedLocation(String operation, boolean emptyLog)
      throws IOException, ApiException {
    Path tableDir = testDirectoryRoot.resolve("sales data");
    List<String> createArgs =
        List.of(
            "--full_name",
            TABLE_FULL_NAME,
            "--columns",
            "id INT, name STRING",
            "--storage_location",
            tableDir.toString(),
            "--format",
            "DELTA");
    tableOperations.execute(TableInfo.class, "create", createArgs);
    // The table's log is in the directory named after the encoded location.
    Path encodedDir = testDirectoryRoot.resolve("sales%20data");
    Files.move(tableDir, encodedDir);
    Path decodedLog = tableDir.resolve("_delta_log");
    if (emptyLog) {
      Files.createDirectories(decodedLog);
    }

    ThrowingCallable call =
        switch (operation) {
          case "read" -> () -> readTableRowCount(TABLE_FULL_NAME);
          case "write" -> () -> tableOperations.writeTable(TABLE_FULL_NAME);
          case "create" -> () -> tableOperations.execute(TableInfo.class, "create", createArgs);
          default -> {
            // A location that reaches the same directory through a missing one.
            List<String> args = new ArrayList<>(createArgs);
            args.set(
                args.indexOf(tableDir.toString()),
                testDirectoryRoot.resolve("missing") + "/../" + tableDir.getFileName());
            yield () -> tableOperations.execute(TableInfo.class, "create", args);
          }
        };
    assertThatThrownBy(call)
        .isInstanceOf(CliException.class)
        .hasMessageContaining(tableDir.toString())
        .hasMessageContaining(encodedDir.toString())
        .hasMessageContaining(
            operation.startsWith("create") ? "Cannot create" : "has no Delta log");
    if (emptyLog) {
      assertThat(decodedLog).isEmptyDirectory();
    } else {
      assertThat(tableDir).doesNotExist();
    }
    assertThat(encodedDir.resolve("_delta_log").resolve("00000000000000000001.json"))
        .doesNotExist();
  }

  @Test
  public void testCreateExternalTableWithMalformedCloudUriFails() {
    String malformedUri = "s3://bad bucket/data";
    assertThatThrownBy(
            () ->
                tableOperations.createTable(
                    new CreateTable()
                        .catalogName(CATALOG_NAME)
                        .schemaName(SCHEMA_NAME)
                        .name(TABLE_NAME)
                        .tableType(TableType.EXTERNAL)
                        .dataSourceFormat(DataSourceFormat.PARQUET)
                        .storageLocation(malformedUri)
                        .columns(COLUMNS)))
        .isInstanceOf(CliException.class)
        .hasMessageContaining(
            "Storage location must be a valid URL or local filesystem path: " + malformedUri);
    assertThatThrownBy(() -> tableOperations.getTable(TABLE_FULL_NAME))
        .isInstanceOf(ApiException.class);
  }

  @Test
  public void testCreateDeltaTableWithEncodedDotSegmentFails() {
    String location = testDirectoryRoot.resolve("sandbox").toUri() + "/%2e%2e/unintended";
    assertThatThrownBy(
            () ->
                tableOperations.execute(
                    TableInfo.class,
                    "create",
                    List.of(
                        "--full_name",
                        TABLE_FULL_NAME,
                        "--columns",
                        "id INT",
                        "--storage_location",
                        location,
                        "--format",
                        "DELTA")))
        .isInstanceOf(CliException.class)
        .hasMessageContaining(location);
    assertThat(testDirectoryRoot.resolve("unintended")).doesNotExist();
  }

  @Test
  public void testCreateManagedTableAndFail() {
    // This fails due to setting a storage location for managed table.
    CliException ex1 =
        assertThrows(
            CliException.class,
            () ->
                tableOperations.createTable(
                    new CreateTable()
                        .catalogName(CATALOG_NAME)
                        .schemaName(SCHEMA_NAME)
                        .name(TABLE_NAME + "_1")
                        .tableType(TableType.MANAGED)
                        .storageLocation("/tmp/some_path")
                        .columns(COLUMNS)));
    assertThat(ex1.getMessage()).contains("Storage location is not allowed for managed tables");
    // This fails due to setting PARQUET. Only DELTA is supported for managed table right now.
    CliException ex2 =
        assertThrows(
            CliException.class,
            () ->
                tableOperations.createTable(
                    new CreateTable()
                        .catalogName(CATALOG_NAME)
                        .schemaName(SCHEMA_NAME)
                        .name(TABLE_NAME + "_2")
                        .tableType(TableType.MANAGED)
                        .dataSourceFormat(DataSourceFormat.PARQUET)
                        .columns(COLUMNS)));
    assertThat(ex2.getMessage())
        .contains("Only Delta tables are supported for managed tables: PARQUET");
  }

  private TableInfo createTableWithFormatArg(Path tableDir, String formatArg) throws ApiException {
    return tableOperations.execute(
        TableInfo.class,
        "create",
        List.of(
            "--full_name",
            TABLE_FULL_NAME,
            "--columns",
            "id INT, name STRING",
            "--storage_location",
            tableDir.toUri().toString(),
            "--format",
            formatArg));
  }

  /** The number of data rows that {@code uc table read} prints for the table. */
  private long readTableRowCount(String tableFullName) {
    String output =
        io.unitycatalog.cli.TestUtils.executeCliCommandForOutput(
            serverConfig,
            List.of("table", "read", "--full_name", tableFullName, "--max_results", "1000"));
    // A row line starts with the table's left border; the first one is the column header.
    return output.lines().filter(line -> line.startsWith("│")).count() - 1;
  }

  private static List<String> listFileNames(Path dir) throws IOException {
    try (Stream<Path> entries = Files.list(dir)) {
      return entries.map(entry -> entry.getFileName().toString()).toList();
    }
  }

  private void createTableAndAssertReadTableSucceeds(
      TableType tableType, Optional<String> tablePath, List<ColumnInfo> columns)
      throws IOException, ApiException {
    TableInfo tableInfo =
        tableOperations.createTable(
            new CreateTable()
                .catalogName(CATALOG_NAME)
                .schemaName(SCHEMA_NAME)
                .name(TABLE_NAME)
                .tableType(tableType)
                .storageLocation(tablePath.orElse(null))
                .columns(columns));
    assertThat(tableInfo).isNotNull();
    assertThat(tableInfo.getTableId()).isNotNull();
    if (tableType == TableType.EXTERNAL) {
      assertThat(tableInfo.getStorageLocation()).isEqualTo("file://" + tablePath.get());
      assertThat(tableInfo.getTableType()).isEqualTo(TableType.EXTERNAL);
    } else {
      assert tableType == TableType.MANAGED;
      assertThat(tableInfo.getStorageLocation())
          .isEqualTo(tableStorageRoot + "/__unitystorage/tables/" + tableInfo.getTableId());
      assertThat(tableInfo.getTableType()).isEqualTo(TableType.MANAGED);
    }
    assertThat(tableOperations.getTable(TABLE_FULL_NAME).getTableId())
        .isEqualTo(tableInfo.getTableId());
    assertThatCode(
            () ->
                DeltaKernelUtils.readDeltaTable(
                    tableOperations.getTable(TABLE_FULL_NAME),
                    null,
                    100,
                    serverConfig.getServerUrl(),
                    serverConfig.getAuthToken()))
        .doesNotThrowAnyException();
    // Table and directory cleanup is handled by @AfterEach via cascade-deleting the catalog.
    // For managed tables, the temp directory is also cleaned up by JUnit @TempDir.
  }
}
