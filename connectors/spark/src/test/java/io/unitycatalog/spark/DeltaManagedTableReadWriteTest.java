package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.createApiClient;
import static io.unitycatalog.spark.DeltaVersionUtils.MIN_DELTA_VERSION_FOR_UC_DELTA_API;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.tuple;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * This test suite exercise all tests in BaseTableReadWriteTest plus extra tests that are dedicated
 * to Delta managed tables.
 *
 * <p>Specifically the managed table creation logic has distinct behavior to test in this class: 1.
 * Automatically allocate storage path by server 2. Automatically enables UC as Delta commit
 * coordinator These behaviors are only relevant to managed tables.
 *
 * <p>This test needs to start server with a single managed root location on a single emulated cloud
 * so it can not test all emulated clouds yet.
 */
public abstract class DeltaManagedTableReadWriteTest extends BaseTableReadWriteTest {
  private static final String DELTA_TABLE = "test_delta";

  @Override
  protected boolean isManagedTable() {
    return true;
  }

  @Override
  protected List<TableDdlMode> supportedTableDdlModes() {
    return List.of(TableDdlMode.CREATE);
  }

  @Override
  protected List<String> supportedCatalogNames() {
    return List.of(CATALOG_NAME);
  }

  @Override
  protected List<String> sessionCatalogNames() {
    return List.of(SPARK_CATALOG, CATALOG_NAME);
  }

  @Override
  protected void initializeSessionForTableTests() {
    ensureSparkCatalogSchemaExists();
  }

  @Override
  protected String tableFormat() {
    return "DELTA";
  }

  @Test
  public void testCreateManagedTableErrors() {
    // Include SPARK_CATALOG so the explicit-`supported` success path below can finish creating the
    // table via Delta -- DeltaLog.checkRequiredConfigurations requires spark_catalog to be set to a
    // UC/Delta catalog. The other assertions in this method short-circuit in UCSingleCatalog before
    // Delta is reached, so they don't care, but the success path actually invokes Delta.
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();
    String fullTableName = CATALOG_NAME + "." + SCHEMA_NAME + "." + DELTA_TABLE;
    assertThatThrownBy(() -> sql("CREATE TABLE %s(name STRING) USING parquet", fullTableName))
        .hasMessageContaining("not support non-Delta managed table");
    assertThatThrownBy(
            () ->
                sql(
                    "CREATE TABLE %s(name STRING) USING delta TBLPROPERTIES ('%s' = 'disabled')",
                    fullTableName, UCTableProperties.DELTA_CATALOG_MANAGED_KEY))
        .hasMessageContaining(
            String.format(
                "Invalid property value 'disabled' for '%s'. Must be '%s'.",
                UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
                UCTableProperties.DELTA_CATALOG_MANAGED_VALUE));
    assertThatThrownBy(
            () ->
                sql(
                    "CREATE TABLE %s(name STRING) USING delta TBLPROPERTIES ('%s' = 'some_id')",
                    fullTableName, UCTableProperties.UC_TABLE_ID_KEY))
        .hasMessageContaining(UCTableProperties.UC_TABLE_ID_KEY);
    assertThatThrownBy(
            () ->
                sql(
                    "CREATE TABLE %s(name STRING) USING delta " + "TBLPROPERTIES ('%s' = 'false')",
                    fullTableName, TableCatalog.PROP_IS_MANAGED_LOCATION))
        .hasMessageContaining("is_managed_location");

    // Explicit catalog-managed=supported is accepted (the no-property path is implicitly
    // covered by every other managed-Delta test via `createManagedTableSql()`).
    sql(
        "CREATE TABLE %s(name STRING) USING delta TBLPROPERTIES ('%s' = '%s')",
        fullTableName,
        UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
        UCTableProperties.DELTA_CATALOG_MANAGED_VALUE);
    sql("DROP TABLE IF EXISTS %s", fullTableName);
  }

  /**
   * A managed CREATE TABLE with no USING clause honors `spark.sql.sources.default`: when it
   * resolves to delta, UC treats the table as a managed Delta table (mirroring Spark's built-in
   * session catalog) instead of rejecting it as non-Delta. Unlike Spark's `V2SessionCatalog`, a
   * named V2 catalog receives no `provider` property when USING is omitted, so this relies on the
   * default-source fallback in {@code UCSingleCatalog}'s {@code hasDeltaProvider}.
   */
  @Test
  public void testCreateManagedTableDefaultsToDeltaWhenDefaultSourceIsDelta() throws ApiException {
    prepareSessionForDefaultSourceTests();
    String fullTableName = CATALOG_NAME + "." + SCHEMA_NAME + "." + DELTA_TABLE + "_defaultsrc";
    runWithDefaultSourceDelta(
        () -> {
          sql("CREATE TABLE %s(name STRING)", fullTableName); // no USING clause
          sql("INSERT INTO %s VALUES ('a')", fullTableName);
          assertThat(sql("SELECT name FROM %s", fullTableName)).hasSize(1);
          assertManagedDeltaTableMetadata(fullTableName);
        },
        fullTableName);
  }

  /** Provider-less CTAS (`stageCreate`) with `spark.sql.sources.default=delta`. */
  @Test
  public void testCtasManagedTableDefaultsToDeltaWhenDefaultSourceIsDelta() throws ApiException {
    prepareSessionForDefaultSourceTests();
    String fullTableName = CATALOG_NAME + "." + SCHEMA_NAME + "." + DELTA_TABLE + "_ctas";
    runWithDefaultSourceDelta(
        () -> {
          sql("CREATE TABLE %s AS SELECT 'a' AS name", fullTableName); // CTAS, no USING
          assertThat(sql("SELECT name FROM %s", fullTableName)).hasSize(1);
          assertManagedDeltaTableMetadata(fullTableName);
        },
        fullTableName);
  }

  /** Provider-less CREATE OR REPLACE on a missing table (`stageCreateOrReplace`). */
  @Test
  public void testCreateOrReplaceManagedTableDefaultsToDeltaWhenDefaultSourceIsDelta()
      throws ApiException {
    prepareSessionForDefaultSourceTests();
    String fullTableName = CATALOG_NAME + "." + SCHEMA_NAME + "." + DELTA_TABLE + "_cor";
    runWithDefaultSourceDelta(
        () -> {
          sql("CREATE OR REPLACE TABLE %s(name STRING)", fullTableName); // no USING
          sql("INSERT INTO %s VALUES ('a')", fullTableName);
          assertThat(sql("SELECT name FROM %s", fullTableName)).hasSize(1);
          assertManagedDeltaTableMetadata(fullTableName);
        },
        fullTableName);
  }

  /**
   * Provider-less REPLACE on an existing managed Delta table (`stageReplace`) materializes delta
   * and round-trips through UC metadata.
   */
  @Test
  public void testReplaceManagedTableDefaultsToDeltaWhenDefaultSourceIsDelta() throws ApiException {
    prepareSessionForDefaultSourceTests();
    String fullTableName = CATALOG_NAME + "." + SCHEMA_NAME + "." + DELTA_TABLE + "_replace";
    sql("CREATE TABLE %s(name STRING) USING delta", fullTableName);
    sql("INSERT INTO %s VALUES ('before')", fullTableName);
    runWithDefaultSourceDelta(
        () -> {
          sql("REPLACE TABLE %s(name STRING)", fullTableName); // no USING
          sql("INSERT INTO %s VALUES ('after')", fullTableName);
          assertThat(sql("SELECT name FROM %s", fullTableName)).hasSize(1);
          assertManagedDeltaTableMetadata(fullTableName);
        },
        fullTableName);
  }

  /**
   * With the default source left as a non-Delta format, a provider-less managed CREATE TABLE is
   * still rejected -- confirming no regression to Spark's out-of-the-box behavior
   * (`spark.sql.sources.default` defaults to `parquet`).
   */
  @Test
  public void testCreateManagedTableWithNonDeltaDefaultSourceRejected() {
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();
    String fullTableName = CATALOG_NAME + "." + SCHEMA_NAME + "." + DELTA_TABLE + "_parquetdefault";
    String originalDefault = session.conf().get("spark.sql.sources.default", "parquet");
    session.conf().set("spark.sql.sources.default", "parquet");
    try {
      assertThatThrownBy(() -> sql("CREATE TABLE %s(name STRING)", fullTableName))
          .hasMessageContaining("not support non-Delta managed table");
    } finally {
      session.conf().set("spark.sql.sources.default", originalDefault);
    }
  }

  @ParameterizedTest
  @MethodSource("cloudParameters")
  public void testCreateManagedDeltaTable(
      String scheme, boolean renewCredEnabled, boolean credScopedFsEnabled) throws ApiException {
    session =
        createSparkSessionWithCatalogs(
            renewCredEnabled, credScopedFsEnabled, SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();

    int counter = 0;
    final String comment = "This is comment.";
    for (boolean withPartition : List.of(true, false)) {
      for (boolean ctas : List.of(true, false)) {
        for (String catalogName : List.of(SPARK_CATALOG, CATALOG_NAME)) {
          String tableName = DELTA_TABLE + counter;
          counter++;

          TableSetupOptions options =
              new TableSetupOptions()
                  .setCatalogName(catalogName)
                  .setTableName(tableName)
                  .setCloudScheme(scheme)
                  .setComment(comment);
          if (withPartition) {
            options.setPartitionColumn("i");
          }
          if (ctas) {
            options.setAsSelect(1, "a");
          }

          String fullTableName = setupTable(options);
          if (!ctas) {
            sql("INSERT INTO %s SELECT 1, 'a'", fullTableName);
          }

          List<Row> rows = sql("DESC EXTENDED " + fullTableName);
          Map<String, String> describeResult =
              rows.stream()
                  // The column name i and s appears more than once when the partition info is
                  // printed. Skip them anyway to avoid collision when collecting a map.
                  .filter(row -> !List.of("i", "s").contains(row.getString(0)))
                  .collect(Collectors.toMap(row -> row.getString(0), row -> row.getString(1)));

          // Make sure the table created is managed and catalogManaged.
          // Spark 4.2 (SPARK-56678) replaced the "Name" row with structured
          // "Catalog"/"Namespace"/"Database"/"Table" rows in DESC EXTENDED.
          if (describeResult.containsKey("Name")) {
            assertThat(describeResult.get("Name")).isEqualTo(fullTableName);
          } else {
            assertThat(describeResult.get("Table")).isEqualTo(tableName);
          }
          assertThat(describeResult.get("Type")).isEqualTo("MANAGED");
          assertThat(describeResult.get("Provider")).isEqualToIgnoringCase("delta");
          assertThat(describeResult.get("Is_managed_location")).isEqualTo("true");
          assertThat(describeResult).containsKey("Table Properties");
          String tableProperties = describeResult.get("Table Properties");
          assertThat(tableProperties).contains(UCTableProperties.UC_TABLE_ID_KEY);
          assertThat(tableProperties)
              .contains(
                  String.format(
                      "%s=%s",
                      UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
                      UCTableProperties.DELTA_CATALOG_MANAGED_VALUE));
          // Check schema of table
          validateTableSchema(
              session.table(fullTableName).schema(),
              Pair.of("i", DataTypes.IntegerType),
              Pair.of("s", DataTypes.StringType));

          TableInfo tableInfo = loadTableInfo(fullTableName);
          assertThat(tableInfo.getCatalogName()).isEqualTo(catalogName);
          assertThat(tableInfo.getName()).isEqualTo(tableName);
          assertThat(tableInfo.getSchemaName()).isEqualTo(SCHEMA_NAME);
          assertThat(tableInfo.getTableType()).isEqualTo(TableType.MANAGED);
          assertThat(tableInfo.getDataSourceFormat()).isEqualTo(DataSourceFormat.DELTA);
          assertThat(tableInfo.getComment()).isEqualTo(comment);
          assertManagedTableHasUcProperties(fullTableName, null);
        }
      }
    }
  }

  @Test
  public void testManagedDeltaReplaceWithMetadataChange() {
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();
    String fullTableName =
        setupTable(new TableSetupOptions().setCatalogName(CATALOG_NAME).setTableName(TEST_TABLE));

    assertManagedReplaceBehavior(
        List.of(
            String.format("REPLACE TABLE %s (i INT, renamed STRING) USING DELTA", fullTableName),
            String.format(
                "REPLACE TABLE %s (i INT, s STRING) USING DELTA PARTITIONED BY (s)", fullTableName),
            String.format(
                "CREATE OR REPLACE TABLE %s (i INT COMMENT 'new comment', s STRING) USING DELTA",
                fullTableName),
            String.format(
                "REPLACE TABLE %s USING DELTA AS SELECT 1 AS i, 2 AS extra_col", fullTableName),
            String.format(
                "CREATE OR REPLACE TABLE %s (i INT, extra_col INT) USING DELTA", fullTableName)));
  }

  @Test
  public void testAlterTableRenameColumnTopLevel() {
    // The connector delegates RENAME COLUMN to Delta's DeltaCatalog for execution. This test reads
    // back in the same session (the Delta-log schema); the columns stored on the server are
    // checked by testAlterTableRenameColumnPersistsServerMetadata.
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();
    String fullTableName =
        setupTable(new TableSetupOptions().setCatalogName(CATALOG_NAME).setTableName(TEST_TABLE));
    sql("INSERT INTO %s VALUES (1, 'before')", fullTableName);
    sql("ALTER TABLE %s RENAME COLUMN s TO full_name", fullTableName);
    validateRows(
        sql("SELECT i, full_name FROM %s ORDER BY i", fullTableName), Pair.of(1, "before"));
    assertThatThrownBy(() -> sql("SELECT s FROM %s", fullTableName))
        .isInstanceOf(AnalysisException.class)
        .satisfies(
            e ->
                assertThat(((AnalysisException) e).getCondition())
                    .isEqualTo("UNRESOLVED_COLUMN.WITH_SUGGESTION"));
  }

  @Test
  @EnabledIf("canUpdateColumnsToUC")
  public void testAlterTableRenameColumnPersistsServerMetadata() throws Exception {
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();
    String fullTableName =
        setupTable(new TableSetupOptions().setCatalogName(CATALOG_NAME).setTableName(TEST_TABLE));
    sql("ALTER TABLE %s ADD COLUMNS (info STRUCT<first: STRING, last: STRING>)", fullTableName);
    JsonNode topBefore = storedColumnMetadata(fullTableName, 1);
    JsonNode nestedBefore = storedNestedFieldMetadata(fullTableName, 2, 0);

    // Read the server after the nested rename alone, so the full schema that the next rename sends
    // cannot hide a missed update.
    sql("ALTER TABLE %s RENAME COLUMN info.first TO given", fullTableName);
    JsonNode nestedField =
        new ObjectMapper()
            .readTree(loadTableInfo(fullTableName).getColumns().get(2).getTypeJson())
            .at("/type/fields/0");
    assertThat(nestedField.get("name").asText()).isEqualTo("given");
    assertSameColumnMapping(nestedField.get("metadata"), nestedBefore);

    sql("ALTER TABLE %s RENAME COLUMN s TO full_name", fullTableName);
    List<ColumnInfo> stored = loadTableInfo(fullTableName).getColumns();
    assertThat(stored).extracting(ColumnInfo::getName).containsExactly("i", "full_name", "info");
    assertSameColumnMapping(storedColumnMetadata(fullTableName, 1), topBefore);
  }

  @Test
  public void testAlterTableRenameColumnWithDeltaRestApiOffIsRejected() throws Exception {
    // The legacy create and commit endpoints exist only while the server does not force Delta API.
    serverProperties.put("server.managed-table.use-delta-api-only", "false");
    restartServer();
    tableOperations = new SdkTableOperations(createApiClient(serverConfig));
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    session.conf().set("spark.sql.catalog." + CATALOG_NAME + ".deltaRestApi.enabled", "false");
    ensureSparkCatalogSchemaExists();
    String fullTableName =
        setupTable(new TableSetupOptions().setCatalogName(CATALOG_NAME).setTableName(TEST_TABLE));
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', "
            + "'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')",
        fullTableName);
    long versionBefore = latestDeltaVersion(fullTableName);

    assertThatThrownBy(() -> sql("ALTER TABLE %s RENAME COLUMN s TO full_name", fullTableName))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("requires the Delta REST API");

    assertThat(latestDeltaVersion(fullTableName)).isEqualTo(versionBefore);
    assertThat(session.table(fullTableName).schema().fieldNames()).containsExactly("i", "s");
    assertThat(loadTableInfo(fullTableName).getColumns())
        .extracting(ColumnInfo::getName)
        .containsExactly("i", "s");
  }

  @Test
  public void testAlterTableRenameColumnAfterDeltaRestApiTurnedOffMidSessionIsRejected()
      throws Exception {
    serverProperties.put("server.managed-table.use-delta-api-only", "false");
    restartServer();
    tableOperations = new SdkTableOperations(createApiClient(serverConfig));
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();
    String fullTableName =
        setupTable(new TableSetupOptions().setCatalogName(CATALOG_NAME).setTableName(TEST_TABLE));
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', "
            + "'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')",
        fullTableName);
    long versionBefore = latestDeltaVersion(fullTableName);
    // The catalog is initialized with the Delta REST API on; turn it off in the live session.
    session.conf().set("spark.sql.catalog." + CATALOG_NAME + ".deltaRestApi.enabled", "false");

    assertThatThrownBy(() -> sql("ALTER TABLE %s RENAME COLUMN s TO full_name", fullTableName))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("requires the Delta REST API");

    assertThat(latestDeltaVersion(fullTableName)).isEqualTo(versionBefore);
    assertThat(loadTableInfo(fullTableName).getColumns())
        .extracting(ColumnInfo::getName)
        .containsExactly("i", "s");
  }

  @Test
  public void testAlterTableRenameColumnAfterDeltaRestApiTurnedOnMidSessionSucceeds()
      throws Exception {
    serverProperties.put("server.managed-table.use-delta-api-only", "false");
    restartServer();
    tableOperations = new SdkTableOperations(createApiClient(serverConfig));
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();
    // Created with the Delta REST API on, so UC stores the column mapping ids.
    String fullTableName =
        setupTable(new TableSetupOptions().setCatalogName(CATALOG_NAME).setTableName(TEST_TABLE));
    // A new session initializes its catalog with the Delta REST API off.
    session = session.newSession();
    session.conf().set("spark.sql.catalog." + CATALOG_NAME + ".deltaRestApi.enabled", "false");
    assertThat(session.table(fullTableName).schema().fieldNames()).containsExactly("i", "s");
    long versionBefore = latestDeltaVersion(fullTableName);
    // Turn it on in the live session, after the catalog captured false.
    session.conf().set("spark.sql.catalog." + CATALOG_NAME + ".deltaRestApi.enabled", "true");

    sql("ALTER TABLE %s RENAME COLUMN s TO full_name", fullTableName);

    assertThat(latestDeltaVersion(fullTableName)).isGreaterThan(versionBefore);
    assertThat(loadTableInfo(fullTableName).getColumns())
        .extracting(ColumnInfo::getName)
        .containsExactly("i", "full_name");
  }

  @Test
  public void testAlterTableRenameColumnOnTableUpgradedOnLegacyPathIsRejectedByServer()
      throws Exception {
    serverProperties.put("server.managed-table.use-delta-api-only", "false");
    restartServer();
    tableOperations = new SdkTableOperations(createApiClient(serverConfig));
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    session.conf().set("spark.sql.catalog." + CATALOG_NAME + ".deltaRestApi.enabled", "false");
    ensureSparkCatalogSchemaExists();
    String fullTableName =
        setupTable(new TableSetupOptions().setCatalogName(CATALOG_NAME).setTableName(TEST_TABLE));
    // Column mapping is turned on through the legacy commit path, so UC never learns the column
    // mapping mode or the column ids.
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', "
            + "'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')",
        fullTableName);
    // A new session reads the default, Delta REST API on.
    session = session.newSession();

    assertThatThrownBy(() -> sql("ALTER TABLE %s RENAME COLUMN s TO full_name", fullTableName))
        .hasStackTraceContaining("renaming a column while enabling column mapping");

    assertThat(loadTableInfo(fullTableName).getColumns())
        .extracting(ColumnInfo::getName)
        .containsExactly("i", "s");
  }

  protected long latestDeltaVersion(String tableName) {
    return sql("DESCRIBE HISTORY %s", tableName).stream()
        .mapToLong(row -> row.getLong(0))
        .max()
        .getAsLong();
  }

  private void assertSameColumnMapping(JsonNode after, JsonNode before) {
    for (String key : List.of("delta.columnMapping.id", "delta.columnMapping.physicalName")) {
      assertThat(before.has(key)).as(key).isTrue();
      assertThat(after.get(key)).as(key).isEqualTo(before.get(key));
    }
  }

  private JsonNode storedColumnMetadata(String fullTableName, int ordinal) throws Exception {
    String typeJson = loadTableInfo(fullTableName).getColumns().get(ordinal).getTypeJson();
    return new ObjectMapper().readTree(typeJson).get("metadata");
  }

  private JsonNode storedNestedFieldMetadata(String fullTableName, int ordinal, int field)
      throws Exception {
    String typeJson = loadTableInfo(fullTableName).getColumns().get(ordinal).getTypeJson();
    return new ObjectMapper().readTree(typeJson).at("/type/fields/" + field + "/metadata");
  }

  @Test
  public void testAlterTableRenameNestedStructField() {
    // The connector delegates RENAME COLUMN for nested struct fields to Delta's DeltaCatalog. This
    // test reads back in the same session; testAlterTableRenameColumnPersistsServerMetadata checks
    // the stored nested field.
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();
    String t =
        setupTable(new TableSetupOptions().setCatalogName(CATALOG_NAME).setTableName(TEST_TABLE));
    sql("ALTER TABLE %s ADD COLUMNS (info STRUCT<first: STRING, last: STRING>)", t);
    sql("INSERT INTO %s VALUES (1, 'x', named_struct('first','f','last','l'))", t);
    sql("ALTER TABLE %s RENAME COLUMN info.first TO given", t);
    List<Row> rows = sql("SELECT info.given FROM %s", t);
    assertThat(rows).hasSize(1);
    assertThat(rows.get(0).getString(0)).isEqualTo("f");
  }

  /**
   * Loading a managed Delta table hands UC's stored column metadata, such as Delta's {@code
   * __CHAR_VARCHAR_TYPE_STRING}, to the V1 table that {@code UCProxy.toStructField} builds and
   * {@code DeltaCatalog} replaces, but leaves out the {@code delta.columnMapping.*} keys the Delta
   * log owns. Reads, writes, comments and VARCHAR length checks must behave as before.
   */
  @Test
  @EnabledIf("canUpdateColumnsToUC")
  @SuppressWarnings("deprecation")
  public void testLoadManagedDeltaTableWithStoredColumnMetadata() throws Exception {
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();
    String fullTableName =
        setupTable(
            new TableSetupOptions()
                .setCatalogName(CATALOG_NAME)
                .setTableName(TEST_TABLE)
                .setColumns(
                    List.of(Pair.of("i", "INT"), Pair.of("s", "VARCHAR(3) COMMENT 'note'"))));
    ColumnInfo storedColumn = loadTableInfo(fullTableName).getColumns().get(1);
    JsonNode stored = new ObjectMapper().readTree(storedColumn.getTypeJson()).get("metadata");
    assertThat(stored.get("__CHAR_VARCHAR_TYPE_STRING").asText()).isEqualTo("varchar(3)");
    assertThat(stored.has("delta.columnMapping.id")).isTrue();

    UCProxy proxy =
        ((UCSingleCatalog) session.sessionState().catalogManager().catalog(CATALOG_NAME)).ucProxy();
    Metadata loaded = proxy.toStructField(storedColumn).metadata();
    assertThat(loaded.getString("__CHAR_VARCHAR_TYPE_STRING")).isEqualTo("varchar(3)");
    assertThat(loaded.contains("delta.columnMapping.id")).isFalse();
    assertThat(loaded.contains("delta.columnMapping.physicalName")).isFalse();

    sql("INSERT INTO %s VALUES (1, 'abc')", fullTableName);

    validateRows(sql("SELECT * FROM %s", fullTableName), Pair.of(1, "abc"));
    assertThat(session.table(fullTableName).schema().apply("s").getComment().get())
        .isEqualTo("note");
    assertThatThrownBy(() -> sql("INSERT INTO %s VALUES (2, 'abcd')", fullTableName))
        .hasStackTraceContaining("char/varchar type length limitation");
  }

  /**
   * Geo columns of a managed Delta table are stored by the UC Delta API as canonical {@code
   * geometry(OGC:CRS84)} and {@code geography(OGC:CRS84, spherical)}, which Spark's DDL parser
   * rejects, so loading must read them from type_json. Creating the table writes no rows, which
   * Spark 4.1's Parquet writer could not do for geo values.
   */
  @Test
  @EnabledIf("canUpdateColumnsToUC")
  public void testGeoColumnsAreStoredAndLoaded() throws Exception {
    Assumptions.assumeTrue(isSparkAtLeast(4, 1), "Spark 4.0 has no geo types");
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();
    String fullTableName =
        setupTable(
            new TableSetupOptions()
                .setCatalogName(CATALOG_NAME)
                .setTableName(TEST_TABLE)
                .setColumns(
                    List.of(
                        Pair.of("i", "INT"),
                        Pair.of("g", "GEOMETRY(4326)"),
                        Pair.of("h", "GEOGRAPHY(4326)"))));

    List<ColumnInfo> stored = loadTableInfo(fullTableName).getColumns();
    assertThat(stored)
        .extracting(ColumnInfo::getTypeName, ColumnInfo::getTypeText)
        .containsExactly(
            tuple(ColumnTypeName.INT, "int"),
            tuple(ColumnTypeName.GEOMETRY, "geometry(OGC:CRS84)"),
            tuple(ColumnTypeName.GEOGRAPHY, "geography(OGC:CRS84, spherical)"));
    assertThat(stored.get(1).getTypeJson()).contains("\"type\":\"geometry(OGC:CRS84)\"");

    UCProxy proxy =
        ((UCSingleCatalog) session.sessionState().catalogManager().catalog(CATALOG_NAME)).ucProxy();
    assertThat(proxy.toStructField(stored.get(1)).dataType().catalogString())
        .isEqualTo("geometry(4326)");
    assertThat(proxy.toStructField(stored.get(2)).dataType().catalogString())
        .isEqualTo("geography(4326)");
    assertThat(session.table(fullTableName).schema().catalogString())
        .isEqualTo("struct<i:int,g:geometry(4326),h:geography(4326)>");
  }

  @Test
  public void testManagedDeltaReplaceRejectsProviderChangeWithoutDroppingTable()
      throws ApiException {
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();
    String fullTableName =
        setupTable(new TableSetupOptions().setCatalogName(CATALOG_NAME).setTableName(TEST_TABLE));
    sql("INSERT INTO %s SELECT 1, 'old'", fullTableName);
    String originalTableId = loadTableInfo(fullTableName).getTableId();

    assertThatThrownBy(
            () -> sql("REPLACE TABLE %s USING PARQUET AS SELECT 2 AS i, 'new' AS s", fullTableName))
        .hasMessageContaining("requires USING DELTA")
        .hasMessageContaining("Cannot change table format from DELTA to PARQUET");

    validateRows(sql("SELECT * FROM %s", fullTableName), Pair.of(1, "old"));
    assertManagedTableHasUcProperties(fullTableName, originalTableId);
  }

  @Override
  protected void prepareExistingTableForDdl(TableSetupOptions options) {
    TableSetupOptions existingOptions =
        new TableSetupOptions()
            .setCatalogName(options.getCatalogName())
            .setTableName(options.getTableName())
            .setCloudScheme(options.getCloudScheme())
            .setComment("existing table");
    if (!options.getPartitionColumns().isEmpty()) {
      existingOptions.setPartitionColumn(options.getPartitionColumns().get(0));
    }
    if (options.getAsSelect().isPresent()) {
      existingOptions.setAsSelect(0, "existing");
    }
    String fullTableName = setupTable(existingOptions);
    if (options.getAsSelect().isEmpty()) {
      sql("INSERT INTO %s SELECT 0, 'existing'", fullTableName);
    }
  }

  @Override
  protected void validateCreatedTable(String fullTableName, TableSetupOptions options)
      throws ApiException {
    assertManagedTableHasUcProperties(fullTableName, options.getExpectedTableId().orElse(null));
  }

  @Override
  protected List<String> expectedCreateFailureMessages(TableSetupOptions options) {
    return super.expectedCreateFailureMessages(options);
  }

  private TableInfo loadTableInfo(String fullTableName) throws ApiException {
    return tableOperations.getTable(fullTableName);
  }

  /** SPARK_CATALOG + CATALOG_NAME session used by default-source integration tests. */
  private void prepareSessionForDefaultSourceTests() {
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    ensureSparkCatalogSchemaExists();
  }

  /**
   * Runs {@code action} with {@code spark.sql.sources.default=delta}, then drops {@code
   * fullTableName} and restores the prior default.
   */
  private void runWithDefaultSourceDelta(ThrowingRunnable action, String fullTableName)
      throws ApiException {
    String originalDefault = session.conf().get("spark.sql.sources.default", "parquet");
    session.conf().set("spark.sql.sources.default", "delta");
    try {
      action.run();
    } catch (ApiException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    } finally {
      sql("DROP TABLE IF EXISTS %s", fullTableName);
      session.conf().set("spark.sql.sources.default", originalDefault);
    }
  }

  private void assertManagedDeltaTableMetadata(String fullTableName) throws ApiException {
    TableInfo info = loadTableInfo(fullTableName);
    assertThat(info.getTableType()).isEqualTo(TableType.MANAGED);
    assertThat(info.getDataSourceFormat()).isEqualTo(DataSourceFormat.DELTA);
    assertManagedTableHasUcProperties(fullTableName, null);
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  private void assertManagedTableHasUcProperties(String fullTableName, String expectedTableId)
      throws ApiException {
    TableInfo tableInfo = loadTableInfo(fullTableName);
    if (expectedTableId != null) {
      Assertions.assertEquals(expectedTableId, tableInfo.getTableId());
    }
    Map<String, String> tablePropertiesFromServer = tableInfo.getProperties();
    assertThat(tablePropertiesFromServer).containsKey(UCTableProperties.UC_TABLE_ID_KEY);
    assertThat(tablePropertiesFromServer)
        .containsEntry(
            UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
            UCTableProperties.DELTA_CATALOG_MANAGED_VALUE);
  }

  private void assertManagedReplaceBehavior(List<String> statements) {
    // Delta < 4.3.0 routes REPLACE TABLE on a managed Delta table through the legacy DeltaCatalog
    // path, which rejects the metadata-changing variants with one of the known Delta error codes.
    // Delta >= 4.3.0 routes them through UCDeltaCatalogClientImpl, which no longer rejects: the
    // engine-side protection moved away from the legacy catalog and is not yet re-asserted here.
    // Assert each behaviour strictly so a future regression on either path surfaces immediately.
    boolean legacyRejectionExpected =
        !DeltaVersionUtils.isDeltaAtLeast(MIN_DELTA_VERSION_FOR_UC_DELTA_API);
    for (String statement : statements) {
      Throwable thrown = catchThrowable(() -> sql(statement));
      if (legacyRejectionExpected) {
        assertThat(thrown)
            .as("Delta < %s should reject `%s`", MIN_DELTA_VERSION_FOR_UC_DELTA_API, statement)
            .isNotNull();
        assertThat(thrown.getMessage())
            .containsAnyOf(
                "DELTA_OPERATION_NOT_ALLOWED",
                "DELTA_CANNOT_REPLACE_MISSING_TABLE",
                "DELTA_CONFIGURE_SPARK_SESSION_WITH_EXTENSION_AND_CATALOG",
                "SCHEMA_NOT_FOUND");
      } else {
        assertThat(thrown)
            .as(
                "Delta >= %s accepts `%s` through UCDeltaCatalogClientImpl",
                MIN_DELTA_VERSION_FOR_UC_DELTA_API, statement)
            .isNull();
      }
    }
  }

  private void ensureSparkCatalogSchemaExists() {
    sql("CREATE DATABASE IF NOT EXISTS spark_catalog.%s", SCHEMA_NAME);
  }

  @Override
  protected String setupTable(TableSetupOptions options) {
    // For now, we only support testing one cloud, which is the one configured by
    // managedStorageCloudScheme(). Tests are only supposed to call this function with the correct
    // cloud scheme.
    assertThat(options.getCloudScheme()).isEqualTo(managedStorageCloudScheme());
    sql(options.createManagedTableSql());
    return options.fullTableName();
  }
}
