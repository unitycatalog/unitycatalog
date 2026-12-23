package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.createApiClient;
import static io.unitycatalog.spark.DeltaVersionUtils.MIN_DELTA_VERSION_FOR_UC_DELTA_API;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.base.table.TableOperations;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.With;
import lombok.experimental.Accessors;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructType;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIf;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

public abstract class BaseTableReadWriteTest extends BaseSparkIntegrationTest {

  protected enum TableDdlMode {
    CREATE("CREATE", false),
    REPLACE_EXISTING("REPLACE", true),
    CREATE_OR_REPLACE_EXISTING("CREATE OR REPLACE", true),
    CREATE_OR_REPLACE_MISSING("CREATE OR REPLACE", false);

    private final String sql;
    private final boolean withExistingTable;

    TableDdlMode(String sql, boolean withExistingTable) {
      this.sql = sql;
      this.withExistingTable = withExistingTable;
    }

    public String sql() {
      return sql;
    }

    public boolean withExistingTable() {
      return withExistingTable;
    }
  }

  protected static final String TEST_TABLE = "test_table";
  protected TableOperations tableOperations;

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    tableOperations = new SdkTableOperations(createApiClient(serverConfig));
  }

  protected static final String ANOTHER_TEST_TABLE = "test_table_another";

  /**
   * This class is used for control various options for table creation during test. The tableFormat
   * is controlled at the testsuite level by tableFormat().
   */
  @NoArgsConstructor
  @AllArgsConstructor
  @Accessors(chain = true)
  @Getter
  @Setter
  protected class TableSetupOptions {
    private String catalogName;
    private String schemaName = SCHEMA_NAME;
    private String tableName;
    private String cloudScheme = managedStorageCloudScheme();
    private List<Pair<String, String>> columns =
        List.of(Pair.of("i", "INT"), Pair.of("s", "STRING"));
    private List<String> partitionColumns = List.of();
    @With private Optional<Pair<Integer, String>> asSelect = Optional.empty();
    private Optional<String> comment = Optional.empty();
    private Optional<String> expectedTableId = Optional.empty();
    private TableDdlMode ddlMode = TableDdlMode.CREATE;

    public TableSetupOptions setCatalogName(String name) {
      catalogName = quoteEntityName(name);
      return this;
    }

    public TableSetupOptions setSchemaName(String name) {
      schemaName = quoteEntityName(name);
      return this;
    }

    public TableSetupOptions setTableName(String name) {
      tableName = quoteEntityName(name);
      return this;
    }

    public TableSetupOptions setPartitionColumn(String column) {
      assert columns.stream().map(Pair::getLeft).anyMatch(column::equals);
      partitionColumns = List.of(column);
      return this;
    }

    public TableSetupOptions setAsSelect(int i, String s) {
      asSelect = Optional.of(Pair.of(i, s));
      return this;
    }

    public TableSetupOptions setComment(String c) {
      comment = Optional.of(c);
      return this;
    }

    public String partitionClause() {
      if (partitionColumns.isEmpty()) {
        return "";
      } else {
        return partitionColumns.stream().collect(Collectors.joining(", ", "PARTITIONED BY (", ")"));
      }
    }

    public String columnsClause() {
      if (asSelect.isEmpty()) {
        return columns.stream()
            .map(p -> p.getLeft() + " " + p.getRight())
            .collect(Collectors.joining(", ", "(", ")"));
      } else {
        // CTAS can't specify columns
        return "";
      }
    }

    public String asSelectClause() {
      return asSelect
          .map(x -> String.format("AS SELECT %d AS i, '%s' AS s", x.getLeft(), x.getRight()))
          .orElse("");
    }

    public String commentClause() {
      return comment.map(c -> String.format("COMMENT '%s'", c)).orElse("");
    }

    public String ddlCommand() {
      return ddlMode.sql();
    }

    public String createManagedTableSql() {
      return String.format(
          "%s TABLE %s.%s.%s %s USING %s %s %s %s",
          ddlCommand(),
          catalogName,
          schemaName,
          tableName,
          columnsClause(),
          tableFormat(),
          partitionClause(),
          commentClause(),
          asSelectClause());
    }

    public String createExternalTableSql(String location) {
      return String.format(
          "%s TABLE %s.%s.%s%s USING %s %s %s LOCATION '%s' %s",
          ddlCommand(),
          catalogName,
          schemaName,
          tableName,
          columnsClause(),
          tableFormat(),
          partitionClause(),
          commentClause(),
          location,
          asSelectClause());
    }

    public String createDeltaPathTableSql(String location) {
      assert testingDelta();
      return String.format(
          "%s TABLE %s.`%s`%s USING %s %s %s %s",
          ddlCommand(),
          tableFormat(),
          location,
          columnsClause(),
          tableFormat(),
          partitionClause(),
          commentClause(),
          asSelectClause());
    }

    public String fullTableName() {
      return String.join(".", catalogName, schemaName, tableName);
    }
  }

  /**
   * Set up a table and returns the table full name. This function is used by tests that aren't
   * cloud aware. It simply uses the same cloud as configured for managed storage. The table format
   * is controlled by tableFormat().
   */
  protected final String setupTable(String catalogName, String tableName) {
    return setupTable(new TableSetupOptions().setCatalogName(catalogName).setTableName(tableName));
  }

  /**
   * Set up a table with storage on emulated cloud and returns the table full name. The table format
   * is controlled by tableFormat().
   */
  protected final String setupTable(String cloudScheme, String catalogName, String tableName) {
    return setupTable(
        new TableSetupOptions()
            .setCloudScheme(cloudScheme)
            .setCatalogName(catalogName)
            .setTableName(tableName));
  }

  /**
   * Set up a table with storage on emulated cloud and returns the table full name. The table format
   * is controlled by tableFormat(). Subclasses need to override this function accordingly.
   */
  protected abstract String setupTable(TableSetupOptions options);

  /**
   * The table format to be tested. Subclasses override this function to test different table
   * formats.
   */
  protected abstract String tableFormat();

  protected final boolean testingDelta() {
    return tableFormat().equalsIgnoreCase("DELTA");
  }

  protected final boolean testingIceberg() {
    return tableFormat().equalsIgnoreCase("ICEBERG");
  }

  protected abstract boolean isManagedTable();

  protected final boolean canUpdateColumnsToUC() {
    if (tableFormat().equalsIgnoreCase("DELTA")) {
      // Delta external tables don't update columns to UC yet.
      // Delta managed tables can update columns starting from Delta 4.3.
      return isManagedTable()
          && DeltaVersionUtils.isDeltaAtLeast(MIN_DELTA_VERSION_FOR_UC_DELTA_API);
    }
    return true;
  }

  protected List<TableDdlMode> supportedTableDdlModes() {
    return List.of(TableDdlMode.CREATE);
  }

  protected List<String> supportedCatalogNames() {
    return List.of(SPARK_CATALOG, CATALOG_NAME);
  }

  protected List<String> sessionCatalogNames() {
    return List.of(SPARK_CATALOG, CATALOG_NAME);
  }

  protected void prepareExistingTableForDdl(TableSetupOptions options) {
    throw new UnsupportedOperationException("Existing-table DDL setup is not supported");
  }

  protected void validateCreatedTable(String fullTableName, TableSetupOptions options)
      throws ApiException {}

  protected String qualifiedTableName(String catalogName, String tableName) {
    return String.join(".", catalogName, SCHEMA_NAME, tableName);
  }

  /**
   * Returns the expected failure messages for a table setup attempt.
   *
   * @return {@code null} if success is expected, an empty list to expect any failure without
   *     checking the message, or a non-empty list to expect a failure whose message contains at
   *     least one of the strings.
   */
  protected List<String> expectedCreateFailureMessages(TableSetupOptions options) {
    // Non-Delta tables only support plain CREATE TABLE.
    if (!testingDelta()
        && (options.getDdlMode() != TableDdlMode.CREATE || options.getAsSelect().isPresent())) {
      return List.of();
    }
    return null;
  }

  protected void initializeSessionForTableTests() {}

  /**
   * This test creates table in different ways:
   *
   * <ul>
   *   <li>in both SPARK_CATALOG and CATALOG_NAME
   *   <li>with and without partition columns
   *   <li>with and without CTAS
   *   <li>using UPDATE TABLE and CREATE TABLE
   * </ul>
   *
   * For all the 16 (2^4) tables it does a simple read and write test to make sure they all work.
   */
  @Test
  public void testTableCreateReadWrite() throws ApiException {
    // Test both `spark_catalog` and other catalog names.
    session = createSparkSessionWithCatalogs(sessionCatalogNames().toArray(new String[0]));
    initializeSessionForTableTests();

    int tableNameCounter = 0;
    for (String catalogName : supportedCatalogNames()) {
      for (boolean withPartitionColumns : List.of(true, false)) {
        for (boolean withCtas : List.of(true, false)) {
          for (TableDdlMode ddlMode : supportedTableDdlModes()) {
            String tableName = TEST_TABLE + tableNameCounter;
            tableNameCounter++;
            TableSetupOptions options =
                new TableSetupOptions()
                    .setCatalogName(catalogName)
                    .setTableName(tableName)
                    .setDdlMode(ddlMode);
            if (withPartitionColumns) {
              options.setPartitionColumn("s");
            }
            if (withCtas) {
              options.setAsSelect(1, "a");
            }
            List<String> expectedFailureMessages = expectedCreateFailureMessages(options);
            if (ddlMode.withExistingTable()) {
              prepareExistingTableForDdl(options);
              options.setExpectedTableId(
                  Optional.of(
                      tableOperations
                          .getTable(qualifiedTableName(catalogName, tableName))
                          .getTableId()));
            }

            if (expectedFailureMessages != null) {
              if (expectedFailureMessages.isEmpty()) {
                assertThatThrownBy(() -> setupTable(options));
              } else {
                List<String> expected = expectedFailureMessages;
                assertThatThrownBy(() -> setupTable(options))
                    .satisfies(
                        t ->
                            assertThat(t.getMessage())
                                .containsAnyOf(expected.toArray(new CharSequence[0])));
              }
              continue;
            }

            String t1 = setupTable(options);
            if (withCtas) {
              testTableReadWriteCreatedAsSelect(t1, Pair.of(1, "a"));
            } else {
              testTableReadWrite(t1);
            }
            validateCreatedTable(t1, options);
          }
        }
      }
    }
  }

  /**
   * This function checks that the first column of each row in {@code rows} matches {@code expected}
   * in both length and value.
   *
   * @param rows Rows to be checked
   * @param expected The expected integer values of first column
   */
  protected void validateRows(List<Row> rows, Integer... expected) {
    assertThat(rows).hasSize(expected.length);
    for (int i = 0; i < expected.length; i++) {
      assertThat(rows.get(i).getInt(0)).isEqualTo(expected[i]);
    }
  }

  /**
   * This function checks that the first and second column of each row in {@code rows} matches
   * {@code expected} in both length and value.
   *
   * @param rows Rows to be checked
   * @param expected The expected integer and string values of first two columns
   */
  protected void validateRows(List<Row> rows, Pair<Integer, String>... expected) {
    assertThat(rows).hasSize(expected.length);
    for (int i = 0; i < expected.length; i++) {
      Row row = rows.get(i);
      assertThat(row.getInt(0)).isEqualTo(expected[i].getLeft());
      assertThat(row.getString(1)).isEqualTo(expected[i].getRight());
    }
  }

  protected void validateTableEmpty(String fullTableName) {
    assertThat(session.table(fullTableName).collectAsList()).isEmpty();
  }

  protected void validateTableSchema(StructType tableSchema, Pair<String, DataType>... expected) {
    assertThat(tableSchema.size()).isEqualTo(expected.length);
    for (int i = 0; i < expected.length; i++) {
      assertThat(tableSchema.apply(i).name()).isEqualTo(expected[i].getLeft());
      assertThat(tableSchema.apply(i).dataType()).isEqualTo(expected[i].getRight());
    }
  }

  @Test
  @EnabledIf("testingDelta")
  public void testTimeTravelDeltaTable() {
    session = createSparkSessionWithCatalogs(SPARK_CATALOG);

    String t1 = setupTable(SPARK_CATALOG, TEST_TABLE);
    sql("INSERT INTO %s SELECT 1, 'a'", t1);

    String timestamp = Instant.now().toString();

    sql("INSERT INTO %s SELECT 2, 'b'", t1);

    // Time-travel to before the last insert, we should only see the first inserted row.
    validateRows(sql("SELECT * FROM %s VERSION AS OF 1", t1), 1);
    validateRows(sql("SELECT * FROM %s TIMESTAMP AS OF '%s'", t1, timestamp), 1);
    validateRows(session.read().option("versionAsOf", 1).table(t1).collectAsList(), 1);
    validateRows(session.read().option("timestampAsOf", timestamp).table(t1).collectAsList(), 1);
  }

  @ParameterizedTest
  @MethodSource("cloudParameters")
  public void testTableOperations(
      String scheme, boolean renewCredEnabled, boolean credScopedFsEnabled) {
    // t1 goes in the first session catalog: spark_catalog for the UC connector, or the named
    // catalog when that is the only one wired (Iceberg), so both tables then share it.
    List<String> catalogs = sessionCatalogNames();
    session =
        createSparkSessionWithCatalogs(
            renewCredEnabled, credScopedFsEnabled, catalogs.toArray(new String[0]));

    // t1 has (1, 'a')
    String t1 = setupTable(scheme, catalogs.get(0), TEST_TABLE);
    testTableReadWrite(t1);

    // t2 has (2, 'a')
    String t2 = setupTable(scheme, CATALOG_NAME, ANOTHER_TEST_TABLE);
    sql("INSERT INTO %s SELECT 2, 'a'", t2);
    validateRows(sql("SELECT * FROM %s", t2), Pair.of(2, "a"));

    if (testingDelta() || testingIceberg()) {
      // UPDATE, MERGE INTO and DELETE need a format with row-level support (Delta or Iceberg); the
      // external-Parquet path does not support them.

      // Test UPDATE. The table t2 will have (2, 'b')
      sql("UPDATE %s SET s = 'b' WHERE i = 2", t2);
      validateRows(sql("SELECT * FROM %s", t2), Pair.of(2, "b"));

      // Test MERGE. The table t1 will have (1, 'a') and (2, 'b')
      sql("MERGE INTO %s USING %s ON %s.i = %s.i WHEN NOT MATCHED THEN INSERT *", t1, t2, t1, t2);
      validateRows(sql("SELECT * FROM %s ORDER BY i", t1), Pair.of(1, "a"), Pair.of(2, "b"));

      // Test DELETE. The table t1 will have (1, 'a')
      sql("DELETE FROM %s WHERE i = 2", t1);
      validateRows(sql("SELECT * FROM %s", t1), Pair.of(1, "a"));
    }

    // Test SHOW TABLES
    if (testingIceberg()) {
      // Both tables live in the single wired catalog.
      List<String> tableNames =
          sql("SHOW TABLES in %s.%s", CATALOG_NAME, SCHEMA_NAME).stream()
              .map(row -> row.getString(1))
              .collect(Collectors.toList());
      assertThat(tableNames).containsExactlyInAnyOrder(TEST_TABLE, ANOTHER_TEST_TABLE);
      // A multi-level namespace does not exist as a UC schema, so listing under it is rejected.
      assertIcebergSchemaNotFound(() -> sql("SHOW TABLES in %s.a.b", CATALOG_NAME));
    } else {
      List<Row> tables1 = sql("SHOW TABLES in %s.%s", SPARK_CATALOG, SCHEMA_NAME);
      assertThat(tables1).hasSize(1);
      assertThat(tables1.get(0).getString(0)).isEqualTo(SCHEMA_NAME);
      assertThat(tables1.get(0).getString(1)).isEqualTo(TEST_TABLE);
      List<Row> tables2 = sql("SHOW TABLES in %s.%s", CATALOG_NAME, SCHEMA_NAME);
      assertThat(tables2).hasSize(1);
      assertThat(tables2.get(0).getString(0)).isEqualTo(SCHEMA_NAME);
      assertThat(tables2.get(0).getString(1)).isEqualTo(ANOTHER_TEST_TABLE);

      assertThatThrownBy(() -> sql("SHOW TABLES in a.b.c"))
          .isInstanceOf(ApiException.class)
          .hasMessageContaining("Nested namespaces are not supported");
    }

    // DROP TABLE
    for (String fullTableName : List.of(t1, t2)) {
      assertThat(session.catalog().tableExists(fullTableName)).isTrue();
      sql("DROP TABLE %s", fullTableName);
      assertThat(session.catalog().tableExists(fullTableName)).isFalse();
    }
    // Dropping a malformed multi-level table identifier is rejected.
    if (testingIceberg()) {
      // The namespace a.b does not exist as a UC schema. A route addressed to one table reports
      // that as a missing table (so metadata tables resolve), which Iceberg's client turns into
      // dropTable returning false, and Spark reports the identifier as not found.
      assertThatThrownBy(() -> sql("DROP TABLE %s.a.b.c", CATALOG_NAME))
          .isInstanceOf(AnalysisException.class)
          .hasMessageContaining("TABLE_OR_VIEW_NOT_FOUND");
    } else {
      // Delta < 4.3.0 forwards the 4-part identifier to UC, which rejects it server-side with
      // ApiException("Nested namespaces are not supported"). Delta >= 4.3.0 ships
      // UCDeltaCatalogClientImpl, which rejects the same input client-side with
      // IllegalArgumentException("UC table identifier must be one of ...") before reaching UC.
      boolean rejectedClientSide =
          DeltaVersionUtils.isDeltaAtLeast(MIN_DELTA_VERSION_FOR_UC_DELTA_API);
      Class<? extends Throwable> expectedType =
          rejectedClientSide ? IllegalArgumentException.class : ApiException.class;
      String expectedMessage =
          rejectedClientSide
              ? "UC table identifier must be one of"
              : "Nested namespaces are not supported";
      assertThatThrownBy(() -> sql("DROP TABLE a.b.c.d"))
          .isInstanceOf(expectedType)
          .hasMessageContaining(expectedMessage);
    }
  }

  // With page size 2 and 3 tables, pagination must occur (2 API calls) for all 3 to be returned.
  // Asserting all 3 names proves pagination worked end-to-end.
  @Test
  public void testListTablesPagination() {
    String catalog = sessionCatalogNames().get(0);
    session = createSparkSessionWithCatalogs(catalog);
    Integer originalPageSize = PagedListingHelper.DEFAULT_PAGE_SIZE;
    try {
      PagedListingHelper.DEFAULT_PAGE_SIZE = 2;
      setupTable(catalog, "pagination_table_1");
      setupTable(catalog, "pagination_table_2");
      setupTable(catalog, "pagination_table_3");
      List<Row> tables = sql("SHOW TABLES in %s.%s", catalog, SCHEMA_NAME);
      assertThat(tables).hasSize(3);
      List<String> tableNames =
          tables.stream().map(row -> row.getString(1)).sorted().collect(Collectors.toList());
      assertThat(tableNames)
          .containsExactly("pagination_table_1", "pagination_table_2", "pagination_table_3");
    } finally {
      PagedListingHelper.DEFAULT_PAGE_SIZE = originalPageSize;
      sql("DROP TABLE IF EXISTS %s.%s.pagination_table_1", catalog, SCHEMA_NAME);
      sql("DROP TABLE IF EXISTS %s.%s.pagination_table_2", catalog, SCHEMA_NAME);
      sql("DROP TABLE IF EXISTS %s.%s.pagination_table_3", catalog, SCHEMA_NAME);
    }
  }

  /**
   * ALTER TABLE ... RENAME TO renames a table of any format in place: same table id and data under
   * the new name. Iceberg tables are out of scope: Iceberg's own REST catalog serves them.
   */
  @Test
  @DisabledIf("testingIceberg")
  public void testRenameTable() throws ApiException {
    session = createSparkSessionWithCatalogs(sessionCatalogNames().toArray(new String[0]));
    initializeSessionForTableTests();
    for (String catalogName : supportedCatalogNames()) {
      String source = setupTable(catalogName, "rename_src");
      sql("INSERT INTO %s SELECT 1, 'a'", source);
      String tableId = tableOperations.getTable(source).getTableId();

      String target = qualifiedTableName(catalogName, "rename_dst");
      sql("ALTER TABLE %s RENAME TO %s", source, target);
      assertThat(session.catalog().tableExists(source)).isFalse();
      assertTableId(target, tableId);
      validateRows(sql("SELECT * FROM %s", target), Pair.of(1, "a"));
      sql("INSERT INTO %s SELECT 2, 'b'", target);
      validateRows(sql("SELECT * FROM %s ORDER BY i", target), Pair.of(1, "a"), Pair.of(2, "b"));

      // A schema-qualified target renames within the same schema too.
      String target2 = qualifiedTableName(catalogName, "rename_dst2");
      sql("ALTER TABLE %s RENAME TO %s.rename_dst2", target, SCHEMA_NAME);
      assertTableId(target2, tableId);

      // The target name is taken.
      String other = setupTable(catalogName, "rename_other");
      assertThatThrownBy(() -> sql("ALTER TABLE %s RENAME TO %s", target2, other))
          .isInstanceOf(TableAlreadyExistsException.class);
      // Moving to another schema is not supported.
      assertThatThrownBy(
              () -> sql("ALTER TABLE %s RENAME TO %s.other_schema.rename_x", target2, catalogName))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessageContaining("another catalog or schema");
      assertTableId(target2, tableId);

      sql("DROP TABLE %s", target2);
      sql("DROP TABLE %s", other);
    }
  }

  private void assertTableId(String fullTableName, String expectedTableId) throws ApiException {
    assertThat(tableOperations.getTable(fullTableName).getTableId()).isEqualTo(expectedTableId);
  }

  /**
   * This test is used for testing table names with a hyphen to make sure that it doesn't quote with
   * backtick incorrectly. It can be testing against an external or managed table.
   */
  @Test
  public void testHyphenInTableName() {
    String catalogName = "test-catalog-name";
    String schemaName = "test-schema-name";
    String tableName = "test-table-name";
    session =
        testingIceberg()
            ? createSparkSessionWithCatalogs(catalogName)
            : createSparkSessionWithCatalogs(SPARK_CATALOG, catalogName);
    sql("CREATE SCHEMA `%s`.`%s`", catalogName, schemaName);
    String fullTableName =
        setupTable(
            new TableSetupOptions()
                .setCatalogName(catalogName)
                .setSchemaName(schemaName)
                .setTableName(tableName));

    testTableReadWrite(fullTableName);

    List<Row> tables1 = sql("SHOW TABLES in `%s`.`%s`", catalogName, schemaName);
    assertThat(tables1).hasSize(1);
    assertThat(tables1.get(0).getString(0)).isEqualTo(quoteEntityName(schemaName));
    assertThat(tables1.get(0).getString(1)).isEqualTo(tableName);

    sql("DROP TABLE %s", fullTableName);
    List<Row> tables2 = sql("SHOW TABLES in `%s`.`%s`", catalogName, schemaName);
    assertThat(tables2).isEmpty();
  }

  /**
   * Specification for one column in testTableWithSupportedDataTypes: its SQL DDL type, the SQL
   * literal used in the INSERT, the expected toString() from the result row (null for BINARY, whose
   * raw bytes are compared directly), and the expected UC catalog metadata fields.
   */
  /** POINT(1 2) as little-endian WKB. */
  private static final String POINT_WKB_HEX = "0101000000000000000000F03F0000000000000040";

  @Getter
  private static final class ColSpec {
    private final String name;
    private final String sqlType;
    private final String insertValue;
    private final String rowValue; // null for BINARY, whose bytes are compared directly
    private final ColumnTypeName typeName;
    private final String typeText;
    private final boolean nullable;
    private final String typeJson;
    // What to SELECT to read the column back; geo values have no stable string form.
    private String selectExpr;

    private ColSpec(
        String name,
        String sqlType,
        String insertValue,
        String rowValue,
        ColumnTypeName typeName,
        String typeText,
        String dataTypeJson) {
      this(name, sqlType, insertValue, rowValue, typeName, typeText, true, "{}", dataTypeJson);
    }

    private ColSpec(
        String name,
        String sqlType,
        String insertValue,
        String rowValue,
        ColumnTypeName typeName,
        String typeText,
        boolean nullable,
        String metadataJson,
        String dataTypeJson) {
      this.name = name;
      this.sqlType = sqlType;
      this.insertValue = insertValue;
      this.rowValue = rowValue;
      this.typeName = typeName;
      this.typeText = typeText;
      this.nullable = nullable;
      this.typeJson = structFieldTypeJson(name, dataTypeJson, nullable, metadataJson);
      this.selectExpr = name;
    }

    private ColSpec readAs(String expression) {
      this.selectExpr = expression;
      return this;
    }
  }

  private static String structFieldTypeJson(
      String name, String dataTypeJson, boolean nullable, String metadataJson) {
    return String.format(
        "{\"name\":\"%s\",\"type\":%s,\"nullable\":%s,\"metadata\":%s}",
        name, dataTypeJson, nullable, metadataJson);
  }

  /**
   * Expected metadata JSON for a CHAR(n) / VARCHAR(n) column. Delta managed tables on Delta 4.2+
   * carry Spark's internal {@code __CHAR_VARCHAR_TYPE_STRING} marker (added by DeltaCatalog when
   * processing the create-table schema). Other formats (Parquet external) and Delta external tables
   * don't see the marker. The test is gated to Delta 4.2+ for managed tables via {@link
   * #canUpdateColumnsToUC()}, so this branch only triggers when the marker is present.
   */
  protected String charVarcharMetadata(String typeText) {
    if (isManagedTable() && tableFormat().equalsIgnoreCase("DELTA")) {
      return String.format("{\"__CHAR_VARCHAR_TYPE_STRING\":\"%s\"}", typeText);
    }
    return "{}";
  }

  // Runs whenever the test's column-set roundtrips cleanly to UC: non-Delta tables always, and
  // managed Delta tables only with Delta version >=4.3. Delta external tables are still excluded.
  @Test
  @EnabledIf("canUpdateColumnsToUC")
  public void testTableWithSupportedDataTypes() throws ApiException {
    // All data types to test
    String arrJson = "{\"type\":\"array\",\"elementType\":\"integer\",\"containsNull\":true}";
    String mapJson =
        "{\"type\":\"map\",\"keyType\":\"string\","
            + "\"valueType\":\"integer\",\"valueContainsNull\":true}";
    String structJson =
        "{\"type\":\"struct\",\"fields\":["
            + "{\"name\":\"a\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"b\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}";
    // Delta normalizes CHAR(n)/VARCHAR(n) to STRING and tags the column with the
    // __CHAR_VARCHAR_TYPE_STRING marker; Parquet preserves the original types. The CHAR/VARCHAR
    // specs below inline `testingDelta() ? ... : ...` directly to pick the right expected shape.
    List<ColSpec> cols =
        List.of(
            new ColSpec(
                "col_tinyint",
                "TINYINT",
                "CAST(1 AS TINYINT)",
                "1",
                ColumnTypeName.BYTE,
                "tinyint",
                "\"byte\""),
            new ColSpec(
                "col_smallint",
                "SMALLINT",
                "CAST(100 AS SMALLINT)",
                "100",
                ColumnTypeName.SHORT,
                "smallint",
                "\"short\""),
            new ColSpec("col_int", "INT", "1000", "1000", ColumnTypeName.INT, "int", "\"integer\""),
            new ColSpec(
                "col_bigint",
                "BIGINT",
                "100000",
                "100000",
                ColumnTypeName.LONG,
                "bigint",
                "\"long\""),
            new ColSpec(
                "col_float", "FLOAT", "2.5", "2.5", ColumnTypeName.FLOAT, "float", "\"float\""),
            new ColSpec(
                "col_double",
                "DOUBLE",
                "1.5",
                "1.5",
                ColumnTypeName.DOUBLE,
                "double",
                "\"double\""),
            new ColSpec(
                "col_decimal",
                "DECIMAL(10,2)",
                "123.45",
                "123.45",
                ColumnTypeName.DECIMAL,
                "decimal(10,2)",
                "\"decimal(10,2)\""),
            new ColSpec(
                "col_string",
                "STRING COMMENT 'column metadata comment'",
                "'test'",
                "test",
                ColumnTypeName.STRING,
                "string",
                true,
                "{\"comment\":\"column metadata comment\"}",
                "\"string\""),
            new ColSpec(
                "col_char",
                "CHAR(10)",
                "'char_test'",
                "char_test ",
                testingDelta() ? ColumnTypeName.STRING : ColumnTypeName.CHAR,
                testingDelta() ? "string" : "char(10)",
                true,
                charVarcharMetadata("char(10)"),
                testingDelta() ? "\"string\"" : "\"char(10)\""),
            new ColSpec(
                "col_varchar",
                "VARCHAR(20)",
                "'varchar_test'",
                "varchar_test",
                ColumnTypeName.STRING,
                testingDelta() ? "string" : "varchar(20)",
                true,
                charVarcharMetadata("varchar(20)"),
                testingDelta() ? "\"string\"" : "\"varchar(20)\""),
            new ColSpec(
                "col_binary",
                "BINARY",
                "X'CAFEBABE'",
                null,
                ColumnTypeName.BINARY,
                "binary",
                "\"binary\""),
            new ColSpec(
                "col_boolean",
                "BOOLEAN NOT NULL",
                "true",
                "true",
                ColumnTypeName.BOOLEAN,
                "boolean",
                false,
                "{}",
                "\"boolean\""),
            new ColSpec(
                "col_date",
                "DATE",
                "DATE'2025-01-01'",
                "2025-01-01",
                ColumnTypeName.DATE,
                "date",
                "\"date\""),
            new ColSpec(
                "col_timestamp",
                "TIMESTAMP",
                "TIMESTAMP'2025-01-01 12:00:00'",
                "2025-01-01 12:00:00.0",
                ColumnTypeName.TIMESTAMP,
                "timestamp",
                "\"timestamp\""),
            new ColSpec(
                "col_timestamp_ntz",
                "TIMESTAMP_NTZ",
                "TIMESTAMP_NTZ'2025-01-01 12:00:00'",
                "2025-01-01T12:00",
                ColumnTypeName.TIMESTAMP_NTZ,
                "timestamp_ntz",
                "\"timestamp_ntz\""),
            // Interval types are not supported in Delta (DELTA_UNSUPPORTED_DATA_TYPES).
            // new ColSpec(
            //     "col_daytime_interval",
            //     "INTERVAL DAY TO SECOND",
            //     "INTERVAL '1 00:00:00' DAY TO SECOND",
            //     "PT24H",
            //     ColumnTypeName.INTERVAL,
            //     "interval day to second",
            //     "\"interval day to second\""),
            // new ColSpec(
            //     "col_yearmonth_interval",
            //     "INTERVAL YEAR TO MONTH",
            //     "INTERVAL '0-1' YEAR TO MONTH",
            //     "P1M",
            //     ColumnTypeName.INTERVAL,
            //     "interval year to month",
            //     "\"interval year to month\""),
            new ColSpec(
                "col_arr",
                "ARRAY<INT>",
                "array(1, 2, 3)",
                "ArraySeq(1, 2, 3)",
                ColumnTypeName.ARRAY,
                "array<int>",
                arrJson),
            new ColSpec(
                "col_map",
                "MAP<STRING, INT>",
                "map('key1', 10, 'key2', 20)",
                "Map(key1 -> 10, key2 -> 20)",
                ColumnTypeName.MAP,
                "map<string,int>",
                mapJson),
            new ColSpec(
                "col_struct",
                "STRUCT<a: INT, b: STRING>",
                "struct(42, 'test')",
                "[42,test]",
                ColumnTypeName.STRUCT,
                "struct<a:int,b:string>",
                structJson),
            new ColSpec(
                "col_variant",
                "VARIANT",
                "parse_json('1')",
                "1",
                ColumnTypeName.VARIANT,
                "variant",
                "\"variant\""));
    if (testingDelta() && isSparkAtLeast(4, 2)) {
      // Spark 4.0 has no geo types and 4.1's Parquet writer can't write them (see
      // DeltaManagedTableReadWriteTest#testGeoColumnsAreStoredAndLoaded, which needs no write).
      cols = new ArrayList<>(cols);
      cols.add(
          new ColSpec(
                  "col_geometry",
                  "GEOMETRY(4326)",
                  "ST_SetSrid(ST_GeomFromWKB(X'0101000000000000000000F03F0000000000000040'), 4326)",
                  POINT_WKB_HEX,
                  ColumnTypeName.GEOMETRY,
                  "geometry(OGC:CRS84)",
                  "\"geometry(OGC:CRS84)\"")
              .readAs("hex(ST_AsBinary(col_geometry))"));
      cols.add(
          new ColSpec(
                  "col_geography",
                  "GEOGRAPHY(4326)",
                  "ST_GeogFromWKB(X'0101000000000000000000F03F0000000000000040')",
                  POINT_WKB_HEX,
                  ColumnTypeName.GEOGRAPHY,
                  "geography(OGC:CRS84, spherical)",
                  "\"geography(OGC:CRS84, SPHERICAL)\"")
              .readAs("hex(ST_AsBinary(col_geography))"));
    }
    if (!isSparkAtLeast(4, 1)) {
      // VARIANT round-trips through a managed Delta table only when Delta's `variantType` writer
      // table feature is supported. The Delta build for Spark 4.0 does not support it (writes fail
      // with DELTA_UNSUPPORTED_FEATURES_FOR_WRITE); the Spark 4.1+ build does. Gate the column on
      // the running Spark version so the rest of the type coverage still runs on Spark 4.0.
      cols =
          cols.stream()
              .filter(col -> !col.getName().equals("col_variant"))
              .collect(Collectors.toList());
    }
    if (testingIceberg()) {
      // Iceberg has no distinct TINYINT / SMALLINT (widened to int) or CHAR / VARCHAR (stored as
      // string), and VARIANT needs format v3, so these would not round-trip as declared.
      List<String> unsupported =
          List.of("col_tinyint", "col_smallint", "col_char", "col_varchar", "col_variant");
      cols =
          cols.stream()
              .filter(col -> !unsupported.contains(col.getName()))
              .collect(Collectors.toList());
    }

    session = createSparkSessionWithCatalogs(sessionCatalogNames().toArray(new String[0]));
    String tableName = TEST_TABLE + "_complex_type";
    // UC records no partitionIndex for Iceberg (its partition spec is not per-column), so Iceberg
    // tables are created unpartitioned.
    List<String> partitionColumns =
        testingIceberg() ? List.of() : List.of("col_string", "col_bigint");
    String fullTableName =
        setupTable(
            new TableSetupOptions()
                .setCatalogName(CATALOG_NAME)
                .setSchemaName(SCHEMA_NAME)
                .setTableName(tableName)
                .setColumns(
                    cols.stream()
                        .map(c -> Pair.of(c.getName(), c.getSqlType()))
                        .collect(Collectors.toList()))
                .setPartitionColumns(partitionColumns));
    String colNames = cols.stream().map(ColSpec::getName).collect(Collectors.joining(", "));
    sql(
        "INSERT INTO %s (%s) VALUES (%s)",
        fullTableName,
        colNames,
        cols.stream().map(ColSpec::getInsertValue).collect(Collectors.joining(", ")));

    String selectExprs =
        cols.stream().map(ColSpec::getSelectExpr).collect(Collectors.joining(", "));
    List<Row> queryResult = sql("SELECT %s FROM %s", selectExprs, fullTableName);
    assertThat(queryResult).hasSize(1);
    Row resultRow = queryResult.get(0);
    List<String> row =
        IntStream.range(0, resultRow.length())
            .mapToObj(i -> resultRow.isNullAt(i) ? null : resultRow.get(i).toString())
            .collect(Collectors.toList());

    TableInfo tableInfo = tableOperations.getTable(fullTableName);
    // A client-supplied LOCATION registers the table EXTERNAL, otherwise MANAGED; the format is the
    // suite's tableFormat(). Confirms each managed/external subclass produces what it claims.
    assertThat(tableInfo.getTableType())
        .isEqualTo(isManagedTable() ? TableType.MANAGED : TableType.EXTERNAL);
    assertThat(tableInfo.getDataSourceFormat())
        .isEqualTo(DataSourceFormat.valueOf(tableFormat().toUpperCase()));
    List<ColumnInfo> columns = tableInfo.getColumns();
    assertThat(columns).hasSize(cols.size());

    // Explicit coverage that columnMapping IS enabled on the managed Delta 4.3+ path. The
    // per-column equality below strips `delta.columnMapping.{id,physicalName}` before
    // comparing, so without this check a future Delta change that stops emitting those fields
    // would silently pass. (The `__CHAR_VARCHAR_TYPE_STRING` marker doesn't need a separate
    // assertion: it's kept in the expected typeJson via `charVarcharMetadata` and verified by
    // the same equality.)
    if (isManagedTable() && testingDelta()) {
      for (ColumnInfo col : columns) {
        assertThat(col.getTypeJson())
            .as("columnMapping metadata for %s", col.getName())
            .contains("\"delta.columnMapping.id\"")
            .contains("\"delta.columnMapping.physicalName\"");
      }
    }

    for (int i = 0; i < cols.size(); i++) {
      ColSpec spec = cols.get(i);
      if (spec.getTypeName() == ColumnTypeName.BINARY) {
        // Read BINARY from the raw row; stringified `row` only keeps its "[B@" ref.
        assertCafebabeBinary(resultRow.get(i), spec.getName());
      } else {
        assertThat(row.get(i)).as("row value for %s", spec.getName()).isEqualTo(spec.getRowValue());
      }
      ColumnInfo col = columns.get(i);
      assertThat(col.getName()).as("name[%d]", i).isEqualTo(spec.getName());
      assertThat(col.getTypeName())
          .as("typeName for %s", spec.getName())
          .isEqualTo(spec.getTypeName());
      assertThat(col.getTypeText())
          .as("typeText for %s", spec.getName())
          .isEqualTo(spec.getTypeText());
      assertThat(col.getNullable())
          .as("nullable for %s", spec.getName())
          .isEqualTo(spec.isNullable());
      // Delta >= 4.3.0 enables columnMapping by default on managed Delta tables, which injects
      // `delta.columnMapping.id` and `delta.columnMapping.physicalName` into per-column metadata
      // that the test fixtures do not carry. The strip is a no-op when those keys are absent
      // (older Delta and non-Delta), so apply it unconditionally and keep the equality strict.
      assertThat(stripColumnMappingMetadata(col.getTypeJson()))
          .as("typeJson for %s", spec.getName())
          .isEqualTo(spec.getTypeJson());
      int partitionIndex = partitionColumns.indexOf(col.getName());
      if (partitionIndex != -1) {
        assertThat(col.getPartitionIndex()).isEqualTo(partitionIndex);
      } else {
        assertThat(col.getPartitionIndex()).isNull();
      }
    }
  }

  /**
   * Strips `delta.columnMapping.id` and `delta.columnMapping.physicalName` entries from the
   * `metadata` object inside a column typeJson string. Delta managed tables on Delta 4.3+ enable
   * columnMapping by default, which injects those auto-generated entries; the test fixtures don't
   * carry them, so we drop them before comparing.
   *
   * <p>A single greedy "preceding-or-trailing comma" regex would over-strip when the columnMapping
   * entry sits between two siblings (e.g. {@code "a":1,"delta.columnMapping.id":2,"b":3} would
   * collapse to {@code "a":1"b":3}, losing the separator). So strip in two phases: first remove the
   * entry together with its leading comma (handles entries that follow another key), then remove
   * any remaining entry together with its trailing comma (handles the "first entry" fallback).
   * Anything still left is a lone entry inside an otherwise-empty metadata object, which the final
   * pass removes standalone.
   */
  private static String stripColumnMappingMetadata(String typeJson) {
    if (typeJson == null) return null;
    String entry = "\"delta\\.columnMapping\\.[A-Za-z]+\"\\s*:\\s*(?:\"[^\"]*\"|-?\\d+)";
    String s = typeJson.replaceAll(",\\s*" + entry, "");
    s = s.replaceAll(entry + "\\s*,", "");
    return s.replaceAll(entry, "");
  }

  /**
   * Pins how a VOID (NullType) column behaves on each Spark version. All versions keep the column
   * in the table schema; Spark 4.1+ reads it back as null, while Spark 4.0 fails to read it with an
   * internal error. Delta never writes a void column to the data files. UC stores the column as
   * NULL ("void") on managed tables; external Delta tables don't push their columns to UC.
   */
  @Test
  @EnabledIf("testingDelta")
  public void testVoidColumn() throws Exception {
    session = createSparkSessionWithCatalogs(sessionCatalogNames().toArray(new String[0]));
    String fullTableName =
        setupTable(
            new TableSetupOptions()
                .setCatalogName(CATALOG_NAME)
                .setTableName(TEST_TABLE + "_void")
                .setColumns(List.of(Pair.of("a", "INT"), Pair.of("n", "VOID"))));

    sql("INSERT INTO %s (a) VALUES (1)", fullTableName);
    validateRows(sql("SELECT a FROM %s", fullTableName), 1);
    StructType schema = session.table(fullTableName).schema();
    assertThat(schema.fieldNames()).containsExactly("a", "n");
    assertThat(schema.apply("n").dataType().simpleString()).isEqualTo("void");
    if (isSparkAtLeast(4, 1)) {
      assertThat(sql("SELECT * FROM %s", fullTableName).get(0).isNullAt(1)).isTrue();
    } else {
      assertThatThrownBy(() -> sql("SELECT * FROM %s", fullTableName))
          .hasMessageContaining("Couldn't find n");
    }

    TableInfo tableInfo = tableOperations.getTable(fullTableName);
    if (canUpdateColumnsToUC()) {
      List<ColumnInfo> columns = tableInfo.getColumns();
      assertThat(columns.stream().map(ColumnInfo::getName)).containsExactly("a", "n");
      assertThat(columns.get(1).getTypeName()).isEqualTo(ColumnTypeName.NULL);
      assertThat(columns.get(1).getTypeText()).isEqualTo("void");
      assertThat(stripColumnMappingMetadata(columns.get(1).getTypeJson()))
          .isEqualTo("{\"name\":\"n\",\"type\":\"void\",\"nullable\":true,\"metadata\":{}}");
    }

    // The void column is never physically written: every data file holds only the INT column.
    // Only checkable when the table is on the local filesystem (not emulated S3).
    if (!tableInfo.getStorageLocation().startsWith("file:")) {
      return;
    }
    try (Stream<Path> files = Files.walk(Paths.get(URI.create(tableInfo.getStorageLocation())))) {
      List<Path> dataFiles =
          files
              .filter(f -> f.getFileName().toString().endsWith(".parquet"))
              .collect(Collectors.toList());
      assertThat(dataFiles).isNotEmpty();
      for (Path dataFile : dataFiles) {
        assertThat(session.read().parquet(dataFile.toUri().toString()).schema().fields())
            .as("columns in %s", dataFile)
            .hasSize(1);
      }
    }
  }

  protected String quoteEntityName(String entityName) {
    return entityName.contains("-") ? String.format("`%s`", entityName) : entityName;
  }

  protected void testTableReadWrite(String tableFullName) {
    assertThat(sql("SELECT * FROM %s", tableFullName)).isEmpty();
    sql("INSERT INTO %s SELECT 1, 'a'", tableFullName);
    validateRows(sql("SELECT * FROM %s", tableFullName), Pair.of(1, "a"));
  }

  protected void testTableReadWriteCreatedAsSelect(
      String tableFullName, Pair<Integer, String> asSelect) {
    validateRows(sql("SELECT * FROM %s", tableFullName), asSelect);
    Pair<Integer, String> newValue = Pair.of(asSelect.getLeft() + 1, asSelect.getRight() + "1");
    sql("INSERT INTO %s SELECT %d, '%s'", tableFullName, newValue.getLeft(), newValue.getRight());
    validateRows(sql("SELECT * FROM %s ORDER BY i", tableFullName), asSelect, newValue);
  }

  /**
   * Asserts {@code op} is rejected specifically because its multi-level namespace does not exist as
   * a UC schema. The Iceberg REST client maps UC's rejection to {@code NoSuchNamespaceException};
   * checked by class name (not an imported type, so this shared base still compiles on Spark 4.2,
   * which has no Iceberg on its classpath) and by message, so an unrelated non-2xx (a 500 or auth
   * failure, which also surfaces as a {@code RESTException}) does not make the assertion pass.
   */
  private static void assertIcebergSchemaNotFound(ThrowingCallable op) {
    assertThatThrownBy(op)
        .hasMessageContaining("Schema not found")
        .satisfies(
            t ->
                assertThat(t.getClass().getName())
                    .isEqualTo("org.apache.iceberg.exceptions.NoSuchNamespaceException"));
  }

  /**
   * Asserts a BINARY column round-tripped the inserted {@code X'CAFEBABE'} byte-for-byte; {@code
   * rowValue} is the raw row cell, which is a Java {@code byte[]} for BINARY.
   */
  private static void assertCafebabeBinary(Object rowValue, String columnName) {
    assertThat((byte[]) rowValue)
        .as("row value for %s", columnName)
        .containsExactly(0xCA, 0xFE, 0xBA, 0xBE);
  }
}
