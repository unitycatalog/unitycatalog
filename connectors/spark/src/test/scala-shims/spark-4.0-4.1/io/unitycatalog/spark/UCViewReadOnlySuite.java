package io.unitycatalog.spark;

import static io.unitycatalog.spark.UCProxyTestFixture.CATALOG_NAME;
import static io.unitycatalog.spark.UCProxyTestFixture.NAMESPACE;
import static io.unitycatalog.spark.UCProxyTestFixture.SCHEMA_NAME;
import static io.unitycatalog.spark.UCProxyTestFixture.catalogWithDelegate;
import static io.unitycatalog.spark.UCProxyTestFixture.routeToProxy;
import static io.unitycatalog.spark.UCProxyTestFixture.sessionWithCatalog;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.ListTablesResponse;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.V1Table;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Spark-4.0/4.1 view tests -- the pre-view-API counterpart to the Spark-4.2 {@code
 * UCViewProxySuite} (resolved per Spark version via the {@code scala-shims/} test dirs). Spark
 * 4.0/4.1 have no view-catalog APIs ({@code RelationCatalog}, {@code ViewCatalog}, {@code View}),
 * so there is no create/replace/rename/drop-through-view surface; view DDL cannot be routed to the
 * connector.
 *
 * <p>Plain SQL views ({@code TableType.VIEW}) are still readable: they appear on the table listing
 * and {@code loadTable} returns a V1 VIEW {@code CatalogTable} that Spark resolves from its SQL
 * text. Metric and materialized views remain inert through every {@code TableCatalog} operation.
 */
public class UCViewReadOnlySuite {

  private TablesApi mockTablesApi;
  private TableCatalog proxy;

  @BeforeEach
  public void setUp() throws Exception {
    UCProxyTestFixture fixture = new UCProxyTestFixture().build();
    mockTablesApi = fixture.mockTablesApi;
    proxy = fixture.proxy;
  }

  private void stubGetTable(String name, TableType tableType) throws Exception {
    TableInfo row =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name(name)
            .tableType(tableType)
            .viewDefinition("version: \"0.1\"");
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema." + name),
            eq(true),
            eq(true),
            /* includeBrowse= */ eq(false)))
        .thenReturn(row);
  }

  // -- loadTable: plain views resolve as V1 VIEW tables; other view kinds cannot --

  @Test
  public void testLoadTableResolvesPlainViewAsV1View() throws Exception {
    CatalogTable catalogTable = loadPlainViewCatalogTable(List.of(intColumn("c")), null);
    assertThat(catalogTable.tableType().name()).isEqualTo("VIEW");
    assertThat(catalogTable.viewText().get()).isEqualTo(PLAIN_VIEW_QUERY);
  }

  @Test
  public void testLoadTablePopulatesViewMetadataProperties() throws Exception {
    // v1 has no View API, so Spark reads the view's captured metadata from properties. Mirror the
    // 4.2 View surface: synthesize query-output column names, carry view.sqlConfig.*, default the
    // schema mode to compensation.
    CatalogTable catalogTable =
        loadPlainViewCatalogTable(
            List.of(intColumn("c")),
            Map.of(CatalogTable.VIEW_SQL_CONFIG_PREFIX() + "spark.sql.ansi.enabled", "true"));

    assertThat(catalogTable.properties().get(CatalogTable.VIEW_QUERY_OUTPUT_NUM_COLUMNS()).get())
        .isEqualTo("1");
    assertThat(
            catalogTable
                .properties()
                .get(CatalogTable.VIEW_QUERY_OUTPUT_COLUMN_NAME_PREFIX() + "0")
                .get())
        .isEqualTo("c");
    assertThat(
            catalogTable
                .properties()
                .get(CatalogTable.VIEW_SQL_CONFIG_PREFIX() + "spark.sql.ansi.enabled")
                .get())
        .isEqualTo("true");
    assertThat(catalogTable.properties().get(CatalogTable.VIEW_SCHEMA_MODE()).get())
        .isEqualTo("COMPENSATION");
  }

  /** A replace on Spark 4.2 without COMMENT stores an empty comment, which reads as none. */
  @Test
  public void testLoadTablePlainViewShowsEmptyCommentAsNone() throws Exception {
    List<ColumnInfo> columns = List.of(intColumn("c"));
    assertThat(loadPlainViewCatalogTable(plainViewRow(columns).comment("")).comment().isEmpty())
        .isTrue();
    assertThat(loadPlainViewCatalogTable(plainViewRow(columns).comment("kept")).comment().get())
        .isEqualTo("kept");
  }

  @Test
  public void testLoadTablePlainViewKeepsTypeJsonMetadata() throws Exception {
    ColumnInfo column =
        intColumn("c")
            .typeJson(
                "{\"name\":\"c\",\"type\":\"integer\",\"nullable\":true,"
                    + "\"metadata\":{\"k\":\"v\"}}");
    CatalogTable catalogTable = loadPlainViewCatalogTable(List.of(column), null);
    assertThat(catalogTable.schema().apply("c").metadata().getString("k")).isEqualTo("v");
  }

  @Test
  public void testLoadTablePlainViewWithNullColumnsDoesNotThrow() throws Exception {
    // Columns are nullable on the wire (older / non-Spark writer); degrade to an empty schema
    // rather than NPE-ing, and record no query-output columns.
    CatalogTable catalogTable = loadPlainViewCatalogTable(null, null);
    assertThat(catalogTable.schema().fields()).isEmpty();
    assertThat(catalogTable.properties().contains(CatalogTable.VIEW_QUERY_OUTPUT_NUM_COLUMNS()))
        .isFalse();
  }

  @Test
  public void testLoadTableRejectsMetricView() throws Exception {
    stubGetTable("mv1", TableType.METRIC_VIEW);
    assertThatThrownBy(() -> proxy.loadTable(Identifier.of(NAMESPACE, "mv1")))
        .isInstanceOf(NoSuchTableException.class);
  }

  @Test
  public void testLoadTableRejectsMaterializedView() throws Exception {
    stubGetTable("mtv1", TableType.MATERIALIZED_VIEW);
    assertThatThrownBy(() -> proxy.loadTable(Identifier.of(NAMESPACE, "mtv1")))
        .isInstanceOf(NoSuchTableException.class);
  }

  // -- listTables: plain views are visible; metric/materialized views are hidden --

  @Test
  public void testListTablesShowsPlainViewsAndHidesOtherViewKinds() throws Exception {
    ListTablesResponse response =
        new ListTablesResponse()
            .tables(
                List.of(
                    new TableInfo().name("t1").tableType(TableType.EXTERNAL),
                    new TableInfo().name("v1").tableType(TableType.VIEW),
                    new TableInfo().name("mv1").tableType(TableType.METRIC_VIEW),
                    new TableInfo().name("mtv1").tableType(TableType.MATERIALIZED_VIEW)))
            .nextPageToken(null);
    when(mockTablesApi.listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(response);

    assertThat(proxy.listTables(NAMESPACE))
        .containsExactly(Identifier.of(NAMESPACE, "t1"), Identifier.of(NAMESPACE, "v1"));
  }

  // -- dropTable: refuses a plain view, which Spark sees as an existing table; inert for others --

  @Test
  public void testDropTableRejectsPlainView() throws Exception {
    stubGetTable("v1", TableType.VIEW);
    assertThatThrownBy(() -> proxy.dropTable(Identifier.of(NAMESPACE, "v1")))
        .isInstanceOfSatisfying(AnalysisException.class, UCViewReadOnlySuite::assertWrongCommand)
        .hasMessageContaining("test_catalog.test_schema.v1");
    verify(mockTablesApi, never()).deleteTable(anyString());
  }

  /**
   * Spark 4.0/4.1 run DROP TABLE only when {@code tableExists} is true, which it is for a plain
   * view, and then ignore what {@code dropTable} returns. So DROP TABLE must fail rather than
   * report that a view it did not drop was dropped.
   */
  @Test
  public void testDropTableSqlOnPlainViewFailsAndKeepsView() throws Exception {
    loadPlainViewCatalogTable(List.of(intColumn("c")), null);
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      routeToProxy(spark, CATALOG_NAME, (UCProxy) proxy);
      String view = "test_catalog.test_schema.v1";
      for (String drop : List.of("DROP TABLE ", "DROP TABLE IF EXISTS ")) {
        assertThatThrownBy(() -> spark.sql(drop + view))
            .as(drop)
            .isInstanceOfSatisfying(
                AnalysisException.class, UCViewReadOnlySuite::assertWrongCommand)
            .hasMessageContaining(view);
      }
      verify(mockTablesApi, never()).deleteTable(anyString());
      assertThat(spark.sql("SELECT * FROM " + view).collectAsList())
          .containsExactly(RowFactory.create(1));
    } finally {
      spark.stop();
    }
  }

  private static void assertWrongCommand(AnalysisException e) {
    assertThat(e.getCondition()).isEqualTo("WRONG_COMMAND_FOR_OBJECT_TYPE");
  }

  /**
   * With the Delta REST API on, Delta's UC client reports every view row as a table. A plain view
   * loads as a table on these versions and stays visible; other view kinds do not load, so
   * {@code tableExists} hides them as it does with the API off.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({"VIEW, true", "METRIC_VIEW, false", "MATERIALIZED_VIEW, false"})
  public void testTableExistsWithDeltaRestApi(TableType tableType, boolean exists)
      throws Exception {
    stubGetTable("v1", tableType);
    Identifier ident = Identifier.of(NAMESPACE, "v1");
    TableCatalog delegate = org.mockito.Mockito.mock(TableCatalog.class);
    when(delegate.tableExists(eq(ident))).thenReturn(true);

    assertThat(catalogWithDelegate(delegate, proxy, true).tableExists(ident)).isEqualTo(exists);
  }

  /** A UC schema may be named like Delta's or Iceberg's path namespace. */
  @ParameterizedTest(name = "{0}")
  @CsvSource({"delta", "iceberg"})
  public void testTableExistsWithDeltaRestApiHidesMetricViewsInPathNamedSchemas(String schema)
      throws Exception {
    when(mockTablesApi.getTable(
            eq("test_catalog." + schema + ".mv1"), eq(true), eq(true), eq(false)))
        .thenReturn(
            new TableInfo()
                .catalogName(CATALOG_NAME)
                .schemaName(schema)
                .name("mv1")
                .tableType(TableType.METRIC_VIEW)
                .viewDefinition("version: \"0.1\""));
    Identifier ident = Identifier.of(new String[] {schema}, "mv1");
    TableCatalog delegate = org.mockito.Mockito.mock(TableCatalog.class);
    when(delegate.tableExists(eq(ident))).thenReturn(true);

    assertThat(catalogWithDelegate(delegate, proxy, true).tableExists(ident)).isFalse();
  }

  @Test
  public void testDropTableIsInertForMetricView() throws Exception {
    stubGetTable("mv1", TableType.METRIC_VIEW);
    assertThat(proxy.dropTable(Identifier.of(NAMESPACE, "mv1"))).isFalse();
    verify(mockTablesApi, never()).deleteTable(anyString());
  }

  @Test
  public void testDropTableIsInertForMaterializedView() throws Exception {
    stubGetTable("mtv1", TableType.MATERIALIZED_VIEW);
    assertThat(proxy.dropTable(Identifier.of(NAMESPACE, "mtv1"))).isFalse();
    verify(mockTablesApi, never()).deleteTable(anyString());
  }

  // -- createTable: no view-creation back-door via the table surface --

  @Test
  public void testCreateTableIgnoresViewTableTypeAndStillRequiresProvider() {
    // A `table_type=METRIC_VIEW` property does not route to any view-create path on Spark 4.0/4.1;
    // createTable treats it as a normal table and still enforces the provider requirement. No
    // metric view is ever created, and no createTable RPC is issued.
    // Use the connector's own constant, which compiles on all versions: Spark's
    // TableCatalog.PROP_TABLE_TYPE was only added in Spark 4.1, so it does not exist on Spark 4.0.
    Map<String, String> props = Map.of(UCTableProperties.PROP_TABLE_TYPE, "METRIC_VIEW");
    assertThatThrownBy(
            () ->
                proxy.createTable(
                    Identifier.of(NAMESPACE, "mv_attempt"),
                    new Column[] {Column.create("c", DataTypes.StringType, true)},
                    new Transform[0],
                    props))
        .isInstanceOf(IllegalArgumentException.class);
  }

  // -- alterTable: unsupported for any table (no view escape hatch) --

  @Test
  public void testAlterTableUnsupported() {
    assertThatThrownBy(() -> proxy.alterTable(Identifier.of(NAMESPACE, "mv1"), new TableChange[0]))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  private static final String PLAIN_VIEW_QUERY = "SELECT 1 AS c";

  private static ColumnInfo intColumn(String name) {
    return new ColumnInfo()
        .name(name)
        .typeName(ColumnTypeName.INT)
        .typeText("int")
        .nullable(true)
        .position(0);
  }

  /** Stubs UC {@code VIEW} row {@code v1} and returns the resolved V1 VIEW {@code CatalogTable}. */
  private CatalogTable loadPlainViewCatalogTable(
      List<ColumnInfo> columns, Map<String, String> properties) throws Exception {
    return loadPlainViewCatalogTable(plainViewRow(columns).properties(properties));
  }

  private static TableInfo plainViewRow(List<ColumnInfo> columns) {
    return new TableInfo()
        .catalogName(CATALOG_NAME)
        .schemaName(SCHEMA_NAME)
        .name("v1")
        .tableType(TableType.VIEW)
        .viewDefinition(PLAIN_VIEW_QUERY)
        .columns(columns);
  }

  /** Stubs {@code row} as UC row {@code v1} and returns the resolved V1 VIEW table. */
  private CatalogTable loadPlainViewCatalogTable(TableInfo row) throws Exception {
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.v1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(row);

    Table table = proxy.loadTable(Identifier.of(NAMESPACE, "v1"));
    assertThat(table).isInstanceOf(V1Table.class);
    return ((V1Table) table).v1Table();
  }
}
