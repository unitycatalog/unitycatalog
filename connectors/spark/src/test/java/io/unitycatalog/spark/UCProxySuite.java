package io.unitycatalog.spark;

import static io.unitycatalog.spark.UCProxyTestFixture.CATALOG_NAME;
import static io.unitycatalog.spark.UCProxyTestFixture.NAMESPACE;
import static io.unitycatalog.spark.UCProxyTestFixture.SCHEMA_NAME;
import static io.unitycatalog.spark.UCProxyTestFixture.routeToProxy;
import static io.unitycatalog.spark.UCProxyTestFixture.sessionWithCatalog;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.ListSchemasResponse;
import io.unitycatalog.client.model.ListTablesResponse;
import io.unitycatalog.client.model.SchemaInfo;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.UpdateTable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.SupportsNamespaces;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.V1Table;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.assertj.core.api.SoftAssertions;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import scala.Option;
import scala.jdk.javaapi.CollectionConverters;

/**
 * Version-agnostic unit tests for {@code UCProxy} (the table/namespace surface that exists on every
 * supported Spark version). Lives under {@code src/test/java/}, so it compiles and runs against
 * Spark 4.0, 4.1, and 4.2. It composes {@link UCProxyTestFixture} (rather than inheriting it) and
 * references no Spark-4.2-only type. The view-side tests live in {@code UCViewProxySuite} under
 * {@code src/test/scala-shims/spark-4.2-4.3/}; the pre-view-API (4.0/4.1) unsupported-path tests
 * live in {@code UCViewUnsupportedSuite} under {@code src/test/scala-shims/spark-4.0-4.1/}.
 *
 * <p>End-to-end integration tests that exercise pagination through UCSingleCatalog and a real UC
 * server are in {@link BaseTableReadWriteTest#testListTablesPagination} and {@link
 * SchemaOperationsTest#testListSchemasPagination}.
 */
public class UCProxySuite {

  private static final Map<String, String> PARQUET_AT_LOCATION =
      Map.of(TableCatalog.PROP_PROVIDER, "parquet", TableCatalog.PROP_LOCATION, "/tmp/uc-proxy/t1");

  private TablesApi mockTablesApi;
  private SchemasApi mockSchemasApi;
  private TableCatalog proxy;
  private SupportsNamespaces proxyNs;

  @BeforeEach
  public void setUp() throws Exception {
    UCProxyTestFixture fixture = new UCProxyTestFixture().build();
    mockTablesApi = fixture.mockTablesApi;
    mockSchemasApi = fixture.mockSchemasApi;
    proxy = fixture.proxy;
    proxyNs = fixture.proxyNs;
  }

  // -- listTables tests --

  @Test
  public void testListTablesSinglePage() throws Exception {
    ListTablesResponse response =
        new ListTablesResponse()
            .tables(List.of(new TableInfo().name("table1"), new TableInfo().name("table2")))
            .nextPageToken(null);
    when(mockTablesApi.listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(response);

    Identifier[] result = proxy.listTables(NAMESPACE);

    assertThat(result).hasSize(2);
    assertThat(result[0]).isEqualTo(Identifier.of(NAMESPACE, "table1"));
    assertThat(result[1]).isEqualTo(Identifier.of(NAMESPACE, "table2"));
  }

  @Test
  public void testListTablesMultiplePages() throws Exception {
    ListTablesResponse page1 =
        new ListTablesResponse()
            .tables(List.of(new TableInfo().name("table1"), new TableInfo().name("table2")))
            .nextPageToken("token1");
    ListTablesResponse page2 =
        new ListTablesResponse()
            .tables(List.of(new TableInfo().name("table3")))
            .nextPageToken(null);

    when(mockTablesApi.listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(page1);
    when(mockTablesApi.listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), eq("token1"), /* includeBrowse= */ eq(false)))
        .thenReturn(page2);

    Identifier[] result = proxy.listTables(NAMESPACE);

    assertThat(result).hasSize(3);
    assertThat(result[0]).isEqualTo(Identifier.of(NAMESPACE, "table1"));
    assertThat(result[1]).isEqualTo(Identifier.of(NAMESPACE, "table2"));
    assertThat(result[2]).isEqualTo(Identifier.of(NAMESPACE, "table3"));

    verify(mockTablesApi)
        .listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false));
    verify(mockTablesApi)
        .listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), eq("token1"), /* includeBrowse= */ eq(false));
  }

  @Test
  public void testListTablesEmptyResult() throws Exception {
    ListTablesResponse response =
        new ListTablesResponse().tables(Collections.emptyList()).nextPageToken(null);
    when(mockTablesApi.listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(response);

    Identifier[] result = proxy.listTables(NAMESPACE);

    assertThat(result).isEmpty();
  }

  @Test
  public void testListTablesEmptyStringPageTokenStopsPagination() throws Exception {
    ListTablesResponse response =
        new ListTablesResponse().tables(List.of(new TableInfo().name("table1"))).nextPageToken("");
    when(mockTablesApi.listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(response);

    Identifier[] result = proxy.listTables(NAMESPACE);

    assertThat(result).hasSize(1);
    assertThat(result[0]).isEqualTo(Identifier.of(NAMESPACE, "table1"));
  }

  @Test
  public void testListTablesFiltersMetricViews() throws Exception {
    ListTablesResponse response =
        new ListTablesResponse()
            .tables(
                List.of(
                    new TableInfo().name("table1").tableType(TableType.EXTERNAL),
                    new TableInfo().name("mv1").tableType(TableType.METRIC_VIEW)))
            .nextPageToken(null);
    when(mockTablesApi.listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(response);

    Identifier[] result = proxy.listTables(NAMESPACE);

    assertThat(result).containsExactly(Identifier.of(NAMESPACE, "table1"));
  }

  // -- loadTable (table surface) tests --

  @Test
  public void testLoadTableTriggersExactlyOneGetTableRpc() throws Exception {
    // Regression guard for the double-RPC bug fixed in
    // https://github.com/unitycatalog/unitycatalog/pull/1513 review feedback. Before the
    // flip, `UCSingleCatalog.loadTableOrView` would call `getUCTableLike` for view
    // classification, then re-fetch via `delegate.loadTable -> UCProxy.loadTableOrView ->
    // getUCTableLike`, producing two `tablesApi.getTable` RPCs per identifier resolution. After
    // the flip, `UCProxy.loadTable` is the single primitive and is called exactly once per
    // resolution.
    TableInfo ucTable =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("t1")
            .tableId("test-table-id")
            .tableType(TableType.EXTERNAL)
            .storageLocation("file:///tmp/t1")
            .dataSourceFormat(io.unitycatalog.client.model.DataSourceFormat.PARQUET)
            .columns(
                List.of(
                    new ColumnInfo()
                        .name("id")
                        .typeName(ColumnTypeName.INT)
                        .typeText("int")
                        .typeJson(
                            "{\"name\":\"id\",\"type\":\"integer\","
                                + "\"nullable\":true,\"metadata\":{}}")
                        .nullable(true)
                        .position(0)));
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.t1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucTable);

    // `loadTable` issues the single `getTable` RPC first (via `getUCTableLike`), then proceeds to
    // `loadV1Table`, which vends credentials through the mock `apiClient` and may throw. The
    // regression guard is purely about the RPC count, so swallow any downstream failure and
    // assert the count -- this keeps the test hermetic and identical across Spark versions.
    try {
      proxy.loadTable(Identifier.of(NAMESPACE, "t1"));
    } catch (RuntimeException credentialVendingFailure) {
      // Expected in the mock context: credential vending has no real UC endpoint.
    }
    verify(mockTablesApi, org.mockito.Mockito.times(1))
        .getTable(
            eq("test_catalog.test_schema.t1"), eq(true), eq(true), /* includeBrowse= */ eq(false));
  }

  /**
   * Spark asks the current catalog to load every relation before falling back to path-based
   * resolution, so a bare {@code parquet.`s3://.../file.parquet`} arrives at {@code loadTable} as
   * namespace {@code parquet} with the path as the table name. UC addresses a table by the dotted
   * string {@code catalog.schema.table} and would 400 if asked; {@code CatalogV2Util.loadTable}
   * only absorbs a not-found answer. A name UC cannot address can never denote a table UC holds, so
   * this returns {@link NoSuchTableException} without an RPC (servers disagree 400 vs 404 on the
   * same bad name).
   */
  @Test
  public void testLoadTableSkipsRpcForNameUcCannotAddress() throws Exception {
    String path = "s3://bucket/tenants/t1/tmp-ingest-4825.parquet";

    assertThatThrownBy(() -> proxy.loadTable(Identifier.of(new String[] {"parquet"}, path)))
        .isInstanceOf(NoSuchTableException.class);

    verify(mockTablesApi, org.mockito.Mockito.never())
        .getTable(
            org.mockito.ArgumentMatchers.anyString(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            /* includeBrowse= */ org.mockito.ArgumentMatchers.any());
  }

  /** Extensionless cloud paths also carry `/` and must skip the UC RPC. */
  @Test
  public void testLoadTableSkipsRpcForExtensionlessBarePath() throws Exception {
    String path = "s3://bucket/dir/part";

    assertThatThrownBy(() -> proxy.loadTable(Identifier.of(new String[] {"parquet"}, path)))
        .isInstanceOf(NoSuchTableException.class);

    verify(mockTablesApi, org.mockito.Mockito.never())
        .getTable(
            org.mockito.ArgumentMatchers.anyString(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            /* includeBrowse= */ org.mockito.ArgumentMatchers.any());
  }

  private Table loadPartitionedTable(DataSourceFormat format) throws Exception {
    TableInfo ucTable =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("t_parts")
            .tableId("table-id-t_parts")
            .tableType(TableType.EXTERNAL)
            .storageLocation("file:/tmp/uc/t_parts")
            .dataSourceFormat(format)
            .columns(
                List.of(
                    intColumn("a", 0, null),
                    intColumn("p", 1, null).partitionIndex(1).comment("p note"),
                    intColumn("b", 2, null),
                    intColumn(
                            "q",
                            3,
                            "{\"name\":\"q\",\"type\":\"integer\",\"nullable\":true,"
                                + "\"metadata\":{\"CURRENT_DEFAULT\":\"7\"}}")
                        .partitionIndex(0)));
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.t_parts"),
            eq(true),
            eq(true),
            /* includeBrowse= */ eq(false)))
        .thenReturn(ucTable);
    return proxy.loadTable(Identifier.of(NAMESPACE, "t_parts"));
  }

  private static String[] partitionColumnNames(Table table) {
    return Arrays.stream(table.partitioning())
        .map(transform -> transform.references()[0].fieldNames()[0])
        .toArray(String[]::new);
  }

  @ParameterizedTest
  @EnumSource(
      value = DataSourceFormat.class,
      names = {"PARQUET", "ORC", "JSON", "CSV", "AVRO", "TEXT"})
  public void testLoadFileSourceTablePutsPartitionColumnsLast(DataSourceFormat format)
      throws Exception {
    Table table = loadPartitionedTable(format);

    StructType schema = table.schema();
    assertThat(schema.fieldNames()).containsExactly("a", "b", "q", "p");
    assertThat(partitionColumnNames(table)).containsExactly("q", "p");
    assertThat(schema.apply("p").getComment().get()).isEqualTo("p note");
    assertThat(schema.apply("q").metadata().getString("CURRENT_DEFAULT")).isEqualTo("7");
  }

  @ParameterizedTest
  @EnumSource(
      value = DataSourceFormat.class,
      names = {"DELTA", "ICEBERG"})
  public void testLoadNonFileSourceTableKeepsUCColumnOrder(DataSourceFormat format)
      throws Exception {
    Table table = loadPartitionedTable(format);

    assertThat(table.schema().fieldNames()).containsExactly("a", "p", "b", "q");
    assertThat(partitionColumnNames(table)).containsExactly("q", "p");
  }

  // -- dropTable (table surface) tests --

  @Test
  public void testDropTableReturnsFalseForMetricViewAndDoesNotDelete() throws Exception {
    TableInfo ucMetricView =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("mv1")
            .tableType(TableType.METRIC_VIEW);
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.mv1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucMetricView);

    boolean dropped = proxy.dropTable(Identifier.of(NAMESPACE, "mv1"));

    assertThat(dropped).isFalse();
    // Crucial: deleteTable must not be called, otherwise DROP TABLE on a metric view would
    // silently delete it.
    verify(mockTablesApi, org.mockito.Mockito.never())
        .deleteTable(org.mockito.ArgumentMatchers.anyString());
  }

  // -- listNamespaces tests --

  @Test
  public void testListNamespacesSinglePage() throws Exception {
    ListSchemasResponse response =
        new ListSchemasResponse()
            .schemas(List.of(new SchemaInfo().name("schema1"), new SchemaInfo().name("schema2")))
            .nextPageToken(null);
    when(mockSchemasApi.listSchemas(
            eq(CATALOG_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(response);

    String[][] result = proxyNs.listNamespaces();

    assertThat(result).hasNumberOfRows(2);
    assertThat(result[0]).containsExactly("schema1");
    assertThat(result[1]).containsExactly("schema2");
  }

  @Test
  public void testListNamespacesMultiplePages() throws Exception {
    ListSchemasResponse page1 =
        new ListSchemasResponse()
            .schemas(List.of(new SchemaInfo().name("schema1"), new SchemaInfo().name("schema2")))
            .nextPageToken("token1");
    ListSchemasResponse page2 =
        new ListSchemasResponse()
            .schemas(List.of(new SchemaInfo().name("schema3")))
            .nextPageToken(null);

    when(mockSchemasApi.listSchemas(
            eq(CATALOG_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(page1);
    when(mockSchemasApi.listSchemas(
            eq(CATALOG_NAME), eq(0), eq("token1"), /* includeBrowse= */ eq(false)))
        .thenReturn(page2);

    String[][] result = proxyNs.listNamespaces();

    assertThat(result).hasNumberOfRows(3);
    assertThat(result[0]).containsExactly("schema1");
    assertThat(result[1]).containsExactly("schema2");
    assertThat(result[2]).containsExactly("schema3");

    verify(mockSchemasApi)
        .listSchemas(eq(CATALOG_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false));
    verify(mockSchemasApi)
        .listSchemas(eq(CATALOG_NAME), eq(0), eq("token1"), /* includeBrowse= */ eq(false));
  }

  @Test
  public void testListNamespacesEmptyStringPageTokenStopsPagination() throws Exception {
    ListSchemasResponse response =
        new ListSchemasResponse()
            .schemas(List.of(new SchemaInfo().name("schema1")))
            .nextPageToken("");
    when(mockSchemasApi.listSchemas(
            eq(CATALOG_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(response);

    String[][] result = proxyNs.listNamespaces();

    assertThat(result).hasNumberOfRows(1);
    assertThat(result[0]).containsExactly("schema1");
  }

  // -- toStructField: ColumnInfo.comment wins over a comment stored in type_json metadata --

  private static ColumnInfo columnWithStoredComment(String ucComment) {
    return new ColumnInfo()
        .name("c")
        .typeText("int")
        .nullable(true)
        .comment(ucComment)
        .typeJson(
            "{\"name\":\"c\",\"type\":\"integer\",\"nullable\":true,"
                + "\"metadata\":{\"comment\":\"stored\",\"k\":\"v\"}}");
  }

  @Test
  public void testToStructFieldPrefersColumnInfoComment() {
    StructField field = ((UCProxy) proxy).toStructField(columnWithStoredComment("uc"));
    assertThat(field.getComment().get()).isEqualTo("uc");
    assertThat(field.metadata().getString("k")).isEqualTo("v");
  }

  @Test
  public void testToStructFieldNullColumnInfoCommentDropsStoredComment() {
    StructField field = ((UCProxy) proxy).toStructField(columnWithStoredComment(null));
    assertThat(field.getComment().isEmpty()).isTrue();
    assertThat(field.metadata().getString("k")).isEqualTo("v");
  }

  private static boolean isSparkAtLeast(int major, int minor) {
    String[] parts = org.apache.spark.package$.MODULE$.SPARK_VERSION().split("\\.");
    int runMajor = Integer.parseInt(parts[0]);
    int runMinor = Integer.parseInt(parts[1]);
    return runMajor > major || (runMajor == major && runMinor >= minor);
  }

  /**
   * Delta's UC Delta API stores geo columns as geometry(OGC:CRS84), which Spark's DDL parser
   * rejects, so the column must be read from its type_json. Spark 4.0 has no geo types.
   */
  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "geometry(OGC:CRS84)|geometry(OGC:CRS84)|geometry(4326)",
        "geometry|geometry|geometry(4326)",
        "geometry(SRID:ANY)|geometry(SRID:ANY)|geometry(any)",
        "geography(OGC:CRS84, spherical)|geography(OGC:CRS84, spherical)|geography(4326)",
        "geography|geography|geography(4326)",
        "geometry(4326)|geometry(OGC:CRS84)|geometry(4326)",
        "geography(any)|geography(SRID:ANY, SPHERICAL)|geography(any)"
      })
  public void testToStructFieldReadsGeoTypeFromTypeJson(
      String typeText, String jsonType, String expectedCatalogString) {
    Assumptions.assumeTrue(isSparkAtLeast(4, 1), "Spark 4.0 has no geo types");
    ColumnInfo column =
        new ColumnInfo()
            .name("g")
            .typeText(typeText)
            .nullable(true)
            .typeJson(
                "{\"name\":\"g\",\"type\":\"" + jsonType + "\",\"nullable\":true,\"metadata\":{}}");

    StructField field = ((UCProxy) proxy).toStructField(column);

    assertThat(field.dataType().catalogString()).isEqualTo(expectedCatalogString);
  }

  @Test
  public void testToStructFieldReadsNestedGeoTypeFromTypeJson() {
    Assumptions.assumeTrue(isSparkAtLeast(4, 1), "Spark 4.0 has no geo types");
    ColumnInfo column =
        new ColumnInfo()
            .name("s")
            .typeText(
                "struct<g:geometry(OGC:CRS84),a:array<geography(OGC:CRS84, spherical)>,"
                    + "m:map<string,struct<label:string>>>")
            .nullable(true)
            .typeJson(
                "{\"name\":\"s\",\"type\":{\"type\":\"struct\",\"fields\":["
                    + "{\"name\":\"g\",\"type\":\"geometry(OGC:CRS84)\",\"nullable\":true,"
                    + "\"metadata\":{\"delta.columnMapping.id\":2,"
                    + "\"delta.columnMapping.physicalName\":\"col-g\","
                    + "\"comment\":\"nested note\"}},"
                    + "{\"name\":\"a\",\"type\":{\"type\":\"array\","
                    + "\"elementType\":\"geography(OGC:CRS84, spherical)\",\"containsNull\":true},"
                    + "\"nullable\":true,\"metadata\":{\"delta.columnMapping.id\":3}},"
                    + "{\"name\":\"m\",\"type\":{\"type\":\"map\",\"keyType\":\"string\","
                    + "\"valueType\":{\"type\":\"struct\",\"fields\":[{\"name\":\"label\","
                    + "\"type\":\"string\",\"nullable\":true,"
                    + "\"metadata\":{\"delta.columnMapping.id\":4,"
                    + "\"__COLLATIONS\":{\"label\":\"SPARK.UTF8_LCASE\"}}}]},"
                    + "\"valueContainsNull\":true},"
                    + "\"nullable\":true,\"metadata\":{\"delta.columnMapping.id\":5}}"
                    + "]},\"nullable\":true,\"metadata\":{\"delta.columnMapping.id\":1}}");

    StructField field = ((UCProxy) proxy).toStructField(column);

    assertThat(field.dataType().catalogString())
        .isEqualTo(
            "struct<g:geometry(4326),a:array<geography(4326)>,"
                + "m:map<string,struct<label:string collate UTF8_LCASE>>>");
    assertThat(field.metadata().contains("delta.columnMapping.id")).isFalse();
    StructType outer = (StructType) field.dataType();
    assertThat(outer.apply("g").metadata().contains("delta.columnMapping.id")).isFalse();
    assertThat(outer.apply("g").metadata().contains("delta.columnMapping.physicalName")).isFalse();
    assertThat(outer.apply("g").getComment().get()).isEqualTo("nested note");
    assertThat(outer.apply("a").metadata().contains("delta.columnMapping.id")).isFalse();
    assertThat(outer.apply("m").metadata().contains("delta.columnMapping.id")).isFalse();
    StructField labelField =
        ((StructType)
                ((org.apache.spark.sql.types.MapType) outer.apply("m").dataType()).valueType())
            .apply("label");
    assertThat(labelField.metadata().contains("delta.columnMapping.id")).isFalse();
  }

  @Test
  public void testToStructFieldPrefersDdlAndRethrowsDdlErrorWhenJsonFallbackFails() {
    ColumnInfo structNamedGeometry =
        new ColumnInfo()
            .name("s")
            .typeName(ColumnTypeName.STRUCT)
            .typeText("struct<geometry:int>")
            .typeJson("{not json")
            .nullable(true);
    assertThat(((UCProxy) proxy).toStructField(structNamedGeometry).dataType().catalogString())
        .isEqualTo("struct<geometry:int>");

    ColumnInfo badBoth =
        new ColumnInfo()
            .name("bad")
            .typeName(ColumnTypeName.GEOMETRY)
            .typeText("geometry(OGC:CRS84)")
            .typeJson("{not json")
            .nullable(true);
    assertThatThrownBy(() -> ((UCProxy) proxy).toStructField(badBoth))
        .isInstanceOf(org.apache.spark.sql.catalyst.parser.ParseException.class)
        .satisfies(
            e ->
                assertThat(e.getSuppressed())
                    .anyMatch(
                        s -> !(s instanceof org.apache.spark.sql.catalyst.parser.ParseException)));
  }

  /** The type name sent to UC for a Spark geo type, and that other types are unaffected. */
  @ParameterizedTest
  @CsvSource({
    "geometry(4326),GEOMETRY",
    "geometry(any),GEOMETRY",
    "geography(4326),GEOGRAPHY",
    "geography(any),GEOGRAPHY"
  })
  public void testConvertGeoDataTypeToTypeName(String ddl, ColumnTypeName expected) {
    Assumptions.assumeTrue(isSparkAtLeast(4, 1), "Spark 4.0 has no geo types");
    assertThat(
            ((UCProxy) proxy)
                .convertDataTypeToTypeName(org.apache.spark.sql.types.DataType.fromDDL(ddl)))
        .isEqualTo(expected);
  }

  private static ColumnInfo intColumn(String name, int position, String typeJson) {
    return new ColumnInfo()
        .name(name)
        .typeName(ColumnTypeName.INT)
        .typeText("int")
        .typeJson(typeJson)
        .nullable(true)
        .position(position);
  }

  @Test
  public void testLoadTableWithUnreadableTypeJsonKeepsOtherColumnsMetadata() throws Exception {
    TableInfo ucTable =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("t_bad_json")
            .tableId("table-id-t_bad_json")
            .tableType(TableType.EXTERNAL)
            .storageLocation("file:/tmp/uc/t_bad_json")
            .dataSourceFormat(DataSourceFormat.PARQUET)
            .columns(
                List.of(
                    intColumn("malformed", 0, "{not json"),
                    intColumn(
                        "unrepresentable",
                        1,
                        "{\"name\":\"unrepresentable\",\"type\":\"integer\",\"nullable\":true,"
                            + "\"metadata\":{\"mixed\":[1,\"a\"]}}"),
                    intColumn(
                        "defaulted",
                        2,
                        "{\"name\":\"defaulted\",\"type\":\"integer\",\"nullable\":true,"
                            + "\"metadata\":{\"CURRENT_DEFAULT\":\"42\","
                            + "\"EXISTS_DEFAULT\":\"42\"}}")));
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.t_bad_json"),
            eq(true),
            eq(true),
            /* includeBrowse= */ eq(false)))
        .thenReturn(ucTable);

    StructType schema = proxy.loadTable(Identifier.of(NAMESPACE, "t_bad_json")).schema();

    Metadata nullComment = new MetadataBuilder().putNull("comment").build();
    Metadata defaultMetadata =
        new MetadataBuilder()
            .withMetadata(nullComment)
            .putString("CURRENT_DEFAULT", "42")
            .putString("EXISTS_DEFAULT", "42")
            .build();
    assertThat(schema)
        .isEqualTo(
            new StructType()
                .add("malformed", DataTypes.IntegerType, true, nullComment)
                .add("unrepresentable", DataTypes.IntegerType, true, nullComment)
                .add("defaulted", DataTypes.IntegerType, true, defaultMetadata));
  }

  private CatalogTable loadCatalogTable(
      String name, DataSourceFormat format, Map<String, String> props) throws Exception {
    TableInfo ucTable =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name(name)
            .tableId("table-id-" + name)
            .tableType(TableType.EXTERNAL)
            .storageLocation("file:/tmp/uc/" + name)
            .dataSourceFormat(format)
            .comment("uc comment")
            .properties(props)
            .columns(
                List.of(
                    intColumn(
                        "i",
                        0,
                        "{\"name\":\"i\",\"type\":\"integer\","
                            + "\"nullable\":true,\"metadata\":{}}")));
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema." + name), eq(true), eq(true), eq(false)))
        .thenReturn(ucTable);
    return ((V1Table) proxy.loadTable(Identifier.of(NAMESPACE, name))).catalogTable();
  }

  @Test
  public void testLoadTableTurnsOptionPrefixedPropertiesIntoOptions() throws Exception {
    CatalogTable table =
        loadCatalogTable(
            "t_options", DataSourceFormat.CSV, Map.of("option.header", "true", "k", "v"));

    assertThat(CollectionConverters.asJava(table.storage().properties()))
        .containsExactlyInAnyOrderEntriesOf(Map.of("header", "true"));
    assertThat(CollectionConverters.asJava(table.properties()))
        .containsExactlyInAnyOrderEntriesOf(Map.of("k", "v"));
    assertThat(table.comment()).isEqualTo(Option.apply("uc comment"));
  }

  @Test
  public void testLoadTableDropsOnlyBareKeysThatDuplicateTheirOption() throws Exception {
    CatalogTable table =
        loadCatalogTable(
            "t_collision",
            DataSourceFormat.CSV,
            Map.of(
                "option.header", "true",
                "header", "true",
                "option.sep", "|",
                "sep", ",",
                "option.Mode", "FAILFAST",
                "mode", "FAILFAST"));

    assertThat(CollectionConverters.asJava(table.storage().properties()))
        .containsExactlyInAnyOrderEntriesOf(
            Map.of("header", "true", "sep", "|", "Mode", "FAILFAST"));
    assertThat(CollectionConverters.asJava(table.properties()))
        .containsExactlyInAnyOrderEntriesOf(Map.of("sep", ",", "mode", "FAILFAST"));
  }

  // -- create conflict tests --

  /**
   * UC REST rejects a taken table name with 400 TABLE_ALREADY_EXISTS, for example when another
   * writer creates the table after Spark's existence check, or when a view holds the name. CREATE
   * TABLE IF NOT EXISTS must then do nothing, and a plain CREATE TABLE must fail as already exists.
   */
  @Test
  public void testCreateTableOnTakenNameHonorsIfNotExists(@TempDir Path dir) throws Exception {
    when(mockTablesApi.getTable(anyString(), anyBoolean(), anyBoolean(), anyBoolean()))
        .thenThrow(new ApiException(404, "not found"));
    when(mockTablesApi.createTable(any()))
        .thenThrow(
            badRequest(
                "{\"error_code\":\"TABLE_ALREADY_EXISTS\",\"message\":\"Table already exists:"
                    + " test_catalog.test_schema.t1\"}"));
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      routeToProxy(spark, CATALOG_NAME, (UCProxy) proxy);
      String createSql =
          "CREATE TABLE %s test_catalog.test_schema.t1 (c STRING) USING PARQUET LOCATION '"
              + dir.toUri()
              + "'";

      spark.sql(String.format(createSql, "IF NOT EXISTS"));
      assertThatThrownBy(() -> spark.sql(String.format(createSql, "")))
          .isInstanceOf(TableAlreadyExistsException.class);
      verify(mockTablesApi, times(2)).createTable(any());
    } finally {
      spark.stop();
    }
  }

  @Test
  public void testCreateTableKeepsOtherBadRequestErrors() throws Exception {
    Identifier ident = Identifier.of(NAMESPACE, "t1");
    Column[] columns = {Column.create("c", DataTypes.StringType)};
    for (String body :
        Arrays.asList(
            null,
            "",
            "Bad Request",
            "{\"error_code\":\"INVALID_ARGUMENT\",\"message\":\"Invalid name:"
                + " TABLE_ALREADY_EXISTS\"}")) {
      ApiException error = badRequest(body);
      doThrow(error).when(mockTablesApi).createTable(any());

      assertThatThrownBy(
              () -> proxy.createTable(ident, columns, new Transform[0], PARQUET_AT_LOCATION))
          .isSameAs(error);
    }
  }

  @Test
  public void testCreateTableMapsConflictStatusToTableAlreadyExists() throws Exception {
    when(mockTablesApi.createTable(any())).thenThrow(new ApiException(409, "conflict"));

    assertThatThrownBy(
            () ->
                proxy.createTable(
                    Identifier.of(NAMESPACE, "t1"),
                    new Column[] {Column.create("c", DataTypes.StringType)},
                    new Transform[0],
                    PARQUET_AT_LOCATION))
        .isInstanceOf(TableAlreadyExistsException.class);
  }

  /**
   * A namespace without a schema must fail before any RPC, with an error that names the problem.
   */
  @Test
  public void testEmptyNamespaceIsRejectedBeforeAnyRpc() {
    String[] empty = new String[0];
    Identifier unqualified = Identifier.of(empty, "t1");
    Column[] columns = {Column.create("c", DataTypes.StringType)};
    List<ThrowingCallable> namespaceCalls =
        List.of(
            () -> proxy.listTables(empty),
            () -> proxyNs.loadNamespaceMetadata(empty),
            () -> proxyNs.createNamespace(empty, Map.of()),
            () -> proxyNs.dropNamespace(empty, false));

    for (ThrowingCallable call : namespaceCalls) {
      assertThatThrownBy(call)
          .isInstanceOf(ApiException.class)
          .hasMessage("Empty namespaces are not supported: name a schema, as in catalog.schema");
    }
    List<ThrowingCallable> identifierCalls =
        List.of(
            () -> proxy.createTable(unqualified, columns, new Transform[0], PARQUET_AT_LOCATION),
            () -> proxy.renameTable(unqualified, Identifier.of(empty, "t2")));
    for (ThrowingCallable call : identifierCalls) {
      assertThatThrownBy(call)
          .isInstanceOf(ApiException.class)
          .hasMessage(
              "Empty namespaces are not supported: name a schema for t1, as in catalog.schema.t1");
    }
    verifyNoInteractions(mockTablesApi, mockSchemasApi);
  }

  /**
   * A catalog or schema missing on the server, such as a dropped default, is reported as a missing
   * schema. Another 404, such as a missing staging table, stays an ApiException.
   */
  @ParameterizedTest
  @CsvSource({
    "SCHEMA_NOT_FOUND, true",
    "CATALOG_NOT_FOUND, true",
    "TABLE_NOT_FOUND, false",
    ", false"
  })
  public void testMissingSchemaIsReportedAsNoSuchNamespace(
      String errorCode, boolean namespaceMissing) throws Exception {
    ApiException notFound = notFound(errorCode);
    when(mockTablesApi.listTables(eq(CATALOG_NAME), eq("default"), anyInt(), any(), anyBoolean()))
        .thenThrow(notFound);
    when(mockTablesApi.createTable(any())).thenThrow(notFound);
    Identifier ident = Identifier.of(new String[] {"default"}, "t1");
    Column[] columns = {Column.create("c", DataTypes.StringType)};
    List<ThrowingCallable> calls =
        List.of(
            () -> proxy.listTables(new String[] {"default"}),
            () -> proxy.createTable(ident, columns, new Transform[0], PARQUET_AT_LOCATION));

    for (ThrowingCallable call : calls) {
      if (namespaceMissing) {
        assertThatThrownBy(call)
            .isInstanceOf(NoSuchNamespaceException.class)
            .hasMessageContaining("`" + CATALOG_NAME + "`.`default`");
      } else {
        assertThatThrownBy(call).isSameAs(notFound);
      }
    }
  }

  static ApiException notFound(String errorCode) {
    String body =
        errorCode == null
            ? null
            : "{\"error_code\":\"" + errorCode + "\",\"message\":\"Not found\"}";
    return new ApiException(404, "Not Found", null, body);
  }

  private static ApiException badRequest(String body) {
    return new ApiException(400, "Bad Request", null, body);
  }

  // -- relation cache tests --

  /**
   * Spark caches the relation it resolves for a non-Delta table under the table's name, so DROP,
   * CREATE, REFRESH TABLE, and RENAME must clear that entry, or the session keeps reading the files
   * at the table's previous location. Each catalog reuses one Spark session across the exact-case,
   * rename, and lowercasing-server scenarios. UC is faked by a map that the test edits directly to
   * stand for another client.
   */
  @ParameterizedTest
  @ValueSource(strings = {"spark_catalog", CATALOG_NAME, "Mixed_Catalog"})
  public void testReadFollowsTableRecreatedAtAnotherLocation(String catalogName, @TempDir Path dir)
      throws Exception {
    SparkSession spark = sessionWithCatalog(catalogName);
    try {
      String location0 = writeId(spark, dir, 0);
      String location1 = writeId(spark, dir, 1);
      String location2 = writeId(spark, dir, 2);
      String location3 = writeId(spark, dir, 3);

      UCProxyTestFixture exactFixture = new UCProxyTestFixture().build(catalogName);
      Map<String, TableInfo> exactTables = new HashMap<>();
      fakeTableStore(exactFixture.mockTablesApi, exactTables);
      routeToProxy(spark, catalogName, (UCProxy) exactFixture.proxy);
      // MixedCase_T checks the cache entry is found under UC's spelling, not a lowercased one.
      for (String table : List.of("t", "MixedCase_T")) {
        assertReadFollowsRecreatedTable(
            spark, exactTables, catalogName, table, location0, location1, location2, location3);
      }
      assertReadFollowsRenamedTable(
          spark, exactFixture.proxy, exactTables, catalogName, location0, location1);

      UCProxyTestFixture lowerFixture = new UCProxyTestFixture().build(catalogName);
      Map<String, TableInfo> lowerTables = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
      fakeTableStore(
          lowerFixture.mockTablesApi, lowerTables, name -> name.toLowerCase(Locale.ROOT));
      routeToProxy(spark, catalogName, (UCProxy) lowerFixture.proxy);
      assertReadFollowsRecreatedWhenServerLowercasesNames(
          spark, lowerTables, catalogName, location0, location1);
    } finally {
      spark.stop();
    }
  }

  private static void assertReadFollowsRecreatedTable(
      SparkSession spark,
      Map<String, TableInfo> tables,
      String catalogName,
      String table,
      String location0,
      String location1,
      String location2,
      String location3) {
    String tableName = String.join(".", catalogName, SCHEMA_NAME, table);
    String createSql = "CREATE TABLE " + tableName + " (id INT) USING PARQUET LOCATION '%s'";

    spark.sql(String.format(createSql, location0));
    assertThat(readId(spark, tableName)).isEqualTo(0);

    spark.sql("DROP TABLE " + tableName);
    tables.put(tableName, parquetTable(catalogName, SCHEMA_NAME, table, location1));
    assertThat(readId(spark, tableName)).isEqualTo(1);

    tables.remove(tableName);
    spark.sql(String.format(createSql, location2));
    assertThat(readId(spark, tableName)).isEqualTo(2);

    tables.put(tableName, parquetTable(catalogName, SCHEMA_NAME, table, location3));
    spark.sql("REFRESH TABLE " + tableName);
    assertThat(readId(spark, tableName)).isEqualTo(3);
  }

  /**
   * A server that stores names in lower case, whatever the case they were written in, makes Spark
   * cache the relation under the lowercased name, so DROP, CREATE and REFRESH TABLE must clear that
   * entry when the statement spells the name differently.
   */
  private static void assertReadFollowsRecreatedWhenServerLowercasesNames(
      SparkSession spark,
      Map<String, TableInfo> tables,
      String catalogName,
      String location0,
      String location1) {
    String prefix = catalogName + ".Mixed_Schema.";
    String createSql = "CREATE TABLE " + prefix + "%s (id INT) USING PARQUET LOCATION '%s'";
    List<String> names =
        List.of("Dropped", "Created", "Refreshed", "Refreshed_Other_Case", "Renamed_Target");
    for (String name : names) {
      spark.sql(String.format(createSql, name, location0));
      assertThat(readId(spark, prefix + name)).isEqualTo(0);
    }

    spark.sql("DROP TABLE " + prefix + "Dropped");
    tables.remove(prefix + "Created");
    tables.remove(prefix + "Renamed_Target");
    // Another client recreates `dropped`, moves both `refreshed` tables, and stages a rename
    // source. `created` stays absent, so this session creates it.
    for (String name : List.of("dropped", "refreshed", "refreshed_other_case", "staging")) {
      tables.put(
          prefix + name,
          parquetTable(catalogName.toLowerCase(Locale.ROOT), "mixed_schema", name, location1));
    }
    spark.sql(String.format(createSql, "Created", location1));
    spark.sql("REFRESH TABLE " + prefix + "Refreshed");
    spark.sql("REFRESH TABLE " + prefix + "REFRESHED_OTHER_CASE");
    spark.sql("ALTER TABLE " + prefix + "Staging RENAME TO Mixed_Schema.Renamed_Target");

    SoftAssertions softly = new SoftAssertions();
    for (String name : names) {
      softly.assertThat(readId(spark, prefix + name)).as(name).isEqualTo(1);
    }
    softly.assertAll();
  }

  /**
   * A rename puts another table behind the target name, which this session may have read before
   * another client dropped it. Calling the catalog directly covers the source name too, since ALTER
   * TABLE RENAME itself invalidates only the source.
   */
  private static void assertReadFollowsRenamedTable(
      SparkSession spark,
      TableCatalog proxy,
      Map<String, TableInfo> tables,
      String catalogName,
      String location0,
      String location1)
      throws Exception {
    String prefix = catalogName + "." + SCHEMA_NAME + ".";
    String rename = "ALTER TABLE " + prefix + "staging RENAME TO ";
    Map<String, Runnable> renames = new LinkedHashMap<>();
    // Spark fills in the schema of a bare SQL target, so call the proxy directly.
    renames.put(
        "live_1",
        () ->
            ((UCProxy) proxy)
                .renameTable(
                    Identifier.of(NAMESPACE, "staging"), Identifier.of(new String[0], "live_1")));
    renames.put("live_2", () -> spark.sql(rename + SCHEMA_NAME + ".live_2"));
    renames.put("live_3", () -> spark.sql(rename + prefix + "live_3"));
    List<String> readNames =
        Stream.concat(renames.keySet().stream(), Stream.of("source")).collect(Collectors.toList());
    for (String name : readNames) {
      tables.put(prefix + name, parquetTable(catalogName, SCHEMA_NAME, name, location0));
      assertThat(readId(spark, prefix + name)).isEqualTo(0);
    }

    for (Map.Entry<String, Runnable> target : renames.entrySet()) {
      tables.put(prefix + "staging", parquetTable(catalogName, SCHEMA_NAME, "staging", location1));
      tables.remove(prefix + target.getKey());
      target.getValue().run();
    }
    proxy.renameTable(Identifier.of(NAMESPACE, "source"), Identifier.of(NAMESPACE, "target"));
    tables.put(prefix + "source", parquetTable(catalogName, SCHEMA_NAME, "source", location1));

    SoftAssertions softly = new SoftAssertions();
    for (String name : readNames) {
      softly.assertThat(readId(spark, prefix + name)).as(name).isEqualTo(1);
    }
    softly.assertAll();
  }

  /**
   * Spark hands each {@code OPTIONS} entry to the catalog as {@code option.<key>}, so the CSV
   * {@code comment} option must reach the reader even though {@code comment} is also the reserved
   * table comment key. All three tables read the same file. Only the second one has a table
   * comment, set by {@code COMMENT}. The third sets {@code COMMENT} to the same value as the
   * option, which Spark passes exactly like the option alone, so it gets no table comment either.
   * The same session then checks CHAR and VARCHAR columns in each file format, partitioned and not,
   * with {@link #assertCharAndVarcharColumnsWork}, and partitioned tables again with Spark set to
   * keep the CHAR and VARCHAR types.
   */
  @Test
  public void testFileSourceTableOptionsAndCharColumns(@TempDir Path dir) throws Exception {
    Files.writeString(dir.resolve("data.csv"), "# exported by tool\nx,1\ny,2\n");
    fakeTableStore(mockTablesApi, new HashMap<>());
    String optionOnly = String.join(".", CATALOG_NAME, SCHEMA_NAME, "option_only");
    String withComment = String.join(".", CATALOG_NAME, SCHEMA_NAME, "with_comment");
    String withEqualComment = String.join(".", CATALOG_NAME, SCHEMA_NAME, "with_equal_comment");
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      routeToProxy(spark, CATALOG_NAME, (UCProxy) proxy);
      spark.sql(
          String.format(
              "CREATE TABLE %s (s STRING, i INT) USING CSV OPTIONS (comment '#') LOCATION '%s'",
              optionOnly, dir.toUri()));
      spark.sql(
          String.format(
              "CREATE TABLE %s (s STRING, i INT) USING CSV COMMENT 'Exported rows'"
                  + " OPTIONS (comment '#') LOCATION '%s'",
              withComment, dir.toUri()));
      spark.sql(
          String.format(
              "CREATE TABLE %s (s STRING, i INT) USING CSV COMMENT '#'"
                  + " OPTIONS (comment '#') LOCATION '%s'",
              withEqualComment, dir.toUri()));

      for (String tableName : List.of(optionOnly, withComment, withEqualComment)) {
        assertThat(spark.sql("SELECT s, i FROM " + tableName + " ORDER BY s").collectAsList())
            .containsExactly(RowFactory.create("x", 1), RowFactory.create("y", 2));
      }
      assertThat(spark.catalog().getTable(optionOnly).description()).isNull();
      assertThat(spark.catalog().getTable(withComment).description()).isEqualTo("Exported rows");
      assertThat(spark.catalog().getTable(withEqualComment).description()).isNull();

      for (String format : List.of("csv", "json", "orc", "parquet")) {
        assertCharAndVarcharColumnsWork(spark, format, /* isPartitioned= */ false, dir);
        assertCharAndVarcharColumnsWork(spark, format, /* isPartitioned= */ true, dir);
      }
      spark.conf().set("spark.sql.preserveCharVarcharTypeInfo", "true");
      for (String format : List.of("csv", "json", "orc", "parquet")) {
        assertCharAndVarcharPartitionsWorkWithTypesPreserved(spark, format, dir);
      }
    } finally {
      spark.stop();
    }
  }

  /**
   * With {@code spark.sql.preserveCharVarcharTypeInfo} on, a file-source table partitioned by a
   * VARCHAR and a CHAR column can be written and read, filtered by the VARCHAR column, and still
   * rejects values that are too long.
   */
  private static void assertCharAndVarcharPartitionsWorkWithTypesPreserved(
      SparkSession spark, String format, Path dir) {
    String name = "chars_" + format + "_types_preserved";
    String table = String.join(".", CATALOG_NAME, SCHEMA_NAME, name);
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, v VARCHAR(3), c CHAR(5)) USING %s PARTITIONED BY (v, c)"
                + " LOCATION '%s'",
            table, format, dir.resolve(name).toUri()));
    spark.sql("INSERT INTO " + table + " VALUES (1, 'xyz', 'ab'), (2, 'uvw', 'zz')");

    assertThat(spark.sql("SELECT * FROM " + table).collectAsList())
        .containsExactlyInAnyOrder(
            RowFactory.create(1, "xyz", "ab   "), RowFactory.create(2, "uvw", "zz   "));
    assertThat(spark.sql("SELECT id FROM " + table + " WHERE v = 'uvw'").collectAsList())
        .containsExactly(RowFactory.create(2));
    assertThatThrownBy(() -> spark.sql("INSERT INTO " + table + " VALUES (3, 'long', 'ab')"))
        .hasStackTraceContaining("char/varchar type length limitation");
  }

  /**
   * CHAR and VARCHAR columns of a file-source table, partitioned by both columns or not, can be
   * written, read and filtered, with CHAR padded to its length, and DESCRIBE shows the declared
   * types.
   */
  private static void assertCharAndVarcharColumnsWork(
      SparkSession spark, String format, boolean isPartitioned, Path dir) {
    String name = "chars_" + format + (isPartitioned ? "_partitioned" : "");
    String table = String.join(".", CATALOG_NAME, SCHEMA_NAME, name);
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, v VARCHAR(3), c CHAR(5)) USING %s %s LOCATION '%s'",
            table,
            format,
            isPartitioned ? "PARTITIONED BY (v, c)" : "",
            dir.resolve(name).toUri()));
    spark.sql("INSERT INTO " + table + " VALUES (1, 'xyz', 'ab'), (2, 'uvw', 'zz')");

    assertThat(spark.sql("SELECT * FROM " + table).collectAsList())
        .containsExactlyInAnyOrder(
            RowFactory.create(1, "xyz", "ab   "), RowFactory.create(2, "uvw", "zz   "));
    assertThat(spark.sql("SELECT id FROM " + table + " WHERE c = 'ab'").collectAsList())
        .containsExactly(RowFactory.create(1));
    assertThat(spark.sql("SELECT id FROM " + table + " WHERE v = 'uvw'").collectAsList())
        .containsExactly(RowFactory.create(2));
    assertThat(spark.sql("SELECT id FROM " + table + " WHERE c = 'qq'").collectAsList()).isEmpty();
    assertThatThrownBy(() -> spark.sql("INSERT INTO " + table + " VALUES (3, 'long', 'ab')"))
        .hasStackTraceContaining("char/varchar type length limitation");
    assertThat(
            spark
                .sql("DESCRIBE TABLE " + table)
                .select("data_type")
                .as(Encoders.STRING())
                .limit(3)
                .collectAsList())
        .containsExactly("int", "varchar(3)", "char(5)");
  }

  /**
   * Only Delta computes generated and identity columns, so creating a table of another format with
   * one fails, instead of making a table that never computes it.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "a INT, b INT GENERATED ALWAYS AS (a + 1)",
        "a INT, b BIGINT GENERATED ALWAYS AS IDENTITY"
      })
  public void testCreateNonDeltaTableRejectsGeneratedColumns(String columns, @TempDir Path dir)
      throws Exception {
    Map<String, TableInfo> tables = new HashMap<>();
    fakeTableStore(mockTablesApi, tables);
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      routeToProxy(spark, CATALOG_NAME, (UCProxy) proxy);
      assertThatThrownBy(
              () ->
                  spark.sql(
                      String.format(
                          "CREATE TABLE test_catalog.test_schema.t (%s) USING PARQUET"
                              + " LOCATION '%s'",
                          columns, dir.toUri())))
          .isInstanceOf(ApiException.class)
          .hasMessageContaining("only supported for Delta tables")
          .hasMessageEndingWith(": b");
      assertThat(tables).isEmpty();
    } finally {
      spark.stop();
    }
  }

  // -- unqualified names --

  /**
   * With a UC catalog as the current catalog, chosen at startup or by SET CATALOG, a name without a
   * schema resolves against schema default, as in Spark's session catalog. USE still picks another
   * schema. A name with a catalog but no schema still resolves to no table.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testUnqualifiedNamesUseDefaultSchema(boolean defaultCatalogConf, @TempDir Path dir)
      throws Exception {
    Map<String, TableInfo> tables = new HashMap<>();
    fakeTableStore(mockTablesApi, tables);
    when(mockTablesApi.listTables(eq(CATALOG_NAME), anyString(), anyInt(), any(), anyBoolean()))
        .thenAnswer(
            invocation -> {
              String prefix = CATALOG_NAME + "." + invocation.getArgument(1) + ".";
              return new ListTablesResponse()
                  .tables(
                      tables.entrySet().stream()
                          .filter(entry -> entry.getKey().startsWith(prefix))
                          .map(Map.Entry::getValue)
                          .collect(Collectors.toList()));
            });
    when(mockSchemasApi.getSchema(CATALOG_NAME + ".other", false))
        .thenReturn(new SchemaInfo().catalogName(CATALOG_NAME).name("other").properties(Map.of()));
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      routeToProxy(spark, CATALOG_NAME, (UCProxy) proxy);
      String createSql = "CREATE TABLE t (id INT) USING PARQUET LOCATION '%s'";
      String location0 = writeId(spark, dir, 0);
      String location1 = writeId(spark, dir, 1);
      if (defaultCatalogConf) {
        spark.conf().set("spark.sql.defaultCatalog", CATALOG_NAME);
      } else {
        spark.sql("SET CATALOG " + CATALOG_NAME);
      }

      assertThat(spark.sql("SELECT current_schema()").head().getString(0)).isEqualTo("default");
      spark.sql(String.format(createSql, location0));
      assertThat(tables).containsOnlyKeys(CATALOG_NAME + ".default.t");
      assertThat(readId(spark, "t")).isEqualTo(0);
      assertThat(spark.sql("SHOW TABLES").select("tableName").as(Encoders.STRING()).collectAsList())
          .containsExactly("t");
      assertThat(
              spark
                  .catalog()
                  .listTables(CATALOG_NAME + ".default")
                  .select("name")
                  .as(Encoders.STRING())
                  .collectAsList())
          .containsExactly("t");

      String noSchema = CATALOG_NAME + ".t";
      spark.sql("DROP TABLE IF EXISTS " + noSchema);
      assertTableOrViewNotFound(() -> spark.sql("DROP TABLE " + noSchema));
      assertTableOrViewNotFound(() -> spark.sql("SELECT * FROM " + noSchema));
      assertThatThrownBy(
              () ->
                  spark.sql(
                      "CREATE TABLE IF NOT EXISTS "
                          + noSchema
                          + String.format(" (id INT) USING PARQUET LOCATION '%s'", location1)))
          .isInstanceOf(ApiException.class)
          .hasMessage(
              "Empty namespaces are not supported: name a schema for t, as in catalog.schema.t");
      assertThat(tables).containsOnlyKeys(CATALOG_NAME + ".default.t");

      spark.sql("USE other");
      spark.sql(String.format(createSql, location1));
      assertThat(tables).containsOnlyKeys(CATALOG_NAME + ".default.t", CATALOG_NAME + ".other.t");
      assertThat(readId(spark, "t")).isEqualTo(1);

      spark.sql("DROP TABLE t");
      spark.sql("DROP TABLE IF EXISTS t");
      assertThat(tables).containsOnlyKeys(CATALOG_NAME + ".default.t");
    } finally {
      spark.stop();
    }
  }

  /**
   * Spark passes {@code OPTIONS (comment '#')} to the catalog both as {@code option.comment} and as
   * the bare table comment key. A non-Delta table does not take that copy as its comment, while a
   * Delta table, external or managed, keeps the comment it was given. Every table keeps the option.
   */
  @ParameterizedTest
  @CsvSource({"csv,false,", "delta,false,#", "delta,true,#"})
  public void testCreateTableCommentEqualToCommentOption(
      String provider, boolean managed, String expectedComment) throws Exception {
    Map<String, TableInfo> tables = new HashMap<>();
    fakeTableStore(mockTablesApi, tables);
    String name = "t_" + provider + "_" + managed;
    Map<String, String> properties = new HashMap<>();
    properties.put("provider", provider);
    properties.put("location", "file:/tmp/uc/" + name);
    properties.put("comment", "#");
    properties.put("option.comment", "#");
    if (managed) {
      properties.put(TableCatalog.PROP_IS_MANAGED_LOCATION, "true");
    }

    proxy.createTable(
        Identifier.of(NAMESPACE, name),
        new StructType().add("i", DataTypes.IntegerType),
        new Transform[0],
        properties);

    TableInfo stored = tables.get("test_catalog.test_schema." + name);
    assertThat(stored.getTableType()).isEqualTo(managed ? TableType.MANAGED : TableType.EXTERNAL);
    assertThat(stored.getComment()).isEqualTo(expectedComment);
    assertThat(stored.getProperties())
        .containsEntry("option.comment", "#")
        .doesNotContainKey("comment");
  }

  /** With the Delta API on, a name without a schema must not reach Delta's own UC client either. */
  @Test
  public void testNameWithoutASchemaWithTheDeltaApiEnabled(@TempDir Path dir) {
    SparkSession spark = sessionWithCatalog(CATALOG_NAME, /* deltaApiEnabled= */ true);
    try {
      routeToProxy(spark, CATALOG_NAME, (UCProxy) proxy);
      String noSchema = CATALOG_NAME + ".t";
      spark.sql("DROP TABLE IF EXISTS " + noSchema);
      assertThatThrownBy(
              () ->
                  spark.sql(
                      "CREATE TABLE IF NOT EXISTS "
                          + noSchema
                          + String.format(" (id INT) USING PARQUET LOCATION '%s'", dir.toUri())))
          .isInstanceOf(ApiException.class)
          .hasMessage(
              "Empty namespaces are not supported: name a schema for t, as in catalog.schema.t");
    } finally {
      spark.stop();
    }
  }

  private static void assertTableOrViewNotFound(ThrowingCallable sql) {
    assertThatThrownBy(sql)
        .isInstanceOfSatisfying(
            AnalysisException.class,
            e -> assertThat(e.getCondition()).isEqualTo("TABLE_OR_VIEW_NOT_FOUND"));
  }

  private static void fakeTableStore(TablesApi tablesApi, Map<String, TableInfo> tables)
      throws ApiException {
    fakeTableStore(tablesApi, tables, UnaryOperator.identity());
  }

  /** Fakes UC's table API over {@code tables}, storing each name as {@code storedName} maps it. */
  private static void fakeTableStore(
      TablesApi tablesApi, Map<String, TableInfo> tables, UnaryOperator<String> storedName)
      throws ApiException {
    when(tablesApi.getTable(anyString(), anyBoolean(), anyBoolean(), anyBoolean()))
        .thenAnswer(
            invocation -> {
              TableInfo table = tables.get(invocation.<String>getArgument(0));
              if (table == null) {
                throw new ApiException(404, "not found");
              }
              return table;
            });
    when(tablesApi.createTable(any()))
        .thenAnswer(
            invocation -> {
              CreateTable create = invocation.getArgument(0);
              TableInfo table =
                  new TableInfo()
                      .catalogName(storedName.apply(create.getCatalogName()))
                      .schemaName(storedName.apply(create.getSchemaName()))
                      .name(storedName.apply(create.getName()))
                      .tableId("table-id-" + create.getName())
                      .tableType(create.getTableType())
                      .dataSourceFormat(create.getDataSourceFormat())
                      .storageLocation(create.getStorageLocation())
                      .comment(create.getComment())
                      .properties(create.getProperties())
                      .columns(create.getColumns());
              tables.put(
                  String.join(
                      ".", create.getCatalogName(), create.getSchemaName(), create.getName()),
                  table);
              return table;
            });
    when(tablesApi.deleteTable(anyString()))
        .thenAnswer(invocation -> tables.remove(invocation.<String>getArgument(0)));
    when(tablesApi.updateTable(anyString(), any()))
        .thenAnswer(
            invocation -> {
              TableInfo table = tables.remove(invocation.<String>getArgument(0));
              if (table == null) {
                throw new ApiException(404, "Table not found");
              }
              UpdateTable update = invocation.getArgument(1);
              table.setName(storedName.apply(update.getNewName()));
              tables.put(
                  String.join(".", table.getCatalogName(), table.getSchemaName(), table.getName()),
                  table);
              return table;
            });
  }

  private static TableInfo parquetTable(
      String catalogName, String schemaName, String table, String location) {
    return new TableInfo()
        .catalogName(catalogName)
        .schemaName(schemaName)
        .name(table)
        .tableId("table-id-" + table)
        .tableType(TableType.EXTERNAL)
        .dataSourceFormat(DataSourceFormat.PARQUET)
        .storageLocation(location)
        .columns(List.of(intColumn("id", 0, null)));
  }

  /** Writes a Parquet file holding only {@code id} to a new directory and returns its URI. */
  private static String writeId(SparkSession spark, Path dir, int id) {
    String location = dir.resolve("id" + id).toUri().toString();
    spark.sql("SELECT " + id + " AS id").write().parquet(location);
    return location;
  }

  // -- renameTable tests --

  private static final Identifier RENAME_SOURCE = Identifier.of(NAMESPACE, "src");

  // Each namespace is wrapped in Arguments: a bare String[] would be spread into one argument per
  // element.
  static Stream<Arguments> sameSchemaRenameTargetNamespaces() {
    return Stream.of(
            new String[0], new String[] {SCHEMA_NAME}, new String[] {CATALOG_NAME, SCHEMA_NAME})
        .map(ns -> Arguments.of((Object) ns));
  }

  @ParameterizedTest
  @MethodSource("sameSchemaRenameTargetNamespaces")
  public void testRenameTableUpdatesNameInSameSchema(String[] namespace) throws Exception {
    proxy.renameTable(RENAME_SOURCE, Identifier.of(namespace, "dst"));
    verify(mockTablesApi)
        .updateTable("test_catalog.test_schema.src", new UpdateTable().newName("dst"));
  }

  static Stream<Arguments> otherSchemaRenameTargetNamespaces() {
    return Stream.of(
            new String[] {"other_schema"},
            new String[] {"other_catalog", SCHEMA_NAME},
            new String[] {CATALOG_NAME, "other_schema"},
            new String[] {CATALOG_NAME, SCHEMA_NAME, "x"})
        .map(ns -> Arguments.of((Object) ns));
  }

  @ParameterizedTest
  @MethodSource("otherSchemaRenameTargetNamespaces")
  public void testRenameTableRejectsTargetInOtherCatalogOrSchema(String[] namespace) {
    assertThatThrownBy(() -> proxy.renameTable(RENAME_SOURCE, Identifier.of(namespace, "dst")))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("another catalog or schema");
    verifyNoInteractions(mockTablesApi);
  }

  @Test
  public void testRenameTableRejectsPathStyleSourceWithoutRpc() {
    Identifier pathSource = Identifier.of(NAMESPACE, "/tmp/foo");
    assertThatThrownBy(() -> proxy.renameTable(pathSource, Identifier.of(NAMESPACE, "dst")))
        .isInstanceOf(NoSuchTableException.class);
    verifyNoInteractions(mockTablesApi);
  }

  // The message must name the table the error is about and not the other one. Spark versions differ
  // in whether they quote the names, so match the bare names.
  static Stream<Arguments> mappedRenameErrors() {
    return Stream.of(
        Arguments.of(notFound("TABLE_NOT_FOUND"), NoSuchTableException.class, "src", "dst"),
        Arguments.of(
            badRequest("{\"error_code\":\"TABLE_ALREADY_EXISTS\",\"message\":\"m\"}"),
            TableAlreadyExistsException.class,
            "dst",
            "src"),
        // A server from before `updateTable` supported `new_name`.
        Arguments.of(
            new ApiException(501, "Not Implemented"),
            UnsupportedOperationException.class,
            "not supported by this Unity Catalog server",
            "src"));
  }

  @ParameterizedTest
  @MethodSource("mappedRenameErrors")
  public void testRenameTableMapsServerErrors(
      ApiException serverError,
      Class<? extends Throwable> expectedType,
      String expectedMessage,
      String unexpectedMessage)
      throws Exception {
    when(mockTablesApi.updateTable(any(), any())).thenThrow(serverError);
    assertThatThrownBy(() -> proxy.renameTable(RENAME_SOURCE, Identifier.of(NAMESPACE, "dst")))
        .isInstanceOf(expectedType)
        .hasMessageContaining(expectedMessage)
        .hasMessageNotContaining(unexpectedMessage)
        // The server's error is kept, as the cause or, where Spark takes none, as suppressed.
        .satisfiesAnyOf(
            t -> assertThat(t.getCause()).isSameAs(serverError),
            t -> assertThat(t.getSuppressed()).containsExactly(serverError));
  }

  @Test
  public void testRenameTablePassesThroughOtherServerErrors() throws Exception {
    ApiException denied = new ApiException(403, "Forbidden");
    when(mockTablesApi.updateTable(any(), any())).thenThrow(denied);
    assertThatThrownBy(() -> proxy.renameTable(RENAME_SOURCE, Identifier.of(NAMESPACE, "dst")))
        .isSameAs(denied);
  }

  private static int readId(SparkSession spark, String tableName) {
    return spark.sql("SELECT id FROM " + tableName).head().getInt(0);
  }
}
