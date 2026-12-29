package io.unitycatalog.spark;

import static io.unitycatalog.spark.UCProxyTestFixture.CATALOG_NAME;
import static io.unitycatalog.spark.UCProxyTestFixture.NAMESPACE;
import static io.unitycatalog.spark.UCProxyTestFixture.SCHEMA_NAME;
import static io.unitycatalog.spark.UCProxyTestFixture.catalogWithDelegate;
import static io.unitycatalog.spark.UCProxyTestFixture.routeToProxy;
import static io.unitycatalog.spark.UCProxyTestFixture.sessionWithCatalog;
import static io.unitycatalog.spark.UCProxyTestFixture.setCatalogField;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.Dependency;
import io.unitycatalog.client.model.DependencyList;
import io.unitycatalog.client.model.ListTablesResponse;
import io.unitycatalog.client.model.SchemaInfo;
import io.unitycatalog.client.model.TableDependency;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.UpdateTable;
import io.unitycatalog.spark.utils.OptionsUtil;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.NoSuchViewException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.catalyst.analysis.ViewAlreadyExistsException;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Relation;
import org.apache.spark.sql.connector.catalog.RelationCatalog;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableSummary;
import org.apache.spark.sql.connector.catalog.View;
import org.apache.spark.sql.connector.catalog.ViewCatalog;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

/**
 * Spark-4.2-only view-side unit tests for {@code UCProxy}. Composes the shared {@link
 * UCProxyTestFixture} (which builds the mock-backed proxy) and adds the {@code RelationCatalog} /
 * {@code ViewCatalog} casts plus the view CRUD / metric-view tests.
 *
 * <p>This file lives under {@code src/test/scala-shims/spark-4.2-4.3/}, so the cross-Spark build
 * only compiles and runs it for the Spark 4.2 and 4.3 builds, where {@code UCProxy} actually mixes
 * in the V2 view catalog surface ({@code Relation}, {@code View}, {@code RelationCatalog}, {@code
 * ViewCatalog}, the V2 {@code TableInfo}). The version-agnostic table/namespace tests live in
 * {@code UCProxySuite} under {@code src/test/java/} and run on all Spark versions.
 *
 * <p>The Spark V2 {@code Dependency} / {@code DependencyList} / {@code TableDependency} / {@code
 * TableInfo} types are used fully-qualified to disambiguate from the UC-client homonyms imported
 * above.
 */
public class UCViewProxySuite {

  private UCProxyTestFixture fixture;
  private TablesApi mockTablesApi;
  private SchemasApi mockSchemasApi;
  private TableCatalog proxy;
  private RelationCatalog proxyRelations;
  private ViewCatalog proxyViews;

  @BeforeEach
  public void setUp() throws Exception {
    fixture = new UCProxyTestFixture().build();
    mockTablesApi = fixture.mockTablesApi;
    mockSchemasApi = fixture.mockSchemasApi;
    proxy = fixture.proxy;
    // These casts succeed only on the Spark 4.2 build, where UCProxy's UCProxyViewSupport mixes in
    // RelationCatalog (which extends ViewCatalog). On 4.0/4.1 they would throw, which is why this
    // suite lives in the 4.2-only test source dir.
    proxyRelations = (RelationCatalog) fixture.proxyObj;
    proxyViews = (ViewCatalog) fixture.proxyObj;
  }

  @Test
  public void testListViewsReturnsMetricViewsOnly() throws Exception {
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

    Identifier[] result = proxyViews.listViews(NAMESPACE);

    assertThat(result).containsExactly(Identifier.of(NAMESPACE, "mv1"));
  }

  @Test
  public void testCreateViewSendsMetricViewPayloadAndLoadViewReturnsView() throws Exception {
    String metadataJson = "{\"metric_view.type\":\"dimension\",\"metric_view.expr\":\"region\"}";
    View view =
        new View.Builder()
            .withColumns(
                new Column[] {
                  Column.create("region", DataTypes.StringType, true, null, metadataJson)
                })
            .withProperties(
                Map.of(
                    TableCatalog.PROP_TABLE_TYPE,
                    TableSummary.METRIC_VIEW_TABLE_TYPE,
                    "metric_view.from.type",
                    "ASSET"))
            .withQueryText("version: \"0.1\"\nsource: test_catalog.test_schema.events")
            .withCurrentCatalog(CATALOG_NAME)
            .withCurrentNamespace(NAMESPACE)
            // Spark's `Dependency.table(...)` takes a `String[]` of structural multi-part
            // name parts (was a single dot-joined string before PR #55487 introduced
            // structural deps). The matching mock UC payload below continues to use UC's
            // legacy dot-joined `tableFullName` wire format -- the connector's
            // `toUcDependencyList` joins / `fromUcDependencyList` splits at the boundary.
            .withViewDependencies(
                org.apache.spark.sql.connector.catalog.DependencyList.of(
                    new org.apache.spark.sql.connector.catalog.Dependency[] {
                      org.apache.spark.sql.connector.catalog.Dependency.table(
                          new String[] {"test_catalog", "test_schema", "events"})
                    }))
            .build();

    ColumnInfo ucColumn =
        new ColumnInfo()
            .name("region")
            .typeName(ColumnTypeName.STRING)
            .typeText("string")
            .typeJson(
                "{\"name\":\"region\",\"type\":\"string\",\"nullable\":true,"
                    + "\"metadata\":{\"metric_view.type\":\"dimension\","
                    + "\"metric_view.expr\":\"region\"}}")
            .nullable(true)
            .position(0);
    DependencyList ucDeps =
        new DependencyList()
            .dependencies(
                List.of(
                    new Dependency()
                        .table(
                            new TableDependency()
                                .tableFullName("test_catalog.test_schema.events"))));
    TableInfo ucMetricView =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("mv1")
            .tableType(TableType.METRIC_VIEW)
            .viewDefinition(view.queryText())
            .columns(List.of(ucColumn))
            .properties(Map.of("metric_view.from.type", "ASSET"))
            .viewDependencies(ucDeps);
    when(mockTablesApi.createTable(any(CreateTable.class))).thenReturn(ucMetricView);
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.mv1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucMetricView);

    View loaded = proxyViews.createView(Identifier.of(NAMESPACE, "mv1"), view);

    ArgumentCaptor<CreateTable> captor = ArgumentCaptor.forClass(CreateTable.class);
    verify(mockTablesApi).createTable(captor.capture());
    CreateTable request = captor.getValue();
    assertThat(request.getTableType()).isEqualTo(TableType.METRIC_VIEW);
    assertThat(request.getViewDefinition()).isEqualTo(view.queryText());
    assertThat(request.getViewDependencies().getDependencies()).hasSize(1);
    // Wire-side check: `toUcDependencyList` flattened Spark's structural parts back into
    // UC's legacy dot-joined `tableFullName` for the wire payload.
    assertThat(request.getViewDependencies().getDependencies().get(0).getTable().getTableFullName())
        .isEqualTo("test_catalog.test_schema.events");
    assertThat(request.getColumns()).hasSize(1);
    assertThat(request.getColumns().get(0).getTypeJson()).contains("metric_view.type");
    assertThat(loaded.queryText()).isEqualTo(view.queryText());
    assertThat(loaded.viewDependencies().dependencies()).hasSize(1);
    // Spark-side check: `fromUcDependencyList` split the wire dot-joined `tableFullName`
    // back into structural parts. This pins the full Spark structural -> UC wire ->
    // Spark structural round-trip.
    // `dependencies()` and `nameParts()` return Java arrays; AssertJ's `hasSize` /
    // `containsExactly` accept both arrays and `Iterable`, and element access is `[0]`.
    org.apache.spark.sql.connector.catalog.TableDependency loadedDep =
        (org.apache.spark.sql.connector.catalog.TableDependency)
            loaded.viewDependencies().dependencies()[0];
    assertThat(loadedDep.nameParts()).containsExactly("test_catalog", "test_schema", "events");
  }

  @Test
  public void testLoadRelationForMetricViewReturnsView() throws Exception {
    TableInfo ucMetricView =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("mv1")
            .tableType(TableType.METRIC_VIEW)
            .viewDefinition("version: \"0.1\"")
            .columns(
                List.of(
                    new ColumnInfo()
                        .name("region")
                        .typeName(ColumnTypeName.STRING)
                        .typeText("string")
                        .typeJson(
                            "{\"name\":\"region\",\"type\":\"string\",\"nullable\":true,"
                                + "\"metadata\":{}}")
                        .nullable(true)
                        .position(0)))
            .properties(Map.of("metric_view.from.type", "ASSET"));
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.mv1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucMetricView);

    Relation relation = proxyRelations.loadRelation(Identifier.of(NAMESPACE, "mv1"));

    assertThat(relation).isInstanceOf(View.class);
    View view = (View) relation;
    assertThat(view.queryText()).isEqualTo("version: \"0.1\"");
    assertThat(view.properties().get(TableCatalog.PROP_TABLE_TYPE))
        .isEqualTo(TableSummary.METRIC_VIEW_TABLE_TYPE);
    // Metric views carry no persisted schema mode; they must reload as UNSUPPORTED, not the plain
    // view default of COMPENSATION.
    assertThat(view.schemaMode()).isEqualTo("UNSUPPORTED");
  }

  // -- RelationCatalog cross-type filtering --

  @Test
  public void testLoadTableRejectsMetricView() throws Exception {
    // RelationCatalog keeps table and view loads type-safe: loadTable rejects a view row while
    // loadRelation returns it as a View.
    TableInfo ucMetricView =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("mv1")
            .tableType(TableType.METRIC_VIEW)
            .viewDefinition("version: \"0.1\"");
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.mv1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucMetricView);

    assertThatThrownBy(() -> proxy.loadTable(Identifier.of(NAMESPACE, "mv1")))
        .isInstanceOf(NoSuchTableException.class);
  }

  @Test
  public void testLoadRelationTriggersExactlyOneGetTableRpc() throws Exception {
    // Regression guard for the unified relation API surface.
    TableInfo ucMetricView =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("mv1")
            .tableType(TableType.METRIC_VIEW)
            .viewDefinition("version: \"0.1\"");
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.mv1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucMetricView);

    proxyRelations.loadRelation(Identifier.of(NAMESPACE, "mv1"));
    verify(mockTablesApi, org.mockito.Mockito.times(1))
        .getTable(
            eq("test_catalog.test_schema.mv1"), eq(true), eq(true), /* includeBrowse= */ eq(false));
  }

  @Test
  public void testUCSingleCatalogLoadRelationReusesViewFromDelegate() throws Exception {
    TableInfo ucMetricView =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("mv1")
            .tableType(TableType.METRIC_VIEW)
            .viewDefinition("version: \"0.1\"");
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.mv1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucMetricView);

    Identifier ident = Identifier.of(NAMESPACE, "mv1");
    TableCatalog delegate = org.mockito.Mockito.mock(TableCatalog.class);
    when(delegate.loadTable(eq(ident))).thenAnswer(invocation -> proxy.loadTable(ident));

    UCSingleCatalog catalog = new UCSingleCatalog();
    setCatalogField(catalog, "delegate", delegate);
    setCatalogField(catalog, "ucProxy", proxyRelations);

    Relation relation = ((RelationCatalog) catalog).loadRelation(ident);

    assertThat(relation).isInstanceOf(View.class);
    verify(delegate).loadTable(eq(ident));
    verify(mockTablesApi, org.mockito.Mockito.times(1))
        .getTable(
            eq("test_catalog.test_schema.mv1"), eq(true), eq(true), /* includeBrowse= */ eq(false));
  }

  @Test
  public void testUCSingleCatalogLoadRelationRethrowsDelegateErrorForRegularTable()
      throws Exception {
    // Safety property (the negative half of the loadRelation try/catch): when the delegate (e.g.
    // Delta) rejects the identifier as a table and the UC row is a *regular* table -- not a view --
    // loadRelation must rethrow the delegate's own NoSuchTableException. It must NOT swallow that
    // error and return the raw UC table, which would silently bypass Delta for a real table.
    TableInfo ucTable =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("t1")
            .tableType(TableType.EXTERNAL);
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.t1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucTable);

    Identifier ident = Identifier.of(NAMESPACE, "t1");
    NoSuchTableException delegateError = new NoSuchTableException(ident);
    TableCatalog delegate = org.mockito.Mockito.mock(TableCatalog.class);
    when(delegate.loadTable(eq(ident))).thenThrow(delegateError);

    UCSingleCatalog catalog = new UCSingleCatalog();
    setCatalogField(catalog, "delegate", delegate);
    setCatalogField(catalog, "ucProxy", proxyRelations);

    // isSameAs pins that the delegate's exact exception propagates -- not a freshly constructed
    // NoSuchTableException, and not a table returned in its place.
    assertThatThrownBy(() -> ((RelationCatalog) catalog).loadRelation(ident))
        .isSameAs(delegateError);
    verify(delegate).loadTable(eq(ident));
    verify(mockTablesApi, org.mockito.Mockito.never())
        .getTable(
            eq("test_catalog.test_schema.t1"), eq(true), eq(true), /* includeBrowse= */ eq(false));
  }

  @Test
  public void testUCSingleCatalogLoadRelationThrowsNoSuchTableWhenIdentifierMissing()
      throws Exception {
    // When neither the delegate nor UC knows the identifier, loadRelation surfaces the delegate's
    // NoSuchTableException -- not the NoSuchViewException raised internally by the UC fallback.
    Identifier ident = Identifier.of(NAMESPACE, "missing");
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.missing"),
            eq(true),
            eq(true),
            /* includeBrowse= */ eq(false)))
        .thenThrow(new ApiException(404, "not found"));

    NoSuchTableException delegateError = new NoSuchTableException(ident);
    TableCatalog delegate = org.mockito.Mockito.mock(TableCatalog.class);
    when(delegate.loadTable(eq(ident))).thenThrow(delegateError);

    UCSingleCatalog catalog = new UCSingleCatalog();
    setCatalogField(catalog, "delegate", delegate);
    setCatalogField(catalog, "ucProxy", proxyRelations);

    assertThatThrownBy(() -> ((RelationCatalog) catalog).loadRelation(ident))
        .isSameAs(delegateError);
    verify(delegate).loadTable(eq(ident));
  }

  @Test
  public void testUCSingleCatalogLoadRelationRejectsNonDeltaPathWithoutDelegate() throws Exception {
    // Spark 4.2 RelationResolution.loadRelation only falls back to SQL-on-file for
    // NoSuchTableException. Non-Delta path idents (parquet.`s3://...`) must not reach the
    // delegate, which would call UC and surface "Invalid table name" instead.
    Identifier ident = Identifier.of(new String[] {"parquet"}, "s3://bucket/dir/file.parquet");
    TableCatalog delegate = org.mockito.Mockito.mock(TableCatalog.class);

    UCSingleCatalog catalog = new UCSingleCatalog();
    setCatalogField(catalog, "delegate", delegate);
    setCatalogField(catalog, "ucProxy", proxyRelations);

    assertThatThrownBy(() -> ((RelationCatalog) catalog).loadRelation(ident))
        .isInstanceOf(NoSuchTableException.class);
    verify(delegate, org.mockito.Mockito.never()).loadTable(any());
    verify(mockTablesApi, org.mockito.Mockito.never())
        .getTable(any(), any(), any(), /* includeBrowse= */ org.mockito.ArgumentMatchers.any());
  }

  @Test
  public void testLoadViewThrowsNoSuchViewForRegularTable() throws Exception {
    TableInfo ucTable =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("t1")
            .tableType(TableType.EXTERNAL);
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.t1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucTable);

    assertThatThrownBy(() -> proxyViews.loadView(Identifier.of(NAMESPACE, "t1")))
        .isInstanceOf(NoSuchViewException.class);
  }

  @Test
  public void testLoadViewThrowsUnsupportedForListedButUnmappedViewKind() throws Exception {
    // MATERIALIZED_VIEW is listed by listViews (it's view-like) but has no Spark TableSummary
    // mapping yet, so loadView reports it as unsupported -- NOT NoSuchViewException, which would
    // contradict its presence in SHOW VIEWS.
    TableInfo ucMaterializedView =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("mtv1")
            .tableType(TableType.MATERIALIZED_VIEW);
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.mtv1"),
            eq(true),
            eq(true),
            /* includeBrowse= */ eq(false)))
        .thenReturn(ucMaterializedView);

    assertThatThrownBy(() -> proxyViews.loadView(Identifier.of(NAMESPACE, "mtv1")))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  public void testDropTableReturnsFalseForPlainViewAndDoesNotDelete() throws Exception {
    TableInfo ucView =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("v1")
            .tableType(TableType.VIEW)
            .viewDefinition("SELECT 1 AS c");
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.v1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucView);

    boolean dropped = proxy.dropTable(Identifier.of(NAMESPACE, "v1"));

    assertThat(dropped).isFalse();
    verify(mockTablesApi, org.mockito.Mockito.never())
        .deleteTable(org.mockito.ArgumentMatchers.anyString());
  }

  @ParameterizedTest(name = "deltaRestApi={0}")
  @ValueSource(booleans = {false, true})
  public void testTableExistsWithDeltaRestApiHidesViews(boolean deltaRestApiEnabled)
      throws Exception {
    stubPlainView();
    Identifier ident = Identifier.of(NAMESPACE, "v1");
    // Delta's UC client, used when the Delta REST API is on, reports a view row as a table.
    TableCatalog delegate = org.mockito.Mockito.mock(TableCatalog.class);
    when(delegate.tableExists(eq(ident))).thenReturn(true);
    UCSingleCatalog catalog = catalogWithDelegate(delegate, proxyRelations, deltaRestApiEnabled);

    assertThat(catalog.tableExists(ident)).isEqualTo(!deltaRestApiEnabled);
  }

  /** A UC schema may be named like Delta's or Iceberg's path namespace. */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"delta", "iceberg"})
  public void testTableExistsWithDeltaRestApiHidesViewsInPathNamedSchemas(String schema)
      throws Exception {
    when(mockTablesApi.getTable(
            eq("test_catalog." + schema + ".v1"), eq(true), eq(true), eq(false)))
        .thenReturn(
            new TableInfo()
                .catalogName(CATALOG_NAME)
                .schemaName(schema)
                .name("v1")
                .tableType(TableType.VIEW)
                .viewDefinition("SELECT 1 AS c"));
    Identifier ident = Identifier.of(new String[] {schema}, "v1");
    TableCatalog delegate = org.mockito.Mockito.mock(TableCatalog.class);
    when(delegate.tableExists(eq(ident))).thenReturn(true);

    assertThat(catalogWithDelegate(delegate, proxyRelations, true).tableExists(ident)).isFalse();
  }

  @Test
  public void testTableExistsWithDeltaRestApiKeepsPathTables() throws Exception {
    Identifier ident = Identifier.of(new String[] {"delta"}, "/tmp/uc/t1");
    TableCatalog delegate = org.mockito.Mockito.mock(TableCatalog.class);
    when(delegate.tableExists(eq(ident))).thenReturn(true);

    assertThat(catalogWithDelegate(delegate, proxyRelations, true).tableExists(ident)).isTrue();
    verifyNoInteractions(mockTablesApi);
  }

  /**
   * With the Delta REST API on, {@code tableExists} must still be false for a view, or Spark runs
   * {@code dropTable}, which returns false for views, and reports DROP TABLE as successful.
   */
  @Test
  public void testDropTableSqlOnPlainViewWithDeltaRestApiFails() throws Exception {
    stubPlainView();
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      routeToProxy(spark, CATALOG_NAME, (UCProxy) fixture.proxyObj);
      UCSingleCatalog catalog =
          (UCSingleCatalog) spark.sessionState().catalogManager().catalog(CATALOG_NAME);
      // Stand in for Delta's UC client, which reports the view row as a table.
      TableCatalog delegate = org.mockito.Mockito.spy(catalog.delegate());
      org.mockito.Mockito.doReturn(true).when(delegate).tableExists(any());
      setCatalogField(catalog, "delegate", delegate);
      setCatalogField(catalog, "deltaRestApiEnabled", true);

      String view = "test_catalog.test_schema.v1";
      for (String drop : List.of("DROP TABLE ", "DROP TABLE IF EXISTS ")) {
        assertThatThrownBy(() -> spark.sql(drop + view))
            .as(drop)
            .isInstanceOfSatisfying(
                AnalysisException.class,
                e -> assertThat(e.getCondition()).isEqualTo("WRONG_COMMAND_FOR_OBJECT_TYPE"));
      }
      verify(mockTablesApi, org.mockito.Mockito.never())
          .deleteTable(org.mockito.ArgumentMatchers.anyString());
    } finally {
      spark.stop();
    }
  }

  @Test
  public void testDropViewReturnsFalseForRegularTableAndDoesNotDelete() throws Exception {
    TableInfo ucTable =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("t1")
            .tableType(TableType.EXTERNAL);
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.t1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucTable);

    boolean dropped = proxyViews.dropView(Identifier.of(NAMESPACE, "t1"));

    assertThat(dropped).isFalse();
    verify(mockTablesApi, org.mockito.Mockito.never())
        .deleteTable(org.mockito.ArgumentMatchers.anyString());
  }

  @Test
  public void testDropViewReturnsFalseForListedButUnmappedViewKind() throws Exception {
    // A listed-but-unmapped view kind (e.g. MATERIALIZED_VIEW) is treated as uniformly inert:
    // dropView returns false WITHOUT issuing a delete, so a `DROP VIEW IF EXISTS` no-ops rather
    // than the connector attempting to drop a kind it can't otherwise load or create. This is the
    // subtler sibling of testDropViewReturnsFalseForRegularTableAndDoesNotDelete.
    TableInfo ucMaterializedView =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("mtv1")
            .tableType(TableType.MATERIALIZED_VIEW);
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.mtv1"),
            eq(true),
            eq(true),
            /* includeBrowse= */ eq(false)))
        .thenReturn(ucMaterializedView);

    boolean dropped = proxyViews.dropView(Identifier.of(NAMESPACE, "mtv1"));

    assertThat(dropped).isFalse();
    verify(mockTablesApi, org.mockito.Mockito.never())
        .deleteTable(org.mockito.ArgumentMatchers.anyString());
  }

  @Test
  public void testLoadViewDegradesToEmptySchemaWhenColumnsNull() throws Exception {
    // `TableInfo.columns` is nullable on the wire (a row written by an older or non-Spark client).
    // toView's `Option(t.getColumns)` guard must degrade to an empty schema rather than NPE-ing
    // out of the view-load path.
    TableInfo ucMetricView =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("mv1")
            .tableType(TableType.METRIC_VIEW)
            .viewDefinition("version: \"0.1\"")
            .columns(null)
            .properties(Map.of("metric_view.from.type", "ASSET"));
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.mv1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucMetricView);

    View loaded = proxyViews.loadView(Identifier.of(NAMESPACE, "mv1"));

    assertThat(loaded.schema().fields()).isEmpty();
    assertThat(loaded.queryColumnNames()).isEmpty();
  }

  @Test
  public void testReplaceViewSendsUpdateAndReturnsView() throws Exception {
    View view =
        new View.Builder()
            .withColumns(new Column[] {Column.create("c", DataTypes.StringType, true)})
            .withProperties(
                Map.of(
                    TableCatalog.PROP_TABLE_TYPE,
                    TableSummary.METRIC_VIEW_TABLE_TYPE,
                    TableCatalog.PROP_COMMENT,
                    "Replaced metric view",
                    "refresh",
                    "hourly"))
            .withQueryText("version: \"0.1\"")
            .withCurrentCatalog(CATALOG_NAME)
            .withCurrentNamespace(NAMESPACE)
            .withViewDependencies(
                org.apache.spark.sql.connector.catalog.DependencyList.of(
                    new org.apache.spark.sql.connector.catalog.Dependency[] {
                      org.apache.spark.sql.connector.catalog.Dependency.table(
                          new String[] {CATALOG_NAME, SCHEMA_NAME, "events"})
                    }))
            .build();
    TableInfo existing = metricViewRow().viewDefinition("version: \"0.0\"");
    stubGetTable("mv1", existing);
    TableInfo replaced = metricViewRow();
    when(mockTablesApi.updateTable(eq("test_catalog.test_schema.mv1"), any(UpdateTable.class)))
        .thenReturn(replaced);

    View result = proxyViews.replaceView(Identifier.of(NAMESPACE, "mv1"), view);

    UpdateTable update = captureUpdate("mv1");
    assertThat(update.getOwner()).isNull();
    assertThat(update.getViewDefinition()).isEqualTo("version: \"0.1\"");
    assertThat(update.getColumns()).extracting(ColumnInfo::getName).containsExactly("c");
    assertThat(update.getComment()).isEqualTo("Replaced metric view");
    assertThat(update.getProperties()).containsEntry("refresh", "hourly");
    assertThat(update.getViewDependencies().getDependencies())
        .extracting(dependency -> dependency.getTable().getTableFullName())
        .containsExactly("test_catalog.test_schema.events");
    assertThat(result.queryText()).isEqualTo("version: \"0.1\"");
  }

  /**
   * `CREATE OR REPLACE VIEW` takes the comment from the statement: without one it sends an empty
   * comment over an old one, since an omitted comment would keep it, and none if there was none.
   */
  @Test
  public void testReplaceViewWithoutCommentClearsOnlyAnExistingComment() throws Exception {
    when(mockTablesApi.updateTable(eq("test_catalog.test_schema.v1"), any(UpdateTable.class)))
        .thenReturn(plainViewRow());

    stubGetTable("v1", plainViewRow().comment("old"));
    proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), plainViewBuilder().build());
    assertThat(captureUpdate("v1").getComment()).isEmpty();

    org.mockito.Mockito.clearInvocations(mockTablesApi);
    stubGetTable("v1", plainViewRow());
    proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), plainViewBuilder().build());
    assertThat(captureUpdate("v1").getComment()).isNull();
  }

  /**
   * `ALTER VIEW ... SET TBLPROPERTIES` on a plain view: the derived dependencies, which may name a
   * dropped source table, and the unchanged columns are left out, so the server keeps its own.
   */
  @Test
  public void testReplacePlainViewWithUnchangedDefinitionSendsOnlyProperties() throws Exception {
    stubGetTable("v1", plainViewRow());
    when(mockTablesApi.updateTable(eq("test_catalog.test_schema.v1"), any(UpdateTable.class)))
        .thenReturn(plainViewRow());

    proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), plainViewBuilder().build());

    UpdateTable update = captureUpdate("v1");
    assertThat(update.getViewDefinition()).isNull();
    assertThat(update.getViewDependencies()).isNull();
    assertThat(update.getColumns()).isNullOrEmpty();
  }

  /** A replace with the same query but a new column comment still sends the columns. */
  @Test
  public void testReplaceViewWithUnchangedDefinitionSendsChangedColumns() throws Exception {
    stubGetTable("v1", plainViewRow());
    when(mockTablesApi.updateTable(eq("test_catalog.test_schema.v1"), any(UpdateTable.class)))
        .thenReturn(plainViewRow());
    View view =
        plainViewBuilder()
            .withColumns(
                new Column[] {Column.create("c", DataTypes.IntegerType, true, "new comment", null)})
            .build();

    proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), view);

    UpdateTable update = captureUpdate("v1");
    assertThat(update.getViewDefinition()).isNull();
    assertThat(update.getColumns())
        .extracting(ColumnInfo::getComment)
        .containsExactly("new comment");
  }

  /** A replace with the same query but new column metadata, which only `typeJson` holds. */
  @Test
  public void testReplaceViewSendsColumnsWhenOnlyTypeJsonChanges() throws Exception {
    stubGetTable("v1", plainViewRow());
    when(mockTablesApi.updateTable(eq("test_catalog.test_schema.v1"), any(UpdateTable.class)))
        .thenReturn(plainViewRow());
    View view =
        plainViewBuilder()
            .withColumns(
                new Column[] {
                  Column.create("c", DataTypes.IntegerType, true, null, "{\"k\":\"v\"}")
                })
            .build();

    proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), view);

    UpdateTable update = captureUpdate("v1");
    assertThat(update.getViewDefinition()).isNull();
    assertThat(update.getColumns())
        .singleElement()
        .satisfies(c -> assertThat(c.getTypeJson()).contains("\"k\":\"v\""));
  }

  /**
   * `ALTER VIEW ... SET TBLPROPERTIES` on a metric view: Spark 4.2 passes the stored definition but
   * no dependencies, so the update leaves the definition and dependencies alone.
   */
  @Test
  public void testReplaceViewWithUnchangedDefinitionAndNoDependenciesKeepsThem() throws Exception {
    TableInfo existing = metricViewRow();
    stubGetTable("mv1", existing);
    when(mockTablesApi.updateTable(eq("test_catalog.test_schema.mv1"), any(UpdateTable.class)))
        .thenReturn(existing);
    View view =
        new View.Builder()
            .withColumns(new Column[] {Column.create("c", DataTypes.StringType, true)})
            .withProperties(
                Map.of(
                    TableCatalog.PROP_TABLE_TYPE, TableSummary.METRIC_VIEW_TABLE_TYPE, "k", "v"))
            .withQueryText(existing.getViewDefinition())
            .withCurrentCatalog(CATALOG_NAME)
            .withCurrentNamespace(NAMESPACE)
            .build();

    proxyViews.replaceView(Identifier.of(NAMESPACE, "mv1"), view);

    UpdateTable update = captureUpdate("mv1");
    assertThat(update.getViewDefinition()).isNull();
    assertThat(update.getViewDependencies()).isNull();
    assertThat(update.getColumns()).isNullOrEmpty();
    assertThat(update.getProperties()).containsEntry("k", "v");
  }

  /**
   * `ALTER VIEW ... SET TBLPROPERTIES` on Spark 4.3 passes the stored dependencies back, so the
   * update leaves them alone; a replace with the same definition but other dependencies sends them.
   */
  @Test
  public void testReplaceViewSendsDependenciesOnlyWhenTheyChange() throws Exception {
    TableInfo existing =
        metricViewRow()
            .viewDependencies(
                new DependencyList()
                    .dependencies(
                        List.of(
                            new Dependency()
                                .table(
                                    new TableDependency()
                                        .tableFullName("test_catalog.test_schema.events")))));
    stubGetTable("mv1", existing);
    when(mockTablesApi.updateTable(eq("test_catalog.test_schema.mv1"), any(UpdateTable.class)))
        .thenReturn(existing);

    proxyViews.replaceView(Identifier.of(NAMESPACE, "mv1"), metricViewDependingOn("events"));
    UpdateTable unchanged = captureUpdate("mv1");
    assertThat(unchanged.getViewDefinition()).isNull();
    assertThat(unchanged.getViewDependencies()).isNull();

    UpdateTable changed = createOrReplace(existing, metricViewDependingOn("orders"));
    assertThat(changed.getViewDefinition()).isEqualTo(existing.getViewDefinition());
    assertThat(changed.getViewDependencies().getDependencies())
        .extracting(dependency -> dependency.getTable().getTableFullName())
        .containsExactly("test_catalog.test_schema.orders");
  }

  /**
   * A view created without lineage stores none, so a property-only change must not send the
   * lineage derived from its unchanged query: the server would re-check it against tables that
   * may have been dropped since.
   */
  @Test
  public void testReplaceViewDoesNotSendDerivedLineageOverEmptyStoredLineage() throws Exception {
    // Lineage is derived only with an active session in which the view's catalog is a UC one.
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      // The query does name a UC table, so the lineage is withheld, not just underivable.
      assertThat(deriveDependencies("SELECT * FROM t", CATALOG_NAME, SCHEMA_NAME))
          .containsExactly("test_catalog.test_schema.t");
      TableInfo existing =
          plainViewRow()
              .viewDefinition("SELECT * FROM t")
              .viewDependencies(null)
              .properties(creationContext(CATALOG_NAME, SCHEMA_NAME));
      stubGetTable("v1", existing);
      when(mockTablesApi.updateTable(eq("test_catalog.test_schema.v1"), any(UpdateTable.class)))
          .thenReturn(existing);

      proxyViews.replaceView(
          Identifier.of(NAMESPACE, "v1"),
          plainViewBuilder().withQueryText("SELECT * FROM t").build());

      UpdateTable update = captureUpdate("v1");
      assertThat(update.getViewDefinition()).isNull();
      assertThat(update.getViewDependencies()).isNull();
    } finally {
      spark.stop();
    }
  }

  /**
   * A view over tables of Spark's session catalog stores no lineage. Replaced with the same text
   * under a UC catalog, it reads UC tables, so the replace sends the lineage derived there.
   */
  @Test
  public void testReplaceViewUnderUCCatalogSendsLineageOverEmptyStoredLineage() throws Exception {
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      TableInfo existing =
          plainViewRow()
              .viewDefinition("SELECT * FROM t")
              .viewDependencies(new DependencyList().dependencies(List.of()))
              .properties(creationContext("spark_catalog", "default"));
      stubGetTable("v1", existing);
      when(mockTablesApi.updateTable(eq("test_catalog.test_schema.v1"), any(UpdateTable.class)))
          .thenReturn(existing);

      proxyViews.replaceView(
          Identifier.of(NAMESPACE, "v1"),
          plainViewBuilder().withQueryText("SELECT * FROM t").build());

      UpdateTable update = captureUpdate("v1");
      assertThat(update.getViewDefinition()).isEqualTo("SELECT * FROM t");
      assertThat(update.getViewDependencies().getDependencies())
          .extracting(dependency -> dependency.getTable().getTableFullName())
          .containsExactly("test_catalog.test_schema.t");
    } finally {
      spark.stop();
    }
  }

  /**
   * With the same text and schema, only `createOrReplaceView` or other SQL configs show that the
   * view was replaced; both then send the lineage derived now, unlike a property change.
   */
  @Test
  public void testReplacementWithTheSameTextSendsDerivedLineage() throws Exception {
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      TableInfo existing =
          plainViewRow()
              .viewDefinition("SELECT * FROM t")
              .viewDependencies(tableDependencies("test_catalog.test_schema.old"))
              .properties(creationContext(CATALOG_NAME, SCHEMA_NAME));
      DependencyList derived = tableDependencies("test_catalog.test_schema.t");
      View sameView = plainViewBuilder().withQueryText("SELECT * FROM t").build();
      assertThat(replace(existing, sameView).getViewDependencies()).isNull();

      View otherConfigs =
          plainViewBuilder()
              .withQueryText("SELECT * FROM t")
              .withSqlConfigs(Map.of("spark.sql.caseSensitive", "true"))
              .build();
      assertThat(replace(existing, otherConfigs).getViewDependencies()).isEqualTo(derived);

      assertThat(createOrReplace(existing, sameView).getViewDependencies()).isEqualTo(derived);
    } finally {
      spark.stop();
    }
  }

  /**
   * When the lineage is unknown, a new definition is sent without dependencies, which clears the
   * stored list on the server. With the same text nothing is sent and the stored list stays.
   */
  @Test
  public void testUnknownLineageClearsStoredLineageOnlyForANewDefinition() throws Exception {
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      String query = "SELECT * FROM not_configured.s.t";
      View view = plainViewBuilder().withQueryText(query).build();
      TableInfo existing =
          plainViewRow()
              .viewDependencies(tableDependencies("test_catalog.test_schema.old"))
              .properties(creationContext(CATALOG_NAME, SCHEMA_NAME));

      UpdateTable newDefinition = createOrReplace(existing.viewDefinition("SELECT 1"), view);
      assertThat(newDefinition.getViewDefinition()).isEqualTo(query);
      assertThat(newDefinition.getViewDependencies()).isNull();

      UpdateTable sameDefinition = createOrReplace(existing.viewDefinition(query), view);
      assertThat(sameDefinition.getViewDefinition()).isNull();
      assertThat(sameDefinition.getViewDependencies()).isNull();
    } finally {
      spark.stop();
    }
  }

  /**
   * `ALTER VIEW ... SET TBLPROPERTIES` in a session where one of the view's source catalogs is not
   * configured: the lineage cannot be derived there, so the stored lineage stays instead of being
   * replaced by a list without that catalog's tables.
   */
  @Test
  public void testReplaceViewKeepsStoredLineageWhenASourceCatalogCannotBeLoaded()
      throws Exception {
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      String query = "SELECT * FROM t JOIN other_catalog.s.u USING (id)";
      TableInfo existing =
          plainViewRow()
              .viewDefinition(query)
              .viewDependencies(
                  new DependencyList()
                      .dependencies(
                          List.of(
                              new Dependency()
                                  .table(
                                      new TableDependency()
                                          .tableFullName("test_catalog.test_schema.t")),
                              new Dependency()
                                  .table(
                                      new TableDependency()
                                          .tableFullName("other_catalog.s.u")))))
              .properties(creationContext(CATALOG_NAME, SCHEMA_NAME));
      stubGetTable("v1", existing);
      when(mockTablesApi.updateTable(eq("test_catalog.test_schema.v1"), any(UpdateTable.class)))
          .thenReturn(existing);

      proxyViews.replaceView(
          Identifier.of(NAMESPACE, "v1"), plainViewBuilder().withQueryText(query).build());

      UpdateTable update = captureUpdate("v1");
      assertThat(update.getViewDefinition()).isNull();
      assertThat(update.getViewDependencies()).isNull();
    } finally {
      spark.stop();
    }
  }

  /**
   * `ALTER VIEW ... SET TBLPROPERTIES` in a session where `spark_catalog` is Spark's own catalog,
   * though it was a UC one when the view was created: the list derived now lacks its table, so the
   * stored lineage stays.
   */
  @Test
  public void testPropertyChangeKeepsStoredLineageWhenACatalogIsNoLongerUC() throws Exception {
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      String query = "SELECT * FROM t JOIN spark_catalog.s.u USING (id)";
      assertThat(deriveDependencies(query, CATALOG_NAME, SCHEMA_NAME))
          .containsExactly("test_catalog.test_schema.t");
      TableInfo existing =
          plainViewRow()
              .viewDefinition(query)
              .viewDependencies(
                  tableDependencies("test_catalog.test_schema.t", "spark_catalog.s.u"))
              .properties(creationContext(CATALOG_NAME, SCHEMA_NAME));

      UpdateTable update = replace(existing, plainViewBuilder().withQueryText(query).build());

      assertThat(update.getViewDefinition()).isNull();
      assertThat(update.getViewDependencies()).isNull();
    } finally {
      spark.stop();
    }
  }

  /**
   * A view created through REST has no saved creation context, so its query is resolved in its own
   * catalog and schema: the same text under another schema names other tables, and a property-only
   * change keeps the (empty) stored lineage.
   */
  @Test
  public void testReplaceViewWithoutCreationContextComparesWithItsOwnSchema() throws Exception {
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      TableInfo existing =
          plainViewRow().viewDefinition("SELECT * FROM t").viewDependencies(null).properties(null);

      View sameSchema = plainViewBuilder().withQueryText("SELECT * FROM t").build();
      assertThat(replace(existing, sameSchema).getViewDependencies()).isNull();

      View otherSchema =
          plainViewBuilder()
              .withQueryText("SELECT * FROM t")
              .withCurrentNamespace(new String[] {"other"})
              .build();
      assertThat(replace(existing, otherSchema).getViewDependencies())
          .isEqualTo(tableDependencies("test_catalog.other.t"));
    } finally {
      spark.stop();
    }
  }

  /**
   * Spark supplies every table a metric view reads, so those the server does not know are left out
   * when the definition is saved. The stored list that Spark 4.3 passes back on a property-only
   * change is not filtered, even if one of its catalogs is not a UC one in this session.
   */
  @Test
  public void testMetricViewKeepsOnlyDependenciesOnTheViewsServer() throws Exception {
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      String[] uc = {CATALOG_NAME, SCHEMA_NAME, "events"};
      String[] session = {"spark_catalog", "default", "metric_src"};
      DependencyList onlyUc = tableDependencies("test_catalog.test_schema.events");

      View mixed = metricViewDependingOn(uc, session);
      TableInfo oldDefinition = metricViewRow().viewDefinition("version: \"0.0\"");
      assertThat(replace(oldDefinition, mixed).getViewDependencies()).isEqualTo(onlyUc);

      // The same replace again changes nothing.
      UpdateTable again = replace(metricViewRow().viewDependencies(onlyUc), mixed);
      assertThat(again.getViewDefinition()).isNull();
      assertThat(again.getViewDependencies()).isNull();

      DependencyList both =
          tableDependencies("test_catalog.test_schema.events", "spark_catalog.default.metric_src");
      UpdateTable passedBack = replace(metricViewRow().viewDependencies(both), mixed);
      assertThat(passedBack.getViewDefinition()).isNull();
      assertThat(passedBack.getViewDependencies()).isNull();
    } finally {
      spark.stop();
    }
  }

  /** The update {@code replaceView} (`ALTER VIEW`) sends for the view stored as `existing`. */
  private UpdateTable replace(TableInfo existing, View view) throws Exception {
    stubUpdate(existing);
    proxyViews.replaceView(Identifier.of(NAMESPACE, existing.getName()), view);
    return captureUpdate(existing.getName());
  }

  /** The update `CREATE OR REPLACE VIEW` sends for the view stored as `existing`. */
  private UpdateTable createOrReplace(TableInfo existing, View view) throws Exception {
    stubUpdate(existing);
    proxyViews.createOrReplaceView(Identifier.of(NAMESPACE, existing.getName()), view);
    return captureUpdate(existing.getName());
  }

  private void stubUpdate(TableInfo existing) throws Exception {
    org.mockito.Mockito.clearInvocations(mockTablesApi);
    stubGetTable(existing.getName(), existing);
    when(mockTablesApi.updateTable(
            eq("test_catalog.test_schema." + existing.getName()), any(UpdateTable.class)))
        .thenReturn(existing);
  }

  private static DependencyList tableDependencies(String... fullNames) {
    return new DependencyList()
        .dependencies(
            Arrays.stream(fullNames)
                .map(name -> new Dependency().table(new TableDependency().tableFullName(name)))
                .toList());
  }

  /**
   * Only tables of UC catalogs on the view's own server are dependencies: the server knows no UC
   * catalog of another server, nor Spark's session catalog. Leaving out one such name keeps the
   * rest of the list. A name that cannot be loaded as a catalog makes the lineage unknown instead,
   * since it may be a UC catalog of this server that the session does not configure.
   */
  @Test
  public void testDerivedLineageKeepsOnlyCatalogsOfTheViewsServer() {
    SparkSession.clearActiveSession();
    SparkSession.clearDefaultSession();
    String remote = "spark.sql.catalog.remote";
    SparkSession spark =
        SparkSession.builder()
            .master("local[1]")
            .config("spark.sql.catalog." + CATALOG_NAME, UCSingleCatalog.class.getName())
            // The same server as the proxy's, written with a trailing slash.
            .config("spark.sql.catalog." + CATALOG_NAME + "." + OptionsUtil.URI, "http://localhost:8080/")
            .config("spark.sql.catalog." + CATALOG_NAME + "." + OptionsUtil.TOKEN, "token")
            .config(remote, UCSingleCatalog.class.getName())
            .config(remote + "." + OptionsUtil.URI, "http://otherhost:8080")
            .config(remote + "." + OptionsUtil.TOKEN, "token")
            .getOrCreate();
    try {
      assertThat(
              deriveDependencies(
                  "SELECT * FROM t JOIN remote.s.u JOIN spark_catalog.default.w"
                      + " JOIN test_catalog.other.y",
                  CATALOG_NAME,
                  SCHEMA_NAME))
          .containsExactly("test_catalog.test_schema.t", "test_catalog.other.y");
      assertThat(
              UCViewDependencies.derive(
                      "SELECT * FROM t JOIN unknown_catalog.s.x",
                      CATALOG_NAME,
                      scala.jdk.javaapi.CollectionConverters.asScala(List.of(SCHEMA_NAME))
                          .toList(),
                      ((UCProxy) fixture.proxyObj).serverUri())
                  .isDefined())
          .isFalse();
    } finally {
      spark.stop();
    }
  }

  /** The dependencies the proxy derives for a plain view with {@code query}. */
  private List<String> deriveDependencies(String query, String catalog, String namespace) {
    scala.Option<scala.collection.immutable.Seq<String>> derived =
        UCViewDependencies.derive(
            query,
            catalog,
            scala.jdk.javaapi.CollectionConverters.asScala(List.of(namespace)).toList(),
            ((UCProxy) fixture.proxyObj).serverUri());
    assertThat(derived.isDefined()).isTrue();
    return scala.jdk.javaapi.CollectionConverters.asJava(derived.get());
  }

  /** View properties recording {@code catalog}.{@code namespace} as the creation context. */
  private static Map<String, String> creationContext(String catalog, String namespace) {
    return Map.of(
        "view.catalogAndNamespace.numParts", "2",
        "view.catalogAndNamespace.part.0", catalog,
        "view.catalogAndNamespace.part.1", namespace);
  }

  /** A metric view with {@link #metricViewRow()}'s definition that depends on {@code table}. */
  private static View metricViewDependingOn(String table) {
    return metricViewDependingOn(new String[] {CATALOG_NAME, SCHEMA_NAME, table});
  }

  private static View metricViewDependingOn(String[]... tables) {
    return new View.Builder()
        .withColumns(new Column[] {Column.create("c", DataTypes.StringType, true)})
        .withProperties(Map.of(TableCatalog.PROP_TABLE_TYPE, TableSummary.METRIC_VIEW_TABLE_TYPE))
        .withQueryText(metricViewRow().getViewDefinition())
        .withCurrentCatalog(CATALOG_NAME)
        .withCurrentNamespace(NAMESPACE)
        .withViewDependencies(
            org.apache.spark.sql.connector.catalog.DependencyList.of(
                Arrays.stream(tables)
                    .map(org.apache.spark.sql.connector.catalog.Dependency::table)
                    .toArray(org.apache.spark.sql.connector.catalog.Dependency[]::new)))
        .build();
  }

  @Test
  public void testReplaceViewRejectsTypeChange() throws Exception {
    stubGetTable("v1", plainViewRow());
    View metricView =
        plainViewBuilder()
            .withProperties(
                Map.of(TableCatalog.PROP_TABLE_TYPE, TableSummary.METRIC_VIEW_TABLE_TYPE))
            .build();

    assertThatThrownBy(() -> proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), metricView))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Cannot replace the VIEW")
        .hasMessageContaining("with a METRIC_VIEW");
    verify(mockTablesApi, never()).updateTable(any(), any());
  }

  /**
   * A missing view or a non-view becomes NoSuchViewException, so Spark's default
   * createOrReplaceView falls back to createView, also when the table changes after the read.
   */
  @Test
  public void testReplaceMissingViewOrNonViewMapsToNoSuchView() throws Exception {
    View view = plainViewBuilder().build();
    doThrow(new ApiException(404, "not found"))
        .when(mockTablesApi)
        .getTable(
            eq("test_catalog.test_schema.v1"), eq(true), eq(true), /* includeBrowse= */ eq(false));
    assertThatThrownBy(() -> proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), view))
        .isInstanceOf(NoSuchViewException.class);

    stubGetTable("v1", plainViewRow().tableType(TableType.EXTERNAL));
    assertThatThrownBy(() -> proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), view))
        .isInstanceOf(NoSuchViewException.class);
    verify(mockTablesApi, never()).updateTable(any(), any());

    stubGetTable("v1", plainViewRow());
    doThrow(new ApiException(404, "not found", null, "{\"error_code\":\"TABLE_NOT_FOUND\"}"))
        .when(mockTablesApi)
        .updateTable(eq("test_catalog.test_schema.v1"), any(UpdateTable.class));
    assertThatThrownBy(() -> proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), view))
        .isInstanceOf(NoSuchViewException.class);
  }

  /**
   * A table that replaces the view after the read makes the update fail with FAILED_PRECONDITION or
   * UNIMPLEMENTED. The re-read then shows a table, so both become NoSuchViewException.
   */
  @Test
  public void testReplaceViewReplacedByTableAfterReadMapsToNoSuchView() throws Exception {
    View view = plainViewBuilder().build();
    for (ApiException error :
        List.of(
            new ApiException(400, "bad request", null, "{\"error_code\":\"FAILED_PRECONDITION\"}"),
            new ApiException(
                501, "not implemented", null, "{\"error_code\":\"UNIMPLEMENTED\"}"))) {
      doReturn(plainViewRow())
          .doReturn(plainViewRow().tableType(TableType.EXTERNAL))
          .when(mockTablesApi)
          .getTable(
              eq("test_catalog.test_schema.v1"),
              eq(true),
              eq(true),
              /* includeBrowse= */ eq(false));
      doThrow(error)
          .when(mockTablesApi)
          .updateTable(eq("test_catalog.test_schema.v1"), any(UpdateTable.class));

      assertThatThrownBy(() -> proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), view))
          .isInstanceOf(NoSuchViewException.class);
    }
  }

  /** A FAILED_PRECONDITION on an object that is still a view is not a missing view. */
  @Test
  public void testReplaceViewRethrowsFailedPreconditionWhenStillAView() throws Exception {
    stubPlainView();
    ApiException error =
        new ApiException(400, "bad request", null, "{\"error_code\":\"FAILED_PRECONDITION\"}");
    doThrow(error)
        .when(mockTablesApi)
        .updateTable(eq("test_catalog.test_schema.v1"), any(UpdateTable.class));

    View view = plainViewBuilder().build();
    assertThatThrownBy(() -> proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), view))
        .isSameAs(error);
  }

  /** A server that does not support view updates yet answers 501 UNIMPLEMENTED. */
  @Test
  public void testReplaceViewOnOlderServerIsUnsupported() throws Exception {
    stubPlainView();
    ApiException error =
        new ApiException(501, "not implemented", null, "{\"error_code\":\"UNIMPLEMENTED\"}");
    doThrow(error)
        .when(mockTablesApi)
        .updateTable(eq("test_catalog.test_schema.v1"), any(UpdateTable.class));

    View view = plainViewBuilder().build();
    assertThatThrownBy(() -> proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), view))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Replacing the view needs a newer Unity Catalog server")
        .hasCause(error);
  }

  /**
   * Every other error reaches the caller unchanged: absent or malformed bodies and other
   * *_NOT_FOUND codes (e.g. a missing dependency) must not be mistaken for a missing view.
   */
  @Test
  public void testReplaceViewPreservesOtherErrors() throws Exception {
    stubPlainView();
    View view = plainViewBuilder().build();
    for (ApiException error :
        List.of(
            notFound(null),
            notFound(""),
            notFound("null"),
            notFound("{}"),
            notFound("not JSON"),
            notFound("{\"error_code\":\"NOT_FOUND\",\"message\":\"View dependency missing\"}"),
            notFound("{\"error_code\":\"SCHEMA_NOT_FOUND\"}"),
            new ApiException(
                400, "bad request", null, "{\"error_code\":\"INVALID_ARGUMENT\"}"))) {
      doThrow(error)
          .when(mockTablesApi)
          .updateTable(eq("test_catalog.test_schema.v1"), any(UpdateTable.class));

      assertThatThrownBy(() -> proxyViews.replaceView(Identifier.of(NAMESPACE, "v1"), view))
          .isSameAs(error);
    }
  }

  private static ApiException notFound(String body) {
    return new ApiException(404, "not found", null, body);
  }

  /** Stubs {@code getTable} with {@code doReturn}, so it can replace a stub that throws. */
  private void stubGetTable(String name, TableInfo row) throws Exception {
    doReturn(row)
        .when(mockTablesApi)
        .getTable(
            eq("test_catalog.test_schema." + name),
            eq(true),
            eq(true),
            /* includeBrowse= */ eq(false));
  }

  private UpdateTable captureUpdate(String name) throws Exception {
    ArgumentCaptor<UpdateTable> captor = ArgumentCaptor.forClass(UpdateTable.class);
    verify(mockTablesApi).updateTable(eq("test_catalog.test_schema." + name), captor.capture());
    return captor.getValue();
  }

  private static TableInfo metricViewRow() {
    return new TableInfo()
        .catalogName(CATALOG_NAME)
        .schemaName(SCHEMA_NAME)
        .name("mv1")
        .tableType(TableType.METRIC_VIEW)
        .viewDefinition("version: \"0.1\"")
        .columns(
            List.of(
                new ColumnInfo()
                    .name("c")
                    .typeName(ColumnTypeName.STRING)
                    .typeText("string")
                    .typeJson(
                        "{\"name\":\"c\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}")
                    .nullable(true)
                    .position(0)));
  }

  @Test
  public void testRenameViewUpdatesNameInSameSchema() throws Exception {
    proxyViews.renameView(Identifier.of(NAMESPACE, "mv1"), Identifier.of(NAMESPACE, "mv2"));
    verify(mockTablesApi)
        .updateTable("test_catalog.test_schema.mv1", new UpdateTable().newName("mv2"));
  }

  @Test
  public void testRenameViewMapsServerErrors() throws Exception {
    Identifier source = Identifier.of(NAMESPACE, "mv1");
    Identifier target = Identifier.of(NAMESPACE, "mv2");
    ApiException notFound = new ApiException(404, "Not Found");
    ApiException alreadyExists =
        new ApiException(
            400,
            "Bad Request",
            null,
            "{\"error_code\":\"TABLE_ALREADY_EXISTS\",\"message\":\"m\"}");
    when(mockTablesApi.updateTable(any(), any())).thenThrow(notFound).thenThrow(alreadyExists);
    // Spark's view exceptions take no cause, so the server's error is kept as suppressed.
    assertThatThrownBy(() -> proxyViews.renameView(source, target))
        .isInstanceOf(NoSuchViewException.class)
        .hasMessageContaining("mv1")
        .satisfies(t -> assertThat(t.getSuppressed()).containsExactly(notFound));
    assertThatThrownBy(() -> proxyViews.renameView(source, target))
        .isInstanceOf(ViewAlreadyExistsException.class)
        .hasMessageContaining("mv2")
        .satisfies(t -> assertThat(t.getSuppressed()).containsExactly(alreadyExists));
  }

  @Test
  public void testRenameViewRejectsTargetInOtherSchema() {
    assertThatThrownBy(
            () ->
                proxyViews.renameView(
                    Identifier.of(NAMESPACE, "mv1"), Identifier.of(new String[] {"other"}, "mv2")))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("another catalog or schema");
    verifyNoInteractions(mockTablesApi);
  }

  @Test
  public void testRenameViewRejectsPathStyleSourceWithoutRpc() {
    Identifier pathSource = Identifier.of(NAMESPACE, "/tmp/foo");
    assertThatThrownBy(() -> proxyViews.renameView(pathSource, Identifier.of(NAMESPACE, "mv2")))
        .isInstanceOf(NoSuchViewException.class);
    verifyNoInteractions(mockTablesApi);
  }

  @Test
  public void testCreateViewDropsFunctionDependencies() throws Exception {
    // UC OSS does not persist function dependencies, so toUcDependencyList silently drops them.
    // Pin that the lossy drop is intentional: a View carrying both a table dep and a function
    // dep must produce a CreateTable payload containing only the table dep.
    View view =
        new View.Builder()
            .withColumns(new Column[] {Column.create("c", DataTypes.StringType, true)})
            .withProperties(
                Map.of(TableCatalog.PROP_TABLE_TYPE, TableSummary.METRIC_VIEW_TABLE_TYPE))
            .withQueryText("version: \"0.1\"")
            .withCurrentCatalog(CATALOG_NAME)
            .withCurrentNamespace(NAMESPACE)
            .withViewDependencies(
                org.apache.spark.sql.connector.catalog.DependencyList.of(
                    new org.apache.spark.sql.connector.catalog.Dependency[] {
                      org.apache.spark.sql.connector.catalog.Dependency.table(
                          new String[] {"test_catalog", "test_schema", "events"}),
                      org.apache.spark.sql.connector.catalog.Dependency.function(
                          new String[] {"test_catalog", "test_schema", "my_udf"})
                    }))
            .build();

    TableInfo ucMetricView =
        new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("mv1")
            .tableType(TableType.METRIC_VIEW)
            .viewDefinition(view.queryText());
    when(mockTablesApi.createTable(any(CreateTable.class))).thenReturn(ucMetricView);
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.mv1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucMetricView);

    proxyViews.createView(Identifier.of(NAMESPACE, "mv1"), view);

    ArgumentCaptor<CreateTable> captor = ArgumentCaptor.forClass(CreateTable.class);
    verify(mockTablesApi).createTable(captor.capture());
    List<Dependency> sentDeps = captor.getValue().getViewDependencies().getDependencies();
    // Only the table dependency survives; the function dependency was dropped.
    assertThat(sentDeps).hasSize(1);
    assertThat(sentDeps.get(0).getTable().getTableFullName())
        .isEqualTo("test_catalog.test_schema.events");
  }

  @Test
  public void testCreateViewMapsConflictToViewAlreadyExistsException() throws Exception {
    when(mockTablesApi.createTable(any(CreateTable.class)))
        .thenThrow(new ApiException(409, "conflict"));

    View view =
        new View.Builder()
            .withColumns(new Column[] {Column.create("c", DataTypes.StringType, true)})
            .withProperties(
                Map.of(TableCatalog.PROP_TABLE_TYPE, TableSummary.METRIC_VIEW_TABLE_TYPE))
            .withQueryText("version: \"0.1\"")
            .withCurrentCatalog(CATALOG_NAME)
            .withCurrentNamespace(NAMESPACE)
            .build();

    assertThatThrownBy(() -> proxyViews.createView(Identifier.of(NAMESPACE, "mv1"), view))
        .isInstanceOf(ViewAlreadyExistsException.class);
  }

  /**
   * The UC REST API reports a name collision as 400 TABLE_ALREADY_EXISTS (legacy status). Mapping
   * it lets `CREATE OR REPLACE VIEW` over a table surface Spark's table-is-not-a-view error.
   */
  @Test
  public void testCreateViewMapsLegacyTableAlreadyExistsToViewAlreadyExistsException()
      throws Exception {
    when(mockTablesApi.createTable(any(CreateTable.class)))
        .thenThrow(
            new ApiException(
                400, "bad request", null, "{\"error_code\":\"TABLE_ALREADY_EXISTS\"}"));

    assertThatThrownBy(
            () -> proxyViews.createView(Identifier.of(NAMESPACE, "v1"), plainViewBuilder().build()))
        .isInstanceOf(ViewAlreadyExistsException.class);
  }

  @Test
  public void testCreateViewPreservesOtherBadRequestErrors() throws Exception {
    // Explicit (empty) dependencies skip query-text derivation, which needs an active session.
    View view =
        plainViewBuilder()
            .withViewDependencies(
                org.apache.spark.sql.connector.catalog.DependencyList.of(
                    new org.apache.spark.sql.connector.catalog.Dependency[0]))
            .build();
    for (String body :
        Arrays.asList(
            null,
            "not JSON",
            "{\"error_code\":\"INVALID_ARGUMENT\",\"message\":\"Invalid name:"
                + " TABLE_ALREADY_EXISTS\"}")) {
      ApiException error = new ApiException(400, "bad request", null, body);
      doThrow(error).when(mockTablesApi).createTable(any(CreateTable.class));

      assertThatThrownBy(() -> proxyViews.createView(Identifier.of(NAMESPACE, "v1"), view))
          .isSameAs(error);
    }
  }

  @Test
  public void testCreateViewMapsMissingSchemaToNoSuchNamespaceException() throws Exception {
    View view = plainViewBuilder().build();
    Identifier ident = Identifier.of(NAMESPACE, "v1");
    ApiException tableNotFound = UCProxySuite.notFound("TABLE_NOT_FOUND");
    when(mockSchemasApi.getSchema(CATALOG_NAME + "." + SCHEMA_NAME, false))
        .thenThrow(UCProxySuite.notFound("SCHEMA_NOT_FOUND"));
    when(mockTablesApi.createTable(any(CreateTable.class)))
        .thenThrow(UCProxySuite.notFound("SCHEMA_NOT_FOUND"))
        .thenThrow(tableNotFound);

    assertThatThrownBy(() -> proxyViews.createView(ident, view))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining("`" + CATALOG_NAME + "`.`" + SCHEMA_NAME + "`");
    assertThatThrownBy(() -> proxyViews.createView(ident, view)).isSameAs(tableNotFound);
  }

  /**
   * The server also reports SCHEMA_NOT_FOUND for a view dependency in a missing schema. When the
   * view's own schema exists, that error is passed on instead of naming the view's schema.
   */
  @Test
  public void testCreateViewPassesOnMissingDependencySchema() throws Exception {
    View view = plainViewBuilder().build();
    ApiException dependencySchemaNotFound = UCProxySuite.notFound("SCHEMA_NOT_FOUND");
    when(mockSchemasApi.getSchema(CATALOG_NAME + "." + SCHEMA_NAME, false))
        .thenReturn(
            new SchemaInfo().catalogName(CATALOG_NAME).name(SCHEMA_NAME).properties(Map.of()));
    when(mockTablesApi.createTable(any(CreateTable.class))).thenThrow(dependencySchemaNotFound);

    assertThatThrownBy(() -> proxyViews.createView(Identifier.of(NAMESPACE, "v1"), view))
        .isSameAs(dependencySchemaNotFound);
  }

  @Test
  public void testCreateTableMapsConflictToTableAlreadyExistsException() throws Exception {
    when(mockTablesApi.createTable(any(CreateTable.class)))
        .thenThrow(new ApiException(409, "conflict"));

    // The 4-arg createTable method asserts a non-null storage location, so the test must
    // set PROP_LOCATION on the TableInfo for the 409-mapping path to be reached.
    org.apache.spark.sql.connector.catalog.TableInfo sparkInfo =
        new org.apache.spark.sql.connector.catalog.TableInfo.Builder()
            .withColumns(new Column[] {Column.create("c", DataTypes.StringType, true)})
            .withProperties(
                Map.of(
                    TableCatalog.PROP_PROVIDER, "parquet",
                    TableCatalog.PROP_LOCATION, "/tmp/uc-proxy-suite/t1"))
            .build();

    assertThatThrownBy(() -> proxy.createTable(Identifier.of(NAMESPACE, "t1"), sparkInfo))
        .isInstanceOf(TableAlreadyExistsException.class);
  }

  // -- listTableSummaries tests (SHOW TABLES metadata-only path; LC-15627) --

  @Test
  public void testListTableSummariesReturnsTablesOnlyWithoutLoadingAnyTable() throws Exception {
    // SHOW TABLES must stay metadata-only: build each summary from the single listTables RPC row
    // (using its tableType), excluding view-like rows, and never call getTable/loadTable -- which
    // is what vends per-table storage credentials and 400s on a non-externalizable managed table.
    ListTablesResponse response =
        new ListTablesResponse()
            .tables(
                List.of(
                    new TableInfo().name("managed1").tableType(TableType.MANAGED),
                    new TableInfo().name("external1").tableType(TableType.EXTERNAL),
                    new TableInfo().name("mv1").tableType(TableType.METRIC_VIEW)))
            .nextPageToken(null);
    when(mockTablesApi.listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(response);

    TableSummary[] result = proxyRelations.listTableSummaries(NAMESPACE);

    // Only the two real tables, view-like rows excluded (they are contributed by listViews).
    assertThat(result).hasSize(2);
    assertThat(result[0].identifier()).isEqualTo(Identifier.of(NAMESPACE, "managed1"));
    assertThat(result[0].tableType()).isEqualTo(TableSummary.MANAGED_TABLE_TYPE);
    assertThat(result[1].identifier()).isEqualTo(Identifier.of(NAMESPACE, "external1"));
    assertThat(result[1].tableType()).isEqualTo(TableSummary.EXTERNAL_TABLE_TYPE);

    // The regression guard: no per-table load, so no credential vend can 400 the listing.
    verify(mockTablesApi, org.mockito.Mockito.never())
        .getTable(
            org.mockito.ArgumentMatchers.anyString(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            /* includeBrowse= */ org.mockito.ArgumentMatchers.any());
  }

  @Test
  public void testListTableSummariesMapsStreamingTableToManagedAndUnknownToForeign()
      throws Exception {
    // STREAMING_TABLE summarizes as MANAGED: the load path fetches it with
    // readStreamingTableAsManaged=true, so getUCTableLike -> loadV1Table classifies it as
    // CatalogTableType.MANAGED (see #1017); the summary stays consistent with that. Any other
    // non-view kind falls back to FOREIGN, mirroring Spark's default absent-PROP_TABLE_TYPE path.
    ListTablesResponse response =
        new ListTablesResponse()
            .tables(
                List.of(
                    new TableInfo().name("st1").tableType(TableType.STREAMING_TABLE),
                    new TableInfo().name("unknown1").tableType(TableType.UNKNOWN_DEFAULT_OPEN_API)))
            .nextPageToken(null);
    when(mockTablesApi.listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(response);

    TableSummary[] result = proxyRelations.listTableSummaries(NAMESPACE);

    assertThat(result).hasSize(2);
    assertThat(result[0].identifier()).isEqualTo(Identifier.of(NAMESPACE, "st1"));
    assertThat(result[0].tableType()).isEqualTo(TableSummary.MANAGED_TABLE_TYPE);
    assertThat(result[1].identifier()).isEqualTo(Identifier.of(NAMESPACE, "unknown1"));
    assertThat(result[1].tableType()).isEqualTo(TableSummary.FOREIGN_TABLE_TYPE);
  }

  @Test
  public void testListRelationSummariesUnionsTablesAndViewsMetadataOnly() throws Exception {
    // Full SHOW TABLES path: Spark's default listRelationSummaries unions listTableSummaries
    // (tables) with listViews (views). Both are served from the list RPC, no getTable/loadTable.
    ListTablesResponse response =
        new ListTablesResponse()
            .tables(
                List.of(
                    new TableInfo().name("managed1").tableType(TableType.MANAGED),
                    new TableInfo().name("mv1").tableType(TableType.METRIC_VIEW)))
            .nextPageToken(null);
    when(mockTablesApi.listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(response);

    TableSummary[] result = proxyRelations.listRelationSummaries(NAMESPACE);

    // Tables first (from listTableSummaries), then views (from listViews) per the default's order.
    assertThat(result).hasSize(2);
    assertThat(result[0].identifier()).isEqualTo(Identifier.of(NAMESPACE, "managed1"));
    assertThat(result[0].tableType()).isEqualTo(TableSummary.MANAGED_TABLE_TYPE);
    assertThat(result[1].identifier()).isEqualTo(Identifier.of(NAMESPACE, "mv1"));
    assertThat(result[1].tableType()).isEqualTo(TableSummary.VIEW_TABLE_TYPE);

    verify(mockTablesApi, org.mockito.Mockito.never())
        .getTable(
            org.mockito.ArgumentMatchers.anyString(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            /* includeBrowse= */ org.mockito.ArgumentMatchers.any());
  }

  @Test
  public void testUCSingleCatalogListTableSummariesDelegatesToUcProxy() throws Exception {
    // UCSingleCatalog routes summaries straight to ucProxy (bypassing the delegate/Delta chain),
    // like the listViews delegate -- so the credential-free override is used even with Delta wired.
    ListTablesResponse response =
        new ListTablesResponse()
            .tables(List.of(new TableInfo().name("managed1").tableType(TableType.MANAGED)))
            .nextPageToken(null);
    when(mockTablesApi.listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(response);

    // A delegate that would fail if consulted for the listing -- proves ucProxy is used instead.
    TableCatalog delegate = org.mockito.Mockito.mock(TableCatalog.class);
    when(delegate.listTableSummaries(org.mockito.ArgumentMatchers.any()))
        .thenThrow(new AssertionError("delegate.listTableSummaries must not be called"));

    UCSingleCatalog catalog = new UCSingleCatalog();
    setCatalogField(catalog, "delegate", delegate);
    setCatalogField(catalog, "ucProxy", proxyRelations);

    TableSummary[] result = ((RelationCatalog) catalog).listTableSummaries(NAMESPACE);

    assertThat(result).hasSize(1);
    assertThat(result[0].identifier()).isEqualTo(Identifier.of(NAMESPACE, "managed1"));
    assertThat(result[0].tableType()).isEqualTo(TableSummary.MANAGED_TABLE_TYPE);
    verify(mockTablesApi, org.mockito.Mockito.never())
        .getTable(
            org.mockito.ArgumentMatchers.anyString(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            /* includeBrowse= */ org.mockito.ArgumentMatchers.any());
  }

  // -- Plain SQL views (TableType.VIEW) --

  @Test
  public void testListViewsIncludesPlainViews() throws Exception {
    ListTablesResponse response =
        new ListTablesResponse()
            .tables(
                List.of(
                    new TableInfo().name("t1").tableType(TableType.EXTERNAL),
                    new TableInfo().name("v1").tableType(TableType.VIEW),
                    new TableInfo().name("mv1").tableType(TableType.METRIC_VIEW)))
            .nextPageToken(null);
    when(mockTablesApi.listTables(
            eq(CATALOG_NAME), eq(SCHEMA_NAME), eq(0), isNull(), /* includeBrowse= */ eq(false)))
        .thenReturn(response);

    assertThat(proxyViews.listViews(NAMESPACE))
        .containsExactly(Identifier.of(NAMESPACE, "v1"), Identifier.of(NAMESPACE, "mv1"));
    // The same rows: plain view is view-like, so listTables must exclude it.
    assertThat(proxy.listTables(NAMESPACE)).containsExactly(Identifier.of(NAMESPACE, "t1"));
  }

  @Test
  public void testCreatePlainViewOmitsDependenciesWhenDerivationFails() throws Exception {
    // Spark leaves `viewDependencies()` null for a plain view. The connector then derives lineage
    // from the query text; on failure it must send NO dependency list (null), not an empty one --
    // an empty list would persist "no dependencies", wrong for a view that reads tables. This
    // pure-mock suite has no active SparkSession, so derivation always fails here, exercising that
    // fallback. (Successful derivation is covered end-to-end by UCViewDDLIntegrationTest.)
    View view = plainViewBuilder().build();

    TableInfo ucView = stubPlainView();
    when(mockTablesApi.createTable(any(CreateTable.class))).thenReturn(ucView);

    View loaded = proxyViews.createView(Identifier.of(NAMESPACE, "v1"), view);

    ArgumentCaptor<CreateTable> captor = ArgumentCaptor.forClass(CreateTable.class);
    verify(mockTablesApi).createTable(captor.capture());
    CreateTable request = captor.getValue();
    assertThat(request.getTableType()).isEqualTo(TableType.VIEW);
    assertThat(request.getViewDefinition()).isEqualTo(PLAIN_VIEW_QUERY);
    assertThat(request.getViewDependencies()).isNull();
    assertThat(loaded.queryText()).isEqualTo(PLAIN_VIEW_QUERY);
    assertThat(loaded.properties().get(TableCatalog.PROP_TABLE_TYPE))
        .isEqualTo(TableSummary.VIEW_TABLE_TYPE);
  }

  /** A view keeps an {@code option.} key named like a reserved one, and not the reserved key. */
  @Test
  public void testCreateViewKeepsOptionKeyNamedLikeReservedKey() throws Exception {
    View view =
        plainViewBuilder()
            .withProperties(
                Map.of(
                    TableCatalog.PROP_TABLE_TYPE,
                    TableSummary.VIEW_TABLE_TYPE,
                    TableCatalog.PROP_COMMENT,
                    "Daily rows",
                    "option.comment",
                    "#"))
            .build();
    TableInfo ucView = stubPlainView();
    when(mockTablesApi.createTable(any(CreateTable.class))).thenReturn(ucView);

    proxyViews.createView(Identifier.of(NAMESPACE, "v1"), view);

    ArgumentCaptor<CreateTable> captor = ArgumentCaptor.forClass(CreateTable.class);
    verify(mockTablesApi).createTable(captor.capture());
    assertThat(captor.getValue().getComment()).isEqualTo("Daily rows");
    assertThat(captor.getValue().getProperties())
        .containsEntry("option.comment", "#")
        .doesNotContainKeys(TableCatalog.PROP_COMMENT, TableCatalog.PROP_TABLE_TYPE);
  }

  @Test
  public void testLoadRelationForPlainViewReturnsView() throws Exception {
    stubPlainView();

    Relation relation = proxyRelations.loadRelation(Identifier.of(NAMESPACE, "v1"));

    assertThat(relation).isInstanceOf(View.class);
    View view = (View) relation;
    assertThat(view.queryText()).isEqualTo(PLAIN_VIEW_QUERY);
    assertThat(view.properties().get(TableCatalog.PROP_TABLE_TYPE))
        .isEqualTo(TableSummary.VIEW_TABLE_TYPE);
  }

  @Test
  public void testLoadTableRejectsPlainView() throws Exception {
    stubPlainView();

    assertThatThrownBy(() -> proxy.loadTable(Identifier.of(NAMESPACE, "v1")))
        .isInstanceOf(NoSuchTableException.class);
  }

  @Test
  public void testDropViewDeletesPlainView() throws Exception {
    stubPlainView();

    boolean dropped = proxyViews.dropView(Identifier.of(NAMESPACE, "v1"));

    assertThat(dropped).isTrue();
    verify(mockTablesApi).deleteTable(eq("test_catalog.test_schema.v1"));
  }

  @Test
  public void testViewPathsRejectEmptyNamespaceBeforeAnyRpc() {
    String[] empty = new String[0];
    View view = plainViewBuilder().build();

    assertThatThrownBy(() -> proxyViews.listViews(empty))
        .isInstanceOf(ApiException.class)
        .hasMessage("Empty namespaces are not supported: name a schema, as in catalog.schema");
    assertThatThrownBy(() -> proxyRelations.listTableSummaries(empty))
        .isInstanceOf(ApiException.class)
        .hasMessage("Empty namespaces are not supported: name a schema, as in catalog.schema");
    assertThatThrownBy(() -> proxyViews.createView(Identifier.of(empty, "v1"), view))
        .isInstanceOf(ApiException.class)
        .hasMessage(
            "Empty namespaces are not supported: name a schema for v1, as in catalog.schema.v1");
    verifyNoInteractions(mockTablesApi);
  }

  /**
   * A view created while a UC catalog is current records that catalog and schema default as its
   * creation context, which Spark uses to resolve the view's unqualified names when it is read.
   */
  @Test
  public void testCreateViewRecordsDefaultSchemaAsCreationContext() throws Exception {
    TableInfo ucView = plainViewRow();
    AtomicReference<CreateTable> created = new AtomicReference<>();
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.v1"), anyBoolean(), anyBoolean(), anyBoolean()))
        .thenAnswer(
            invocation -> {
              if (created.get() == null) {
                throw new ApiException(404, "Not Found");
              }
              return ucView;
            });
    when(mockTablesApi.createTable(any(CreateTable.class)))
        .thenAnswer(
            invocation -> {
              created.set(invocation.getArgument(0));
              return ucView;
            });
    SparkSession spark = sessionWithCatalog(CATALOG_NAME);
    try {
      routeToProxy(spark, CATALOG_NAME, (UCProxy) fixture.proxyObj);
      spark.sql("SET CATALOG " + CATALOG_NAME);

      spark.sql("CREATE VIEW test_catalog.test_schema.v1 AS " + PLAIN_VIEW_QUERY);

      assertThat(created.get().getProperties())
          .containsEntry("view.catalogAndNamespace.numParts", "2")
          .containsEntry("view.catalogAndNamespace.part.0", CATALOG_NAME)
          .containsEntry("view.catalogAndNamespace.part.1", "default");
    } finally {
      spark.stop();
    }
  }

  // -- schema mode round-trip --

  @Test
  public void testCreateViewPersistsSchemaMode() throws Exception {
    stubPlainView();
    proxyViews.createView(
        Identifier.of(NAMESPACE, "v1"), plainViewBuilder().withSchemaMode("BINDING").build());

    ArgumentCaptor<CreateTable> captor = ArgumentCaptor.forClass(CreateTable.class);
    verify(mockTablesApi).createTable(captor.capture());
    assertThat(captor.getValue().getProperties())
        .containsEntry(CatalogTable.VIEW_SCHEMA_MODE(), "BINDING");
  }

  @Test
  public void testCreateViewOmitsUnsupportedSchemaMode() throws Exception {
    // UNSUPPORTED is the metric-view sentinel, not a persistable mode.
    stubPlainView();
    proxyViews.createView(
        Identifier.of(NAMESPACE, "v1"), plainViewBuilder().withSchemaMode("UNSUPPORTED").build());

    ArgumentCaptor<CreateTable> captor = ArgumentCaptor.forClass(CreateTable.class);
    verify(mockTablesApi).createTable(captor.capture());
    assertThat(captor.getValue().getProperties())
        .doesNotContainKey(CatalogTable.VIEW_SCHEMA_MODE());
  }

  @Test
  public void testLoadViewRestoresPersistedSchemaMode() throws Exception {
    stubPlainView().properties(Map.of(CatalogTable.VIEW_SCHEMA_MODE(), "BINDING"));

    View loaded = proxyViews.loadView(Identifier.of(NAMESPACE, "v1"));

    assertThat(loaded.schemaMode()).isEqualTo("BINDING");
    // Surfaced via schemaMode(); the raw key must not leak into properties() (double-count guard).
    assertThat(loaded.properties()).doesNotContainKey(CatalogTable.VIEW_SCHEMA_MODE());
  }

  @Test
  public void testLoadViewDefaultsSchemaModeToCompensationWhenAbsent() throws Exception {
    stubPlainView();

    assertThat(proxyViews.loadView(Identifier.of(NAMESPACE, "v1")).schemaMode())
        .isEqualTo("COMPENSATION");
  }

  private static final String PLAIN_VIEW_QUERY = "SELECT 1 AS c";

  /** A plain-view builder matching {@link #stubPlainView()} (single int column {@code c}). */
  private View.Builder plainViewBuilder() {
    return new View.Builder()
        .withColumns(new Column[] {Column.create("c", DataTypes.IntegerType, true)})
        .withProperties(Map.of(TableCatalog.PROP_TABLE_TYPE, TableSummary.VIEW_TABLE_TYPE))
        .withQueryText(PLAIN_VIEW_QUERY)
        .withCurrentCatalog(CATALOG_NAME)
        .withCurrentNamespace(NAMESPACE);
  }

  /** Builds a UC {@code VIEW} row named {@code v1} and stubs {@code getTable} to return it. */
  private TableInfo stubPlainView() throws Exception {
    TableInfo ucView = plainViewRow();
    when(mockTablesApi.getTable(
            eq("test_catalog.test_schema.v1"), eq(true), eq(true), /* includeBrowse= */ eq(false)))
        .thenReturn(ucView);
    return ucView;
  }

  /** Builds a UC {@code VIEW} row named {@code v1} matching {@link #plainViewBuilder()}. */
  private static TableInfo plainViewRow() {
    return new TableInfo()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .name("v1")
            .tableType(TableType.VIEW)
            .viewDefinition(PLAIN_VIEW_QUERY)
            .columns(
                List.of(
                    new ColumnInfo()
                        .name("c")
                        .typeName(ColumnTypeName.INT)
                        .typeText("int")
                        .typeJson(
                            "{\"name\":\"c\",\"type\":\"integer\",\"nullable\":true,"
                                + "\"metadata\":{}}")
                        .nullable(true)
                        .position(0)));
  }

}
