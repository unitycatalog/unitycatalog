package io.unitycatalog.spark;

import static io.unitycatalog.spark.DeltaVersionUtils.MIN_DELTA_VERSION_FOR_UC_DELTA_API;
import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.auth.TokenProvider;
import io.unitycatalog.client.model.CreateStagingTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.StagingTableInfo;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.hadoop.internal.CredPropsUtil;
import io.unitycatalog.hadoop.internal.auth.GcsCredential;
import io.unitycatalog.hadoop.internal.auth.GenericCredentialFetcher;
import java.lang.reflect.Field;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.StagedTable;
import org.apache.spark.sql.connector.catalog.StagingTableCatalog;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.TableWritePrivilege;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

/** Tests that stageCreate delegates to the underlying StagingTableCatalog. */
public class UCSingleCatalogStagingTableTest {

  private static final Identifier IDENT = Identifier.of(new String[] {"schema"}, "table");
  private static final StructType SCHEMA = new StructType().add("id", DataTypes.IntegerType, false);
  private static final Transform[] PARTITIONS = new Transform[0];
  // PROP_EXTERNAL bypasses the managed-table path in prepareTableProperties.
  private static final Map<String, String> PROPS = Map.of(TableCatalog.PROP_EXTERNAL, "true");
  private static final Map<String, String> MANAGED_DELTA_PROPS =
      Map.of(
          TableCatalog.PROP_PROVIDER,
          "delta",
          UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
          UCTableProperties.DELTA_CATALOG_MANAGED_VALUE);
  private static final Map<String, String> MANAGED_DELTA_REPLACE_OVERRIDE_PROPS =
      Map.of(
          TableCatalog.PROP_PROVIDER,
          "delta",
          UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
          "disabled");
  private static final Map<String, String> REPLACE_DELTA_PROPS =
      Map.of(TableCatalog.PROP_PROVIDER, "delta");
  private static final String EXTERNAL_LOCATION = "file:///tmp/uc-external-table";
  private static final String MANAGED_LOCATION = "file:///tmp/uc-managed-table";
  private static final String NEW_LOCATION = "gs://bucket/new-location";

  private static final class ManagedReplaceMocks {
    final TablesApi tablesApi = mock(TablesApi.class);
    final StagedTable staged = mock(StagedTable.class);
  }

  private UCSingleCatalog catalog;
  private StagingTableCatalog mockDelegate;

  @BeforeEach
  public void setUp() throws Exception {
    catalog = new UCSingleCatalog();
    mockDelegate = mock(StagingTableCatalog.class);
    setDelegate(catalog, mockDelegate);
    setField(
        catalog, "tokenProvider", TokenProvider.create(Map.of("type", "static", "token", "tok")));
    GenericCredentialFetcher mockFetcher = mock(GenericCredentialFetcher.class);
    when(mockFetcher.createCredentials())
        .thenReturn(singletonList(new GcsCredential("token", Long.MAX_VALUE, null)));
    CredPropsUtil.genericCredFetcherFactory = (apiClient, conf) -> mockFetcher;
  }

  @Test
  public void testLoadTableRejectsNonDeltaPathBeforeDelegate() throws Exception {
    Identifier path =
        Identifier.of(new String[] {"parquet"}, "s3://bucket/tenants/t1/input/file.parquet");

    assertThatThrownBy(() -> catalog.loadTable(path)).isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> catalog.loadTable(path, "v1"))
        .isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> catalog.loadTable(path, 123L))
        .isInstanceOf(NoSuchTableException.class);
    assertThat(catalog.tableExists(path)).isFalse();

    verify(mockDelegate, never()).loadTable(path);
    verify(mockDelegate, never()).loadTable(path, "v1");
    verify(mockDelegate, never()).loadTable(path, 123L);
    verify(mockDelegate, never()).tableExists(path);
  }

  @Test
  public void testLoadTableDelegatesDeltaPath() throws Exception {
    Identifier path = Identifier.of(new String[] {"DeLtA"}, "/tmp/delta-table");
    Table expected = mock(Table.class);
    when(mockDelegate.loadTable(path)).thenReturn(expected);
    when(mockDelegate.tableExists(path)).thenReturn(true);

    assertThat(catalog.loadTable(path)).isSameAs(expected);
    assertThat(catalog.tableExists(path)).isTrue();
    verify(mockDelegate).loadTable(path);
    verify(mockDelegate).tableExists(path);
  }

  @Test
  public void testLoadTableDelegatesIcebergPath() throws Exception {
    Identifier path = Identifier.of(new String[] {"IceBerg"}, "s3://bucket/iceberg-table");
    Table expected = mock(Table.class);
    when(mockDelegate.loadTable(path)).thenReturn(expected);
    when(mockDelegate.tableExists(path)).thenReturn(true);

    assertThat(catalog.loadTable(path)).isSameAs(expected);
    assertThat(catalog.tableExists(path)).isTrue();
    verify(mockDelegate).loadTable(path);
    verify(mockDelegate).tableExists(path);
  }

  @Test
  public void testLoadTableRejectsNestedNamespaceWithExplicitError() throws Exception {
    Identifier nested = Identifier.of(new String[] {"a", "b"}, "t");
    when(mockDelegate.tableExists(nested)).thenReturn(false);

    assertThatThrownBy(() -> catalog.loadTable(nested))
        .isInstanceOf(ApiException.class)
        .hasMessageContaining("Nested namespaces are not supported");
    assertThat(catalog.tableExists(nested)).isFalse();

    verify(mockDelegate, never()).loadTable(nested);
    verify(mockDelegate).tableExists(nested);
  }

  @ParameterizedTest(name = "deltaApiReady={0}")
  @ValueSource(booleans = {true, false})
  public void testEmptyNamespaceIsRejectedBeforeDelegate(boolean deltaApiReady) throws Exception {
    setDeltaApiReady(deltaApiReady);
    Identifier unqualified = Identifier.of(new String[0], "t");
    Column[] columns = {Column.create("id", DataTypes.IntegerType)};
    List<ThrowingCallable> calls =
        List.of(
            () -> catalog.createTable(unqualified, columns, PARTITIONS, MANAGED_DELTA_PROPS),
            () -> catalog.stageCreate(unqualified, SCHEMA, PARTITIONS, MANAGED_DELTA_PROPS),
            () -> catalog.stageReplace(unqualified, SCHEMA, PARTITIONS, REPLACE_DELTA_PROPS),
            () ->
                catalog.stageCreateOrReplace(unqualified, SCHEMA, PARTITIONS, REPLACE_DELTA_PROPS));

    for (ThrowingCallable call : calls) {
      assertThatThrownBy(call)
          .isInstanceOf(ApiException.class)
          .hasMessage(
              "Empty namespaces are not supported: name a schema for t, as in catalog.schema.t");
    }
    List<ThrowingCallable> loads =
        List.of(
            () -> catalog.loadTable(unqualified),
            () -> catalog.loadTable(unqualified, "v1"),
            () -> catalog.loadTable(unqualified, 123L),
            () -> catalog.loadTable(unqualified, Set.of(TableWritePrivilege.INSERT)));
    for (ThrowingCallable load : loads) {
      assertThatThrownBy(load).isExactlyInstanceOf(NoSuchTableException.class);
    }

    verifyNoInteractions(mockDelegate);
  }

  @AfterEach
  public void tearDown() {
    CredPropsUtil.genericCredFetcherFactory = GenericCredentialFetcher::create;
  }

  @Test
  public void testStageCreateDelegatesToUnderlyingCatalog() throws Exception {
    StagedTable staged = mock(StagedTable.class);
    when(mockDelegate.stageCreate(eq(IDENT), eq(SCHEMA), any(), any())).thenReturn(staged);

    StagedTable result = catalog.stageCreate(IDENT, SCHEMA, PARTITIONS, PROPS);

    verify(mockDelegate).stageCreate(eq(IDENT), eq(SCHEMA), any(), any());
    assertThat(result).isSameAs(staged);
  }

  @Test
  public void testAlterTableDelegatesToUnderlyingCatalog() throws Exception {
    Table table = mock(Table.class);
    TableChange change = TableChange.setProperty("custom.key", "custom.value");
    when(mockDelegate.alterTable(IDENT, change)).thenReturn(table);

    Table result = catalog.alterTable(IDENT, new TableChange[] {change});

    verify(mockDelegate).alterTable(IDENT, change);
    assertThat(result).isSameAs(table);
  }

  @Test
  public void testAlterTableDelegatesRenameColumn() throws Exception {
    setDeltaApiReady(true);
    Table table = mock(Table.class);
    TableChange change = TableChange.renameColumn(new String[] {"old_name"}, "new_name");
    when(mockDelegate.alterTable(IDENT, change)).thenReturn(table);

    Table result = catalog.alterTable(IDENT, new TableChange[] {change});

    verify(mockDelegate).alterTable(IDENT, change);
    assertThat(result).isSameAs(table);
  }

  @Test
  public void testAlterTableRejectsRenameColumnOfManagedTableWithoutDeltaApi() throws Exception {
    setDeltaApiReady(false);
    mockExistingTableLookup(existingDeltaTableInfo(TableType.MANAGED, null));
    TableChange change = TableChange.renameColumn(new String[] {"old_name"}, "new_name");

    assertThatThrownBy(() -> catalog.alterTable(IDENT, new TableChange[] {change}))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("requires the Delta REST API");

    verify(mockDelegate, never()).alterTable(any(), any(TableChange[].class));
  }

  @Test
  public void testAlterTableDelegatesRenameColumnOfExternalTableWithoutDeltaApi() throws Exception {
    setDeltaApiReady(false);
    mockExistingTableLookup(existingDeltaTableInfo(TableType.EXTERNAL, null));
    mockTableWithColumns("old_name");
    Table table = mock(Table.class);
    TableChange change = TableChange.renameColumn(new String[] {"old_name"}, "new_name");
    when(mockDelegate.alterTable(IDENT, change)).thenReturn(table);

    Table result = catalog.alterTable(IDENT, new TableChange[] {change});

    verify(mockDelegate).alterTable(IDENT, change);
    assertThat(result).isSameAs(table);
  }

  @Test
  public void testAlterTableDelegatesRenameColumnOfMissingTableWithoutDeltaApi() throws Exception {
    setDeltaApiReady(false);
    TablesApi tablesApi = mock(TablesApi.class);
    mockMissingTableLookup(tablesApi);
    mockTableWithColumns("old_name");
    Table table = mock(Table.class);
    TableChange change = TableChange.renameColumn(new String[] {"old_name"}, "new_name");
    when(mockDelegate.alterTable(IDENT, change)).thenReturn(table);

    Table result = catalog.alterTable(IDENT, new TableChange[] {change});

    verify(mockDelegate).alterTable(IDENT, change);
    assertThat(result).isSameAs(table);
  }

  @Test
  public void testAlterTableDelegatesRenameColumnOfPathTableWithoutDeltaApi() throws Exception {
    setDeltaApiReady(false);
    // Whatever UC would report for the path, a path table is not a UC managed table.
    TablesApi tablesApi = mock(TablesApi.class);
    when(tablesApi.getTable(any(), anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(existingDeltaTableInfo(TableType.MANAGED, null));
    when(mockDelegate.name()).thenReturn("main");
    setField(catalog, "tablesApi", tablesApi);
    setCatalogUri(catalog);
    Identifier pathIdent = Identifier.of(new String[] {"delta"}, "/tmp/path_table");
    Table loaded = mock(Table.class);
    when(loaded.columns())
        .thenReturn(new Column[] {Column.create("old_name", DataTypes.StringType)});
    when(mockDelegate.loadTable(pathIdent)).thenReturn(loaded);
    Table table = mock(Table.class);
    TableChange change = TableChange.renameColumn(new String[] {"old_name"}, "new_name");
    when(mockDelegate.alterTable(pathIdent, change)).thenReturn(table);

    Table result = catalog.alterTable(pathIdent, new TableChange[] {change});

    verify(mockDelegate).alterTable(pathIdent, change);
    assertThat(result).isSameAs(table);
  }

  private static Stream<Arguments> atomicAlterTableChanges() {
    String[] newCol = {"new_col"};
    String[] id = {"id"};
    return Stream.of(
        Arguments.of(
            "two SetProperty",
            new TableChange[] {
              TableChange.setProperty("a", "1"), TableChange.setProperty("b", "2")
            }),
        Arguments.of(
            "two RemoveProperty",
            new TableChange[] {TableChange.removeProperty("a"), TableChange.removeProperty("b")}),
        Arguments.of(
            "two AddColumn",
            new TableChange[] {
              TableChange.addColumn(newCol, DataTypes.IntegerType),
              TableChange.addColumn(new String[] {"other_col"}, DataTypes.StringType)
            }),
        Arguments.of(
            "column changes",
            new TableChange[] {
              TableChange.updateColumnType(id, DataTypes.LongType),
              TableChange.updateColumnComment(id, "comment"),
              TableChange.updateColumnNullability(id, true),
              TableChange.updateColumnComment(new String[] {"name"}, "second"),
              TableChange.updateColumnPosition(
                  new String[] {"name"}, TableChange.ColumnPosition.first())
            }));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("atomicAlterTableChanges")
  public void testAlterTableDelegatesAtomicChanges(String name, TableChange[] changes)
      throws Exception {
    mockTableWithColumns("id", "name");

    catalog.alterTable(IDENT, changes);

    verify(mockDelegate).alterTable(IDENT, changes);
  }

  private static Stream<Arguments> renameWithOtherChanges() {
    String[] id = {"id"};
    return Stream.of(
        Arguments.of(
            "RenameColumn and UpdateColumnComment",
            new TableChange[] {
              TableChange.renameColumn(id, "renamed_id"),
              TableChange.updateColumnComment(new String[] {"name"}, "comment")
            }),
        Arguments.of(
            "RenameColumn and UpdateColumnType",
            new TableChange[] {
              TableChange.renameColumn(id, "renamed_id"),
              TableChange.updateColumnType(id, DataTypes.LongType)
            }),
        Arguments.of(
            "SetProperty and RenameColumn",
            new TableChange[] {
              TableChange.setProperty("k", "v"), TableChange.renameColumn(id, "renamed_id")
            }));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("renameWithOtherChanges")
  public void testAlterTableRejectsRenameWithOtherChanges(String name, TableChange[] changes) {
    assertThatThrownBy(() -> catalog.alterTable(IDENT, changes))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "RENAME COLUMN must be issued as its own ALTER TABLE statement, "
                + "not combined with other changes");
    verifyNoInteractions(mockDelegate);
  }

  private static Stream<Arguments> mixedAlterTableChanges() {
    TableChange setProperty = TableChange.setProperty("k", "v");
    String replaceSafeHint = "spark.databricks.delta.alter.replaceColumns.safe.enabled=true";
    return Stream.of(
        Arguments.of(
            "SetProperty and AddColumn",
            "SetProperty, AddColumn",
            new TableChange[] {
              setProperty, TableChange.addColumn(new String[] {"c"}, DataTypes.IntegerType)
            }),
        Arguments.of(
            "SetProperty and UpdateColumnType",
            "SetProperty, UpdateColumnType",
            new TableChange[] {
              setProperty, TableChange.updateColumnType(new String[] {"id"}, DataTypes.LongType)
            }),
        Arguments.of(
            "SetProperty and RemoveProperty",
            "SetProperty, RemoveProperty",
            new TableChange[] {setProperty, TableChange.removeProperty("other")}),
        Arguments.of(
            "location and another property",
            "SetProperty(location), SetProperty",
            new TableChange[] {
              TableChange.setProperty(TableCatalog.PROP_LOCATION, NEW_LOCATION), setProperty
            }),
        Arguments.of(
            "DeleteColumn and AddColumn that keep a column",
            replaceSafeHint,
            new TableChange[] {
              TableChange.deleteColumn(new String[] {"id"}, false),
              TableChange.addColumn(new String[] {"c"}, DataTypes.IntegerType)
            }),
        Arguments.of(
            "REPLACE COLUMNS without a SparkSession",
            replaceSafeHint,
            new TableChange[] {
              TableChange.deleteColumn(new String[] {"id"}, false),
              TableChange.deleteColumn(new String[] {"name"}, false),
              TableChange.addColumn(new String[] {"new_col"}, DataTypes.IntegerType)
            }));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("mixedAlterTableChanges")
  public void testAlterTableRejectsMixedChanges(
      String name, String expectedMessagePart, TableChange[] changes) throws Exception {
    mockTableWithColumns("id", "name");

    assertThatThrownBy(() -> catalog.alterTable(IDENT, changes))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Apply each kind in its own ALTER TABLE.")
        .hasMessageContaining(expectedMessagePart);
    verify(mockDelegate, never()).alterTable(eq(IDENT), any(TableChange[].class));
  }

  private void mockTableWithColumns(String... names) throws Exception {
    Column[] columns = new Column[names.length];
    for (int i = 0; i < names.length; i++) {
      columns[i] = Column.create(names[i], DataTypes.StringType);
    }
    Table table = mock(Table.class);
    when(table.columns()).thenReturn(columns);
    when(mockDelegate.loadTable(IDENT)).thenReturn(table);
  }

  @Test
  public void testStageCreateFailsWhenDelegateIsNotStagingCatalog() {
    UCSingleCatalog nonStagingCatalog = new UCSingleCatalog();
    setDelegate(nonStagingCatalog, mock(TableCatalog.class));

    assertThatThrownBy(() -> nonStagingCatalog.stageCreate(IDENT, SCHEMA, PARTITIONS, PROPS))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("not supported");
  }

  /**
   * When LOAD_DELTA_CATALOG is false, initialize() sets the delegate to UCProxy directly (a plain
   * TableCatalog, not a StagingTableCatalog). Calling stageCreate should throw
   * UnsupportedOperationException because UCProxy does not implement StagingTableCatalog.
   */
  @Test
  public void testStageCreateFailWhenNoDeltaCatalog() {
    UCSingleCatalog.LOAD_DELTA_CATALOG().set(false);
    try {
      UCSingleCatalog proxyCatalog = new UCSingleCatalog();

      proxyCatalog.initialize(
          "proxyCatalog",
          new CaseInsensitiveStringMap(
              Map.of("uri", "http://localhost:0", "token", "dummy-token")));

      assertThatThrownBy(() -> proxyCatalog.stageCreate(IDENT, SCHEMA, PARTITIONS, PROPS))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessageContaining("CREATE TABLE AS SELECT (CTAS) is not supported");
    } finally {
      UCSingleCatalog.LOAD_DELTA_CATALOG().set(true);
    }
  }

  @Test
  public void testStageCreateOrReplaceMissingManagedTableUsesManagedCreatePath() throws Exception {
    // Use a recognized scheme (gs) so the credential fetch path actually runs, then mock the
    // GenericCredentialFetcher factory so the test runs without a real UC server. file:// would
    // short-circuit before any fetch, making the verify() below vacuously true.
    GenericCredentialFetcher mockCredApi = mock(GenericCredentialFetcher.class);
    when(mockCredApi.createCredentials())
        .thenReturn(singletonList(new GcsCredential("token", Long.MAX_VALUE, null)));
    CredPropsUtil.genericCredFetcherFactory = (apiClient, conf) -> mockCredApi;

    ManagedReplaceMocks mocks = new ManagedReplaceMocks();
    mockMissingTableLookup(mocks.tablesApi);
    when(mockDelegate.stageCreateOrReplace(eq(IDENT), eq(SCHEMA), any(), any()))
        .thenReturn(mocks.staged);
    when(mocks.tablesApi.createStagingTable(any(CreateStagingTable.class)))
        .thenReturn(
            new StagingTableInfo().id("staging-id").stagingLocation("gs://uc-staging/table"));

    StagedTable result =
        catalog.stageCreateOrReplace(IDENT, SCHEMA, PARTITIONS, MANAGED_DELTA_PROPS);

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> propsCaptor = ArgumentCaptor.forClass((Class) Map.class);

    verify(mocks.tablesApi).createStagingTable(any(CreateStagingTable.class));
    verify(mockCredApi).createCredentials();
    verify(mockDelegate).stageCreateOrReplace(eq(IDENT), eq(SCHEMA), any(), propsCaptor.capture());
    assertThat(propsCaptor.getValue())
        .containsEntry(TableCatalog.PROP_LOCATION, "gs://uc-staging/table")
        .containsEntry(TableCatalog.PROP_IS_MANAGED_LOCATION, "true")
        .containsEntry(UCTableProperties.UC_TABLE_ID_KEY, "staging-id");
    assertThat(result).isSameAs(mocks.staged);
  }

  @Test
  public void testStageCreateOrReplaceMissingManagedTableAutoDefaultsCatalogManagedFeature()
      throws Exception {
    GenericCredentialFetcher mockCredApi = mock(GenericCredentialFetcher.class);
    when(mockCredApi.createCredentials())
        .thenReturn(singletonList(new GcsCredential("token", Long.MAX_VALUE, null)));
    CredPropsUtil.genericCredFetcherFactory = (apiClient, conf) -> mockCredApi;

    ManagedReplaceMocks mocks = new ManagedReplaceMocks();
    mockMissingTableLookup(mocks.tablesApi);
    when(mockDelegate.stageCreateOrReplace(eq(IDENT), eq(SCHEMA), any(), any()))
        .thenReturn(mocks.staged);
    when(mocks.tablesApi.createStagingTable(any(CreateStagingTable.class)))
        .thenReturn(
            new StagingTableInfo().id("staging-id").stagingLocation("gs://uc-staging/table"));

    StagedTable result =
        catalog.stageCreateOrReplace(
            IDENT, SCHEMA, PARTITIONS, Map.of(TableCatalog.PROP_PROVIDER, "delta"));

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> propsCaptor = ArgumentCaptor.forClass((Class) Map.class);
    verify(mockDelegate).stageCreateOrReplace(eq(IDENT), eq(SCHEMA), any(), propsCaptor.capture());
    // catalog-managed is auto-defaulted when the caller omits it (new behavior).
    assertThat(propsCaptor.getValue())
        .containsEntry(
            UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
            UCTableProperties.DELTA_CATALOG_MANAGED_VALUE);
    assertThat(result).isSameAs(mocks.staged);
  }

  @Test
  public void testStageCreateOrReplaceMissingManagedTableRejectsInvalidCatalogManagedValue()
      throws Exception {
    TablesApi mockTablesApi = mock(TablesApi.class);
    mockMissingTableLookup(mockTablesApi);

    assertThatThrownBy(
            () ->
                catalog.stageCreateOrReplace(
                    IDENT,
                    SCHEMA,
                    PARTITIONS,
                    Map.of(
                        TableCatalog.PROP_PROVIDER, "delta",
                        UCTableProperties.DELTA_CATALOG_MANAGED_KEY, "bogus")))
        .isInstanceOf(ApiException.class)
        .hasMessageContaining("Invalid property value 'bogus'");

    verify(mockTablesApi, never()).createStagingTable(any(CreateStagingTable.class));
    verify(mockDelegate, never()).stageCreateOrReplace(eq(IDENT), eq(SCHEMA), any(), any());
  }

  /**
   * The {@code stageCreate} path (used by SQL {@code CREATE TABLE ... USING delta} and CTAS) must
   * apply the same auto-default behavior as {@code createTable} / {@code stageCreateOrReplace}.
   * Pinned with a unit test so a regression here is caught fast, not only by the slow end-to-end
   * {@code DeltaManagedTableReadWriteTest} suites.
   */
  @Test
  public void testStageCreateMissingManagedTableAutoDefaultsCatalogManagedFeature()
      throws Exception {
    GenericCredentialFetcher mockCredApi = mock(GenericCredentialFetcher.class);
    when(mockCredApi.createCredentials())
        .thenReturn(singletonList(new GcsCredential("token", Long.MAX_VALUE, null)));
    CredPropsUtil.genericCredFetcherFactory = (apiClient, conf) -> mockCredApi;

    ManagedReplaceMocks mocks = new ManagedReplaceMocks();
    // Inject the mocked TablesApi onto the catalog so stageManagedDeltaTableAndGetProps can call
    // createStagingTable. The getTable mock that mockMissingTableLookup also installs is harmless
    // here (stageCreate doesn't probe existence).
    mockMissingTableLookup(mocks.tablesApi);
    when(mockDelegate.stageCreate(eq(IDENT), eq(SCHEMA), any(), any())).thenReturn(mocks.staged);
    when(mocks.tablesApi.createStagingTable(any(CreateStagingTable.class)))
        .thenReturn(
            new StagingTableInfo().id("staging-id").stagingLocation("gs://uc-staging/table"));

    StagedTable result =
        catalog.stageCreate(IDENT, SCHEMA, PARTITIONS, Map.of(TableCatalog.PROP_PROVIDER, "delta"));

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> propsCaptor = ArgumentCaptor.forClass((Class) Map.class);
    verify(mockDelegate).stageCreate(eq(IDENT), eq(SCHEMA), any(), propsCaptor.capture());
    // catalog-managed is auto-defaulted when the caller omits it (new behavior).
    assertThat(propsCaptor.getValue())
        .containsEntry(
            UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
            UCTableProperties.DELTA_CATALOG_MANAGED_VALUE);
    assertThat(result).isSameAs(mocks.staged);
  }

  @Test
  public void testStageCreateMissingManagedTableRejectsInvalidCatalogManagedValue()
      throws Exception {
    assertThatThrownBy(
            () ->
                catalog.stageCreate(
                    IDENT,
                    SCHEMA,
                    PARTITIONS,
                    Map.of(
                        TableCatalog.PROP_PROVIDER, "delta",
                        UCTableProperties.DELTA_CATALOG_MANAGED_KEY, "bogus")))
        .isInstanceOf(ApiException.class)
        .hasMessageContaining("Invalid property value 'bogus'");

    verify(mockDelegate, never()).stageCreate(eq(IDENT), eq(SCHEMA), any(), any());
  }

  /**
   * UC REST rejects a taken name with 400 TABLE_ALREADY_EXISTS, and a 409 means the same. Both
   * managed create paths must turn it into TableAlreadyExistsException, the only error CREATE TABLE
   * IF NOT EXISTS ignores.
   */
  @ParameterizedTest
  @CsvSource({"true, 400", "false, 400", "true, 409", "false, 409"})
  public void testManagedCreateMapsTakenNameToTableAlreadyExists(boolean stageCreate, int status)
      throws Exception {
    TablesApi tablesApi = mock(TablesApi.class);
    mockMissingTableLookup(tablesApi);
    String body =
        status == 400
            ? "{\"error_code\":\"TABLE_ALREADY_EXISTS\",\"message\":\"Table already exists:"
                + " table\"}"
            : null;
    when(tablesApi.createStagingTable(any(CreateStagingTable.class)))
        .thenThrow(new ApiException(status, "createStagingTable call failed", null, body));

    assertThatThrownBy(() -> createManagedDeltaTable(stageCreate))
        .isInstanceOf(TableAlreadyExistsException.class);
  }

  /**
   * A missing catalog or schema is reported as a missing schema on both managed paths. Another 404
   * is rethrown as is.
   */
  @ParameterizedTest
  @CsvSource({
    "true, SCHEMA_NOT_FOUND, true",
    "false, SCHEMA_NOT_FOUND, true",
    "true, CATALOG_NOT_FOUND, true",
    "false, CATALOG_NOT_FOUND, true",
    "true, TABLE_NOT_FOUND, false",
    "false, TABLE_NOT_FOUND, false"
  })
  public void testManagedCreateMapsMissingSchemaToNoSuchNamespace(
      boolean stageCreate, String errorCode, boolean namespaceMissing) throws Exception {
    TablesApi tablesApi = mock(TablesApi.class);
    mockMissingTableLookup(tablesApi);
    ApiException error = UCProxySuite.notFound(errorCode);
    when(tablesApi.createStagingTable(any(CreateStagingTable.class))).thenThrow(error);

    if (namespaceMissing) {
      assertThatThrownBy(() -> createManagedDeltaTable(stageCreate))
          .isInstanceOf(NoSuchNamespaceException.class)
          .hasMessageContaining("`schema`");
    } else {
      assertThatThrownBy(() -> createManagedDeltaTable(stageCreate)).isSameAs(error);
    }
  }

  /** A 400 with another error code is not a taken name, so both managed paths rethrow it as is. */
  @ParameterizedTest(name = "stageCreate={0}")
  @ValueSource(booleans = {true, false})
  public void testManagedCreateKeepsUnrelatedStagingError(boolean stageCreate) throws Exception {
    TablesApi tablesApi = mock(TablesApi.class);
    mockMissingTableLookup(tablesApi);
    ApiException error =
        new ApiException(
            400,
            "createStagingTable call failed",
            null,
            "{\"error_code\":\"INVALID_ARGUMENT\",\"message\":\"Invalid name\"}");
    when(tablesApi.createStagingTable(any(CreateStagingTable.class))).thenThrow(error);

    assertThatThrownBy(() -> createManagedDeltaTable(stageCreate)).isSameAs(error);
  }

  private void createManagedDeltaTable(boolean stageCreate) throws Exception {
    Map<String, String> props = Map.of(TableCatalog.PROP_PROVIDER, "delta");
    if (stageCreate) {
      catalog.stageCreate(IDENT, SCHEMA, PARTITIONS, props);
    } else {
      catalog.createTable(
          IDENT,
          new Column[] {Column.create("id", DataTypes.IntegerType, false)},
          PARTITIONS,
          props);
    }
  }

  @Test
  public void testStageCreateOrReplaceExistingManagedTableAvoidsPathBasedReplace()
      throws Exception {
    assertExistingManagedTableReplaceUsesManagedProps(true);
  }

  @Test
  public void testStageReplaceExistingManagedTableAvoidsPathBasedReplace() throws Exception {
    assertExistingManagedTableReplaceUsesManagedProps(false);
  }

  static Stream<Arguments> externalReplaceParameters() {
    return Stream.of(true, false)
        .flatMap(
            deltaApiReady ->
                Stream.of("delta", "parquet")
                    .flatMap(
                        provider ->
                            Stream.of(TableCatalog.PROP_LOCATION, TableCatalog.PROP_EXTERNAL)
                                .map(clause -> Arguments.of(deltaApiReady, provider, clause))));
  }

  /**
   * External tables cannot be replaced, so REPLACE and CREATE OR REPLACE with LOCATION or EXTERNAL
   * fail before UC is asked whether the table exists.
   */
  @ParameterizedTest(name = "deltaApiReady={0}, provider={1}, clause={2}")
  @MethodSource("externalReplaceParameters")
  public void testReplaceWithLocationOrExternalIsRejected(
      boolean deltaApiReady, String provider, String clause) throws Exception {
    setDeltaApiReady(deltaApiReady);
    when(mockDelegate.name()).thenReturn("main");
    TablesApi tablesApi = mock(TablesApi.class);
    setField(catalog, "tablesApi", tablesApi);
    Map<String, String> props =
        Map.of(
            TableCatalog.PROP_PROVIDER,
            provider,
            clause,
            clause.equals(TableCatalog.PROP_LOCATION) ? NEW_LOCATION : "true");

    String clauseName = clause.equals(TableCatalog.PROP_LOCATION) ? "LOCATION" : "EXTERNAL";

    assertThatThrownBy(() -> catalog.stageCreateOrReplace(IDENT, SCHEMA, PARTITIONS, props))
        .isInstanceOf(ApiException.class)
        .hasMessage(
            externalReplaceError("CREATE OR REPLACE TABLE", clauseName, "main.schema.table"));
    assertThatThrownBy(() -> catalog.stageReplace(IDENT, SCHEMA, PARTITIONS, props))
        .isInstanceOf(ApiException.class)
        .hasMessage(externalReplaceError("REPLACE TABLE", clauseName, "main.schema.table"));

    verifyNoInteractions(tablesApi);
    verifyNothingStaged(IDENT);
  }

  /**
   * Only an absolute path in the delta or iceberg namespace names a path table. parquet.`/path`, a
   * table in a UC schema named delta, and a name that is not a valid path are UC tables.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("notPathTableParameters")
  public void testReplaceOfANonPathTableWithLocationIsRejected(Identifier ident) throws Exception {
    when(mockDelegate.name()).thenReturn("main");
    Map<String, String> props =
        Map.of(TableCatalog.PROP_PROVIDER, "delta", TableCatalog.PROP_LOCATION, NEW_LOCATION);
    String table = "main." + ident.namespace()[0] + "." + ident.name();

    assertThatThrownBy(() -> catalog.stageCreateOrReplace(ident, SCHEMA, PARTITIONS, props))
        .isInstanceOf(ApiException.class)
        .hasMessage(externalReplaceError("CREATE OR REPLACE TABLE", "LOCATION", table));
    assertThatThrownBy(() -> catalog.stageReplace(ident, SCHEMA, PARTITIONS, props))
        .isInstanceOf(ApiException.class)
        .hasMessage(externalReplaceError("REPLACE TABLE", "LOCATION", table));
    verifyNothingStaged(ident);
  }

  static Stream<Identifier> notPathTableParameters() {
    return Stream.of(
        Identifier.of(new String[] {"parquet"}, "/tmp/parquet-table"),
        Identifier.of(new String[] {"delta"}, "table"),
        Identifier.of(new String[] {"iceberg"}, "table"),
        Identifier.of(new String[] {"delta"}, "ab:cd"));
  }

  private static String externalReplaceError(String operation, String clause, String table) {
    return operation
        + " with "
        + clause
        + " is not supported for "
        + table
        + ": external tables cannot be replaced. Use CREATE TABLE ... LOCATION for a new table,"
        + " or drop the existing one first.";
  }

  private void verifyNothingStaged(Identifier ident) throws Exception {
    verify(mockDelegate, never()).stageCreate(eq(ident), eq(SCHEMA), any(), any());
    verify(mockDelegate, never()).stageReplace(eq(ident), eq(SCHEMA), any(), any());
    verify(mockDelegate, never()).stageCreateOrReplace(eq(ident), eq(SCHEMA), any(), any());
  }

  static Stream<Arguments> pathTableParameters() {
    return Stream.of(true, false)
        .flatMap(
            createOrReplace ->
                Stream.of(
                        Identifier.of(new String[] {"delta"}, "/tmp/delta-table"),
                        Identifier.of(new String[] {"delta"}, "s3://bucket/delta-table"),
                        Identifier.of(new String[] {"iceberg"}, "/tmp/iceberg-table"))
                    .map(path -> Arguments.of(createOrReplace, path)));
  }

  @ParameterizedTest(name = "createOrReplace={0}, path={1}")
  @MethodSource("pathTableParameters")
  public void testReplacePathTableGoesToDelegateUnchanged(boolean createOrReplace, Identifier path)
      throws Exception {
    assertReplaceGoesToDelegateUnchanged(createOrReplace, path);
  }

  @ParameterizedTest(name = "createOrReplace={0}")
  @ValueSource(booleans = {true, false})
  public void testReplaceManagedTableGoesToDeltaApiUnchanged(boolean createOrReplace)
      throws Exception {
    Assumptions.assumeTrue(DeltaVersionUtils.isDeltaAtLeast(MIN_DELTA_VERSION_FOR_UC_DELTA_API));
    setDeltaApiReady(true);
    assertReplaceGoesToDelegateUnchanged(createOrReplace, IDENT);
  }

  @ParameterizedTest(name = "createOrReplace={0}")
  @ValueSource(booleans = {true, false})
  public void testReplaceNestedNameGoesToDeltaApiUnchanged(boolean createOrReplace)
      throws Exception {
    Assumptions.assumeTrue(DeltaVersionUtils.isDeltaAtLeast(MIN_DELTA_VERSION_FOR_UC_DELTA_API));
    setDeltaApiReady(true);
    assertReplaceGoesToDelegateUnchanged(
        createOrReplace, Identifier.of(new String[] {"a", "b"}, "t"));
  }

  private void assertReplaceGoesToDelegateUnchanged(boolean createOrReplace, Identifier ident)
      throws Exception {
    TablesApi tablesApi = mock(TablesApi.class);
    setField(catalog, "tablesApi", tablesApi);
    StagedTable staged = mock(StagedTable.class);
    when(mockDelegate.stageCreateOrReplace(ident, SCHEMA, PARTITIONS, REPLACE_DELTA_PROPS))
        .thenReturn(staged);
    when(mockDelegate.stageReplace(ident, SCHEMA, PARTITIONS, REPLACE_DELTA_PROPS))
        .thenReturn(staged);

    StagedTable result =
        createOrReplace
            ? catalog.stageCreateOrReplace(ident, SCHEMA, PARTITIONS, REPLACE_DELTA_PROPS)
            : catalog.stageReplace(ident, SCHEMA, PARTITIONS, REPLACE_DELTA_PROPS);

    assertThat(result).isSameAs(staged);
    verifyNoInteractions(tablesApi);
  }

  @Test
  public void testStageReplaceExistingManagedTablePreservesUserProperties() throws Exception {
    ManagedReplaceMocks mocks = mockExistingManagedReplace(false);

    catalog.stageReplace(
        IDENT,
        SCHEMA,
        PARTITIONS,
        Map.of(TableCatalog.PROP_PROVIDER, "delta", "delta.appendOnly", "true"));

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> propsCaptor = ArgumentCaptor.forClass((Class) Map.class);

    verify(mockDelegate).stageReplace(eq(IDENT), eq(SCHEMA), any(), propsCaptor.capture());
    assertThat(propsCaptor.getValue())
        .containsEntry(TableCatalog.PROP_PROVIDER, "delta")
        .containsEntry("delta.appendOnly", "true");
  }

  @Test
  public void testStageReplaceExistingManagedTableInjectsDeltaProviderWhenOmitted()
      throws Exception {
    ManagedReplaceMocks mocks = mockExistingManagedReplace(false);

    catalog.stageReplace(
        IDENT,
        SCHEMA,
        PARTITIONS,
        Map.of(
            UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
            UCTableProperties.DELTA_CATALOG_MANAGED_VALUE));

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> propsCaptor = ArgumentCaptor.forClass((Class) Map.class);

    verify(mockDelegate).stageReplace(eq(IDENT), eq(SCHEMA), any(), propsCaptor.capture());
    assertThat(propsCaptor.getValue())
        .containsEntry(TableCatalog.PROP_PROVIDER, "delta")
        .containsEntry(
            UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
            UCTableProperties.DELTA_CATALOG_MANAGED_VALUE);
  }

  @Test
  public void testStageReplaceExistingManagedTableRejectsProviderChange() throws Exception {
    mockExistingManagedReplace(false);

    assertThatThrownBy(
            () ->
                catalog.stageReplace(
                    IDENT,
                    SCHEMA,
                    PARTITIONS,
                    Map.of(
                        TableCatalog.PROP_PROVIDER,
                        "parquet",
                        UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
                        UCTableProperties.DELTA_CATALOG_MANAGED_VALUE)))
        .isInstanceOf(ApiException.class)
        .hasMessageContaining("requires USING DELTA")
        .hasMessageContaining("Cannot change table format from DELTA to PARQUET");

    verify(mockDelegate, never()).stageReplace(eq(IDENT), eq(SCHEMA), any(), any());
  }

  @Test
  public void testStageCreateOrReplaceExistingManagedTableInjectsDeltaProviderWhenOmitted()
      throws Exception {
    ManagedReplaceMocks mocks = mockExistingManagedReplace(true);

    catalog.stageCreateOrReplace(
        IDENT,
        SCHEMA,
        PARTITIONS,
        Map.of(
            UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
            UCTableProperties.DELTA_CATALOG_MANAGED_VALUE));

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> propsCaptor = ArgumentCaptor.forClass((Class) Map.class);

    verify(mockDelegate).stageCreateOrReplace(eq(IDENT), eq(SCHEMA), any(), propsCaptor.capture());
    assertThat(propsCaptor.getValue())
        .containsEntry(TableCatalog.PROP_PROVIDER, "delta")
        .containsEntry(
            UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
            UCTableProperties.DELTA_CATALOG_MANAGED_VALUE);
  }

  @Test
  public void testStageCreateOrReplaceExistingManagedTableRejectsProviderChange() throws Exception {
    mockExistingManagedReplace(true);

    assertThatThrownBy(
            () ->
                catalog.stageCreateOrReplace(
                    IDENT,
                    SCHEMA,
                    PARTITIONS,
                    Map.of(
                        TableCatalog.PROP_PROVIDER,
                        "parquet",
                        UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
                        UCTableProperties.DELTA_CATALOG_MANAGED_VALUE)))
        .isInstanceOf(ApiException.class)
        .hasMessageContaining("requires USING DELTA")
        .hasMessageContaining("Cannot change table format from DELTA to PARQUET");

    verify(mockDelegate, never()).stageCreateOrReplace(eq(IDENT), eq(SCHEMA), any(), any());
  }

  private void assertExistingManagedTableReplaceUsesManagedProps(boolean createOrReplace)
      throws Exception {
    ManagedReplaceMocks mocks = mockExistingManagedReplace(createOrReplace);

    StagedTable result =
        createOrReplace
            ? catalog.stageCreateOrReplace(IDENT, SCHEMA, PARTITIONS, REPLACE_DELTA_PROPS)
            : catalog.stageReplace(IDENT, SCHEMA, PARTITIONS, REPLACE_DELTA_PROPS);

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> propsCaptor = ArgumentCaptor.forClass((Class) Map.class);

    verify(mocks.tablesApi, never()).createStagingTable(any(CreateStagingTable.class));
    if (createOrReplace) {
      verify(mockDelegate)
          .stageCreateOrReplace(eq(IDENT), eq(SCHEMA), any(), propsCaptor.capture());
    } else {
      verify(mockDelegate).stageReplace(eq(IDENT), eq(SCHEMA), any(), propsCaptor.capture());
    }
    assertThat(propsCaptor.getValue())
        .containsEntry(TableCatalog.PROP_PROVIDER, "delta")
        .doesNotContainKey(TableCatalog.PROP_LOCATION)
        .containsEntry(TableCatalog.PROP_IS_MANAGED_LOCATION, "true")
        .doesNotContainKey(UCTableProperties.UC_TABLE_ID_KEY)
        .containsEntry(
            UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
            UCTableProperties.DELTA_CATALOG_MANAGED_VALUE);
    assertThat(result).isSameAs(mocks.staged);
  }

  private ManagedReplaceMocks mockExistingManagedReplace(boolean createOrReplace) throws Exception {
    ManagedReplaceMocks mocks = new ManagedReplaceMocks();
    mockExistingTableLookup(mocks.tablesApi, existingManagedDeltaTableInfo());
    if (createOrReplace) {
      when(mockDelegate.stageCreateOrReplace(eq(IDENT), eq(SCHEMA), any(), any()))
          .thenReturn(mocks.staged);
    } else {
      when(mockDelegate.stageReplace(eq(IDENT), eq(SCHEMA), any(), any())).thenReturn(mocks.staged);
    }
    return mocks;
  }

  private static TableInfo existingManagedDeltaTableInfo() {
    return new TableInfo()
        .tableType(TableType.MANAGED)
        .dataSourceFormat(DataSourceFormat.DELTA)
        .storageLocation("file:///tmp/uc-managed-table")
        .tableId("table-id")
        .properties(
            Map.of(
                UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
                UCTableProperties.DELTA_CATALOG_MANAGED_VALUE));
  }

  @Test
  public void testStageReplaceExistingManagedTableRejectsCatalogManagedOverrides()
      throws Exception {
    TablesApi mockTablesApi = mockExistingTableLookup(existingManagedDeltaTableInfo());

    assertThatThrownBy(
            () ->
                catalog.stageReplace(
                    IDENT, SCHEMA, PARTITIONS, MANAGED_DELTA_REPLACE_OVERRIDE_PROPS))
        .isInstanceOf(ApiException.class)
        .hasMessageContaining("Invalid property value 'disabled'");

    verify(mockDelegate, never()).stageReplace(eq(IDENT), eq(SCHEMA), any(), any());
  }

  @Test
  public void testStageReplaceExistingManagedNonCatalogManagedTableIsRejected() throws Exception {
    TablesApi mockTablesApi =
        mockExistingTableLookup(existingDeltaTableInfo(TableType.MANAGED, Map.of()));

    assertThatThrownBy(() -> catalog.stageReplace(IDENT, SCHEMA, PARTITIONS, REPLACE_DELTA_PROPS))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("only supported for catalog-managed UC Delta tables");

    verify(mockDelegate, never()).stageReplace(eq(IDENT), eq(SCHEMA), any(), any());
  }

  @Test
  public void testStageReplaceExistingExternalTableIsRejected() throws Exception {
    TablesApi mockTablesApi =
        mockExistingTableLookup(existingDeltaTableInfo(TableType.EXTERNAL, null));

    assertThatThrownBy(() -> catalog.stageReplace(IDENT, SCHEMA, PARTITIONS, REPLACE_DELTA_PROPS))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("only supported for catalog-managed UC Delta tables");

    verify(mockDelegate, never()).stageReplace(eq(IDENT), eq(SCHEMA), any(), any());
  }

  @Test
  public void testStageCreateOrReplaceExistingExternalTableIsRejected() throws Exception {
    TablesApi mockTablesApi =
        mockExistingTableLookup(existingDeltaTableInfo(TableType.EXTERNAL, null));

    assertThatThrownBy(
            () -> catalog.stageCreateOrReplace(IDENT, SCHEMA, PARTITIONS, REPLACE_DELTA_PROPS))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("only supported for catalog-managed UC Delta tables");

    verify(mockDelegate, never()).stageCreateOrReplace(eq(IDENT), eq(SCHEMA), any(), any());
  }

  private TablesApi mockExistingTableLookup(TableInfo tableInfo) throws Exception {
    TablesApi tablesApi = mock(TablesApi.class);
    mockExistingTableLookup(tablesApi, tableInfo);
    return tablesApi;
  }

  private void mockExistingTableLookup(TablesApi tablesApi, TableInfo tableInfo) throws Exception {
    when(mockDelegate.name()).thenReturn("main");
    when(tablesApi.getTable(
            eq("main.schema.table"), eq(false), eq(false), /* includeBrowse= */ eq(false)))
        .thenReturn(tableInfo);
    setField(catalog, "tablesApi", tablesApi);
    setCatalogUri(catalog);
  }

  private void mockMissingTableLookup(TablesApi tablesApi) throws Exception {
    when(mockDelegate.name()).thenReturn("main");
    when(tablesApi.getTable(
            eq("main.schema.table"), eq(false), eq(false), /* includeBrowse= */ eq(false)))
        .thenThrow(new ApiException(404, "not found"));
    setField(catalog, "tablesApi", tablesApi);
    setCatalogUri(catalog);
  }

  private void setDeltaApiReady(boolean ready) {
    setField(catalog, "deltaCatalogLoaded", ready);
    setField(catalog, "deltaRestApiEnabled", ready);
  }

  private static void setCatalogUri(UCSingleCatalog catalog) {
    setField(catalog, "uri", URI.create("http://localhost"));
  }

  private static void setDelegate(UCSingleCatalog catalog, TableCatalog delegate) {
    setField(catalog, "delegate", delegate);
  }

  private static TableInfo existingDeltaTableInfo(
      TableType tableType, Map<String, String> properties) {
    TableInfo tableInfo =
        new TableInfo()
            .tableType(tableType)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .storageLocation(
                tableType == TableType.EXTERNAL ? EXTERNAL_LOCATION : MANAGED_LOCATION);
    if (tableType == TableType.MANAGED) {
      tableInfo.tableId("table-id");
    }
    if (properties != null) {
      tableInfo.properties(properties);
    }
    return tableInfo;
  }

  private static void setField(UCSingleCatalog catalog, String fieldName, Object value) {
    try {
      Field f = UCSingleCatalog.class.getDeclaredField(fieldName);
      f.setAccessible(true);
      f.set(catalog, value);
    } catch (ReflectiveOperationException e) {
      throw new RuntimeException(e);
    }
  }
}
