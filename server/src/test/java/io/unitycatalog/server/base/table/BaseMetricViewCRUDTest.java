package io.unitycatalog.server.base.table;

import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static io.unitycatalog.server.utils.TestUtils.assertSameIdentity;
import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateFunction;
import io.unitycatalog.client.model.CreateFunctionRequest;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.Dependency;
import io.unitycatalog.client.model.DependencyList;
import io.unitycatalog.client.model.FunctionDependency;
import io.unitycatalog.client.model.FunctionParameterInfos;
import io.unitycatalog.client.model.TableDependency;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.UpdateTable;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.function.FunctionOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.utils.TestUtils;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public abstract class BaseMetricViewCRUDTest extends BaseTableCRUDTestEnv {

  protected static final String METRIC_VIEW_NAME = "uc_test_metric_view";
  protected static final String METRIC_VIEW_FULL_NAME =
      TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + "." + METRIC_VIEW_NAME;
  protected static final String SOURCE_TABLE_NAME = "source_events";
  protected static final String SOURCE_TABLE_FULL_NAME =
      TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + "." + SOURCE_TABLE_NAME;
  protected static final String SOURCE_FUNCTION_NAME = "event_bucket";
  protected static final String SOURCE_FUNCTION_FULL_NAME =
      TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + "." + SOURCE_FUNCTION_NAME;

  protected FunctionOperations functionOperations;
  protected ViewOperations viewOperations;

  protected abstract FunctionOperations createFunctionOperations(ServerConfig serverConfig);

  protected abstract ViewOperations createViewOperations(ServerConfig serverConfig);

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    functionOperations = createFunctionOperations(serverConfig);
    viewOperations = createViewOperations(serverConfig);
  }

  private void createSourceTable() throws Exception {
    createTestingTable(
        SOURCE_TABLE_NAME,
        TableType.EXTERNAL,
        Optional.of(Files.createTempDirectory(testDirectoryRoot, "source").toString()),
        tableOperations);
  }

  private void createSourceFunction() throws ApiException {
    CreateFunction createFunction =
        new CreateFunction()
            .name(SOURCE_FUNCTION_NAME)
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .parameterStyle(CreateFunction.ParameterStyleEnum.S)
            .isDeterministic(true)
            .comment(TestUtils.COMMENT)
            .externalLanguage("python")
            .dataType(ColumnTypeName.INT)
            .fullDataType("Integer")
            .isNullCall(false)
            .routineBody(CreateFunction.RoutineBodyEnum.EXTERNAL)
            .routineDefinition("def event_bucket():\n  return 1")
            .securityType(CreateFunction.SecurityTypeEnum.DEFINER)
            .specificName(SOURCE_FUNCTION_NAME)
            .sqlDataAccess(CreateFunction.SqlDataAccessEnum.NO_SQL)
            .inputParams(new FunctionParameterInfos().parameters(List.of()));
    functionOperations.createFunction(new CreateFunctionRequest().functionInfo(createFunction));
  }

  protected static final String VIEW_DEFINITION_ASSET_SOURCE =
      "version: \"0.1\"\n"
          + "source: "
          + SOURCE_TABLE_FULL_NAME
          + "\n"
          + "dimensions:\n"
          + "  - name: event_day\n"
          + "    expr: date_trunc('day', event_time)\n"
          + "measures:\n"
          + "  - name: event_count\n"
          + "    expr: count(*)";

  protected static final Map<String, String> PROPERTIES =
      Map.of("team", "analytics", "refresh", "daily");

  private static DependencyList makeDependencyList(String... tableFullNames) {
    DependencyList depList = new DependencyList();
    depList.setDependencies(
        Arrays.stream(tableFullNames)
            .map(name -> new Dependency().table(new TableDependency().tableFullName(name)))
            .collect(Collectors.toList()));
    return depList;
  }

  /**
   * The dimension/measure columns a reader resolves queries against, matching the dimensions and
   * measures declared in {@link #VIEW_DEFINITION_ASSET_SOURCE}. A metric view must be created with
   * a non-empty column list, so every valid request below carries these.
   */
  protected static final List<ColumnInfo> METRIC_VIEW_COLUMNS =
      List.of(
          new ColumnInfo()
              .name("event_day")
              .typeText("DATE")
              .typeJson(
                  "{\"name\":\"event_day\",\"type\":\"date\","
                      + "\"nullable\":true,\"metadata\":{"
                      + "\"metric_view.type\":\"dimension\","
                      + "\"metric_view.expr\":\"date_trunc('day', event_time)\"}}")
              .typeName(ColumnTypeName.DATE)
              .position(0)
              .comment("Event day dimension")
              .nullable(true),
          new ColumnInfo()
              .name("event_count")
              .typeText("BIGINT")
              .typeJson(
                  "{\"name\":\"event_count\",\"type\":\"long\","
                      + "\"nullable\":true,\"metadata\":{"
                      + "\"metric_view.type\":\"measure\","
                      + "\"metric_view.expr\":\"count(*)\"}}")
              .typeName(ColumnTypeName.LONG)
              .position(1)
              .comment("Event count measure")
              .nullable(true));

  private CreateTable validMetricViewRequest() {
    return new CreateTable()
        .name(METRIC_VIEW_NAME)
        .catalogName(TestUtils.CATALOG_NAME)
        .schemaName(TestUtils.SCHEMA_NAME)
        .tableType(TableType.METRIC_VIEW)
        .columns(METRIC_VIEW_COLUMNS)
        .viewDefinition(VIEW_DEFINITION_ASSET_SOURCE)
        .viewDependencies(makeDependencyList(SOURCE_TABLE_FULL_NAME));
  }

  @Test
  public void testUpdateMetricViewReplacesDefinition() throws Exception {
    createSourceTable();
    TableInfo created = tableOperations.createTable(validMetricViewRequest());
    String replacementDependency =
        TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".replacement_events";
    createTestingTable(
        "replacement_events",
        TableType.EXTERNAL,
        Optional.of(Files.createTempDirectory(testDirectoryRoot, "replacement").toString()),
        tableOperations);
    ColumnInfo replacementColumn =
        new ColumnInfo()
            .name("event_total")
            .typeName(ColumnTypeName.LONG)
            .typeText("bigint")
            .typeJson(
                "{\"name\":\"event_total\",\"type\":\"long\",\"nullable\":true,"
                    + "\"metadata\":{\"metric_view.type\":\"measure\","
                    + "\"metric_view.expr\":\"sum(as_int)\"}}")
            .nullable(true)
            .position(0);
    UpdateTable update =
        new UpdateTable()
            .columns(List.of(replacementColumn))
            .viewDefinition(
                "version: \"0.1\"\nsource: "
                    + replacementDependency
                    + "\nmeasures:\n  - name: event_total\n    expr: sum(as_int)")
            .viewDependencies(makeDependencyList(replacementDependency))
            .comment("Replaced metric view")
            .properties(Map.of("refresh", "hourly"));

    TableInfo updated = viewOperations.updateTable(METRIC_VIEW_FULL_NAME, update);

    assertSameIdentity(created, updated);
    assertThat(updated.getTableType()).isEqualTo(TableType.METRIC_VIEW);
    assertThat(updated.getComment()).isEqualTo("Replaced metric view");
    assertThat(updated.getProperties()).containsExactly(Map.entry("refresh", "hourly"));
    assertThat(updated.getViewDefinition()).isEqualTo(update.getViewDefinition());
    assertThat(updated.getColumns()).containsExactly(replacementColumn);
    assertThat(updated.getViewDependencies().getDependencies())
        .extracting(dependency -> dependency.getTable().getTableFullName())
        .containsExactly(replacementDependency);
    assertThat(tableOperations.getTable(METRIC_VIEW_FULL_NAME)).isEqualTo(updated);
  }

  @Test
  public void testUpdateMetricViewPropertiesKeepsDependencies() throws Exception {
    createSourceTable();
    TableInfo created = tableOperations.createTable(validMetricViewRequest());

    TableInfo updated =
        viewOperations.updateTable(
            METRIC_VIEW_FULL_NAME, new UpdateTable().properties(Map.of("refresh", "hourly")));

    assertThat(updated.getProperties()).containsExactly(Map.entry("refresh", "hourly"));
    assertThat(updated.getViewDefinition()).isEqualTo(created.getViewDefinition());
    assertThat(updated.getViewDependencies()).isEqualTo(created.getViewDependencies());
  }

  private static Stream<Arguments> negativeUpdateCases() {
    String requiresDependency = "view_dependencies must contain at least one entry for metric view";
    return Stream.of(
        Arguments.of(
            "a new definition without view_dependencies",
            new UpdateTable().viewDefinition("version: \"0.1\""),
            ErrorCode.INVALID_ARGUMENT,
            requiresDependency),
        Arguments.of(
            "an empty view_dependencies",
            new UpdateTable().viewDependencies(new DependencyList().dependencies(List.of())),
            ErrorCode.INVALID_ARGUMENT,
            requiresDependency),
        Arguments.of(
            "an empty view_definition",
            new UpdateTable().viewDefinition(""),
            ErrorCode.INVALID_ARGUMENT,
            "view_definition is required for metric view"),
        Arguments.of(
            "a non-existent dependency",
            new UpdateTable()
                .viewDependencies(
                    makeDependencyList(
                        TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".missing")),
            ErrorCode.NOT_FOUND,
            "View dependency table does not exist"));
  }

  @ParameterizedTest(name = "updateTable rejects metric view with {0} and leaves it unchanged")
  @MethodSource("negativeUpdateCases")
  public void testUpdateMetricViewNegativeCases(
      String label, UpdateTable update, ErrorCode expectedCode, String expectedMessage)
      throws Exception {
    createSourceTable();
    TableInfo created = tableOperations.createTable(validMetricViewRequest());

    assertApiException(
        () -> viewOperations.updateTable(METRIC_VIEW_FULL_NAME, update),
        expectedCode,
        expectedMessage);
    assertThat(tableOperations.getTable(METRIC_VIEW_FULL_NAME)).isEqualTo(created);
  }

  @Test
  public void testMetricViewCRUD() throws Exception {
    assertApiException(
        () -> tableOperations.getTable(METRIC_VIEW_FULL_NAME),
        ErrorCode.TABLE_NOT_FOUND,
        METRIC_VIEW_FULL_NAME);

    createSourceTable();

    // --- Create with asset source ---
    CreateTable createRequest =
        validMetricViewRequest().comment("Daily event counts by day").properties(PROPERTIES);

    TableInfo created = tableOperations.createTable(createRequest);
    assertThat(created.getName()).isEqualTo(METRIC_VIEW_NAME);
    assertThat(created.getCatalogName()).isEqualTo(TestUtils.CATALOG_NAME);
    assertThat(created.getSchemaName()).isEqualTo(TestUtils.SCHEMA_NAME);
    assertThat(created.getTableType()).isEqualTo(TableType.METRIC_VIEW);
    assertThat(created.getViewDefinition()).isEqualTo(VIEW_DEFINITION_ASSET_SOURCE);
    assertThat(created.getTableId()).isNotNull();
    assertThat(created.getStorageLocation())
        .as("Metric views should have no storage location")
        .isNull();

    // --- Get and verify dependencies round-trip ---
    TableInfo fetched = tableOperations.getTable(METRIC_VIEW_FULL_NAME);
    assertThat(fetched.getName()).isEqualTo(METRIC_VIEW_NAME);
    assertThat(fetched.getTableType()).isEqualTo(TableType.METRIC_VIEW);
    assertThat(fetched.getViewDefinition()).isEqualTo(VIEW_DEFINITION_ASSET_SOURCE);
    assertThat(fetched.getComment()).isEqualTo("Daily event counts by day");
    assertThat(fetched.getCreatedAt()).isNotNull();
    assertThat(fetched.getTableId()).isNotNull();
    assertThat(fetched.getViewDependencies()).isNotNull();
    assertThat(fetched.getViewDependencies().getDependencies()).hasSize(1);
    assertThat(fetched.getViewDependencies().getDependencies().get(0).getTable().getTableFullName())
        .isEqualTo(SOURCE_TABLE_FULL_NAME);

    // Columns are required on create, so they must also round-trip back to the reader that needs
    // them to resolve queries against the metric view. The per-column metric_view.type and
    // metric_view.expr metadata is what makes a column resolvable as a dimension or a measure, so
    // assert type_json survives verbatim rather than only checking the column names.
    assertThat(fetched.getColumns()).isNotNull();
    assertThat(fetched.getColumns())
        .extracting(ColumnInfo::getName)
        .containsExactly("event_day", "event_count");
    assertThat(fetched.getColumns())
        .extracting(ColumnInfo::getTypeJson)
        .containsExactly(
            METRIC_VIEW_COLUMNS.get(0).getTypeJson(), METRIC_VIEW_COLUMNS.get(1).getTypeJson());

    // Verify properties round-trip
    assertThat(fetched.getProperties()).isNotNull();
    assertThat(fetched.getProperties().get("team")).isEqualTo("analytics");
    assertThat(fetched.getProperties().get("refresh")).isEqualTo("daily");

    // --- List ---
    List<TableInfo> tables =
        tableOperations.listTables(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, Optional.empty());
    assertThat(tables)
        .as("Metric view should appear in listTables")
        .anyMatch(
            t ->
                METRIC_VIEW_NAME.equals(t.getName())
                    && TableType.METRIC_VIEW.equals(t.getTableType()));

    // --- Delete ---
    tableOperations.deleteTable(METRIC_VIEW_FULL_NAME);
    assertApiException(
        () -> tableOperations.getTable(METRIC_VIEW_FULL_NAME),
        ErrorCode.TABLE_NOT_FOUND,
        METRIC_VIEW_FULL_NAME);
  }

  private static Stream<Arguments> negativeCreateCases() {
    return Stream.of(
        Arguments.of(
            "missing view_definition",
            (UnaryOperator<CreateTable>) request -> request.viewDefinition(null),
            ErrorCode.INVALID_ARGUMENT,
            "view_definition is required for metric view"),
        Arguments.of(
            "empty column list",
            (UnaryOperator<CreateTable>) request -> request.columns(List.of()),
            ErrorCode.INVALID_ARGUMENT,
            "columns must contain at least one entry for metric view"),
        Arguments.of(
            // A client that omits `columns` entirely sends null rather than an empty list. This
            // must be rejected the same way, not surface as an internal error.
            "missing columns",
            (UnaryOperator<CreateTable>) request -> request.columns(null),
            ErrorCode.INVALID_ARGUMENT,
            "columns must contain at least one entry for metric view"),
        Arguments.of(
            "missing view_dependencies",
            (UnaryOperator<CreateTable>) request -> request.viewDependencies(null),
            ErrorCode.INVALID_ARGUMENT,
            "view_dependencies must contain at least one entry for metric view"),
        Arguments.of(
            "empty dependency list",
            (UnaryOperator<CreateTable>)
                request -> request.viewDependencies(new DependencyList().dependencies(List.of())),
            ErrorCode.INVALID_ARGUMENT,
            "view_dependencies must contain at least one entry for metric view"),
        Arguments.of(
            "non-existent table dependency",
            (UnaryOperator<CreateTable>)
                request ->
                    request.viewDependencies(
                        makeDependencyList(
                            TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".missing")),
            ErrorCode.NOT_FOUND,
            "View dependency table does not exist"),
        Arguments.of(
            "non-existent function dependency",
            (UnaryOperator<CreateTable>)
                request ->
                    request.viewDependencies(
                        new DependencyList()
                            .dependencies(
                                List.of(
                                    new Dependency()
                                        .function(
                                            new FunctionDependency()
                                                .functionFullName(
                                                    TestUtils.CATALOG_NAME
                                                        + "."
                                                        + TestUtils.SCHEMA_NAME
                                                        + ".missing_fn"))))),
            ErrorCode.NOT_FOUND,
            "View dependency function does not exist"),
        Arguments.of(
            "dependency entry with neither table nor function set",
            (UnaryOperator<CreateTable>)
                request ->
                    request.viewDependencies(
                        new DependencyList().dependencies(List.of(new Dependency()))),
            ErrorCode.INVALID_ARGUMENT,
            "Unsupported dependency type"),
        Arguments.of(
            "dependency entry with both table and function set",
            (UnaryOperator<CreateTable>)
                request ->
                    request.viewDependencies(
                        new DependencyList()
                            .dependencies(
                                List.of(
                                    new Dependency()
                                        .table(
                                            new TableDependency()
                                                .tableFullName(SOURCE_TABLE_FULL_NAME))
                                        .function(
                                            new FunctionDependency()
                                                .functionFullName(SOURCE_FUNCTION_FULL_NAME))))),
            ErrorCode.INVALID_ARGUMENT,
            "must have exactly one of table or function set"),
        Arguments.of(
            "table dependency with non-three-part full name",
            (UnaryOperator<CreateTable>)
                request ->
                    request.viewDependencies(
                        new DependencyList()
                            .dependencies(
                                List.of(
                                    new Dependency()
                                        .table(
                                            new TableDependency()
                                                .tableFullName("schema_only.table"))))),
            ErrorCode.INVALID_ARGUMENT,
            "must be a three-part name"),
        Arguments.of(
            "table dependency with empty full name",
            (UnaryOperator<CreateTable>)
                request ->
                    request.viewDependencies(
                        new DependencyList()
                            .dependencies(
                                List.of(
                                    new Dependency()
                                        .table(new TableDependency().tableFullName(""))))),
            ErrorCode.INVALID_ARGUMENT,
            "must not be null or empty"),
        Arguments.of(
            "function dependency with non-three-part full name",
            (UnaryOperator<CreateTable>)
                request ->
                    request.viewDependencies(
                        new DependencyList()
                            .dependencies(
                                List.of(
                                    new Dependency()
                                        .function(
                                            new FunctionDependency()
                                                .functionFullName("just_a_name"))))),
            ErrorCode.INVALID_ARGUMENT,
            "must be a three-part name"));
  }

  @ParameterizedTest(name = "createTable rejects metric view with {0}")
  @MethodSource("negativeCreateCases")
  public void testCreateMetricViewNegativeCases(
      String label,
      UnaryOperator<CreateTable> mutator,
      ErrorCode expectedCode,
      String expectedMessageSubstring) {
    CreateTable badRequest = mutator.apply(validMetricViewRequest());
    assertApiException(
        () -> tableOperations.createTable(badRequest), expectedCode, expectedMessageSubstring);
  }

  /**
   * Happy-path coverage for the {@code FUNCTION} branch in {@link
   * io.unitycatalog.server.persist.dao.DependencyDAO#from} and {@link
   * io.unitycatalog.server.persist.dao.DependencyDAO#toDependency}. The negative tests above only
   * exercise the validation error path; this test creates a metric view that depends on both a
   * table and a function, then asserts the dependency list round-trips through {@code getTable} and
   * {@code listTables} with both kinds of entries reconstructed correctly.
   */
  @Test
  public void testMetricViewWithMixedTableAndFunctionDependencies() throws Exception {
    DependencyList mixed =
        new DependencyList()
            .dependencies(
                List.of(
                    new Dependency()
                        .table(new TableDependency().tableFullName(SOURCE_TABLE_FULL_NAME)),
                    new Dependency()
                        .function(
                            new FunctionDependency().functionFullName(SOURCE_FUNCTION_FULL_NAME))));
    CreateTable createRequest = validMetricViewRequest().viewDependencies(mixed);

    createSourceTable();
    createSourceFunction();

    try {
      TableInfo created = tableOperations.createTable(createRequest);
      assertThat(created.getTableType()).isEqualTo(TableType.METRIC_VIEW);

      // --- Get: round-trip through DependencyDAO.toDependency ---
      TableInfo fetched = tableOperations.getTable(METRIC_VIEW_FULL_NAME);
      assertThat(fetched.getViewDependencies()).isNotNull();
      List<Dependency> deps = fetched.getViewDependencies().getDependencies();
      assertThat(deps).hasSize(2);

      Optional<Dependency> tableDep = deps.stream().filter(d -> d.getTable() != null).findFirst();
      Optional<Dependency> functionDep =
          deps.stream().filter(d -> d.getFunction() != null).findFirst();

      assertThat(tableDep).as("Mixed dependency list should preserve the TABLE entry").isPresent();
      assertThat(tableDep.get().getTable().getTableFullName()).isEqualTo(SOURCE_TABLE_FULL_NAME);
      assertThat(tableDep.get().getFunction()).isNull();

      assertThat(functionDep)
          .as("Mixed dependency list should preserve the FUNCTION entry")
          .isPresent();
      assertThat(functionDep.get().getFunction().getFunctionFullName())
          .isEqualTo(SOURCE_FUNCTION_FULL_NAME);
      assertThat(functionDep.get().getTable()).isNull();

      // --- List: dependencies are not required on listTables responses, but the metric view
      // itself must still be present and tagged as METRIC_VIEW. ---
      List<TableInfo> tables =
          tableOperations.listTables(
              TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, Optional.empty());
      assertThat(tables)
          .anyMatch(
              t ->
                  METRIC_VIEW_NAME.equals(t.getName())
                      && TableType.METRIC_VIEW.equals(t.getTableType()));
    } finally {
      tableOperations.deleteTable(METRIC_VIEW_FULL_NAME);
    }
  }
}
