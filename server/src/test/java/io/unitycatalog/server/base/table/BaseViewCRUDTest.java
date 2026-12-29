package io.unitycatalog.server.base.table;

import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static io.unitycatalog.server.utils.TestUtils.assertSameIdentity;
import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.Dependency;
import io.unitycatalog.client.model.DependencyList;
import io.unitycatalog.client.model.TableDependency;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.UpdateTable;
import io.unitycatalog.server.base.ServerConfig;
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

public abstract class BaseViewCRUDTest extends BaseTableCRUDTestEnv {

  protected ViewOperations viewOperations;

  protected abstract ViewOperations createViewOperations(ServerConfig serverConfig);

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    viewOperations = createViewOperations(serverConfig);
  }

  protected static final String VIEW_NAME = "uc_test_view";
  protected static final String VIEW_FULL_NAME =
      TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + "." + VIEW_NAME;
  private static final String RENAMED_VIEW_NAME = "uc_test_view_renamed";
  private static final String RENAMED_VIEW_FULL_NAME =
      TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + "." + RENAMED_VIEW_NAME;
  protected static final String SOURCE_TABLE_FULL_NAME =
      TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".source_events";

  protected static final String VIEW_DEFINITION =
      "SELECT as_int, as_string FROM " + SOURCE_TABLE_FULL_NAME;

  protected static final Map<String, String> PROPERTIES =
      Map.of("team", "analytics", "refresh", "daily");

  private static DependencyList nullDependencyList() {
    return new DependencyList().dependencies(Arrays.asList((Dependency) null));
  }

  private static DependencyList makeDependencyList(String... tableFullNames) {
    DependencyList depList = new DependencyList();
    depList.setDependencies(
        Arrays.stream(tableFullNames)
            .map(name -> new Dependency().table(new TableDependency().tableFullName(name)))
            .collect(Collectors.toList()));
    return depList;
  }

  private CreateTable validViewRequest() {
    return new CreateTable()
        .name(VIEW_NAME)
        .catalogName(TestUtils.CATALOG_NAME)
        .schemaName(TestUtils.SCHEMA_NAME)
        .columns(COLUMNS)
        .tableType(TableType.VIEW)
        .viewDefinition(VIEW_DEFINITION)
        .viewDependencies(makeDependencyList(SOURCE_TABLE_FULL_NAME));
  }

  private void createSourceTable() throws Exception {
    createSourceTable("source_events");
  }

  private void createSourceTable(String name) throws Exception {
    createTestingTable(
        name,
        TableType.EXTERNAL,
        Optional.of(Files.createTempDirectory(testDirectoryRoot, "source").toString()),
        tableOperations);
  }

  @Test
  public void testUpdateViewReplacesDefinition() throws Exception {
    createSourceTable();
    createSourceTable("replacement_events");
    TableInfo created =
        tableOperations.createTable(
            validViewRequest().comment("old comment").properties(Map.of("old", "value")));

    String replacementDependency =
        TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".replacement_events";
    UpdateTable update =
        new UpdateTable()
            .columns(List.of(COLUMNS.get(0)))
            .viewDefinition("SELECT as_int FROM " + replacementDependency)
            .viewDependencies(makeDependencyList(replacementDependency))
            .comment("new comment")
            .properties(Map.of("new", "value"));

    TableInfo updated = viewOperations.updateTable(VIEW_FULL_NAME, update);

    assertSameIdentity(created, updated);
    assertThat(updated.getUpdatedAt()).isGreaterThanOrEqualTo(created.getUpdatedAt());
    assertThat(updated.getComment()).isEqualTo("new comment");
    assertThat(updated.getColumns()).extracting(ColumnInfo::getName).containsExactly("as_int");
    assertThat(updated.getProperties()).containsExactly(Map.entry("new", "value"));
    assertThat(updated.getViewDefinition()).isEqualTo(update.getViewDefinition());
    assertThat(updated.getViewDependencies().getDependencies())
        .extracting(dep -> dep.getTable().getTableFullName())
        .containsExactly(replacementDependency);
    assertThat(tableOperations.getTable(VIEW_FULL_NAME)).isEqualTo(updated);
  }

  @Test
  public void testUpdateViewRenamesAndReplacesDefinitionTogether() throws Exception {
    createSourceTable();
    TableInfo created = tableOperations.createTable(validViewRequest());

    TableInfo updated =
        viewOperations.updateTable(
            VIEW_FULL_NAME,
            new UpdateTable()
                .newName(RENAMED_VIEW_NAME)
                .viewDefinition("SELECT 1")
                .comment("renamed"));

    assertThat(updated.getTableId()).isEqualTo(created.getTableId());
    assertThat(updated.getName()).isEqualTo(RENAMED_VIEW_NAME);
    assertThat(updated.getViewDefinition()).isEqualTo("SELECT 1");
    assertThat(updated.getViewDependencies().getDependencies()).isEmpty();
    assertThat(updated.getComment()).isEqualTo("renamed");
    assertThat(tableOperations.getTable(RENAMED_VIEW_FULL_NAME)).isEqualTo(updated);
    assertApiException(
        () -> tableOperations.getTable(VIEW_FULL_NAME), ErrorCode.TABLE_NOT_FOUND, VIEW_NAME);
  }

  @Test
  public void testUpdateViewKeepsOmittedFields() throws Exception {
    createSourceTable();
    TableInfo created =
        tableOperations.createTable(
            validViewRequest().comment("old comment").properties(Map.of("old", "value")));

    // The Java client sends an empty columns list by default, which counts as omitted.
    TableInfo updated =
        viewOperations.updateTable(
            VIEW_FULL_NAME, new UpdateTable().properties(Map.of("new", "value")));

    assertThat(updated.getProperties()).containsExactly(Map.entry("new", "value"));
    assertThat(updated)
        .usingRecursiveComparison()
        .ignoringFields("properties", "updatedAt", "updatedBy")
        .isEqualTo(created);
    assertThat(tableOperations.getTable(VIEW_FULL_NAME)).isEqualTo(updated);
  }

  /** Properties the database cannot store are a 400 on update, and leave the view unchanged. */
  @Test
  public void testUpdateViewRejectsUnstorableProperties() throws Exception {
    createSourceTable();
    TableInfo created =
        tableOperations.createTable(validViewRequest().properties(Map.of("a", "b")));

    for (TestUtils.UnstorableProperties unstorable : TestUtils.UNSTORABLE_PROPERTIES) {
      TestUtils.assertHttpApiException(
          TestUtils.sendRaw(
              serverConfig,
              "PATCH",
              "/api/2.1/unity-catalog/tables/" + VIEW_FULL_NAME,
              Optional.of("{\"properties\":" + unstorable.json() + "}")),
          ErrorCode.INVALID_ARGUMENT,
          unstorable.message());
      assertThat(tableOperations.getTable(VIEW_FULL_NAME)).isEqualTo(created);
    }
  }

  @Test
  public void testUpdateViewDefinitionReplacesDependencies() throws Exception {
    createSourceTable();
    tableOperations.createTable(validViewRequest().comment("comment"));

    // Omitting view_dependencies with a new definition stores none, as on create.
    TableInfo updated =
        viewOperations.updateTable(VIEW_FULL_NAME, new UpdateTable().viewDefinition("SELECT 1"));

    assertThat(updated.getViewDefinition()).isEqualTo("SELECT 1");
    assertThat(updated.getViewDependencies().getDependencies()).isEmpty();
    assertThat(updated.getComment()).isEqualTo("comment");
    assertThat(tableOperations.getTable(VIEW_FULL_NAME)).isEqualTo(updated);
  }

  @Test
  public void testUpdateViewDependenciesReplacesOnlyDependencies() throws Exception {
    createSourceTable();
    TableInfo created = tableOperations.createTable(validViewRequest().comment("comment"));

    TableInfo updated =
        viewOperations.updateTable(
            VIEW_FULL_NAME,
            new UpdateTable().viewDependencies(new DependencyList().dependencies(List.of())));

    assertThat(updated.getViewDefinition()).isEqualTo(created.getViewDefinition());
    assertThat(updated.getComment()).isEqualTo("comment");
    assertThat(updated.getViewDependencies().getDependencies()).isEmpty();
    assertThat(tableOperations.getTable(VIEW_FULL_NAME)).isEqualTo(updated);
  }

  @Test
  public void testUpdateViewStoresEmptyComment() throws Exception {
    createSourceTable();
    tableOperations.createTable(validViewRequest().comment("old comment"));

    TableInfo updated = viewOperations.updateTable(VIEW_FULL_NAME, new UpdateTable().comment(""));

    assertThat(updated.getComment()).isEmpty();
    assertThat(tableOperations.getTable(VIEW_FULL_NAME)).isEqualTo(updated);
  }

  @Test
  public void testUpdateViewDoesNotRecheckUnchangedDependencies() throws Exception {
    createSourceTable();
    tableOperations.createTable(validViewRequest());
    tableOperations.deleteTable(SOURCE_TABLE_FULL_NAME);

    TableInfo updated =
        viewOperations.updateTable(VIEW_FULL_NAME, new UpdateTable().comment("still readable"));

    assertThat(updated.getComment()).isEqualTo("still readable");
    assertThat(updated.getViewDependencies().getDependencies())
        .extracting(dep -> dep.getTable().getTableFullName())
        .containsExactly(SOURCE_TABLE_FULL_NAME);
  }

  /** Back-to-back updates get distinct times, so each one makes the time read before it stale. */
  @Test
  public void testUpdateViewWithExpectedUpdatedAt() throws Exception {
    createSourceTable();
    TableInfo current = tableOperations.createTable(validViewRequest());
    for (int i = 0; i < 5; i++) {
      TableInfo updated =
          viewOperations.updateTable(
              VIEW_FULL_NAME,
              new UpdateTable().comment("c" + i).expectedUpdatedAt(current.getUpdatedAt()));
      assertThat(updated.getComment()).isEqualTo("c" + i);
      assertThat(updated.getUpdatedAt()).isGreaterThan(current.getUpdatedAt());
      current = updated;
    }
  }

  /**
   * A stale expected_updated_at fails the update, also one that sets nothing else, and leaves the
   * view unchanged.
   */
  @Test
  public void testUpdateViewRejectsStaleExpectedUpdatedAt() throws Exception {
    createSourceTable();
    TableInfo created = tableOperations.createTable(validViewRequest());
    TableInfo current =
        viewOperations.updateTable(VIEW_FULL_NAME, new UpdateTable().comment("concurrent"));

    for (UpdateTable stale :
        List.of(
            new UpdateTable().properties(Map.of("k", "v")),
            new UpdateTable().viewDefinition("SELECT 1"),
            new UpdateTable().newName(RENAMED_VIEW_NAME),
            new UpdateTable())) {
      assertApiException(
          () ->
              viewOperations.updateTable(
                  VIEW_FULL_NAME, stale.expectedUpdatedAt(created.getUpdatedAt())),
          ErrorCode.UPDATE_REQUIREMENT_CONFLICT,
          VIEW_FULL_NAME + " changed concurrently");
      assertThat(tableOperations.getTable(VIEW_FULL_NAME)).isEqualTo(current);
    }
  }

  @Test
  public void testUpdateMissingViewIsNotFound() {
    assertApiException(
        () ->
            viewOperations.updateTable(
                VIEW_FULL_NAME, new UpdateTable().viewDefinition("SELECT 1")),
        ErrorCode.TABLE_NOT_FOUND,
        "Table not found: " + VIEW_FULL_NAME);
  }

  private static Stream<Arguments> nonViewUpdateCases() {
    String notAView =
        "Cannot update the view definition of "
            + SOURCE_TABLE_FULL_NAME
            + ": it is a EXTERNAL, not a view";
    String unimplemented =
        "Updating the comment, properties, or columns of a EXTERNAL table is not supported yet";
    // The Spark connector maps FAILED_PRECONDITION (not INVALID_ARGUMENT) to NoSuchViewException.
    return Stream.of(
        Arguments.of(
            "view_definition",
            new UpdateTable().viewDefinition("SELECT 1"),
            ErrorCode.FAILED_PRECONDITION,
            notAView),
        Arguments.of(
            "view_dependencies",
            new UpdateTable().viewDependencies(makeDependencyList(SOURCE_TABLE_FULL_NAME)),
            ErrorCode.FAILED_PRECONDITION,
            notAView),
        Arguments.of(
            "comment", new UpdateTable().comment("c"), ErrorCode.UNIMPLEMENTED, unimplemented),
        Arguments.of(
            "properties",
            new UpdateTable().properties(Map.of("k", "v")),
            ErrorCode.UNIMPLEMENTED,
            unimplemented),
        Arguments.of(
            "columns",
            new UpdateTable().columns(List.of(COLUMNS.get(0))),
            ErrorCode.UNIMPLEMENTED,
            unimplemented));
  }

  @ParameterizedTest(name = "updateTable rejects {0} on a table and leaves it unchanged")
  @MethodSource("nonViewUpdateCases")
  public void testUpdateTableRejectsViewFieldsOnTable(
      String label, UpdateTable update, ErrorCode expectedCode, String expectedMessage)
      throws Exception {
    createSourceTable();
    TableInfo before = tableOperations.getTable(SOURCE_TABLE_FULL_NAME);

    assertApiException(
        () -> viewOperations.updateTable(SOURCE_TABLE_FULL_NAME, update),
        expectedCode,
        expectedMessage);
    assertThat(tableOperations.getTable(SOURCE_TABLE_FULL_NAME)).isEqualTo(before);
  }

  private static Stream<Arguments> negativeUpdateCases() {
    return Stream.of(
        Arguments.of(
            "empty view_definition",
            new UpdateTable().viewDefinition(""),
            ErrorCode.INVALID_ARGUMENT,
            "view_definition is required for view"),
        Arguments.of(
            "column without type_json",
            new UpdateTable()
                .columns(
                    List.of(
                        new ColumnInfo()
                            .name("c")
                            .typeName(ColumnTypeName.INT)
                            .typeText("int")
                            .position(0))),
            ErrorCode.INVALID_ARGUMENT,
            "Invalid type_json for column c"),
        Arguments.of(
            "non-existent dependency",
            new UpdateTable()
                .viewDefinition("SELECT 1")
                .viewDependencies(
                    makeDependencyList(
                        TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".missing")),
            ErrorCode.NOT_FOUND,
            "View dependency table does not exist"),
        Arguments.of(
            "null dependency",
            new UpdateTable().viewDefinition("SELECT 1").viewDependencies(nullDependencyList()),
            ErrorCode.INVALID_ARGUMENT,
            "view_dependencies must not contain null entries"),
        // On update the view exists, so the dependency check alone would accept it.
        Arguments.of(
            "dependency on itself",
            new UpdateTable().viewDependencies(makeDependencyList(VIEW_FULL_NAME)),
            ErrorCode.INVALID_ARGUMENT,
            "view_dependencies must not reference the view itself"),
        Arguments.of(
            "dependency on itself in another case",
            new UpdateTable()
                .viewDefinition("SELECT 1")
                .viewDependencies(makeDependencyList(VIEW_FULL_NAME.toUpperCase())),
            ErrorCode.INVALID_ARGUMENT,
            "view_dependencies must not reference the view itself"),
        // A rename in the same request makes the new name the view's own.
        Arguments.of(
            "dependency on its new name",
            new UpdateTable()
                .newName(RENAMED_VIEW_NAME)
                .viewDependencies(makeDependencyList(RENAMED_VIEW_FULL_NAME)),
            ErrorCode.INVALID_ARGUMENT,
            "view_dependencies must not reference the view itself"),
        Arguments.of(
            "dependency on its old name",
            new UpdateTable()
                .newName(RENAMED_VIEW_NAME)
                .viewDependencies(makeDependencyList(VIEW_FULL_NAME)),
            ErrorCode.NOT_FOUND,
            "View dependency table does not exist"));
  }

  @ParameterizedTest(name = "updateTable rejects view with {0} and leaves it unchanged")
  @MethodSource("negativeUpdateCases")
  public void testUpdateViewNegativeCases(
      String label, UpdateTable update, ErrorCode expectedCode, String expectedMessage)
      throws Exception {
    createSourceTable();
    TableInfo created = tableOperations.createTable(validViewRequest());

    assertApiException(
        () -> viewOperations.updateTable(VIEW_FULL_NAME, update), expectedCode, expectedMessage);
    assertThat(tableOperations.getTable(VIEW_FULL_NAME)).isEqualTo(created);
  }

  @Test
  public void testViewCRUD() throws Exception {
    assertApiException(
        () -> tableOperations.getTable(VIEW_FULL_NAME), ErrorCode.TABLE_NOT_FOUND, VIEW_FULL_NAME);

    createSourceTable();

    CreateTable createRequest =
        validViewRequest()
            .comment("A simple SQL view")
            .properties(PROPERTIES)
            // Out of position order: reads must still return columns in position order.
            .columns(List.of(COLUMNS.get(1), COLUMNS.get(0)));

    TableInfo created = tableOperations.createTable(createRequest);
    assertThat(created.getName()).isEqualTo(VIEW_NAME);
    assertThat(created.getCatalogName()).isEqualTo(TestUtils.CATALOG_NAME);
    assertThat(created.getSchemaName()).isEqualTo(TestUtils.SCHEMA_NAME);
    assertThat(created.getTableType()).isEqualTo(TableType.VIEW);
    assertThat(created.getViewDefinition()).isEqualTo(VIEW_DEFINITION);
    assertThat(created.getComment()).isEqualTo("A simple SQL view");
    assertThat(created.getColumns()).hasSize(COLUMNS.size());
    assertThat(created.getCreatedAt()).isNotNull();
    assertThat(created.getTableId()).isNotNull();
    assertThat(created.getStorageLocation()).as("Views should have no storage location").isNull();
    assertThat(created.getProperties()).containsAllEntriesOf(PROPERTIES);
    assertThat(created.getViewDependencies()).isNotNull();
    assertThat(created.getViewDependencies().getDependencies()).hasSize(1);
    assertThat(created.getViewDependencies().getDependencies().get(0).getTable().getTableFullName())
        .isEqualTo(SOURCE_TABLE_FULL_NAME);

    TableInfo fetched = tableOperations.getTable(VIEW_FULL_NAME);
    assertThat(fetched)
        .as("getTable should return the same view that createTable returned")
        .usingRecursiveComparison()
        .ignoringFields("columns")
        .isEqualTo(created);
    assertThat(fetched.getColumns()).usingRecursiveComparison().isEqualTo(COLUMNS);

    List<TableInfo> tables =
        tableOperations.listTables(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, Optional.empty());
    assertThat(tables)
        .as("View should appear in listTables")
        .anyMatch(t -> VIEW_NAME.equals(t.getName()) && TableType.VIEW.equals(t.getTableType()));
    // listTables loads properties and view dependencies for the whole page at once; each entry
    // must still carry exactly its own, as getTable returns them.
    assertThat(tables)
        .as("listTables should return the view with its own properties and dependencies")
        .contains(fetched);
    assertThat(tables)
        .as("listTables should return the source table with its own properties")
        .contains(tableOperations.getTable(SOURCE_TABLE_FULL_NAME));

    tableOperations.deleteTable(VIEW_FULL_NAME);
    assertApiException(
        () -> tableOperations.getTable(VIEW_FULL_NAME), ErrorCode.TABLE_NOT_FOUND, VIEW_FULL_NAME);

    // view_dependencies is optional for a plain view: a client that does not compute base-table
    // lineage (e.g. Spark for a plain view) may omit it. The view is still created and readable.
    TableInfo createdWithoutDeps =
        tableOperations.createTable(validViewRequest().viewDependencies(null));
    assertThat(createdWithoutDeps.getName()).isEqualTo(VIEW_NAME);
    assertThat(createdWithoutDeps.getTableType()).isEqualTo(TableType.VIEW);
    assertThat(tableOperations.getTable(VIEW_FULL_NAME).getName()).isEqualTo(VIEW_NAME);
    tableOperations.deleteTable(VIEW_FULL_NAME);
  }

  /**
   * Hibernate maps an unannotated String as varchar(255). View properties (user TBLPROPERTIES,
   * Spark view.sqlConfig.*) can exceed that; create/get must round-trip a longer value.
   */
  @Test
  public void testCreateViewAcceptsPropertyValueLongerThanDefaultVarchar() throws Exception {
    createSourceTable();
    String longValue = "x".repeat(300);
    TableInfo created =
        tableOperations.createTable(validViewRequest().properties(Map.of("user.note", longValue)));
    try {
      assertThat(created.getProperties()).containsEntry("user.note", longValue);
      assertThat(tableOperations.getTable(VIEW_FULL_NAME).getProperties())
          .containsEntry("user.note", longValue);
    } finally {
      tableOperations.deleteTable(VIEW_FULL_NAME);
    }
  }

  private static Stream<Arguments> negativeCreateCases() {
    return Stream.of(
        Arguments.of(
            "missing view_definition",
            (UnaryOperator<CreateTable>) request -> request.viewDefinition(null),
            ErrorCode.INVALID_ARGUMENT,
            "view_definition is required for view"),
        Arguments.of(
            "empty column list",
            (UnaryOperator<CreateTable>) request -> request.columns(List.of()),
            ErrorCode.INVALID_ARGUMENT,
            "columns must contain at least one entry for view"),
        Arguments.of(
            // A client that omits `columns` entirely sends null rather than an empty list. This
            // must be rejected the same way, not surface as an internal error.
            "missing columns",
            (UnaryOperator<CreateTable>) request -> request.columns(null),
            ErrorCode.INVALID_ARGUMENT,
            "columns must contain at least one entry for view"),
        Arguments.of(
            "non-existent dependency",
            (UnaryOperator<CreateTable>)
                request ->
                    request.viewDependencies(
                        makeDependencyList(
                            TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".missing")),
            ErrorCode.NOT_FOUND,
            "View dependency table does not exist"),
        Arguments.of(
            "null dependency",
            (UnaryOperator<CreateTable>) request -> request.viewDependencies(nullDependencyList()),
            ErrorCode.INVALID_ARGUMENT,
            "view_dependencies must not contain null entries"));
  }

  @ParameterizedTest(name = "createTable rejects view with {0}")
  @MethodSource("negativeCreateCases")
  public void testCreateViewNegativeCases(
      String label,
      UnaryOperator<CreateTable> mutator,
      ErrorCode expectedCode,
      String expectedMessageSubstring) {
    CreateTable badRequest = mutator.apply(validViewRequest());
    assertApiException(
        () -> tableOperations.createTable(badRequest), expectedCode, expectedMessageSubstring);
  }
}
