package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME2;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.assertSameIdentity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.UpdateTable;
import java.util.ConcurrentModificationException;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import lombok.SneakyThrows;
import org.assertj.core.api.ThrowingConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.invocation.InvocationOnMock;

/**
 * Spark 4.2 exposes the v2 {@code ViewCatalog}, so view create/drop route to Unity Catalog through
 * SQL DDL. The shared read guarantees (query-output-column and creation-context round-trips) live
 * in {@link AbstractViewReadIntegrationTest}; this subclass supplies the SQL create/drop and the
 * {@code SHOW VIEWS} check, and adds the 4.2-only dependency-derivation assertions (the 4.0/4.1
 * read-only path creates views via the SDK and never derives dependencies).
 */
public class UCViewDDLIntegrationTest extends AbstractViewReadIntegrationTest {

  @Override
  protected void createView() {
    // Declare DECLARED_COLUMNS over VIEW_QUERY's output (QUERY_OUTPUT_COLUMNS); the names differ,
    // so this exercises the query-output-column round-trip.
    sql(
        "CREATE VIEW %s (%s) AS %s",
        VIEW_FULL_NAME, String.join(", ", DECLARED_COLUMNS), VIEW_QUERY);
  }

  @Override
  protected void dropView() {
    sql("DROP VIEW %s", VIEW_FULL_NAME);
  }

  @Override
  protected void verifyShowViews(boolean expectPresent) {
    List<String> views =
        sql("SHOW VIEWS IN %s.%s", CATALOG_NAME, SCHEMA_NAME).stream()
            .map(r -> r.getString(1))
            .toList();
    if (expectPresent) {
      // SHOW VIEWS lists views only -- the view is present, the source Delta tables are not.
      assertThat(views).contains(VIEW_NAME).doesNotContain(EMPLOYEES_TABLE_NAME);
    } else {
      assertThat(views).doesNotContain(VIEW_NAME);
    }
  }

  /**
   * On the 4.2 create path the connector derives view dependencies from the query text; assert the
   * lifecycle view's two joined base tables were persisted (the unqualified {@code employees}
   * qualified via the creation context, and the cross-catalog {@code departments}).
   */
  @Override
  protected void verifyViewDependencies() {
    assertThat(getServerTable(VIEW_FULL_NAME).getViewDependencies().getDependencies())
        .extracting(dependency -> dependency.getTable().getTableFullName())
        .containsExactlyInAnyOrder(EMPLOYEES_TABLE_FULL_NAME, DEPARTMENTS_TABLE_FULL_NAME);
  }

  /** A case-differing CTE reference is not leaked as a dependency; only the base table is kept. */
  @Test
  public void testCreateViewDerivesDependenciesWithCaseInsensitiveCte() {
    final String DEP_SRC_TABLE_NAME = "dep_src";
    final String DEP_SRC_TABLE_FULL_NAME =
        CATALOG_NAME + "." + SCHEMA_NAME + "." + DEP_SRC_TABLE_NAME;

    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    sql(
        "CREATE TABLE %s (c INT) USING delta LOCATION '%s'",
        DEP_SRC_TABLE_FULL_NAME, testDirectoryRoot.resolve(DEP_SRC_TABLE_NAME).toUri());
    sql(
        "CREATE VIEW %s AS WITH v_cte AS (SELECT * FROM %s) SELECT * FROM V_CTE",
        VIEW_FULL_NAME, DEP_SRC_TABLE_FULL_NAME);
    assertThat(getServerTable(VIEW_FULL_NAME).getViewDependencies().getDependencies())
        .extracting(dependency -> dependency.getTable().getTableFullName())
        .containsExactly(DEP_SRC_TABLE_FULL_NAME);

    // CHAR/VARCHAR views are checked here to share this test's server.
    verifyCharVarcharViews();
  }

  @Test
  public void testCreateOrReplaceExistingViewPreservesIdentityAndRefreshesMetadata() {
    createSessionAndView();
    TableInfo before = getServerTable(VIEW_FULL_NAME);

    sql(
        "CREATE OR REPLACE VIEW %s AS SELECT id AS employee_id FROM %s WHERE id = 2",
        VIEW_FULL_NAME, EMPLOYEES_TABLE_NAME);

    TableInfo after = getServerTable(VIEW_FULL_NAME);
    assertSameIdentity(before, after);
    assertThat(after.getColumns())
        .extracting(ColumnInfo::getName)
        .containsExactly("employee_id");
    assertThat(after.getViewDependencies().getDependencies())
        .extracting(dependency -> dependency.getTable().getTableFullName())
        .containsExactly(EMPLOYEES_TABLE_FULL_NAME);
    assertThat(sql("SELECT employee_id FROM %s", VIEW_FULL_NAME).get(0).getInt(0)).isEqualTo(2);
  }

  @Test
  @SneakyThrows
  public void testCreateOrReplaceReplacesComment() {
    createSessionAndView();
    sql(
        "CREATE OR REPLACE VIEW %s COMMENT 'original' AS SELECT id FROM %s",
        VIEW_FULL_NAME, EMPLOYEES_TABLE_NAME);
    assertThat(getServerTable(VIEW_FULL_NAME).getComment()).isEqualTo("original");

    // Full replace: the statement's (absent) comment wins, as in Spark's v1 CREATE OR REPLACE.
    // The server stores it as an empty comment, which Spark shows as none.
    sql("CREATE OR REPLACE VIEW %s AS SELECT id FROM %s", VIEW_FULL_NAME, EMPLOYEES_TABLE_NAME);
    assertThat(getServerTable(VIEW_FULL_NAME).getComment()).isEmpty();
    assertThat(session.catalog().getTable(VIEW_FULL_NAME).description()).isNull();
  }

  @Test
  public void testCreateOrReplaceViewOverTableFails() {
    createSessionAndView();
    TableInfo before = getServerTable(EMPLOYEES_TABLE_FULL_NAME);

    assertThatThrownBy(
            () ->
                sql(
                    "CREATE OR REPLACE VIEW %s AS SELECT 1 AS id",
                    EMPLOYEES_TABLE_FULL_NAME))
        .hasMessageContaining("EXPECT_VIEW_NOT_TABLE");
    assertThat(getServerTable(EMPLOYEES_TABLE_FULL_NAME)).isEqualTo(before);
  }

  @Test
  public void testAlterViewSetPropertiesKeepsDefinitionAndComment() {
    createSessionAndView();
    sql(
        "CREATE OR REPLACE VIEW %s COMMENT 'original' AS SELECT id FROM %s",
        VIEW_FULL_NAME, EMPLOYEES_TABLE_NAME);
    TableInfo before = getServerTable(VIEW_FULL_NAME);

    sql("ALTER VIEW %s SET TBLPROPERTIES ('k' = 'v')", VIEW_FULL_NAME);

    TableInfo after = getServerTable(VIEW_FULL_NAME);
    assertSameIdentity(before, after);
    assertThat(after.getViewDefinition()).isEqualTo(before.getViewDefinition());
    assertThat(after.getComment()).isEqualTo("original");
    assertThat(after.getProperties()).containsEntry("k", "v");
  }

  /** Stored dependencies are not re-validated, so a dropped source does not block the change. */
  @Test
  public void testAlterViewSetPropertiesAfterSourceTableIsDropped() {
    createSessionAndView();
    TableInfo before = getServerTable(VIEW_FULL_NAME);
    sql("DROP TABLE %s", EMPLOYEES_TABLE_FULL_NAME);

    sql("ALTER VIEW %s SET TBLPROPERTIES ('k' = 'v')", VIEW_FULL_NAME);

    TableInfo after = getServerTable(VIEW_FULL_NAME);
    assertThat(after.getProperties()).containsEntry("k", "v");
    assertThat(after.getViewDefinition()).isEqualTo(before.getViewDefinition());
    assertThat(after.getViewDependencies()).isEqualTo(before.getViewDependencies());
    assertThat(after.getColumns()).isEqualTo(before.getColumns());
  }

  /**
   * The same query text under another schema names another table, so the replace sends the lineage
   * derived in that schema, even though the definition is unchanged.
   */
  @Test
  public void testReplaceViewUnderAnotherSchemaReplacesDependencies() {
    final String otherSchema = "replace_ctx";
    final String otherEmployees = CATALOG_NAME + "." + otherSchema + "." + EMPLOYEES_TABLE_NAME;
    createSessionAndView();
    sql("CREATE SCHEMA %s.%s", CATALOG_NAME, otherSchema);
    sql(
        "CREATE TABLE %s (id INT) USING delta LOCATION '%s'",
        otherEmployees,
        testDirectoryRoot.resolve(otherSchema + "_" + EMPLOYEES_TABLE_NAME).toUri());
    sql("INSERT INTO %s VALUES (42)", otherEmployees);
    String query = "SELECT id FROM " + EMPLOYEES_TABLE_NAME;
    sql("CREATE OR REPLACE VIEW %s AS %s", VIEW_FULL_NAME, query);
    TableInfo before = getServerTable(VIEW_FULL_NAME);

    sql("USE %s.%s", CATALOG_NAME, otherSchema);
    sql("CREATE OR REPLACE VIEW %s AS %s", VIEW_FULL_NAME, query);

    TableInfo after = getServerTable(VIEW_FULL_NAME);
    assertSameIdentity(before, after);
    assertThat(after.getViewDefinition()).isEqualTo(before.getViewDefinition());
    assertThat(after.getViewDependencies().getDependencies())
        .extracting(dependency -> dependency.getTable().getTableFullName())
        .containsExactly(otherEmployees);
    assertThat(sql("SELECT id FROM %s", VIEW_FULL_NAME))
        .extracting(row -> row.getInt(0))
        .containsExactly(42);
  }

  /**
   * A REST client may set a column comment only in {@code ColumnInfo.comment}, not in {@code
   * type_json}; a property-only change keeps it.
   */
  @Test
  @SneakyThrows
  public void testAlterViewPropertiesKeepsColumnCommentOfRestCreatedView() {
    createSessionAndView();
    String restViewFullName = CATALOG_NAME + "." + SCHEMA_NAME + ".rest_view";
    tableOperations.createTable(
        new CreateTable()
            .name("rest_view")
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .tableType(TableType.VIEW)
            .viewDefinition("SELECT id FROM " + EMPLOYEES_TABLE_FULL_NAME)
            .columns(
                List.of(
                    new ColumnInfo()
                        .name("id")
                        .typeName(ColumnTypeName.INT)
                        .typeText("int")
                        // No comment in the metadata here.
                        .typeJson(
                            "{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,"
                                + "\"metadata\":{}}")
                        .nullable(true)
                        .position(0)
                        .comment("employee id"))));

    sql("ALTER VIEW %s SET TBLPROPERTIES ('k' = 'v')", restViewFullName);
    assertThat(getServerTable(restViewFullName).getColumns())
        .extracting(ColumnInfo::getComment)
        .containsExactly("employee id");

    sql("ALTER VIEW %s UNSET TBLPROPERTIES ('k')", restViewFullName);
    TableInfo after = getServerTable(restViewFullName);
    assertThat(after.getProperties()).doesNotContainKey("k");
    assertThat(after.getColumns())
        .extracting(ColumnInfo::getComment)
        .containsExactly("employee id");
  }

  @Test
  public void testCreateViewIfNotExistsKeepsExistingView() {
    createSessionAndView();
    TableInfo before = getServerTable(VIEW_FULL_NAME);

    sql("CREATE VIEW IF NOT EXISTS %s AS SELECT 1 AS other", VIEW_FULL_NAME);

    assertThat(getServerTable(VIEW_FULL_NAME)).isEqualTo(before);
  }

  @Test
  public void testCreateOrReplaceCreatesMissingView() {
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME, CATALOG_NAME2);
    createSourceTables();
    sql("USE %s.%s", CATALOG_NAME, SCHEMA_NAME);

    sql(
        "CREATE OR REPLACE VIEW %s AS SELECT id AS employee_id FROM %s WHERE id = 1",
        VIEW_FULL_NAME, EMPLOYEES_TABLE_NAME);

    assertThat(sql("SELECT employee_id FROM %s", VIEW_FULL_NAME).get(0).getInt(0)).isEqualTo(1);
    assertThat(getServerTable(VIEW_FULL_NAME).getTableType()).isEqualTo(TableType.VIEW);
  }

  /** Reads CHAR/VARCHAR columns through a view Spark replaced and two REST-created views. */
  @SneakyThrows
  private void verifyCharVarcharViews() {
    String sqlView = VIEW_FULL_NAME;
    String src = CATALOG_NAME + "." + SCHEMA_NAME + ".char_src";
    // The defaults check that CREATE VIEW accepts a CHAR column that has one.
    sql(
        "CREATE TABLE %s (c CHAR(5) DEFAULT 'hi', v VARCHAR(5) DEFAULT 'world',"
            + " tags ARRAY<CHAR(3)>) USING parquet LOCATION '%s'",
        src, testDirectoryRoot.resolve("char_src").toUri());
    sql("INSERT INTO %s (tags) VALUES (array('ab'))", src);

    sql("CREATE OR REPLACE VIEW %s AS SELECT c, v, tags FROM %s", sqlView, src);
    // As for the table, the literal is padded to CHAR(5).
    verifyCharView(sqlView, "hi   ", List.of("hi", "hi   "));
    assertThat(sql("SELECT tags FROM %s", sqlView))
        .extracting(r -> r.getList(0))
        .containsExactly(List.of("ab "));
    session.conf().set("spark.sql.preserveCharVarcharTypeInfo", "true");
    try {
      assertThat(sql("SELECT c, v FROM %s", sqlView))
          .extracting(r -> r.getString(0), r -> r.getString(1))
          .containsExactly(tuple("hi   ", "world"));
    } finally {
      session.conf().unset("spark.sql.preserveCharVarcharTypeInfo");
    }
    List<ColumnInfo> columns = getServerTable(sqlView).getColumns();
    assertThat(columns)
        .extracting(ColumnInfo::getTypeText)
        .containsExactly("char(5)", "varchar(5)", "array<char(3)>");
    assertThat(sql("DESCRIBE %s", sqlView))
        .extracting(r -> r.getString(0), r -> r.getString(1))
        .contains(tuple("tags", "array<char(3)>"));
    JsonNode described =
        new ObjectMapper()
            .readTree(sql("DESCRIBE TABLE EXTENDED %s AS JSON", sqlView).get(0).getString(0));
    assertThat(described.get("columns"))
        .extracting(c -> c.get("name").asText(), c -> c.at("/type/name").asText())
        .contains(tuple("c", "string"), tuple("v", "string"));

    sql("ALTER VIEW %s SET TBLPROPERTIES ('k' = 'v')", sqlView);
    TableInfo altered = getServerTable(sqlView);
    assertThat(altered.getProperties()).containsEntry("k", "v");
    assertThat(altered.getColumns()).isEqualTo(columns);

    String nestedView = CATALOG_NAME + "." + SCHEMA_NAME + ".v_over_view";
    sql("CREATE VIEW %s AS SELECT c, v FROM %s", nestedView, sqlView);
    assertThat(getServerTable(nestedView).getColumns())
        .extracting(ColumnInfo::getTypeText)
        .containsExactly("char(5)", "varchar(5)");
    verifyCharView(nestedView, "hi   ", List.of("hi", "hi   "));

    String restView = createRestCharView("v_rest_char", "SELECT c, v FROM " + src);
    verifyCharView(restView, "hi   ", List.of("hi", "hi   "));
    // Deliberate: the query returns an unpadded string, not the declared CHAR(5), so neither
    // literal matches. Spark's own catalog gives the same result for such a view.
    String unpaddedView = createRestCharView("v_rest_unpadded", "SELECT 'hi' AS c, 'world' AS v");
    verifyCharView(unpaddedView, "hi", List.of());
  }

  /** Checks a view's one row, and whether its CHAR(5) equals 'hi' and a space-padded 'hi'. */
  private void verifyCharView(String view, String value, List<String> matchingLiterals) {
    assertThat(sql("SELECT c, v FROM %s", view))
        .extracting(r -> r.getString(0), r -> r.getString(1))
        .containsExactly(tuple(value, "world"));
    for (String literal : List.of("hi", "hi   ")) {
      assertThat(sql("SELECT v FROM %s WHERE c = '%s'", view, literal))
          .as("%s WHERE c = '%s'", view, literal)
          .extracting(r -> r.getString(0))
          .isEqualTo(matchingLiterals.contains(literal) ? List.of("world") : List.of());
    }
    assertThat(sql("DESCRIBE %s", view))
        .extracting(r -> r.getString(0), r -> r.getString(1))
        .contains(tuple("c", "char(5)"), tuple("v", "varchar(5)"));
  }

  /** Creates a view that declares {@code c CHAR(5), v VARCHAR(5)} whatever the query returns. */
  @SneakyThrows
  private String createRestCharView(String name, String query) {
    tableOperations.createTable(
        new CreateTable()
            .name(name)
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .tableType(TableType.VIEW)
            .viewDefinition(query)
            .columns(
                List.of(
                    restColumn("c", ColumnTypeName.CHAR, "char(5)", 0),
                    restColumn("v", ColumnTypeName.STRING, "varchar(5)", 1))));
    return CATALOG_NAME + "." + SCHEMA_NAME + "." + name;
  }

  private static ColumnInfo restColumn(
      String name, ColumnTypeName typeName, String type, int position) {
    return new ColumnInfo()
        .name(name)
        .typeName(typeName)
        .typeText(type)
        .typeJson(
            String.format(
                "{\"name\":\"%s\",\"type\":\"%s\",\"nullable\":true,\"metadata\":{}}", name, type))
        .nullable(true)
        .position(position);
  }

  /**
   * Another client replaces the view after {@code replaceView} reads it and before it sends the
   * update. The statement must then fail and leave the other client's view as it is, not store
   * fields computed from the old one (issue 2522).
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "ALTER VIEW %s SET TBLPROPERTIES ('k' = 'v')",
        "CREATE OR REPLACE VIEW %s (id COMMENT 'x') AS SELECT id FROM employees"
      })
  public void testReplaceViewFailsWhenViewIsReplacedAfterTheRead(String staleStatement) {
    createSessionAndView();
    sql("CREATE OR REPLACE VIEW %s AS SELECT id FROM employees", VIEW_FULL_NAME);
    AtomicReference<TableInfo> concurrent = new AtomicReference<>();
    runBeforeNextViewUpdate(
        () -> {
          sql(
              "CREATE OR REPLACE VIEW %s AS SELECT name AS person, dept_id FROM employees",
              VIEW_FULL_NAME);
          concurrent.set(getServerTable(VIEW_FULL_NAME));
        });

    Throwable failure = catchThrowable(() -> sql(staleStatement, VIEW_FULL_NAME));

    assertThat(concurrent.get()).as("the concurrent replace ran").isNotNull();
    assertThat(getServerTable(VIEW_FULL_NAME)).isEqualTo(concurrent.get());
    assertThat(failure)
        .isInstanceOf(ConcurrentModificationException.class)
        .hasMessageContaining("was changed concurrently");
  }

  /** As above, but the other client replaces the view before {@code replaceView} reads it. */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "ALTER VIEW %s SET TBLPROPERTIES ('k' = 'v')",
        "ALTER VIEW %s UNSET TBLPROPERTIES ('k')",
        "ALTER VIEW %s AS SELECT id FROM employees WHERE id = 1",
        "ALTER VIEW %s WITH SCHEMA TYPE EVOLUTION"
      })
  public void testAlterViewFailsWhenViewIsReplacedBeforeTheRead(String staleStatement) {
    createSessionAndView();
    sql("CREATE OR REPLACE VIEW %s AS SELECT id FROM employees", VIEW_FULL_NAME);
    AtomicReference<TableInfo> concurrent = new AtomicReference<>();
    runBeforeNextReplaceView(
        () -> {
          sql("CREATE OR REPLACE VIEW %s AS SELECT name AS person FROM employees", VIEW_FULL_NAME);
          concurrent.set(getServerTable(VIEW_FULL_NAME));
        });

    Throwable failure = catchThrowable(() -> sql(staleStatement, VIEW_FULL_NAME));

    assertThat(concurrent.get()).as("the concurrent replace ran").isNotNull();
    assertThat(getServerTable(VIEW_FULL_NAME)).isEqualTo(concurrent.get());
    assertThat(failure)
        .isInstanceOf(ConcurrentModificationException.class)
        .hasMessageContaining("was changed concurrently");
  }

  /**
   * The HTTP client resends an update when the response to the first send is lost. The server then
   * reports a conflict with that first send, and the statement must still succeed.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "ALTER VIEW %s SET TBLPROPERTIES ('k' = 'v')",
        "ALTER VIEW %s AS SELECT id FROM employees WHERE id = 1",
        "CREATE OR REPLACE VIEW %s (person COMMENT 'x') COMMENT 'c' AS SELECT name FROM employees"
      })
  public void testReplaceViewSucceedsWhenItsUpdateIsResent(String statement) {
    createSessionAndView();
    AtomicReference<TableInfo> firstSend = new AtomicReference<>();
    onNextViewUpdate(invocation -> firstSend.set((TableInfo) invocation.callRealMethod()));

    sql(statement, VIEW_FULL_NAME);

    assertThat(firstSend.get()).as("the update was sent twice").isNotNull();
    assertThat(getServerTable(VIEW_FULL_NAME)).isEqualTo(firstSend.get());
  }

  /** The connector owns the property, so an ALTER VIEW that changes it fails. */
  @ParameterizedTest
  @CsvSource(
      quoteCharacter = '"',
      value = {
        "UNSET TBLPROPERTIES ('%s'), is set by the connector",
        "\"SET TBLPROPERTIES ('k' = 'v', '%s' = 'x')\", was changed concurrently"
      })
  public void testAlterViewCannotChangeTheLoadedEtag(String change, String error) {
    createSessionAndView();
    TableInfo before = getServerTable(VIEW_FULL_NAME);
    String statement = String.format(change, UCTableProperties.VIEW_LOADED_ETAG);

    assertThatThrownBy(() -> sql("ALTER VIEW %s %s", VIEW_FULL_NAME, statement))
        .hasMessageContaining(error);
    assertThat(getServerTable(VIEW_FULL_NAME)).isEqualTo(before);
  }

  /**
   * {@code SHOW CREATE TABLE} prints the loaded etag as a property. Running that DDL again
   * later works, and the property is not stored.
   */
  @Test
  public void testReplaceViewIgnoresTheLoadedEtagInCopiedDdl() {
    createSessionAndView();
    String ddl = sql("SHOW CREATE TABLE %s", VIEW_FULL_NAME).get(0).getString(0);
    assertThat(ddl).startsWith("CREATE VIEW").contains(UCTableProperties.VIEW_LOADED_ETAG);
    sql("ALTER VIEW %s SET TBLPROPERTIES ('k' = 'v')", VIEW_FULL_NAME);

    session.sql(ddl.replaceFirst("CREATE VIEW", "CREATE OR REPLACE VIEW"));

    assertThat(getServerTable(VIEW_FULL_NAME).getProperties())
        .doesNotContainKeys("k", UCTableProperties.VIEW_LOADED_ETAG);
  }

  /** Runs {@code action} once, after Spark loaded the view and before the connector reads it. */
  private void runBeforeNextReplaceView(Runnable action) {
    UCSingleCatalog catalog =
        (UCSingleCatalog) session.sessionState().catalogManager().catalog(CATALOG_NAME);
    UCProxy proxy = spy(catalog.ucProxy());
    AtomicReference<Runnable> pending = new AtomicReference<>(action);
    doAnswer(
            invocation -> {
              Runnable next = pending.getAndSet(null);
              if (next != null) {
                next.run();
              }
              return invocation.callRealMethod();
            })
        .when(proxy)
        .replaceView(any(), any());
    catalog.ucProxy_$eq(proxy);
  }

  /** Runs {@code action} once, between the connector's read of the view and its update. */
  private void runBeforeNextViewUpdate(Runnable action) {
    onNextViewUpdate(invocation -> action.run());
  }

  /** Runs {@code action} once, on the connector's next update of the view and before it is sent. */
  @SneakyThrows
  private void onNextViewUpdate(ThrowingConsumer<InvocationOnMock> action) {
    UCSingleCatalog catalog =
        (UCSingleCatalog) session.sessionState().catalogManager().catalog(CATALOG_NAME);
    UCProxy proxy = spy(catalog.ucProxy());
    TablesApi tablesApi = spy(proxy.tablesApi());
    AtomicReference<ThrowingConsumer<InvocationOnMock>> pending = new AtomicReference<>(action);
    doAnswer(
            invocation -> {
              // Cleared first, since the action updates the view through this catalog too.
              ThrowingConsumer<InvocationOnMock> next = pending.getAndSet(null);
              if (next != null) {
                next.accept(invocation);
              }
              return invocation.callRealMethod();
            })
        .when(tablesApi)
        .updateTable(eq(VIEW_FULL_NAME), any(UpdateTable.class));
    doReturn(tablesApi).when(proxy).tablesApi();
    catalog.ucProxy_$eq(proxy);
  }

  @SneakyThrows
  private TableInfo getServerTable(String fullName) {
    return tableOperations.getTable(fullName);
  }
}
