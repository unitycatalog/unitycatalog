package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME2;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.assertSameIdentity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import java.util.List;
import java.util.Set;
import lombok.SneakyThrows;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.View;
import org.apache.spark.sql.connector.catalog.ViewCatalog;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.Test;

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

  /**
   * The stored dependencies are the UC tables the query reads: not a CTE, whose name can differ in
   * case, and not the sources the server does not know, which it would reject.
   */
  @Test
  public void testViewDependenciesListOnlyUCTables() {
    final String source = CATALOG_NAME + "." + SCHEMA_NAME + ".dep_src";
    final String cteNamedTable = CATALOG_NAME + "." + SCHEMA_NAME + ".V_CTE";
    final String sessionTable = SPARK_CATALOG + ".default.session_src";
    final String path = testDirectoryRoot.resolve("path_src").toUri().toString();

    // spark_catalog is not passed, so it is Spark's session catalog (with Delta) and not UC.
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    for (String table : List.of(source, cteNamedTable)) {
      sql(
          "CREATE TABLE %s (c INT) USING delta LOCATION '%s'",
          table, testDirectoryRoot.resolve(table).toUri());
    }
    sql("INSERT INTO %s VALUES (1), (2), (3)", source);
    sql("INSERT INTO %s VALUES (42)", cteNamedTable);
    sql("USE %s.%s", CATALOG_NAME, SCHEMA_NAME);
    String cteQuery = "WITH v_cte AS (SELECT * FROM dep_src) SELECT * FROM V_CTE";
    sql("CREATE VIEW %s AS %s", VIEW_FULL_NAME, cteQuery);
    assertThat(viewDependencies()).containsExactly(source);

    // With case-sensitive names the same text reads the table V_CTE, not the CTE.
    session.conf().set("spark.sql.caseSensitive", "true");
    sql("CREATE OR REPLACE VIEW %s AS %s", VIEW_FULL_NAME, cteQuery);
    assertThat(viewDependencies()).containsExactlyInAnyOrder(source, cteNamedTable);
    assertThat(viewValues()).containsExactly(42);

    // A property change in a session with another setting is no replacement; ALTER VIEW AS is one.
    session.conf().set("spark.sql.caseSensitive", "false");
    sql("ALTER VIEW %s SET TBLPROPERTIES ('k' = 'v')", VIEW_FULL_NAME);
    assertThat(viewDependencies()).containsExactlyInAnyOrder(source, cteNamedTable);
    sql("ALTER VIEW %s AS %s", VIEW_FULL_NAME, cteQuery);
    assertThat(viewDependencies()).containsExactly(source);

    sql(
        "CREATE TABLE %s (c INT) USING parquet LOCATION '%s'",
        sessionTable, testDirectoryRoot.resolve("session_src").toUri());
    try {
      sql("INSERT INTO %s VALUES (2), (3)", sessionTable);
      session.sql("SELECT 3 AS c").write().parquet(path);
      sql("DROP VIEW %s", VIEW_FULL_NAME);
      sql(
          "CREATE VIEW %s AS SELECT c FROM %s JOIN %s USING (c) JOIN parquet.`%s` USING (c)",
          VIEW_FULL_NAME, source, sessionTable, path);
      assertThat(viewDependencies()).containsExactly(source);
      assertThat(viewValues()).containsExactly(3);
    } finally {
      sql("DROP TABLE IF EXISTS %s", sessionTable);
    }

    // With a non-UC catalog current, Spark reads nest.s.t in its nested namespace nest.s.
    session.conf().set("spark.sql.catalog.ext", NestedNamespaceCatalog.class.getName());
    sql("USE ext");
    sql("DROP VIEW %s", VIEW_FULL_NAME);
    sql("CREATE VIEW %s AS SELECT c FROM nest.s.t JOIN %s USING (c)", VIEW_FULL_NAME, source);
    assertThat(viewDependencies()).containsExactly(source);

    // CHAR/VARCHAR views are checked here to share this test's server.
    verifyCharVarcharViews();
  }

  @Test
  @SneakyThrows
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

    // The lineage of a new definition is unknown if it names a catalog the session lacks. The old
    // list describes the old definition, so it is cleared.
    String unknownLineage = "SELECT id FROM not_configured.s.t";
    ViewCatalog catalog =
        (ViewCatalog) session.sessionState().catalogManager().catalog(CATALOG_NAME);
    catalog.createOrReplaceView(
        Identifier.of(new String[] {SCHEMA_NAME}, VIEW_NAME),
        new View.Builder()
            .withColumns(new Column[] {Column.create("id", DataTypes.IntegerType)})
            .withQueryText(unknownLineage)
            .withCurrentCatalog(CATALOG_NAME)
            .withCurrentNamespace(new String[] {SCHEMA_NAME})
            .build());
    assertThat(getServerTable(VIEW_FULL_NAME).getViewDefinition()).isEqualTo(unknownLineage);
    assertThat(viewDependencies()).isEmpty();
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

  /**
   * Stored dependencies are not re-validated, so a dropped source does not block the change. Nor
   * are they derived again, so they stay when {@code spark_catalog} was a UC catalog at creation
   * and is Spark's own one when the property changes.
   */
  @Test
  public void testAlterViewSetPropertiesAfterSourceTableIsDropped() {
    final String sparkCatalogTable = SPARK_CATALOG + "." + SCHEMA_NAME + ".sc_src";
    createSessionAndView();
    sql(
        "CREATE TABLE %s (id INT) USING delta LOCATION '%s'",
        sparkCatalogTable, testDirectoryRoot.resolve("sc_src").toUri());
    sql(
        "CREATE OR REPLACE VIEW %s AS SELECT id FROM %s JOIN %s USING (id)",
        VIEW_FULL_NAME, EMPLOYEES_TABLE_NAME, sparkCatalogTable);
    assertThat(viewDependencies())
        .containsExactlyInAnyOrder(EMPLOYEES_TABLE_FULL_NAME, sparkCatalogTable);
    TableInfo before = getServerTable(VIEW_FULL_NAME);
    sql("DROP TABLE %s", EMPLOYEES_TABLE_FULL_NAME);

    for (String value : List.of("spark_catalog is UC", "spark_catalog is not UC")) {
      sql("ALTER VIEW %s SET TBLPROPERTIES ('k' = '%s')", VIEW_FULL_NAME, value);

      TableInfo after = getServerTable(VIEW_FULL_NAME);
      assertThat(after.getProperties()).containsEntry("k", value);
      assertThat(after.getViewDefinition()).isEqualTo(before.getViewDefinition());
      assertThat(after.getViewDependencies()).isEqualTo(before.getViewDependencies());
      assertThat(after.getColumns()).isEqualTo(before.getColumns());

      session.stop();
      session = createSparkSessionWithCatalogs(CATALOG_NAME);
    }
  }

  /**
   * The same query text under another schema names another table, so the replace sends the lineage
   * derived in that schema, even though the definition is unchanged. Under a schema of Spark's
   * session catalog the view has no UC lineage.
   */
  @Test
  public void testReplaceViewUnderAnotherSchemaReplacesDependencies() {
    final String sessionSchema = SPARK_CATALOG + ".default";
    final String otherSchema = CATALOG_NAME + ".replace_ctx";
    // spark_catalog is not passed, so it is Spark's session catalog (with Delta) and not UC.
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    sql("CREATE SCHEMA %s", otherSchema);
    List<String> schemas = List.of(sessionSchema, CATALOG_NAME + "." + SCHEMA_NAME, otherSchema);
    try {
      for (int i = 0; i < schemas.size(); i++) {
        String table = schemas.get(i) + ".ctx_src";
        sql(
            "CREATE TABLE %s (id INT) USING parquet LOCATION '%s'",
            table, testDirectoryRoot.resolve(table).toUri());
        sql("INSERT INTO %s VALUES (%s)", table, i);
      }
      String query = "SELECT id FROM ctx_src";
      sql("USE %s", sessionSchema);
      sql("CREATE VIEW %s AS %s", VIEW_FULL_NAME, query);
      TableInfo before = getServerTable(VIEW_FULL_NAME);
      assertThat(viewDependencies()).isEmpty();
      assertThat(viewValues()).containsExactly(0);

      for (int i = 1; i < schemas.size(); i++) {
        sql("USE %s", schemas.get(i));
        sql("CREATE OR REPLACE VIEW %s AS %s", VIEW_FULL_NAME, query);

        TableInfo after = getServerTable(VIEW_FULL_NAME);
        assertSameIdentity(before, after);
        assertThat(after.getViewDefinition()).isEqualTo(before.getViewDefinition());
        assertThat(viewDependencies()).containsExactly(schemas.get(i) + ".ctx_src");
        assertThat(viewValues()).containsExactly(i);
      }
    } finally {
      sql("DROP TABLE IF EXISTS %s.ctx_src", sessionSchema);
    }
  }

  /** A read-only catalog with the one table {@code nest.s.t (c INT)}. */
  public static class NestedNamespaceCatalog implements TableCatalog {
    private String name;

    @Override
    public void initialize(String name, CaseInsensitiveStringMap options) {
      this.name = name;
    }

    @Override
    public String name() {
      return name;
    }

    @Override
    public Identifier[] listTables(String[] namespace) {
      return new Identifier[0];
    }

    @Override
    public Table loadTable(Identifier ident) throws NoSuchTableException {
      if (!ident.equals(Identifier.of(new String[] {"nest", "s"}, "t"))) {
        throw new NoSuchTableException(ident);
      }
      return new Table() {
        @Override
        public String name() {
          return ident.toString();
        }

        @Override
        public Column[] columns() {
          return new Column[] {Column.create("c", DataTypes.IntegerType)};
        }

        @Override
        public Set<TableCapability> capabilities() {
          return Set.of(TableCapability.BATCH_READ);
        }
      };
    }

    @Override
    public Table alterTable(Identifier ident, TableChange... changes) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean dropTable(Identifier ident) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void renameTable(Identifier oldIdent, Identifier newIdent) {
      throw new UnsupportedOperationException();
    }
  }

  /**
   * A REST client may set a column comment only in {@code ColumnInfo.comment}, not in {@code
   * type_json}, and saves no creation context, so the query is resolved in the view's own schema. A
   * property-only change keeps the comment and the (empty) lineage; the same text under another
   * schema reads another table, which is then recorded.
   */
  @Test
  @SneakyThrows
  public void testAlterRestCreatedView() {
    createSessionAndView();
    String query = "SELECT id FROM " + EMPLOYEES_TABLE_NAME;
    // The property change saves a creation context, so the new query needs a view without one.
    for (String name : List.of("rest_view", "rest_requeried_view")) {
      tableOperations.createTable(
          new CreateTable()
              .name(name)
              .catalogName(CATALOG_NAME)
              .schemaName(SCHEMA_NAME)
              .tableType(TableType.VIEW)
              .viewDefinition(query)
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
    }

    String restViewFullName = CATALOG_NAME + "." + SCHEMA_NAME + ".rest_view";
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
    assertThat(viewDependencies(restViewFullName)).isEmpty();

    String requeriedView = CATALOG_NAME + "." + SCHEMA_NAME + ".rest_requeried_view";
    String otherSchema = CATALOG_NAME + ".rest_ctx";
    String otherTable = otherSchema + "." + EMPLOYEES_TABLE_NAME;
    sql("CREATE SCHEMA %s", otherSchema);
    sql("CREATE TABLE %s (id INT) USING delta", otherTable);
    sql("USE %s", otherSchema);
    sql("ALTER VIEW %s AS %s", requeriedView, query);
    assertThat(getServerTable(requeriedView).getViewDefinition()).isEqualTo(query);
    assertThat(viewDependencies(requeriedView)).containsExactly(otherTable);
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

  /** The table names in the stored dependencies of the test view. */
  private List<String> viewDependencies() {
    return viewDependencies(VIEW_FULL_NAME);
  }

  private List<String> viewDependencies(String fullName) {
    return getServerTable(fullName).getViewDependencies().getDependencies().stream()
        .map(dependency -> dependency.getTable().getTableFullName())
        .toList();
  }

  /** The values of the test view's one INT column. */
  private List<Integer> viewValues() {
    return sql("SELECT * FROM %s", VIEW_FULL_NAME).stream().map(row -> row.getInt(0)).toList();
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

  @SneakyThrows
  private TableInfo getServerTable(String fullName) {
    return tableOperations.getTable(fullName);
  }
}
