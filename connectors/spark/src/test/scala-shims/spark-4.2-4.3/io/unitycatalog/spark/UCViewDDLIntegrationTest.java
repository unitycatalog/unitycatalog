package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME2;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.assertSameIdentity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import java.util.List;
import lombok.SneakyThrows;
import org.apache.spark.sql.Row;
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

  @Test
  @SneakyThrows
  public void testRestCreatedViewWithCharVarcharColumns() {
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    String src = CATALOG_NAME + "." + SCHEMA_NAME + ".char_src";
    sql(
        "CREATE TABLE %s (code STRING) USING parquet LOCATION '%s'",
        src, testDirectoryRoot.resolve("char_src").toUri());
    sql("INSERT INTO %s VALUES ('abc')", src);

    tableOperations.createTable(
        new CreateTable()
            .name("v_rest_char")
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .tableType(TableType.VIEW)
            .viewDefinition(
                "SELECT CAST(code AS CHAR(5)) AS c, CAST(code AS VARCHAR(5)) AS v FROM " + src)
            .columns(
                List.of(
                    restColumn("c", ColumnTypeName.CHAR, "char(5)", 0),
                    restColumn("v", ColumnTypeName.STRING, "varchar(5)", 1))));

    String viewFullName = CATALOG_NAME + "." + SCHEMA_NAME + ".v_rest_char";
    List<Row> rows = sql("SELECT c, v FROM %s", viewFullName);
    assertThat(rows).hasSize(1);
    assertThat(rows.get(0).getString(0)).isEqualTo("abc");
    assertThat(rows.get(0).getString(1)).isEqualTo("abc");
    assertThat(sql("DESCRIBE %s", viewFullName))
        .extracting(r -> r.getString(0), r -> r.getString(1))
        .contains(tuple("c", "char(5)"), tuple("v", "varchar(5)"));
  }

  private static ColumnInfo restColumn(
      String name, ColumnTypeName typeName, String type, int position) {
    return new ColumnInfo()
        .name(name)
        .typeName(typeName)
        .typeText(type)
        .typeJson(
            String.format(
                "{\"name\":\"%s\",\"type\":\"%s\",\"nullable\":true,\"metadata\":{}}",
                name, type))
        .nullable(true)
        .position(position);
  }

  @Test
  public void testSparkSqlCreatedViewWithCharVarcharSelectAndDescribe() {
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    sql("USE %s.%s", CATALOG_NAME, SCHEMA_NAME);

    // Spark's CAST operator treats CHAR/VARCHAR as STRING by default.
    String castView = CATALOG_NAME + "." + SCHEMA_NAME + ".v_sql_cast";
    sql(
        "CREATE VIEW %s AS SELECT CAST('hi' AS CHAR(5)) AS c, CAST('world' AS VARCHAR(5)) AS v",
        castView);
    List<Row> castRows = sql("SELECT c, v FROM %s", castView);
    assertThat(castRows).hasSize(1);
    assertThat(castRows.get(0).getString(0)).isEqualTo("hi");
    assertThat(castRows.get(0).getString(1)).isEqualTo("world");
    assertThat(sql("DESCRIBE %s", castView))
        .anySatisfy(
            r -> {
              assertThat(r.getString(0)).isEqualTo("c");
              assertThat(r.getString(1)).isEqualTo("string");
            })
        .anySatisfy(
            r -> {
              assertThat(r.getString(0)).isEqualTo("v");
              assertThat(r.getString(1)).isEqualTo("string");
            });

    // A view selecting CHAR/VARCHAR columns from a table preserves those column types in UC.
    String srcTable = CATALOG_NAME + "." + SCHEMA_NAME + ".char_tbl_src";
    sql(
        "CREATE TABLE %s (c CHAR(5), v VARCHAR(5)) USING parquet LOCATION '%s'",
        srcTable, testDirectoryRoot.resolve("char_tbl_src").toUri());
    sql("INSERT INTO %s VALUES ('hi', 'world')", srcTable);
    String tblView = CATALOG_NAME + "." + SCHEMA_NAME + ".v_sql_tbl";
    sql("CREATE VIEW %s AS SELECT c, v FROM %s", tblView, srcTable);

    List<Row> tblRows = sql("SELECT c, v FROM %s", tblView);
    assertThat(tblRows).hasSize(1);
    assertThat(tblRows.get(0).getString(0)).isEqualTo("hi   ");
    assertThat(tblRows.get(0).getString(1)).isEqualTo("world");
    // Spark pads the literal to CHAR(5), as it does for the table.
    assertThat(sql("SELECT v FROM %s WHERE c = 'hi'", tblView)).hasSize(1);
    assertThat(sql("DESCRIBE %s", tblView))
        .anySatisfy(
            r -> {
              assertThat(r.getString(0)).isEqualTo("c");
              assertThat(r.getString(1)).isEqualTo("char(5)");
            })
        .anySatisfy(
            r -> {
              assertThat(r.getString(0)).isEqualTo("v");
              assertThat(r.getString(1)).isEqualTo("varchar(5)");
            });

    sql("ALTER VIEW %s SET TBLPROPERTIES ('k' = 'v')", tblView);
    TableInfo updated = getServerTable(tblView);
    assertThat(updated.getProperties()).containsEntry("k", "v");
    assertThat(updated.getColumns())
        .extracting(ColumnInfo::getTypeText)
        .containsExactly("char(5)", "varchar(5)");
  }

  @SneakyThrows
  private TableInfo getServerTable(String fullName) {
    return tableOperations.getTable(fullName);
  }
}
