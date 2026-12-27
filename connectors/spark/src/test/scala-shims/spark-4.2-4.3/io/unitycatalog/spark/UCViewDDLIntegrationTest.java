package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME2;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.assertSameIdentity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

  /**
   * A view can also read a table of a catalog that is not a UC one and files by path. The server
   * knows neither and rejects a view with an unknown dependency, so only the UC table is sent.
   */
  @Test
  public void testCreateViewOverNonUCSourcesKeepsOnlyUCDependencies() {
    final String ucTable = CATALOG_NAME + "." + SCHEMA_NAME + ".uc_src";
    final String sessionTable = SPARK_CATALOG + ".default.session_src";
    final String path = testDirectoryRoot.resolve("path_src").toUri().toString();

    // spark_catalog is not passed, so it is Spark's session catalog (with Delta) and not UC.
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    sql("CREATE TABLE %s (id INT) USING delta", ucTable);
    sql("INSERT INTO %s VALUES (1), (2), (3)", ucTable);
    sql(
        "CREATE TABLE %s (id INT) USING parquet LOCATION '%s'",
        sessionTable, testDirectoryRoot.resolve("session_src").toUri());
    try {
      sql("INSERT INTO %s VALUES (2), (3)", sessionTable);
      session.sql("SELECT 3 AS id").write().parquet(path);

      sql(
          "CREATE VIEW %s AS SELECT id FROM %s JOIN %s USING (id) JOIN parquet.`%s` USING (id)",
          VIEW_FULL_NAME, ucTable, sessionTable, path);

      assertThat(getServerTable(VIEW_FULL_NAME).getViewDependencies().getDependencies())
          .extracting(dependency -> dependency.getTable().getTableFullName())
          .containsExactly(ucTable);
      assertThat(sql("SELECT id FROM %s", VIEW_FULL_NAME))
          .extracting(row -> row.getInt(0))
          .containsExactly(3);
    } finally {
      sql("DROP TABLE IF EXISTS %s", sessionTable);
    }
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
   * A view over a table of Spark's session catalog has no UC lineage. Replaced with the same text
   * under a UC schema, it reads the UC table of that name, and its lineage follows.
   */
  @Test
  public void testReplaceViewOverSessionTableUnderUCSchemaRecordsDependencies() {
    final String table = "ctx_src";
    final String ucTable = CATALOG_NAME + "." + SCHEMA_NAME + "." + table;
    final String sessionTable = SPARK_CATALOG + ".default." + table;
    // spark_catalog is not passed, so it is Spark's session catalog (with Delta) and not UC.
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    sql("CREATE TABLE %s (id INT) USING delta", ucTable);
    sql("INSERT INTO %s VALUES (7)", ucTable);
    sql(
        "CREATE TABLE %s (id INT) USING parquet LOCATION '%s'",
        sessionTable, testDirectoryRoot.resolve("ctx_session_src").toUri());
    try {
      sql("INSERT INTO %s VALUES (1)", sessionTable);
      String query = "SELECT id FROM " + table;
      sql("USE %s.default", SPARK_CATALOG);
      sql("CREATE VIEW %s AS %s", VIEW_FULL_NAME, query);
      assertThat(getServerTable(VIEW_FULL_NAME).getViewDependencies().getDependencies()).isEmpty();
      assertThat(sql("SELECT id FROM %s", VIEW_FULL_NAME))
          .extracting(row -> row.getInt(0))
          .containsExactly(1);

      sql("USE %s.%s", CATALOG_NAME, SCHEMA_NAME);
      sql("CREATE OR REPLACE VIEW %s AS %s", VIEW_FULL_NAME, query);

      assertThat(getServerTable(VIEW_FULL_NAME).getViewDependencies().getDependencies())
          .extracting(dependency -> dependency.getTable().getTableFullName())
          .containsExactly(ucTable);
      assertThat(sql("SELECT id FROM %s", VIEW_FULL_NAME))
          .extracting(row -> row.getInt(0))
          .containsExactly(7);
    } finally {
      sql("DROP TABLE IF EXISTS %s", sessionTable);
    }
  }

  /**
   * {@code spark_catalog} was a UC catalog when the view was created and is Spark's own one when a
   * property changes: the stored lineage stays, also after a source table is dropped.
   */
  @Test
  public void testAlterViewPropertiesKeepsLineageWhenSparkCatalogIsNoLongerUC() {
    final String ucTable = CATALOG_NAME + "." + SCHEMA_NAME + ".uc_src";
    final String sparkCatalogTable = SPARK_CATALOG + "." + SCHEMA_NAME + ".sc_src";
    session = createSparkSessionWithCatalogs(SPARK_CATALOG, CATALOG_NAME);
    for (String table : List.of(ucTable, sparkCatalogTable)) {
      sql(
          "CREATE TABLE %s (id INT) USING delta LOCATION '%s'",
          table, testDirectoryRoot.resolve(table).toUri());
    }
    sql(
        "CREATE VIEW %s AS SELECT id FROM %s JOIN %s USING (id)",
        VIEW_FULL_NAME, ucTable, sparkCatalogTable);
    TableInfo before = getServerTable(VIEW_FULL_NAME);
    assertThat(before.getViewDependencies().getDependencies())
        .extracting(dependency -> dependency.getTable().getTableFullName())
        .containsExactlyInAnyOrder(ucTable, sparkCatalogTable);

    session.stop();
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    sql("ALTER VIEW %s SET TBLPROPERTIES ('k' = '1')", VIEW_FULL_NAME);
    TableInfo after = getServerTable(VIEW_FULL_NAME);
    assertThat(after.getProperties()).containsEntry("k", "1");
    assertThat(after.getViewDependencies()).isEqualTo(before.getViewDependencies());

    sql("DROP TABLE %s", ucTable);
    sql("ALTER VIEW %s SET TBLPROPERTIES ('k' = '2')", VIEW_FULL_NAME);
    after = getServerTable(VIEW_FULL_NAME);
    assertThat(after.getProperties()).containsEntry("k", "2");
    assertThat(after.getViewDependencies()).isEqualTo(before.getViewDependencies());
  }

  /**
   * With a non-UC catalog current, Spark reads {@code nest.s.t} as its nested namespace {@code
   * nest.s}. That relation is left out, and the UC table of the same query is kept.
   */
  @Test
  public void testCreateViewOverNestedNamespaceOfNonUCCatalogKeepsUCDependencies() {
    final String ucTable = CATALOG_NAME + "." + SCHEMA_NAME + ".uc_src";
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    session.conf().set("spark.sql.catalog.ext", NestedNamespaceCatalog.class.getName());
    sql("CREATE TABLE %s (id INT) USING delta", ucTable);
    sql("USE ext");

    sql("CREATE VIEW %s AS SELECT id FROM nest.s.t JOIN %s USING (id)", VIEW_FULL_NAME, ucTable);

    assertThat(getServerTable(VIEW_FULL_NAME).getViewDependencies().getDependencies())
        .extracting(dependency -> dependency.getTable().getTableFullName())
        .containsExactly(ucTable);
  }

  /** A read-only catalog with the one table {@code nest.s.t (id INT)}. */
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
          return new Column[] {Column.create("id", DataTypes.IntegerType)};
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
   * Spark supplies the tables a metric view reads, with those of its session catalog, which the
   * server does not know. Only the UC table is stored, and a property-only change keeps it.
   */
  @Test
  public void testCreateMetricViewOverMixedSourcesKeepsOnlyUCDependencies() {
    final String ucTable = CATALOG_NAME + "." + SCHEMA_NAME + ".uc_src";
    final String sessionTable = SPARK_CATALOG + ".default.metric_src";
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    sql("CREATE TABLE %s (id INT) USING delta", ucTable);
    sql(
        "CREATE TABLE %s (id INT) USING parquet LOCATION '%s'",
        sessionTable, testDirectoryRoot.resolve("metric_src").toUri());
    try {
      sql(
          "CREATE VIEW %s WITH METRICS LANGUAGE YAML AS $$\n"
              + "version: \"0.1\"\n"
              + "source: SELECT id FROM %s JOIN %s USING (id)\n"
              + "dimensions:\n"
              + "  - name: id\n"
              + "    expr: id\n"
              + "measures:\n"
              + "  - name: cnt\n"
              + "    expr: count(1)\n"
              + "$$",
          VIEW_FULL_NAME, ucTable, sessionTable);
      TableInfo before = getServerTable(VIEW_FULL_NAME);
      assertThat(before.getViewDependencies().getDependencies())
          .extracting(dependency -> dependency.getTable().getTableFullName())
          .containsExactly(ucTable);

      sql("ALTER VIEW %s SET TBLPROPERTIES ('k' = 'v')", VIEW_FULL_NAME);
      TableInfo after = getServerTable(VIEW_FULL_NAME);
      assertThat(after.getProperties()).containsEntry("k", "v");
      assertThat(after.getViewDependencies()).isEqualTo(before.getViewDependencies());
    } finally {
      sql("DROP TABLE IF EXISTS %s", sessionTable);
    }
  }

  /**
   * A view created through REST has no saved creation context, so its query is resolved in its own
   * schema. A property-only change keeps its empty lineage; the same text under another schema
   * reads another table, which is then recorded.
   */
  @Test
  @SneakyThrows
  public void testReplaceRestCreatedViewUnderAnotherSchemaRecordsDependencies() {
    final String otherSchema = "rest_ctx";
    final String otherTable = CATALOG_NAME + "." + otherSchema + ".rest_src";
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    sql("CREATE SCHEMA %s.%s", CATALOG_NAME, otherSchema);
    sql("CREATE TABLE %s.%s.rest_src (id INT) USING delta", CATALOG_NAME, SCHEMA_NAME);
    sql("CREATE TABLE %s (id INT) USING delta", otherTable);
    // The property change saves a creation context, so the replace needs a view without one.
    final String propertyView = CATALOG_NAME + "." + SCHEMA_NAME + ".rest_property_view";
    for (String name : List.of(VIEW_NAME, "rest_property_view")) {
      tableOperations.createTable(
          new CreateTable()
              .name(name)
              .catalogName(CATALOG_NAME)
              .schemaName(SCHEMA_NAME)
              .tableType(TableType.VIEW)
              .viewDefinition("SELECT id FROM rest_src")
              .columns(List.of(idColumn())));
    }

    TableInfo beforeProperty = getServerTable(propertyView);
    sql("ALTER VIEW %s SET TBLPROPERTIES ('k' = 'v')", propertyView);
    TableInfo afterProperty = getServerTable(propertyView);
    assertThat(afterProperty.getProperties()).containsEntry("k", "v");
    assertThat(afterProperty.getViewDependencies()).isEqualTo(beforeProperty.getViewDependencies());

    TableInfo before = getServerTable(VIEW_FULL_NAME);
    sql("USE %s.%s", CATALOG_NAME, otherSchema);
    sql("CREATE OR REPLACE VIEW %s AS SELECT id FROM rest_src", VIEW_FULL_NAME);
    TableInfo replaced = getServerTable(VIEW_FULL_NAME);
    assertSameIdentity(before, replaced);
    assertThat(replaced.getViewDefinition()).isEqualTo(before.getViewDefinition());
    assertThat(replaced.getViewDependencies().getDependencies())
        .extracting(dependency -> dependency.getTable().getTableFullName())
        .containsExactly(otherTable);
  }

  private static ColumnInfo idColumn() {
    return new ColumnInfo()
        .name("id")
        .typeName(ColumnTypeName.INT)
        .typeText("int")
        .typeJson("{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}")
        .nullable(true)
        .position(0);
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

  @SneakyThrows
  private TableInfo getServerTable(String fullName) {
    return tableOperations.getTable(fullName);
  }
}
