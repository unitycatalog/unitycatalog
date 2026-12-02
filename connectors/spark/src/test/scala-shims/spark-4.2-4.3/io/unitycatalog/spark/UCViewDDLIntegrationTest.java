package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.IcebergViewTestUtils.nativeRequest;
import static io.unitycatalog.server.utils.IcebergViewTestUtils.request;
import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.assertIcebergApiException;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.server.utils.IcebergRestClient;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.util.List;
import java.util.Map;
import lombok.SneakyThrows;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.rest.requests.ImmutableCreateViewRequest;
import org.apache.iceberg.view.ImmutableViewVersion;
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
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.ICEBERG_VIEW_ENABLED.getKey(), "true");
  }

  @Test
  public void icebergLoadRejectsSessionSettingsSavedBySparkCreateView() {
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    String name = "captured_settings";
    String view = CATALOG_NAME + "." + SCHEMA_NAME + "." + name;
    session.conf().set("spark.sql.ansi.enabled", "true");
    session.conf().set("spark.sql.session.timeZone", "America/Los_Angeles");
    sql("CREATE VIEW %s AS SELECT unix_seconds(TIMESTAMP '2021-01-01 00:00:00') AS epoch", view);
    try {
      assertThat(getServerTable(view).getProperties())
          .containsEntry("view.schemaMode", "COMPENSATION")
          .containsEntry("view.sqlConfig.spark.sql.ansi.enabled", "true")
          .containsEntry("view.sqlConfig.spark.sql.session.timeZone", "America/Los_Angeles");
      session.conf().set("spark.sql.session.timeZone", "UTC");
      // Midnight on January 1 in Los Angeles is 08:00 UTC.
      assertThat(sql("SELECT epoch FROM %s", view))
          .extracting(r -> r.getLong(0))
          .containsExactly(1609488000L);
      assertIcebergApiException(
          () -> new IcebergRestClient(serverConfig).loadView(CATALOG_NAME, SCHEMA_NAME, name),
          400,
          "saved Spark SQL setting");
    } finally {
      sql("DROP VIEW IF EXISTS %s", view);
    }
  }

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

  @SneakyThrows
  private TableInfo getServerTable(String fullName) {
    return tableOperations.getTable(fullName);
  }

  @Test
  public void ucReaderResolvesIrcNamespaceWithoutAnIncompleteSparkContext() throws Exception {
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    var api = io.unitycatalog.server.utils.TestUtils.createApiClient(serverConfig);
    var schemas = new SchemasApi(api);
    var tables = new TablesApi(api);
    schemas.createSchema(new CreateSchema().catalogName(CATALOG_NAME).name("relative_source"));
    tables.createTable(
        nativeRequest(
            CATALOG_NAME, "relative_source", "source_view", "select cast(41 as bigint) as id"));
    var template = request("relative_view", "spark", "select id from source_view");
    var version =
        ImmutableViewVersion.builder()
            .from(template.viewVersion())
            .defaultCatalog(null)
            .defaultNamespace(Namespace.of("relative_source"))
            .build();
    new IcebergRestClient(serverConfig)
        .createView(
            CATALOG_NAME,
            SCHEMA_NAME,
            ImmutableCreateViewRequest.builder().from(template).viewVersion(version).build());
    String view = CATALOG_NAME + "." + SCHEMA_NAME + ".relative_view";
    String corrupt = CATALOG_NAME + "." + SCHEMA_NAME + ".corrupt_context";
    boolean corruptCreated = false;
    try {
      assertThat(getServerTable(view).getProperties())
          .doesNotContainKeys("view.catalogAndNamespace.numParts", "view.iceberg.defaultNamespace");
      assertThat(getServerTable(view).getViewCreationContext().getDefaultNamespace())
          .containsExactly("relative_source");
      assertThat(sql("SELECT id FROM %s", view))
          .extracting(row -> row.getLong(0))
          .containsExactly(41L);
      tables.createTable(
          nativeRequest(
                  CATALOG_NAME, SCHEMA_NAME, "corrupt_context", "select cast(1 as bigint) as id")
              .properties(
                  Map.of(
                      "view.catalogAndNamespace.numParts",
                      "2",
                      "view.catalogAndNamespace.part.0",
                      CATALOG_NAME)));
      corruptCreated = true;
      assertThatThrownBy(() -> sql("SELECT * FROM %s", corrupt))
          .hasStackTraceContaining("view.catalogAndNamespace.part.1");
    } finally {
      tables.deleteTable(view);
      if (corruptCreated) {
        tables.deleteTable(corrupt);
      }
      tables.deleteTable(CATALOG_NAME + ".relative_source.source_view");
      schemas.deleteSchema(CATALOG_NAME + ".relative_source", true);
    }
  }

  @Test
  public void nativeViewsReloadDottedFieldsAndJsonCollation() {
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    String view = CATALOG_NAME + "." + SCHEMA_NAME + ".nested_reload";
    sql(
        "CREATE VIEW %s AS SELECT named_struct('a.b', 1) AS c, " + "'A' COLLATE UTF8_LCASE AS word",
        view);
    try {
      assertThat(sql("SELECT c.`a.b`, word = 'a' FROM %s", view))
          .containsExactly(org.apache.spark.sql.RowFactory.create(1, true));
    } finally {
      sql("DROP VIEW IF EXISTS %s", view);
    }
  }
}
