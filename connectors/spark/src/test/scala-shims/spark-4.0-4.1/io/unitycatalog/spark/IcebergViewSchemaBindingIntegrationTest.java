package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.spark.utils.OptionsUtil;
import java.util.List;
import org.apache.spark.sql.AnalysisException;
import org.junit.jupiter.api.Test;

/** IRC-created views use the same safe schema binding through both catalog protocols. */
public class IcebergViewSchemaBindingIntegrationTest extends BaseSparkIntegrationTest {
  @Override
  protected boolean isIcebergCatalog(String catalog) {
    return true;
  }

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.ICEBERG_VIEW_ENABLED.getKey(), "true");
  }

  @Test
  public void bothReadersRejectSourceViewWideningThatRequiresCompensation() {
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    String source = CATALOG_NAME + "." + SCHEMA_NAME + ".binding_source";
    String view = CATALOG_NAME + "." + SCHEMA_NAME + ".binding_view";
    sql("CREATE VIEW %s AS SELECT CAST(1 AS FLOAT) AS amount", source);
    try {
      sql("CREATE VIEW %s AS SELECT amount FROM %s", view, source);
      try {
        sql("DROP VIEW %s", source);
        sql("CREATE VIEW %s AS SELECT CAST(1 AS DOUBLE) AS amount", source);
        var nativeReader = nativeReader();
        for (var reader : List.of(session, nativeReader)) {
          assertThat(reader.sql("SELECT * FROM " + source).schema().apply(0).dataType())
              .isEqualTo(org.apache.spark.sql.types.DataTypes.DoubleType);
          assertThatThrownBy(() -> reader.sql("SELECT * FROM " + view).collectAsList())
              .isInstanceOf(AnalysisException.class)
              .hasMessageContaining("CANNOT_UP_CAST_DATATYPE");
        }
      } finally {
        sql("DROP VIEW IF EXISTS %s", view);
      }
    } finally {
      sql("DROP VIEW IF EXISTS %s", source);
    }
  }

  @Test
  public void bothReadersKeepSavedValuesAfterSourceColumnReorder() {
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    String source = CATALOG_NAME + "." + SCHEMA_NAME + ".reorder_source";
    String view = CATALOG_NAME + "." + SCHEMA_NAME + ".reorder_view";
    sql("CREATE VIEW %s AS SELECT CAST(1 AS BIGINT) AS a, CAST(2 AS BIGINT) AS b", source);
    try {
      sql("CREATE VIEW %s AS SELECT * FROM %s", view, source);
      try {
        sql("DROP VIEW %s", source);
        sql("CREATE VIEW %s AS SELECT CAST(2 AS BIGINT) AS b, CAST(1 AS BIGINT) AS a", source);
        var nativeReader = nativeReader();
        for (var reader : List.of(session, nativeReader)) {
          assertThat(reader.sql("SELECT a, b FROM " + view).collectAsList())
              .containsExactly(org.apache.spark.sql.RowFactory.create(1L, 2L));
        }
      } finally {
        sql("DROP VIEW IF EXISTS %s", view);
      }
    } finally {
      sql("DROP VIEW IF EXISTS %s", source);
    }
  }

  private org.apache.spark.sql.SparkSession nativeReader() {
    var reader = session.newSession();
    String catalog = "spark.sql.catalog." + CATALOG_NAME;
    reader.conf().set(catalog, UCSingleCatalog.class.getName());
    reader.conf().set(catalog + "." + OptionsUtil.URI, serverConfig.getServerUrl());
    reader.conf().set(catalog + "." + OptionsUtil.TOKEN, serverConfig.getAuthToken());
    reader.conf().set(catalog + "." + OptionsUtil.WAREHOUSE, CATALOG_NAME);
    return reader;
  }

  @Test
  public void namedBindingPreservesQuotedNamesAndSqlLiterals() throws Exception {
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    String sql = "SELECT 'literal; -- value' -- line comment\r AS `a.b`; -- trailing comment";
    var template =
        io.unitycatalog.server.utils.IcebergViewTestUtils.request("quoted_sql", "spark", sql);
    var request =
        org.apache.iceberg.rest.requests.ImmutableCreateViewRequest.builder()
            .from(template)
            .viewVersion(
                org.apache.iceberg.view.ImmutableViewVersion.builder()
                    .from(template.viewVersion())
                    .defaultCatalog(CATALOG_NAME)
                    .defaultNamespace(org.apache.iceberg.catalog.Namespace.of(SCHEMA_NAME))
                    .build())
            .schema(
                new org.apache.iceberg.Schema(
                    org.apache.iceberg.types.Types.NestedField.optional(
                        1, "visible", org.apache.iceberg.types.Types.StringType.get())))
            .properties(java.util.Map.of("spark.query-column-names", "a.b"))
            .build();
    var client = new io.unitycatalog.server.utils.IcebergRestClient(serverConfig);
    client.createView(CATALOG_NAME, SCHEMA_NAME, request);
    try {
      for (var reader : List.of(session, nativeReader())) {
        reader.conf().set("spark.sql.parser.quotedRegexColumnNames", "true");
        assertThat(
                reader
                    .sql("SELECT visible FROM " + CATALOG_NAME + "." + SCHEMA_NAME + ".quoted_sql")
                    .collectAsList())
            .containsExactly(org.apache.spark.sql.RowFactory.create("literal; -- value"));
      }
    } finally {
      client.dropView(CATALOG_NAME, SCHEMA_NAME, "quoted_sql");
    }
  }
}
