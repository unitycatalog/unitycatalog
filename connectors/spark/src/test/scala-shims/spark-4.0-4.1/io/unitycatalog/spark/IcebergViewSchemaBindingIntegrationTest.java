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
        var nativeReader = session.newSession();
        String catalog = "spark.sql.catalog." + CATALOG_NAME;
        nativeReader.conf().set(catalog, UCSingleCatalog.class.getName());
        nativeReader.conf().set(catalog + "." + OptionsUtil.URI, serverConfig.getServerUrl());
        nativeReader.conf().set(catalog + "." + OptionsUtil.TOKEN, serverConfig.getAuthToken());
        nativeReader.conf().set(catalog + "." + OptionsUtil.WAREHOUSE, CATALOG_NAME);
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
}
