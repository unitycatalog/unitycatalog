package io.unitycatalog.spark;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class UCTablePropertiesTest {

  @Test
  public void isSparkDatasourceSchemaProperty_matchesHiveExternalCatalogKeys() {
    assertThat(UCTableProperties.isSparkDatasourceSchemaProperty("spark.sql.sources.schema"))
        .isTrue();
    assertThat(
            UCTableProperties.isSparkDatasourceSchemaProperty("spark.sql.sources.schema.numParts"))
        .isTrue();
    assertThat(UCTableProperties.isSparkDatasourceSchemaProperty("spark.sql.sources.schema.part.0"))
        .isTrue();
    assertThat(
            UCTableProperties.isSparkDatasourceSchemaProperty("spark.sql.sources.schema.partCol.0"))
        .isTrue();
    assertThat(UCTableProperties.isSparkDatasourceSchemaProperty("spark.sql.partitionSchema"))
        .isTrue();
    assertThat(
            UCTableProperties.isSparkDatasourceSchemaProperty("spark.sql.partitionSchema.part.0"))
        .isTrue();
    assertThat(
            UCTableProperties.isSparkDatasourceSchemaProperty(
                TableCatalog.OPTION_PREFIX + "spark.sql.sources.schema.part.0"))
        .isTrue();
  }

  @Test
  public void isSparkDatasourceSchemaProperty_doesNotMatchUserOrProviderKeys() {
    assertThat(UCTableProperties.isSparkDatasourceSchemaProperty("spark.sql.sources.provider"))
        .isFalse();
    assertThat(UCTableProperties.isSparkDatasourceSchemaProperty("spark.sql.create.version"))
        .isFalse();
    assertThat(UCTableProperties.isSparkDatasourceSchemaProperty("user.custom")).isFalse();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "comment",
        "collation",
        "external",
        "is_managed_location",
        "location",
        "owner",
        "provider",
        "table_type"
      })
  public void shouldPersistProperty_dropsReservedKeyButKeepsOptionOfTheSameName(String key) {
    assertThat(UCTableProperties.shouldPersistProperty(key)).isFalse();
    assertThat(UCTableProperties.shouldPersistProperty("option." + key)).isTrue();
  }

  @Test
  public void shouldPersistProperty_dropsCredentialsAndSchemaKeys() {
    assertThat(UCTableProperties.shouldPersistProperty("fs.s3a.session.token")).isFalse();
    assertThat(
            UCTableProperties.shouldPersistProperty(
                TableCatalog.OPTION_PREFIX + "fs.s3a.session.token"))
        .isFalse();
    assertThat(UCTableProperties.shouldPersistProperty("spark.sql.sources.schema.part.0"))
        .isFalse();
    assertThat(
            UCTableProperties.shouldPersistProperty(
                TableCatalog.OPTION_PREFIX + "spark.sql.sources.schema.part.0"))
        .isFalse();
  }

  @Test
  public void shouldPersistProperty_keepsUserAndViewMetadataKeys() {
    assertThat(UCTableProperties.shouldPersistProperty("user.custom")).isTrue();
    assertThat(UCTableProperties.shouldPersistProperty("spark.sql.create.version")).isTrue();
    assertThat(UCTableProperties.shouldPersistProperty("view.sqlConfig.spark.sql.ansi.enabled"))
        .isTrue();
  }

  @Test
  public void viewContextRequiresCompleteSparkPartsAndTrustsOnlyServerContext() {
    var properties = new java.util.HashMap<String, String>();
    var table =
        new io.unitycatalog.client.model.TableInfo()
            .tableType(io.unitycatalog.client.model.TableType.VIEW);
    properties.put("view.iceberg.defaultNamespace", "user_value");
    assertThat(UCViewProperties.extractCreationContext(properties, "reader", table).isEmpty())
        .isTrue();
    var serverTable =
        new io.unitycatalog.client.model.TableInfo(
                new io.unitycatalog.client.model.ViewCreationContext()
                    .defaultNamespace(java.util.List.of("source")))
            .tableType(io.unitycatalog.client.model.TableType.VIEW);
    var context = UCViewProperties.extractCreationContext(properties, "reader", serverTable).get();
    assertThat(context._1()).isEqualTo("reader");
    assertThat(context._2()).containsExactly("source");
    properties.put("view.catalogAndNamespace.numParts", "invalid");
    assertThat(
            UCViewProperties.extractCreationContext(properties, "reader", serverTable).get()._2())
        .containsExactly("source");
    properties.remove("view.catalogAndNamespace.numParts");
    serverTable.tableType(io.unitycatalog.client.model.TableType.METRIC_VIEW);
    assertThat(UCViewProperties.extractCreationContext(properties, "reader", serverTable).isEmpty())
        .isTrue();
    table.tableType(io.unitycatalog.client.model.TableType.VIEW);
    for (String count : java.util.List.of("-1", "invalid")) {
      properties.put("view.catalogAndNamespace.numParts", count);
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () -> UCViewProperties.extractCreationContext(properties, "reader", table))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Corrupted view metadata");
    }
    properties.put("view.catalogAndNamespace.numParts", "0");
    assertThat(UCViewProperties.extractCreationContext(properties, "reader", table).isEmpty())
        .isTrue();
    properties.put("view.catalogAndNamespace.numParts", "2");
    properties.put("view.catalogAndNamespace.part.1", "s");
    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> UCViewProperties.extractCreationContext(properties, "reader", table))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("part.0");
    properties.remove("view.catalogAndNamespace.part.1");
    properties.put("view.catalogAndNamespace.part.0", "saved");
    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> UCViewProperties.extractCreationContext(properties, "reader", table))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("part.1");
  }
}
