package io.unitycatalog.spark;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.junit.jupiter.api.Test;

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

  @Test
  public void shouldPersistProperty_dropsReservedCredentialsAndSchemaKeys() {
    assertThat(UCTableProperties.shouldPersistProperty(TableCatalog.PROP_PROVIDER)).isFalse();
    assertThat(UCTableProperties.shouldPersistProperty(TableCatalog.PROP_LOCATION)).isFalse();
    assertThat(
            UCTableProperties.shouldPersistProperty(
                TableCatalog.OPTION_PREFIX + TableCatalog.PROP_PROVIDER))
        .isFalse();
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
  public void viewContextRequiresCompleteSparkPartsAndKeepsRelativeNamespacesSeparate() {
    var properties = new java.util.HashMap<String, String>();
    properties.put("view.catalogAndNamespace.numParts", "2");
    properties.put("view.catalogAndNamespace.part.1", "s");
    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> UCViewProperties.extractCreationContext(properties, "reader"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("part.0");
    properties.clear();
    properties.put("view.iceberg.defaultNamespace", "source");
    var context = UCViewProperties.extractCreationContext(properties, "reader").get();
    assertThat(context._1()).isEqualTo("reader");
    assertThat(context._2()).containsExactly("source");
    properties.put("view.catalogAndNamespace.numParts", "2");
    properties.put("view.catalogAndNamespace.part.0", "saved");
    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> UCViewProperties.extractCreationContext(properties, "reader"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("part.1");
  }
}
