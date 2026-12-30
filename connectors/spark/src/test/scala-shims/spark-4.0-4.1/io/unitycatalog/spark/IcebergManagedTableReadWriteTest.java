package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.TestUtils.createApiClient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.SchemaInfo;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.utils.NormalizedURL;
import java.util.Map;
import java.util.stream.Collectors;
import lombok.SneakyThrows;
import org.apache.iceberg.exceptions.BadRequestException;
import org.junit.jupiter.api.Test;

/**
 * Runs the {@link IcebergTableReadWriteTest} suite against managed Iceberg tables: the table has no
 * client-supplied location, so Unity Catalog's Iceberg REST catalog assigns one under the managed
 * storage root. Mirrors {@code DeltaManagedTableReadWriteTest}.
 */
public class IcebergManagedTableReadWriteTest extends IcebergTableReadWriteTest {

  @Override
  protected boolean isManagedTable() {
    return true;
  }

  @Override
  protected String setupTable(TableSetupOptions options) {
    sql(options.createManagedTableSql());
    return options.fullTableName();
  }

  /**
   * Also checks Spark's {@code CREATE SCHEMA ... COMMENT ... LOCATION ...} through Iceberg's REST
   * {@code SparkCatalog}, in the same server and Spark session. The schema keeps the comment and
   * location as its comment and storage root, a managed table created in it is stored under that
   * location, and a location inside managed storage is refused without creating the schema.
   */
  @Override
  @Test
  @SneakyThrows
  public void testHyphenInTableName() {
    super.testHyphenInTableName();
    // The location is a local directory, which Spark's HadoopFileIO writes only on the file scheme.
    if (!"file".equals(managedStorageCloudScheme())) {
      return;
    }
    String location =
        NormalizedURL.from(testDirectoryRoot.resolve("located_schema").toUri()).toString();
    String catalogName = "test-catalog-name";
    String schemaName = catalogName + ".located_schema";
    String tableName = schemaName + ".managed";
    String sqlSchemaName = "`" + catalogName + "`.located_schema";
    String sqlTableName = sqlSchemaName + ".managed";
    SdkSchemaOperations schemas = new SdkSchemaOperations(createApiClient(serverConfig));

    sql("CREATE SCHEMA %s COMMENT 'my comment' LOCATION '%s'", sqlSchemaName, location);
    try {
      SchemaInfo schema = schemas.getSchema(schemaName);
      assertThat(schema.getComment()).isEqualTo("my comment");
      assertThat(schema.getStorageRoot()).isEqualTo(location);
      assertThat(schema.getStorageLocation()).startsWith(location + "/");
      if (schema.getProperties() != null) {
        assertThat(schema.getProperties()).doesNotContainKeys("comment", "location");
      }
      Map<String, String> desc =
          sql("DESC SCHEMA EXTENDED %s", sqlSchemaName).stream()
              .collect(Collectors.toMap(row -> row.getString(0), row -> row.getString(1)));
      assertThat(desc).containsEntry("Comment", "my comment").containsEntry("Location", location);

      assertThatThrownBy(
              () ->
                  sql(
                      "CREATE SCHEMA `%s`.invalid_location LOCATION '%s'",
                      catalogName, schema.getStorageLocation()))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("managed storage prefix");
      assertThatThrownBy(() -> schemas.getSchema(catalogName + ".invalid_location"))
          .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.getCode()).isEqualTo(404));

      sql("CREATE TABLE %s (id INT) USING iceberg", sqlTableName);
      sql("INSERT INTO %s VALUES (1)", sqlTableName);
      validateRows(sql("SELECT id FROM %s", sqlTableName), 1);
      TableInfo table = tableOperations.getTable(tableName);
      assertThat(table.getTableType()).isEqualTo(TableType.MANAGED);
      assertThat(table.getStorageLocation()).startsWith(schema.getStorageLocation() + "/tables/");
    } finally {
      sql("DROP TABLE IF EXISTS %s", sqlTableName);
      sql("DROP SCHEMA IF EXISTS %s", sqlSchemaName);
    }
  }
}
