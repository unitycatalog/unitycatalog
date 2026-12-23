package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.createApiClient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.SchemaInfo;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.utils.NormalizedURL;
import java.util.Map;
import java.util.stream.Collectors;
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
   * Spark's {@code CREATE SCHEMA ... COMMENT ... LOCATION ...} through Iceberg's REST {@code
   * SparkCatalog} sends the comment and location as namespace properties. The schema keeps them as
   * its comment and storage root, and a managed table created from Spark in it is stored under that
   * location.
   */
  @Test
  public void testCreateSchemaWithCommentAndLocation() throws ApiException {
    // The location is a local directory, which Spark's HadoopFileIO writes only on the file scheme.
    assumeTrue("file".equals(managedStorageCloudScheme()));
    session = createSparkSessionWithCatalogs(sessionCatalogNames().toArray(new String[0]));
    String location =
        NormalizedURL.from(testDirectoryRoot.resolve("located_schema").toUri()).toString();
    String schemaName = CATALOG_NAME + ".located_schema";
    String tableName = schemaName + ".managed";

    sql("CREATE SCHEMA %s COMMENT 'my comment' LOCATION '%s'", schemaName, location);
    try {
      SchemaInfo schema =
          new SdkSchemaOperations(createApiClient(serverConfig)).getSchema(schemaName);
      assertThat(schema.getComment()).isEqualTo("my comment");
      assertThat(schema.getStorageRoot()).isEqualTo(location);
      assertThat(schema.getStorageLocation()).startsWith(location + "/");
      if (schema.getProperties() != null) {
        assertThat(schema.getProperties()).doesNotContainKeys("comment", "location");
      }
      Map<String, String> desc =
          sql("DESC SCHEMA EXTENDED %s", schemaName).stream()
              .collect(Collectors.toMap(row -> row.getString(0), row -> row.getString(1)));
      assertThat(desc).containsEntry("Comment", "my comment").containsEntry("Location", location);

      sql("CREATE TABLE %s (id INT) USING iceberg", tableName);
      sql("INSERT INTO %s VALUES (1)", tableName);
      validateRows(sql("SELECT id FROM %s", tableName), 1);
      TableInfo table = tableOperations.getTable(tableName);
      assertThat(table.getTableType()).isEqualTo(TableType.MANAGED);
      assertThat(table.getStorageLocation()).startsWith(schema.getStorageLocation() + "/tables/");
    } finally {
      sql("DROP TABLE IF EXISTS %s", tableName);
      sql("DROP SCHEMA IF EXISTS %s", schemaName);
    }
  }
}
