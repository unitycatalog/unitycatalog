package io.unitycatalog.server.sdk.schema;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.schema.BaseSchemaCRUDTest;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

public class SdkSchemaCRUDTest extends BaseSchemaCRUDTest {

  private static final String SCHEMAS_PATH = "/api/2.1/unity-catalog/schemas";

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig config) {
    return new SdkCatalogOperations(TestUtils.createApiClient(config));
  }

  @Override
  protected SchemaOperations createSchemaOperations(ServerConfig config) {
    return new SdkSchemaOperations(TestUtils.createApiClient(config));
  }

  /** Properties the database cannot store are a 400 on create and update, and change nothing. */
  @ParameterizedTest
  @MethodSource("io.unitycatalog.server.utils.TestUtils#unstorableProperties")
  public void testUnstorablePropertiesAreRejected(String properties, String message)
      throws Exception {
    catalogOperations.createCatalog(new CreateCatalog().name(TestUtils.CATALOG_NAME));
    String create =
        String.format(
            "{\"name\":\"%s\",\"catalog_name\":\"%s\",\"properties\":%s}",
            TestUtils.SCHEMA_NAME, TestUtils.CATALOG_NAME, properties);
    TestUtils.assertHttpApiException(
        TestUtils.sendRaw(serverConfig, "POST", SCHEMAS_PATH, Optional.of(create)),
        ErrorCode.INVALID_ARGUMENT,
        message);

    schemaOperations.createSchema(
        new CreateSchema()
            .name(TestUtils.SCHEMA_NAME)
            .catalogName(TestUtils.CATALOG_NAME)
            .properties(Map.of("a", "b")));
    TestUtils.assertHttpApiException(
        TestUtils.sendRaw(
            serverConfig,
            "PATCH",
            SCHEMAS_PATH + "/" + TestUtils.SCHEMA_FULL_NAME,
            Optional.of("{\"properties\":" + properties + "}")),
        ErrorCode.INVALID_ARGUMENT,
        message);
    assertThat(schemaOperations.getSchema(TestUtils.SCHEMA_FULL_NAME).getProperties())
        .isEqualTo(Map.of("a", "b"));
  }
}
