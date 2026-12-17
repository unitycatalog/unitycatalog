package io.unitycatalog.server.sdk.catalog;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.BaseCatalogCRUDTest;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

public class SdkCatalogCRUDTest extends BaseCatalogCRUDTest {

  private static final String CATALOGS_PATH = "/api/2.1/unity-catalog/catalogs";

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig config) {
    return new SdkCatalogOperations(TestUtils.createApiClient(config));
  }

  /** Properties the database cannot store are a 400 on create and update, and change nothing. */
  @ParameterizedTest
  @MethodSource("io.unitycatalog.server.utils.TestUtils#unstorableProperties")
  public void testUnstorablePropertiesAreRejected(String properties, String message)
      throws Exception {
    String create =
        "{\"name\":\"" + TestUtils.CATALOG_NAME + "\",\"properties\":" + properties + "}";
    TestUtils.assertHttpApiException(
        TestUtils.sendRaw(serverConfig, "POST", CATALOGS_PATH, Optional.of(create)),
        ErrorCode.INVALID_ARGUMENT,
        message);

    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).properties(Map.of("a", "b")));
    TestUtils.assertHttpApiException(
        TestUtils.sendRaw(
            serverConfig,
            "PATCH",
            CATALOGS_PATH + "/" + TestUtils.CATALOG_NAME,
            Optional.of("{\"properties\":" + properties + "}")),
        ErrorCode.INVALID_ARGUMENT,
        message);
    assertThat(catalogOperations.getCatalog(TestUtils.CATALOG_NAME).getProperties())
        .isEqualTo(Map.of("a", "b"));
  }
}
