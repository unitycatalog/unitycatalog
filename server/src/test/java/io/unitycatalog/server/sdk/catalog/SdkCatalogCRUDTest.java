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
import org.junit.jupiter.api.Test;

public class SdkCatalogCRUDTest extends BaseCatalogCRUDTest {

  private static final String CATALOGS_PATH = "/api/2.1/unity-catalog/catalogs";

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig config) {
    return new SdkCatalogOperations(TestUtils.createApiClient(config));
  }

  /** Properties the database cannot store are a 400 on create and update, and change nothing. */
  @Test
  public void testUnstorablePropertiesAreRejected() throws Exception {
    for (int i = 0; i < TestUtils.UNSTORABLE_PROPERTIES.size(); i++) {
      TestUtils.UnstorableProperties unstorable = TestUtils.UNSTORABLE_PROPERTIES.get(i);
      // A catalog per case, so the create of one case does not meet the catalog of another.
      String name = TestUtils.CATALOG_NAME + "_" + i;
      String create = "{\"name\":\"" + name + "\",\"properties\":" + unstorable.json() + "}";
      TestUtils.assertHttpApiException(
          TestUtils.sendRaw(serverConfig, "POST", CATALOGS_PATH, Optional.of(create)),
          ErrorCode.INVALID_ARGUMENT,
          unstorable.message());

      catalogOperations.createCatalog(new CreateCatalog().name(name).properties(Map.of("a", "b")));
      TestUtils.assertHttpApiException(
          TestUtils.sendRaw(
              serverConfig,
              "PATCH",
              CATALOGS_PATH + "/" + name,
              Optional.of("{\"properties\":" + unstorable.json() + "}")),
          ErrorCode.INVALID_ARGUMENT,
          unstorable.message());
      assertThat(catalogOperations.getCatalog(name).getProperties()).isEqualTo(Map.of("a", "b"));
    }
  }
}
