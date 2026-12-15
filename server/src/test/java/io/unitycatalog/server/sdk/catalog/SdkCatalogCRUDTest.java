package io.unitycatalog.server.sdk.catalog;

import io.unitycatalog.client.model.CatalogInfo;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.UpdateCatalog;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.BaseCatalogCRUDTest;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.TestUtils;
import java.util.UUID;
import org.junit.jupiter.api.Test;

public class SdkCatalogCRUDTest extends BaseCatalogCRUDTest {

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig config) {
    return new SdkCatalogOperations(TestUtils.createApiClient(config));
  }

  @Test
  public void testLosingARaceToTheSameNameIsAlreadyExists() throws Exception {
    assertLosesNameRace(
        CatalogInfoDAO.class,
        session ->
            session.persist(CatalogInfoDAO.builder().id(UUID.randomUUID()).name("raced").build()),
        () -> catalogOperations.createCatalog(new CreateCatalog().name("raced")),
        ErrorCode.CATALOG_ALREADY_EXISTS);

    CatalogInfo first = catalogOperations.createCatalog(new CreateCatalog().name("first"));
    catalogOperations.createCatalog(new CreateCatalog().name("second"));
    assertLosesNameRace(
        CatalogInfoDAO.class,
        session ->
            TestDatabase.setColumn(
                session, CatalogInfoDAO.class, UUID.fromString(first.getId()), "name", "renamed"),
        () -> catalogOperations.updateCatalog("second", new UpdateCatalog().newName("renamed")),
        ErrorCode.CATALOG_ALREADY_EXISTS);
  }
}
