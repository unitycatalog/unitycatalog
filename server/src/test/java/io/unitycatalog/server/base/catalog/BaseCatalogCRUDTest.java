package io.unitycatalog.server.base.catalog;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME2;
import static io.unitycatalog.server.utils.TestUtils.CATALOG_NEW_COMMENT;
import static io.unitycatalog.server.utils.TestUtils.CATALOG_NEW_NAME;
import static io.unitycatalog.server.utils.TestUtils.COMMENT;
import static io.unitycatalog.server.utils.TestUtils.COMMON_ENTITY_NAME;
import static io.unitycatalog.server.utils.TestUtils.NEW_PROPERTIES;
import static io.unitycatalog.server.utils.TestUtils.PROPERTIES;
import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.CatalogInfo;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.UpdateCatalog;
import io.unitycatalog.server.base.BaseCRUDTest;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.junit.jupiter.api.Test;

public abstract class BaseCatalogCRUDTest extends BaseCRUDTest {

  protected void assertCatalog(
      CatalogInfo catalogInfo, String name, String comment, Map<String, String> properties) {
    assertThat(catalogInfo.getName()).isEqualTo(name);
    assertThat(catalogInfo.getComment()).isEqualTo(comment);
    assertThat(catalogInfo.getProperties()).isEqualTo(properties);
    assertThat(catalogInfo.getCreatedAt()).isNotNull();
  }

  protected void assertCatalogExists(
      List<CatalogInfo> catalogList, String name, String comment, Map<String, String> properties) {
    assertThat(catalogList)
        .anyMatch(
            c ->
                Objects.equals(c.getName(), name)
                    && Objects.equals(c.getComment(), comment)
                    && Objects.equals(c.getProperties(), properties));
  }

  protected void assertCatalogNotExists(List<CatalogInfo> catalogList, String name) {
    assertThat(catalogList).noneMatch(c -> Objects.equals(c.getName(), name));
  }

  @Test
  public void testCatalogCRUD() throws ApiException {
    // Create a catalog
    System.out.println("Testing create catalog..");
    CreateCatalog createCatalog =
        new CreateCatalog().name(CATALOG_NAME).comment(COMMENT).properties(PROPERTIES);
    CatalogInfo catalogInfo = catalogOperations.createCatalog(createCatalog);
    assertCatalog(catalogInfo, CATALOG_NAME, COMMENT, PROPERTIES);

    // Create another catalog to test pagination
    Map<String, String> singleProperty = Map.of("prop1", "other value");
    CreateCatalog createCatalog2 =
        new CreateCatalog().name(COMMON_ENTITY_NAME).comment(COMMENT).properties(singleProperty);
    CatalogInfo catalogInfo2 = catalogOperations.createCatalog(createCatalog2);
    assertCatalog(catalogInfo2, COMMON_ENTITY_NAME, COMMENT, singleProperty);
    catalogOperations.createCatalog(new CreateCatalog().name(CATALOG_NAME2));

    // List catalogs
    System.out.println("Testing list catalogs..");
    long beforeMultipleRows = getPropertyQueryCount();
    List<CatalogInfo> catalogList = catalogOperations.listCatalogs(Optional.empty());
    assertThat(getPropertyQueryCount() - beforeMultipleRows)
        .as("multi-row property queries")
        .isOne();
    assertThat(catalogList).isNotNull();
    assertCatalogExists(catalogList, CATALOG_NAME, COMMENT, PROPERTIES);
    assertCatalogExists(catalogList, CATALOG_NAME2, null, Map.of());
    assertCatalogExists(catalogList, COMMON_ENTITY_NAME, COMMENT, singleProperty);

    // List catalogs with page token
    System.out.println("Testing list catalogs with page token..");
    // Pages are ordered by name, so only COMMON_ENTITY_NAME comes after CATALOG_NAME2.
    long beforeSingleRow = getPropertyQueryCount();
    catalogList = catalogOperations.listCatalogs(Optional.of(CATALOG_NAME2));
    assertThat(catalogList).containsExactly(catalogInfo2);
    assertThat(getPropertyQueryCount() - beforeSingleRow).as("single-row property queries").isOne();
    long beforeEmptyPage = getPropertyQueryCount();
    assertThat(catalogOperations.listCatalogs(Optional.of(COMMON_ENTITY_NAME))).isEmpty();
    assertThat(getPropertyQueryCount() - beforeEmptyPage)
        .as("empty-page property queries")
        .isZero();

    // Get catalog
    System.out.println("Testing get catalog..");
    CatalogInfo catalogInfo3 = catalogOperations.getCatalog(CATALOG_NAME);
    assertThat(catalogInfo3).isEqualTo(catalogInfo);

    // Calling update catalog with nothing to update should not change anything
    System.out.println("Testing updating catalog with nothing to update..");
    UpdateCatalog emptyUpdateCatalog = new UpdateCatalog();
    catalogOperations.updateCatalog(CATALOG_NAME, emptyUpdateCatalog);
    CatalogInfo catalogInfo4 = catalogOperations.getCatalog(CATALOG_NAME);
    assertThat(catalogInfo4).isEqualTo(catalogInfo);

    // Update catalog name without updating comment and properties
    System.out.println("Testing update catalog: changing name..");
    UpdateCatalog updateCatalog = new UpdateCatalog().newName(CATALOG_NEW_NAME);
    CatalogInfo updatedCatalogInfo = catalogOperations.updateCatalog(CATALOG_NAME, updateCatalog);
    assertCatalog(updatedCatalogInfo, CATALOG_NEW_NAME, COMMENT, PROPERTIES);

    // Update catalog comment without updating name and properties
    System.out.println("Testing update catalog: changing comment..");
    UpdateCatalog updateCatalog2 = new UpdateCatalog().comment(CATALOG_NEW_COMMENT);
    CatalogInfo updatedCatalogInfo2 =
        catalogOperations.updateCatalog(CATALOG_NEW_NAME, updateCatalog2);
    assertCatalog(updatedCatalogInfo2, CATALOG_NEW_NAME, CATALOG_NEW_COMMENT, PROPERTIES);

    // Update catalog properties without updating name and comment
    System.out.println("Testing update catalog: changing properties..");
    UpdateCatalog updateCatalog3 = new UpdateCatalog().properties(NEW_PROPERTIES);
    CatalogInfo updatedCatalogInfo3 =
        catalogOperations.updateCatalog(CATALOG_NEW_NAME, updateCatalog3);
    assertCatalog(updatedCatalogInfo3, CATALOG_NEW_NAME, CATALOG_NEW_COMMENT, NEW_PROPERTIES);

    // Delete catalog
    System.out.println("Testing delete catalog..");
    catalogOperations.deleteCatalog(CATALOG_NEW_NAME, Optional.of(false));
    catalogOperations.deleteCatalog(COMMON_ENTITY_NAME, Optional.of(false));
    catalogOperations.deleteCatalog(CATALOG_NAME2, Optional.of(false));
    catalogList = catalogOperations.listCatalogs(Optional.empty());
    assertThat(catalogList).isNotNull();
    assertCatalogNotExists(catalogList, CATALOG_NEW_NAME);
    assertCatalogNotExists(catalogList, COMMON_ENTITY_NAME);
  }

  /** Renaming a catalog to its current name changes nothing, as for tables. */
  @Test
  public void testRenameCatalogToItsCurrentName() throws ApiException {
    catalogOperations.createCatalog(new CreateCatalog().name(CATALOG_NAME).comment(COMMENT));
    CatalogInfo before = catalogOperations.getCatalog(CATALOG_NAME);

    assertThat(
            catalogOperations.updateCatalog(
                CATALOG_NAME, new UpdateCatalog().newName(CATALOG_NAME)))
        .isEqualTo(before);
    CatalogInfo updated =
        catalogOperations.updateCatalog(
            CATALOG_NAME, new UpdateCatalog().newName(CATALOG_NAME).comment(CATALOG_NEW_COMMENT));
    assertThat(updated.getName()).isEqualTo(CATALOG_NAME);
    assertThat(updated.getComment()).isEqualTo(CATALOG_NEW_COMMENT);
  }
}
