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
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.testdatabase.SupportedDatabase;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.TestUtils;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.hibernate.LockMode;
import org.hibernate.Session;
import org.hibernate.Transaction;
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
  public void testCatalogCRUD() throws Exception {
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

    // Updates that race a concurrent write, each on its own catalogs. The gap lock case goes first
    // because it needs the property table empty.
    assertPropertiesUpdatesOfPropertylessCatalogsDoNotDeadlock();
    assertRenameKeepsAConcurrentCommentEdit();
    assertPropertiesUpdateReplacesConcurrentlyCommittedProperties();
    assertUpdateRacingARenameIsNotFound();
    assertUpdateStampsAuditFields();

    // Drops that race a concurrent write, each on its own catalogs.
    assertDropRacingARenameDoesNotDeleteTheRenamedCatalog();
    assertForceDeleteFailsClosedWhenASchemaWasRenamedWhileItWasBlocked();
    assertForceDeleteFailsClosedWhenASchemaWasDroppedWhileItWasBlocked();

    // Deletes that race a schema create, each on its own catalog.
    assertForceDeleteWaitsForASchemaCreateAndDeletesTheSchema();
    assertDeleteWaitsForASchemaCreateAndRejectsTheNonEmptyCatalog();
  }

  /** A drop that waits for a concurrent rename must not delete the renamed catalog. */
  private void assertDropRacingARenameDoesNotDeleteTheRenamedCatalog() throws Exception {
    UUID id = UUID.fromString(catalogOperations.createCatalog(newCatalog("drop_race")).getId());

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> setColumn(held, CatalogInfoDAO.class, id, "name", "drop_race_renamed"),
                () -> {
                  catalogOperations.deleteCatalog("drop_race", Optional.empty());
                  return null;
                }),
        ErrorCode.CATALOG_NOT_FOUND,
        "Catalog not found");

    assertThat(catalogOperations.getCatalog("drop_race_renamed").getId()).isEqualTo(id.toString());
  }

  /** An update replaces the stored updated_at and updated_by, which a test seeds stale. */
  private void assertUpdateStampsAuditFields() throws Exception {
    UUID id = UUID.fromString(catalogOperations.createCatalog(newCatalog("audit")).getId());
    TransactionManager.executeWithTransaction(
        hibernateConfigurator.getSessionFactory(),
        session -> {
          setColumn(session, CatalogInfoDAO.class, id, "updatedAt", new Date(1000L));
          setColumn(session, CatalogInfoDAO.class, id, "updatedBy", "stale-user");
          return null;
        },
        "Failed to seed audit fields",
        /* readOnly= */ false);

    CatalogInfo response =
        catalogOperations.updateCatalog("audit", new UpdateCatalog().comment("c"));

    assertThat(response.getUpdatedAt()).isGreaterThan(1000L);
    assertThat(response.getUpdatedBy()).isNotEqualTo("stale-user");
    CatalogInfo loaded = catalogOperations.getCatalog("audit");
    assertThat(loaded.getUpdatedAt()).isGreaterThan(1000L);
    assertThat(loaded.getUpdatedBy()).isNotEqualTo("stale-user");
  }

  /** A rename that waits for a concurrent edit of another column keeps that edit. */
  private void assertRenameKeepsAConcurrentCommentEdit() throws Exception {
    UUID id = UUID.fromString(catalogOperations.createCatalog(newCatalog("edit_race")).getId());

    CatalogInfo response =
        runBlockedByHeldWrite(
            held -> setColumn(held, CatalogInfoDAO.class, id, "comment", "held comment"),
            () ->
                catalogOperations.updateCatalog(
                    "edit_race", new UpdateCatalog().newName("edited")));

    assertThat(response.getComment()).isEqualTo("held comment");
    CatalogInfo renamed = catalogOperations.getCatalog("edited");
    assertThat(renamed.getId()).isEqualTo(id.toString());
    assertThat(renamed.getComment()).isEqualTo("held comment");
  }

  /**
   * A properties update that waits for a concurrent one replaces the committed properties, not the
   * ones it saw before the wait (stale under MySQL's REPEATABLE READ).
   */
  private void assertPropertiesUpdateReplacesConcurrentlyCommittedProperties() throws Exception {
    CreateCatalog create = newCatalog("props_race").properties(Map.of("a", "1"));
    UUID id = UUID.fromString(catalogOperations.createCatalog(create).getId());

    runBlockedByHeldWrite(
        held -> {
          // Like an update in flight: it holds the catalog row and swaps property "a" for "b".
          setColumn(held, CatalogInfoDAO.class, id, "updatedBy", "held");
          held.createMutationQuery(
                  "delete from PropertyDAO p where p.entityId = :id and p.key = 'a'")
              .setParameter("id", id)
              .executeUpdate();
          PropertyDAO.from(Map.of("b", "2"), id, Constants.CATALOG).forEach(held::persist);
        },
        () ->
            catalogOperations.updateCatalog(
                "props_race", new UpdateCatalog().properties(Map.of("c", "3"))));

    assertThat(catalogOperations.getCatalog("props_race").getProperties())
        .isEqualTo(Map.of("c", "3"));
  }

  /**
   * A properties update must not hold a range lock on the property table. On MySQL's REPEATABLE
   * READ a locking read that finds no rows gap-locks the whole (shared) empty range, so two such
   * transactions on different property-less catalogs each wait for the other's gap lock on their
   * insert and one is a deadlock victim. The held side stands in for the other transaction.
   *
   * <p>The test can only go red on MySQL, and only if the update both goes back to REPEATABLE READ
   * and reads the properties with a locking read: a plain read takes no locks, and a locking read
   * at READ COMMITTED takes no gap locks. Reverting only the isolation level is caught by {@link
   * #assertPropertiesUpdateReplacesConcurrentlyCommittedProperties}. On H2 and PostgreSQL, which
   * have no gap locks, this only checks that the update completes.
   *
   * <p>The gap lock covers only the gap around the held side's id, so the property table must be
   * empty for the other catalog's insert to land in it. The test removes its catalogs afterwards.
   */
  private void assertPropertiesUpdatesOfPropertylessCatalogsDoNotDeadlock() throws Exception {
    try (Session session = testDatabase.sessionFactory().openSession()) {
      assertThat(
              session.createQuery("select count(p) from PropertyDAO p", Long.class).uniqueResult())
          .as("property rows before the gap lock case")
          .isZero();
    }
    UUID first = UUID.fromString(catalogOperations.createCatalog(newCatalog("gap_a")).getId());
    catalogOperations.createCatalog(newCatalog("gap_b"));
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (Session held = testDatabase.sessionFactory().openSession()) {
      Transaction transaction = held.beginTransaction();
      held.createQuery(
              "FROM PropertyDAO p WHERE p.entityId = :id and p.entityType = :type",
              PropertyDAO.class)
          .setParameter("id", first)
          .setParameter("type", Constants.CATALOG)
          .setHibernateLockMode(LockMode.PESSIMISTIC_WRITE)
          .list();
      Future<CatalogInfo> update =
          executor.submit(
              () ->
                  catalogOperations.updateCatalog(
                      "gap_b", new UpdateCatalog().properties(Map.of("k", "v"))));
      // On MySQL the update now waits for the held side's gap lock; elsewhere it just finishes.
      testDatabase.awaitLockWaitOrDone(update);
      if (update.isDone()) {
        update.get();
      }
      if (SupportedDatabase.selected() == SupportedDatabase.MYSQL_8) {
        assertThat(testDatabase.hasLockWaiter())
            .as("the update waits for the held side's gap lock")
            .isTrue();
      }
      PropertyDAO.from(Map.of("k", "v"), first, Constants.CATALOG).forEach(held::persist);
      held.flush();
      transaction.commit();

      assertThat(update.get(30, TimeUnit.SECONDS).getProperties()).isEqualTo(Map.of("k", "v"));
      assertThat(catalogOperations.getCatalog("gap_a").getProperties()).isEqualTo(Map.of("k", "v"));
    } finally {
      executor.shutdownNow();
    }
    catalogOperations.deleteCatalog("gap_a", Optional.of(false));
    catalogOperations.deleteCatalog("gap_b", Optional.of(false));
  }

  /** A force delete that waits for a schema create deletes the new schema with the catalog. */
  private void assertForceDeleteWaitsForASchemaCreateAndDeletesTheSchema() throws Exception {
    UUID id =
        UUID.fromString(catalogOperations.createCatalog(newCatalog("force_create_race")).getId());

    runBlockedByHeldWrite(
        held -> {
          // Like a create in flight: it holds the catalog row shared and has inserted its schema.
          lockShared(held, CatalogInfoDAO.class, id);
          held.persist(newSchema(id));
        },
        () -> {
          catalogOperations.deleteCatalog("force_create_race", Optional.of(true));
          return null;
        });

    assertThat(countChildren(SchemaInfoDAO.class, "catalogId", id)).isZero();
    TestUtils.assertApiException(
        () -> catalogOperations.getCatalog("force_create_race"),
        ErrorCode.CATALOG_NOT_FOUND,
        "Catalog not found");
  }

  /** A delete that waits for a schema create sees the new schema and rejects the catalog. */
  private void assertDeleteWaitsForASchemaCreateAndRejectsTheNonEmptyCatalog() throws Exception {
    UUID id =
        UUID.fromString(catalogOperations.createCatalog(newCatalog("delete_create_race")).getId());

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> {
                  lockShared(held, CatalogInfoDAO.class, id);
                  held.persist(newSchema(id));
                },
                () -> {
                  catalogOperations.deleteCatalog("delete_create_race", Optional.of(false));
                  return null;
                }),
        ErrorCode.FAILED_PRECONDITION,
        "Cannot delete catalog with schemas");

    assertThat(catalogOperations.getCatalog("delete_create_race").getId()).isEqualTo(id.toString());
    assertThat(countChildren(SchemaInfoDAO.class, "catalogId", id)).isEqualTo(1);
  }

  private static SchemaInfoDAO newSchema(UUID catalogId) {
    return SchemaInfoDAO.builder()
        .id(UUID.randomUUID())
        .name("created")
        .catalogId(catalogId)
        .createdAt(new Date())
        .build();
  }

  /** An update that waits for a concurrent rename of the catalog misses it and changes nothing. */
  private void assertUpdateRacingARenameIsNotFound() throws Exception {
    UUID id = UUID.fromString(catalogOperations.createCatalog(newCatalog("update_race")).getId());
    AtomicBoolean waited = new AtomicBoolean();

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> setColumn(held, CatalogInfoDAO.class, id, "name", "update_race_renamed"),
                () -> waited.set(true),
                () ->
                    catalogOperations.updateCatalog(
                        "update_race", new UpdateCatalog().comment("lost"))),
        ErrorCode.CATALOG_NOT_FOUND,
        "Catalog not found");
    assertThat(waited).isTrue();

    CatalogInfo renamed = catalogOperations.getCatalog("update_race_renamed");
    assertThat(renamed.getId()).isEqualTo(id.toString());
    assertThat(renamed.getComment()).isNotEqualTo("lost");
  }

  /**
   * A force delete fails closed when a schema is renamed to before the listing's cursor while the
   * cascade waits: the check after the cascade finds the schema the listing missed.
   */
  private void assertForceDeleteFailsClosedWhenASchemaWasRenamedWhileItWasBlocked()
      throws Exception {
    UUID catalogId =
        UUID.fromString(catalogOperations.createCatalog(newCatalog("cascade_rename")).getId());
    // A full first page of schemas plus "z_last", the one renamed while the delete waits.
    List<UUID> ids = new ArrayList<>();
    for (int i = 0; i < PagedListingHelper.DEFAULT_PAGE_SIZE; i++) {
      ids.add(insertSchema(catalogId, String.format("s_%03d", i)));
    }
    UUID last = insertSchema(catalogId, "z_last");

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> {
                  // Holding s_000 blocks the cascade; z_last is renamed to before the cursor.
                  setColumn(held, SchemaInfoDAO.class, last, "name", "a_first");
                  setColumn(held, SchemaInfoDAO.class, ids.get(0), "comment", "held");
                },
                () -> {
                  catalogOperations.deleteCatalog("cascade_rename", Optional.of(true));
                  return null;
                }),
        ErrorCode.UNAVAILABLE,
        "Concurrent modification in progress on catalog cascade_rename");

    assertThat(catalogOperations.getCatalog("cascade_rename").getId())
        .isEqualTo(catalogId.toString());
    assertThat(countChildren(SchemaInfoDAO.class, "catalogId", catalogId))
        .isEqualTo(PagedListingHelper.DEFAULT_PAGE_SIZE + 1);
  }

  /**
   * A force delete fails closed when a schema it listed is dropped while the cascade waits. The
   * dropped schema sorts after the kept one, so the cascade has deleted the kept schema by then and
   * must roll that delete back.
   */
  private void assertForceDeleteFailsClosedWhenASchemaWasDroppedWhileItWasBlocked()
      throws Exception {
    UUID catalogId =
        UUID.fromString(catalogOperations.createCatalog(newCatalog("cascade_drop")).getId());
    UUID dropped = insertSchema(catalogId, "z_dropped");
    insertSchema(catalogId, "a_kept");

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held ->
                    held.createMutationQuery("delete from SchemaInfoDAO where id = :id")
                        .setParameter("id", dropped)
                        .executeUpdate(),
                () -> {
                  catalogOperations.deleteCatalog("cascade_drop", Optional.of(true));
                  return null;
                }),
        ErrorCode.UNAVAILABLE,
        "Concurrent modification in progress on catalog cascade_drop");

    assertThat(catalogOperations.getCatalog("cascade_drop").getId())
        .isEqualTo(catalogId.toString());
    assertThat(countChildren(SchemaInfoDAO.class, "catalogId", catalogId)).isEqualTo(1);
  }

  private UUID insertSchema(UUID catalogId, String name) {
    UUID id = UUID.randomUUID();
    try (Session session = testDatabase.sessionFactory().openSession()) {
      Transaction transaction = session.beginTransaction();
      session.persist(
          SchemaInfoDAO.builder()
              .id(id)
              .name(name)
              .catalogId(catalogId)
              .createdAt(new Date())
              .build());
      transaction.commit();
    }
    return id;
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

  private static CreateCatalog newCatalog(String name) {
    return new CreateCatalog().name(name).comment(COMMENT);
  }
}
