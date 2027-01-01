package io.unitycatalog.server.base.schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.SchemaInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.UpdateCatalog;
import io.unitycatalog.client.model.UpdateSchema;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.FunctionInfoDAO;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.RegisteredModelInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.TestUtils;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.hibernate.Session;
import org.hibernate.Transaction;
import org.junit.jupiter.api.Test;

public abstract class BaseSchemaCRUDTest extends BaseSchemaCRUDTestEnv {

  @Test
  public void testSchemaCRUDL() throws Exception {
    // Create a schema
    System.out.println("Testing create schema..");
    CreateSchema createSchema =
        new CreateSchema()
            .name(TestUtils.SCHEMA_NAME)
            .catalogName(TestUtils.CATALOG_NAME)
            .comment(TestUtils.COMMENT)
            .properties(TestUtils.PROPERTIES);
    assertThatThrownBy(() -> schemaOperations.createSchema(createSchema))
        .isInstanceOf(Exception.class);

    CreateCatalog createCatalog = new CreateCatalog().name(TestUtils.CATALOG_NAME);
    catalogOperations.createCatalog(createCatalog);
    SchemaInfo schemaInfo = schemaOperations.createSchema(createSchema);
    assertThat(schemaInfo.getName()).isEqualTo(createSchema.getName());
    assertThat(schemaInfo.getCatalogName()).isEqualTo(createSchema.getCatalogName());
    assertThat(schemaInfo.getFullName()).isEqualTo(TestUtils.SCHEMA_FULL_NAME);
    assertThat(schemaInfo.getProperties()).isEqualTo(createSchema.getProperties());
    assertThat(schemaInfo.getCreatedAt()).isNotNull();

    // Create another schema to test pagination
    Map<String, String> singleProperty = Map.of("prop1", "other value");
    CreateSchema createSchema2 =
        new CreateSchema()
            .name(TestUtils.COMMON_ENTITY_NAME)
            .catalogName(TestUtils.CATALOG_NAME)
            .comment(TestUtils.COMMENT)
            .properties(singleProperty);
    SchemaInfo schemaInfo2 = schemaOperations.createSchema(createSchema2);
    assertThat(schemaInfo2.getName()).isEqualTo(createSchema2.getName());
    assertThat(schemaInfo2.getCatalogName()).isEqualTo(createSchema2.getCatalogName());
    assertThat(schemaInfo2.getFullName())
        .isEqualTo(TestUtils.CATALOG_NAME + '.' + TestUtils.COMMON_ENTITY_NAME);
    assertThat(schemaInfo2.getProperties()).isEqualTo(createSchema2.getProperties());
    assertThat(schemaInfo2.getCreatedAt()).isNotNull();
    schemaOperations.createSchema(
        new CreateSchema().name(TestUtils.SCHEMA_NAME2).catalogName(TestUtils.CATALOG_NAME));

    // List schemas
    System.out.println("Testing list schemas..");
    long beforeMultipleRows = getPropertyQueryCount();
    Iterable<SchemaInfo> schemaList =
        schemaOperations.listSchemas(TestUtils.CATALOG_NAME, Optional.empty());
    assertThat(getPropertyQueryCount() - beforeMultipleRows)
        .as("multi-row property queries")
        .isOne();
    assertThat(schemaList)
        .contains(schemaInfo, schemaInfo2)
        .filteredOn(schema -> schema.getName().equals(TestUtils.SCHEMA_NAME2))
        .singleElement()
        .satisfies(schema -> assertThat(schema.getProperties()).isEmpty());

    // List schemas with page token
    System.out.println("Testing list schemas with page token..");
    // Pages are ordered by name, so only COMMON_ENTITY_NAME comes after SCHEMA_NAME2.
    long beforeSingleRow = getPropertyQueryCount();
    schemaList =
        schemaOperations.listSchemas(TestUtils.CATALOG_NAME, Optional.of(TestUtils.SCHEMA_NAME2));
    assertThat(schemaList).containsExactly(schemaInfo2);
    assertThat(getPropertyQueryCount() - beforeSingleRow).as("single-row property queries").isOne();
    long beforeEmptyPage = getPropertyQueryCount();
    assertThat(
            schemaOperations.listSchemas(
                TestUtils.CATALOG_NAME, Optional.of(TestUtils.COMMON_ENTITY_NAME)))
        .isEmpty();
    assertThat(getPropertyQueryCount() - beforeEmptyPage)
        .as("empty-page property queries")
        .isZero();

    // Get schema
    System.out.println("Testing get schema..");
    SchemaInfo retrievedSchemaInfo = schemaOperations.getSchema(TestUtils.SCHEMA_FULL_NAME);
    assertThat(retrievedSchemaInfo).isEqualTo(schemaInfo);

    // Calling update schema with nothing to update should not change anything
    System.out.println("Testing updating schema with nothing to update..");
    UpdateSchema emptyUpdateSchema = new UpdateSchema();
    schemaOperations.updateSchema(TestUtils.SCHEMA_FULL_NAME, emptyUpdateSchema);
    SchemaInfo retrievedSchemaInfo2 = schemaOperations.getSchema(TestUtils.SCHEMA_FULL_NAME);
    assertThat(retrievedSchemaInfo2).isEqualTo(schemaInfo);

    // Update schema name without updating comment and properties
    System.out.println("Testing update schema: changing name..");
    UpdateSchema updateSchema = new UpdateSchema().newName(TestUtils.SCHEMA_NEW_NAME);
    SchemaInfo updatedSchemaInfo =
        schemaOperations.updateSchema(TestUtils.SCHEMA_FULL_NAME, updateSchema);
    assertThat(updatedSchemaInfo.getName()).isEqualTo(updateSchema.getNewName());
    assertThat(updatedSchemaInfo.getComment()).isEqualTo(TestUtils.COMMENT);
    assertThat(updatedSchemaInfo.getFullName()).isEqualTo(TestUtils.SCHEMA_NEW_FULL_NAME);
    assertThat(updatedSchemaInfo.getUpdatedAt()).isNotNull();

    // Update schema comment without updating name and properties
    System.out.println("Testing update schema: changing comment..");
    UpdateSchema updateSchema2 = new UpdateSchema().comment(TestUtils.LONG_COMMENT);
    SchemaInfo updatedSchemaInfo2 =
        schemaOperations.updateSchema(TestUtils.SCHEMA_NEW_FULL_NAME, updateSchema2);
    assertThat(updatedSchemaInfo2.getName()).isEqualTo(TestUtils.SCHEMA_NEW_NAME);
    assertThat(updatedSchemaInfo2.getComment()).isEqualTo(updateSchema2.getComment());
    assertThat(updatedSchemaInfo2.getFullName()).isEqualTo(TestUtils.SCHEMA_NEW_FULL_NAME);
    assertThat(updatedSchemaInfo2.getProperties()).isEqualTo(TestUtils.PROPERTIES);
    assertThat(updatedSchemaInfo2.getUpdatedAt()).isNotNull();

    // Update schema properties without updating name and comment
    System.out.println("Testing update schema: changing properties..");
    UpdateSchema updateSchema3 = new UpdateSchema().properties(TestUtils.NEW_PROPERTIES);
    SchemaInfo updatedSchemaInfo3 =
        schemaOperations.updateSchema(TestUtils.SCHEMA_NEW_FULL_NAME, updateSchema3);
    assertThat(updatedSchemaInfo3.getName()).isEqualTo(TestUtils.SCHEMA_NEW_NAME);
    assertThat(updatedSchemaInfo3.getComment()).isEqualTo(TestUtils.LONG_COMMENT);
    assertThat(schemaOperations.getSchema(TestUtils.SCHEMA_NEW_FULL_NAME).getComment())
        .isEqualTo(TestUtils.LONG_COMMENT);
    assertThat(
            schemaOperations
                .updateSchema(
                    TestUtils.SCHEMA_NEW_FULL_NAME,
                    new UpdateSchema().comment(TestUtils.MULTI_BYTE_LONG_COMMENT))
                .getComment())
        .isEqualTo(TestUtils.MULTI_BYTE_LONG_COMMENT);
    assertThat(schemaOperations.getSchema(TestUtils.SCHEMA_NEW_FULL_NAME).getComment())
        .isEqualTo(TestUtils.MULTI_BYTE_LONG_COMMENT);
    assertThat(updatedSchemaInfo3.getFullName()).isEqualTo(TestUtils.SCHEMA_NEW_FULL_NAME);
    assertThat(updatedSchemaInfo3.getProperties()).isEqualTo(updateSchema3.getProperties());
    assertThat(updatedSchemaInfo3.getUpdatedAt()).isNotNull();

    // Now update the parent catalog name
    UpdateCatalog updateCatalog = new UpdateCatalog().newName(TestUtils.CATALOG_NEW_NAME);
    catalogOperations.updateCatalog(TestUtils.CATALOG_NAME, updateCatalog);
    SchemaInfo updatedSchemaInfo4 =
        schemaOperations.getSchema(TestUtils.CATALOG_NEW_NAME + "." + TestUtils.SCHEMA_NEW_NAME);
    assertThat(updatedSchemaInfo4.getSchemaId()).isEqualTo(retrievedSchemaInfo.getSchemaId());

    // Delete schema
    System.out.println("Testing delete schema..");
    schemaOperations.deleteSchema(
        TestUtils.CATALOG_NEW_NAME + "." + TestUtils.SCHEMA_NEW_NAME, Optional.of(false));
    assertThat(schemaOperations.listSchemas(TestUtils.CATALOG_NEW_NAME, Optional.empty()))
        .as("Schema with schema name '%s' exists", TestUtils.CATALOG_NEW_COMMENT)
        .noneSatisfy(schema -> assertThat(schema.getName()).isEqualTo(TestUtils.SCHEMA_NEW_NAME));

    // Delete parent entity when schema exists

    schemaOperations.createSchema(
        new CreateSchema().name(TestUtils.SCHEMA_NAME).catalogName(TestUtils.CATALOG_NEW_NAME));
    assertThatThrownBy(
            () -> catalogOperations.deleteCatalog(TestUtils.CATALOG_NEW_NAME, Optional.of(false)))
        .isInstanceOf(Exception.class);
    catalogOperations.deleteCatalog(TestUtils.CATALOG_NEW_NAME, Optional.of(true));
    assertThatThrownBy(
            () ->
                schemaOperations.getSchema(
                    TestUtils.CATALOG_NEW_NAME + "." + TestUtils.SCHEMA_NAME))
        .isInstanceOf(Exception.class);

    // Test force delete of parent entity when schema exists
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NEW_NAME).comment("Common catalog for schemas"));
    schemaOperations.createSchema(
        new CreateSchema().name(TestUtils.SCHEMA_NAME).catalogName(TestUtils.CATALOG_NEW_NAME));
    catalogOperations.deleteCatalog(TestUtils.CATALOG_NEW_NAME, Optional.of(true));
    assertThatThrownBy(
            () ->
                schemaOperations.getSchema(
                    TestUtils.CATALOG_NEW_NAME + "." + TestUtils.SCHEMA_NAME))
        .isInstanceOf(Exception.class);

    assertUpdateStampsAuditFields();

    // Updates that race a concurrent write, each on its own catalog.
    assertRenameKeepsAConcurrentCommentEdit();
    assertRenameRacingAParentCatalogRenameSucceeds();
    assertRenameRacingAnotherCatalogTakingTheOldNameSucceeds();
    assertRenameToAnExistingSiblingNameFails();
    assertUpdateRacingARenameIsNotFound();
    assertPropertiesUpdateRacingADropIsNotFound();
    assertPropertiesUpdateReplacesConcurrentlyCommittedProperties();

    // Drops that race a concurrent write, each on its own catalog.
    assertDropRacingARenameDoesNotDeleteTheRenamedSchema();
    assertForceDeleteFailsClosedWhenATableWasRenamedWhileItWasBlocked();
    assertForceDeleteFailsClosedWhenATableWasDroppedWhileItWasBlocked();
    assertForceDeleteFailsClosedWhenAVolumeFunctionOrModelWasDropped();
    assertForceDeleteDoesNotWaitForARowOfAnotherSchema();
    assertForceDeleteFailsClosedWhenALateChildIsCommitted();

    // Creates that race a delete or rename of their parent, each on its own catalog.
    assertCreateRacingACatalogDeleteFindsNoCatalog();
    assertCreateRacingACatalogRenameFindsNoCatalog();
    assertForceDeleteWaitsForATableCreateAndDeletesTheTable();
    assertDeleteWaitsForATableCreateAndRejectsTheNonEmptySchema();
  }

  /**
   * A volume, function or model committed after the cascade listed its type fails the delete
   * closed. The cascade waits on a listed model, which it deletes last, while the child commits.
   */
  private void assertForceDeleteFailsClosedWhenALateChildIsCommitted() throws Exception {
    for (String type : List.of("Volume", "Function", "RegisteredModel")) {
      String catalog = "late_" + type.toLowerCase();
      String schemaFullName = catalog + "." + TestUtils.SCHEMA_NAME;
      UUID schemaId = createRaceSchema(catalog);
      UUID blocker = insertChild("RegisteredModel", schemaId, "blocker");
      UUID late = UUID.randomUUID();

      TestUtils.assertApiException(
          () ->
              runBlockedByHeldWrite(
                  held -> {
                    setColumn(held, RegisteredModelInfoDAO.class, blocker, "comment", "held");
                    held.persist(newChild(type, late, schemaId, "z_late"));
                  },
                  () -> {
                    schemaOperations.deleteSchema(schemaFullName, Optional.of(true));
                    return null;
                  }),
          ErrorCode.UNAVAILABLE,
          "Concurrent modification in progress on schema " + schemaFullName);

      assertThat(schemaOperations.getSchema(schemaFullName).getSchemaId())
          .isEqualTo(schemaId.toString());
      assertThat(countRows(type + "InfoDAO x where x.id = :id", late)).isEqualTo(1);
    }
  }

  /** Creates a catalog and its schema {@link TestUtils#SCHEMA_NAME}, and returns the schema id. */
  private UUID createRaceSchema(String catalog) throws ApiException {
    catalogOperations.createCatalog(new CreateCatalog().name(catalog));
    return UUID.fromString(
        schemaOperations
            .createSchema(new CreateSchema().name(TestUtils.SCHEMA_NAME).catalogName(catalog))
            .getSchemaId());
  }

  /** A drop that waits for a concurrent rename must not delete the renamed schema. */
  private void assertDropRacingARenameDoesNotDeleteTheRenamedSchema() throws Exception {
    String catalog = "drop_rename_race";
    UUID id = createRaceSchema(catalog);

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> setColumn(held, SchemaInfoDAO.class, id, "name", "renamed_schema"),
                () -> {
                  schemaOperations.deleteSchema(
                      catalog + "." + TestUtils.SCHEMA_NAME, Optional.empty());
                  return null;
                }),
        ErrorCode.SCHEMA_NOT_FOUND,
        "Schema not found");

    assertThat(schemaOperations.getSchema(catalog + ".renamed_schema").getSchemaId())
        .isEqualTo(id.toString());
  }

  /** A rename that waits for a concurrent edit of another column keeps that edit. */
  private void assertRenameKeepsAConcurrentCommentEdit() throws Exception {
    String catalog = "edit_race";
    UUID id = createRaceSchema(catalog);

    SchemaInfo response =
        runBlockedByHeldWrite(
            held -> setColumn(held, SchemaInfoDAO.class, id, "comment", "held comment"),
            () ->
                schemaOperations.updateSchema(
                    catalog + "." + TestUtils.SCHEMA_NAME,
                    new UpdateSchema().newName("renamed_schema")));

    assertThat(response.getComment()).isEqualTo("held comment");
    SchemaInfo renamed = schemaOperations.getSchema(catalog + ".renamed_schema");
    assertThat(renamed.getSchemaId()).isEqualTo(id.toString());
    assertThat(renamed.getComment()).isEqualTo("held comment");
  }

  /** A schema rename that waits behind a parent catalog rename still checks its own catalog. */
  private void assertRenameRacingAParentCatalogRenameSucceeds() throws Exception {
    String catalog = "parent_race";
    UUID schemaId = createRaceSchema(catalog);
    UUID catalogId = UUID.fromString(catalogOperations.getCatalog(catalog).getId());

    SchemaInfo updated =
        runBlockedByHeldWrite(
            held -> {
              setColumn(held, CatalogInfoDAO.class, catalogId, "name", "parent_race_renamed");
              setColumn(held, SchemaInfoDAO.class, schemaId, "updatedBy", "held");
            },
            () ->
                schemaOperations.updateSchema(
                    catalog + "." + TestUtils.SCHEMA_NAME,
                    new UpdateSchema().newName("renamed_schema")));

    assertThat(updated.getCatalogName()).isEqualTo("parent_race_renamed");
    assertThat(updated.getFullName()).isEqualTo("parent_race_renamed.renamed_schema");
    assertThat(schemaOperations.getSchema("parent_race_renamed.renamed_schema").getSchemaId())
        .isEqualTo(schemaId.toString());
  }

  /**
   * A schema rename that waits behind a parent catalog rename checks its own catalog, not the new
   * catalog that now has the old catalog's name.
   */
  private void assertRenameRacingAnotherCatalogTakingTheOldNameSucceeds() throws Exception {
    String catalog = "taken_race";
    UUID schemaId = createRaceSchema(catalog);
    UUID catalogId = UUID.fromString(catalogOperations.getCatalog(catalog).getId());

    SchemaInfo updated =
        runBlockedByHeldWrite(
            held -> {
              setColumn(held, CatalogInfoDAO.class, catalogId, "name", "taken_race_renamed");
              setColumn(held, SchemaInfoDAO.class, schemaId, "updatedBy", "held");
              UUID otherCatalogId = UUID.randomUUID();
              held.persist(
                  CatalogInfoDAO.builder()
                      .id(otherCatalogId)
                      .name(catalog)
                      .createdAt(new Date())
                      .build());
              held.persist(
                  SchemaInfoDAO.builder()
                      .id(UUID.randomUUID())
                      .name("renamed_schema")
                      .catalogId(otherCatalogId)
                      .createdAt(new Date())
                      .build());
            },
            () ->
                schemaOperations.updateSchema(
                    catalog + "." + TestUtils.SCHEMA_NAME,
                    new UpdateSchema().newName("renamed_schema")));

    assertThat(updated.getFullName()).isEqualTo("taken_race_renamed.renamed_schema");
    assertThat(schemaOperations.getSchema("taken_race_renamed.renamed_schema").getSchemaId())
        .isEqualTo(schemaId.toString());
  }

  /** A rename onto the name of a sibling schema fails and leaves both schemas as they were. */
  private void assertRenameToAnExistingSiblingNameFails() throws Exception {
    String catalog = "sibling_race";
    createRaceSchema(catalog);
    schemaOperations.createSchema(new CreateSchema().name("other").catalogName(catalog));

    TestUtils.assertApiException(
        () ->
            schemaOperations.updateSchema(
                catalog + ".other", new UpdateSchema().newName(TestUtils.SCHEMA_NAME)),
        ErrorCode.SCHEMA_ALREADY_EXISTS,
        "Schema already exists");

    assertThat(schemaOperations.getSchema(catalog + ".other")).isNotNull();
    assertThat(schemaOperations.getSchema(catalog + "." + TestUtils.SCHEMA_NAME)).isNotNull();
  }

  /** An update replaces the stored updated_at and updated_by, which a test seeds stale. */
  private void assertUpdateStampsAuditFields() throws Exception {
    UUID id = createRaceSchema("audit");
    testDatabase
        .sessionFactory()
        .inTransaction(
            session -> {
              setColumn(session, SchemaInfoDAO.class, id, "updatedAt", new Date(1000L));
              setColumn(session, SchemaInfoDAO.class, id, "updatedBy", "stale-user");
            });
    String fullName = "audit." + TestUtils.SCHEMA_NAME;

    SchemaInfo response = schemaOperations.updateSchema(fullName, new UpdateSchema().comment("c"));

    assertThat(response.getUpdatedAt()).isGreaterThan(1000L);
    assertThat(response.getUpdatedBy()).isNotEqualTo("stale-user");
    SchemaInfo loaded = schemaOperations.getSchema(fullName);
    assertThat(loaded.getUpdatedAt()).isGreaterThan(1000L);
    assertThat(loaded.getUpdatedBy()).isNotEqualTo("stale-user");
  }

  /** An update that waits for a concurrent rename of the schema misses it and changes nothing. */
  private void assertUpdateRacingARenameIsNotFound() throws Exception {
    String catalog = "update_race";
    UUID id = createRaceSchema(catalog);
    String comment = schemaOperations.getSchema(catalog + "." + TestUtils.SCHEMA_NAME).getComment();
    AtomicBoolean waited = new AtomicBoolean();

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> setColumn(held, SchemaInfoDAO.class, id, "name", "renamed_schema"),
                () -> waited.set(true),
                () ->
                    schemaOperations.updateSchema(
                        catalog + "." + TestUtils.SCHEMA_NAME, new UpdateSchema().comment("lost"))),
        ErrorCode.SCHEMA_NOT_FOUND,
        "Schema not found");
    assertThat(waited).isTrue();

    SchemaInfo renamed = schemaOperations.getSchema(catalog + ".renamed_schema");
    assertThat(renamed.getSchemaId()).isEqualTo(id.toString());
    assertThat(renamed.getComment()).isEqualTo(comment);
  }

  /** A properties update that waits for a concurrent drop misses the schema and leaves no rows. */
  private void assertPropertiesUpdateRacingADropIsNotFound() throws Exception {
    String catalog = "drop_race";
    String fullName = catalog + "." + TestUtils.SCHEMA_NAME;
    UUID id = createRaceSchema(catalog);
    schemaOperations.updateSchema(fullName, new UpdateSchema().properties(Map.of("a", "1")));
    AtomicBoolean waited = new AtomicBoolean();

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> {
                  held.createMutationQuery("delete from PropertyDAO p where p.entityId = :id")
                      .setParameter("id", id)
                      .executeUpdate();
                  held.createMutationQuery("delete from SchemaInfoDAO s where s.id = :id")
                      .setParameter("id", id)
                      .executeUpdate();
                },
                () -> waited.set(true),
                () ->
                    schemaOperations.updateSchema(
                        fullName, new UpdateSchema().properties(Map.of("c", "3")))),
        ErrorCode.SCHEMA_NOT_FOUND,
        "Schema not found");
    assertThat(waited).isTrue();

    assertThat(countRows("SchemaInfoDAO s where s.id = :id", id)).isZero();
    assertThat(countRows("PropertyDAO p where p.entityId = :id", id)).isZero();
  }

  private long countRows(String fromAndWhere, UUID id) {
    return testDatabase
        .sessionFactory()
        .fromSession(
            session ->
                session
                    .createSelectionQuery("select count(*) from " + fromAndWhere, Long.class)
                    .setParameter("id", id)
                    .getSingleResult());
  }

  /**
   * A properties update that waits for a concurrent one replaces the properties that one committed,
   * not the ones it saw before the wait (stale under MySQL's REPEATABLE READ).
   */
  private void assertPropertiesUpdateReplacesConcurrentlyCommittedProperties() throws Exception {
    String catalog = "props_race";
    String fullName = catalog + "." + TestUtils.SCHEMA_NAME;
    UUID id = createRaceSchema(catalog);
    schemaOperations.updateSchema(fullName, new UpdateSchema().properties(Map.of("a", "1")));

    runBlockedByHeldWrite(
        held -> {
          // Like an update in flight: it holds the schema row and swaps property "a" for "b".
          setColumn(held, SchemaInfoDAO.class, id, "updatedBy", "held");
          held.createMutationQuery(
                  "delete from PropertyDAO p where p.entityId = :id and p.key = 'a'")
              .setParameter("id", id)
              .executeUpdate();
          PropertyDAO.from(Map.of("b", "2"), id, Constants.SCHEMA).forEach(held::persist);
        },
        () ->
            schemaOperations.updateSchema(
                fullName, new UpdateSchema().properties(Map.of("c", "3"))));

    assertThat(schemaOperations.getSchema(fullName).getProperties()).isEqualTo(Map.of("c", "3"));
  }

  /**
   * A force schema delete fails closed when a table was renamed while the delete waited: the
   * renamed table is either no longer found under its listed name or was never listed, and nothing
   * is deleted.
   */
  private void assertForceDeleteFailsClosedWhenATableWasRenamedWhileItWasBlocked()
      throws Exception {
    String schemaFullName = "cascade_rename." + TestUtils.SCHEMA_NAME;
    UUID schemaId = createRaceSchema("cascade_rename");
    // A full first page of tables plus "z_last", the one renamed while the delete waits.
    List<UUID> ids = new ArrayList<>();
    for (int i = 0; i < PagedListingHelper.DEFAULT_PAGE_SIZE; i++) {
      ids.add(insertTable(schemaId, String.format("t_%03d", i)));
    }
    UUID last = insertTable(schemaId, "z_last");

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> {
                  // Holding t_000 blocks the cascade; z_last is renamed to before the cursor.
                  setColumn(held, TableInfoDAO.class, last, "name", "a_first");
                  setColumn(held, TableInfoDAO.class, ids.get(0), "comment", "held");
                },
                () -> {
                  schemaOperations.deleteSchema(schemaFullName, Optional.of(true));
                  return null;
                }),
        ErrorCode.UNAVAILABLE,
        "Concurrent modification in progress on schema " + schemaFullName);

    assertThat(schemaOperations.getSchema(schemaFullName).getSchemaId())
        .isEqualTo(schemaId.toString());
    assertThat(tableNames(schemaId))
        .hasSize(PagedListingHelper.DEFAULT_PAGE_SIZE + 1)
        .contains("a_first")
        .doesNotContain("z_last");
  }

  /**
   * A force schema delete fails closed when a table was dropped while the delete waited. The
   * dropped table sorts after the kept one, so the cascade has deleted the kept table by then and
   * must roll that delete back.
   */
  private void assertForceDeleteFailsClosedWhenATableWasDroppedWhileItWasBlocked()
      throws Exception {
    String schemaFullName = "cascade_drop." + TestUtils.SCHEMA_NAME;
    UUID schemaId = createRaceSchema("cascade_drop");
    UUID dropped = insertTable(schemaId, "z_dropped");
    insertTable(schemaId, "a_kept");

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held ->
                    held.createMutationQuery("delete from TableInfoDAO where id = :id")
                        .setParameter("id", dropped)
                        .executeUpdate(),
                () -> {
                  schemaOperations.deleteSchema(schemaFullName, Optional.of(true));
                  return null;
                }),
        ErrorCode.UNAVAILABLE,
        "Concurrent modification in progress on schema " + schemaFullName);

    assertThat(schemaOperations.getSchema(schemaFullName).getSchemaId())
        .isEqualTo(schemaId.toString());
    assertThat(tableNames(schemaId)).containsExactly("a_kept");
  }

  /** The drop race of a table, for a volume, a function and a registered model. */
  private void assertForceDeleteFailsClosedWhenAVolumeFunctionOrModelWasDropped() throws Exception {
    for (String type : List.of("Volume", "Function", "RegisteredModel")) {
      String catalog = "cascade_drop_" + type.toLowerCase();
      String schemaFullName = catalog + "." + TestUtils.SCHEMA_NAME;
      UUID schemaId = createRaceSchema(catalog);
      UUID dropped = insertChild(type, schemaId, "z_dropped");
      insertChild(type, schemaId, "a_kept");

      TestUtils.assertApiException(
          () ->
              runBlockedByHeldWrite(
                  held ->
                      held.createMutationQuery("delete from " + type + "InfoDAO where id = :id")
                          .setParameter("id", dropped)
                          .executeUpdate(),
                  () -> {
                    schemaOperations.deleteSchema(schemaFullName, Optional.of(true));
                    return null;
                  }),
          ErrorCode.UNAVAILABLE,
          "Concurrent modification in progress on schema " + schemaFullName);

      assertThat(schemaOperations.getSchema(schemaFullName).getSchemaId())
          .isEqualTo(schemaId.toString());
      try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
        assertThat(
                session
                    .createSelectionQuery(
                        "select name from " + type + "InfoDAO where schemaId = :schemaId",
                        String.class)
                    .setParameter("schemaId", schemaId)
                    .getResultList())
            .containsExactly("a_kept");
      }
    }
  }

  private UUID insertChild(String type, UUID schemaId, String name) {
    UUID id = UUID.randomUUID();
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      session.beginTransaction();
      session.persist(newChild(type, id, schemaId, name));
      session.getTransaction().commit();
    }
    return id;
  }

  /** Builds a volume, function or registered model row, named by its DAO prefix. */
  private static Object newChild(String type, UUID id, UUID schemaId, String name) {
    switch (type) {
      case "Volume":
        return VolumeInfoDAO.builder()
            .id(id)
            .name(name)
            .schemaId(schemaId)
            .volumeType("EXTERNAL")
            .storageLocation("file:/tmp/" + id)
            .createdAt(new Date())
            .build();
      case "Function":
        return FunctionInfoDAO.builder()
            .id(id)
            .name(name)
            .schemaId(schemaId)
            .createdAt(System.currentTimeMillis())
            .inputParams(new ArrayList<>())
            .returnParams(new ArrayList<>())
            .build();
      default:
        return RegisteredModelInfoDAO.builder()
            .id(id)
            .name(name)
            .schemaId(schemaId)
            .createdAt(new Date())
            .url("file:/tmp/" + id)
            .maxVersionNumber(0L)
            .build();
    }
  }

  /** A force delete of one schema does not wait for a lock held on a table of another schema. */
  private void assertForceDeleteDoesNotWaitForARowOfAnotherSchema() throws Exception {
    String catalog = "other_schema";
    UUID schemaA = createRaceSchema(catalog);
    UUID schemaB =
        UUID.fromString(
            schemaOperations
                .createSchema(new CreateSchema().name("schema_b").catalogName(catalog))
                .getSchemaId());
    insertTable(schemaA, "a_table");
    UUID bTable = insertTable(schemaB, "b_table");

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (Session held = hibernateConfigurator.getSessionFactory().openSession()) {
      Transaction transaction = held.beginTransaction();
      setColumn(held, TableInfoDAO.class, bTable, "comment", "held on B");
      held.flush();
      try {
        Callable<Void> forceDelete =
            () -> {
              schemaOperations.deleteSchema(
                  catalog + "." + TestUtils.SCHEMA_NAME, Optional.of(true));
              return null;
            };
        executor.submit(forceDelete).get(10, TimeUnit.SECONDS);
      } finally {
        transaction.rollback();
        executor.shutdownNow();
      }
    }

    assertThat(tableNames(schemaB)).containsExactly("b_table");
  }

  /** A schema create that waits for a delete of its catalog finds no catalog, leaving no orphan. */
  private void assertCreateRacingACatalogDeleteFindsNoCatalog() throws Exception {
    String catalog = "create_delete_race";
    catalogOperations.createCatalog(new CreateCatalog().name(catalog));
    UUID catalogId = UUID.fromString(catalogOperations.getCatalog(catalog).getId());

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> deleteRow(held, CatalogInfoDAO.class, catalogId),
                () ->
                    schemaOperations.createSchema(
                        new CreateSchema().name(TestUtils.SCHEMA_NAME).catalogName(catalog))),
        ErrorCode.CATALOG_NOT_FOUND,
        "Catalog not found");

    assertThat(countChildren(SchemaInfoDAO.class, "catalogId", catalogId)).isZero();
  }

  /** A schema create that waits for a rename of its catalog finds no catalog, leaving no orphan. */
  private void assertCreateRacingACatalogRenameFindsNoCatalog() throws Exception {
    String catalog = "create_rename_race";
    catalogOperations.createCatalog(new CreateCatalog().name(catalog));
    UUID catalogId = UUID.fromString(catalogOperations.getCatalog(catalog).getId());

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held ->
                    setColumn(held, CatalogInfoDAO.class, catalogId, "name", "create_race_renamed"),
                () ->
                    schemaOperations.createSchema(
                        new CreateSchema().name(TestUtils.SCHEMA_NAME).catalogName(catalog))),
        ErrorCode.CATALOG_NOT_FOUND,
        "Catalog not found");

    assertThat(countChildren(SchemaInfoDAO.class, "catalogId", catalogId)).isZero();
  }

  /** A force delete that waits for a table create deletes the new table with the schema. */
  private void assertForceDeleteWaitsForATableCreateAndDeletesTheTable() throws Exception {
    String catalog = "force_create_race";
    String schemaFullName = catalog + "." + TestUtils.SCHEMA_NAME;
    UUID schemaId = createRaceSchema(catalog);

    runBlockedByHeldWrite(
        held -> {
          // Like a create in flight: it holds the schema row shared and has inserted its table.
          lockShared(held, SchemaInfoDAO.class, schemaId);
          held.persist(newTable(schemaId, "created"));
        },
        () -> {
          schemaOperations.deleteSchema(schemaFullName, Optional.of(true));
          return null;
        });

    assertThat(countChildren(TableInfoDAO.class, "schemaId", schemaId)).isZero();
    TestUtils.assertApiException(
        () -> schemaOperations.getSchema(schemaFullName),
        ErrorCode.SCHEMA_NOT_FOUND,
        "Schema not found");
  }

  /**
   * A delete that waits for a table create sees the new table and rejects the schema as not empty.
   */
  private void assertDeleteWaitsForATableCreateAndRejectsTheNonEmptySchema() throws Exception {
    String catalog = "delete_create_race";
    String schemaFullName = catalog + "." + TestUtils.SCHEMA_NAME;
    UUID schemaId = createRaceSchema(catalog);

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> {
                  lockShared(held, SchemaInfoDAO.class, schemaId);
                  held.persist(newTable(schemaId, "created"));
                },
                () -> {
                  schemaOperations.deleteSchema(schemaFullName, Optional.of(false));
                  return null;
                }),
        ErrorCode.FAILED_PRECONDITION,
        "Cannot delete schema with tables");

    assertThat(schemaOperations.getSchema(schemaFullName).getSchemaId())
        .isEqualTo(schemaId.toString());
    assertThat(tableNames(schemaId)).containsExactly("created");
  }

  private List<String> tableNames(UUID schemaId) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      return session
          .createSelectionQuery(
              "select name from TableInfoDAO where schemaId = :schemaId", String.class)
          .setParameter("schemaId", schemaId)
          .getResultList();
    }
  }

  private UUID insertTable(UUID schemaId, String name) {
    TableInfoDAO table = newTable(schemaId, name);
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      session.beginTransaction();
      session.persist(table);
      session.getTransaction().commit();
    }
    return table.getId();
  }

  private static TableInfoDAO newTable(UUID schemaId, String name) {
    return TableInfoDAO.builder()
        .id(UUID.randomUUID())
        .name(name)
        .schemaId(schemaId)
        .type(TableType.EXTERNAL.getValue())
        .dataSourceFormat(DataSourceFormat.PARQUET.getValue())
        .columnCount(0)
        .createdAt(new Date())
        .build();
  }

  /** Renaming a schema to its current name changes nothing, as for tables. */
  @Test
  public void testRenameSchemaToItsCurrentName() throws ApiException {
    createCatalogAndSchema(Optional.empty());
    SchemaInfo before = schemaOperations.getSchema(TestUtils.SCHEMA_FULL_NAME);

    assertThat(
            schemaOperations.updateSchema(
                TestUtils.SCHEMA_FULL_NAME, new UpdateSchema().newName(TestUtils.SCHEMA_NAME)))
        .isEqualTo(before);
    SchemaInfo updated =
        schemaOperations.updateSchema(
            TestUtils.SCHEMA_FULL_NAME,
            new UpdateSchema()
                .newName(TestUtils.SCHEMA_NAME)
                .comment(TestUtils.SCHEMA_NEW_COMMENT));
    assertThat(updated.getFullName()).isEqualTo(TestUtils.SCHEMA_FULL_NAME);
    assertThat(updated.getComment()).isEqualTo(TestUtils.SCHEMA_NEW_COMMENT);
  }
}
