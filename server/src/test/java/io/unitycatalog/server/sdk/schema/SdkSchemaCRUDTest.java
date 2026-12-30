package io.unitycatalog.server.sdk.schema;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.SchemaInfo;
import io.unitycatalog.client.model.UpdateSchema;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.schema.BaseSchemaCRUDTest;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.hibernate.Session;
import org.hibernate.Transaction;
import org.junit.jupiter.api.Test;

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

  @Test
  public void testMixedCaseNamesAreLowercased() throws Exception {
    catalogOperations.createCatalog(new CreateCatalog().name("Main"));
    assertThat(
            schemaOperations
                .createSchema(new CreateSchema().name("Sales").catalogName("MAIN"))
                .getFullName())
        .isEqualTo("main.sales");
    assertThat(schemaOperations.getSchema("MAIN.SALES").getName()).isEqualTo("sales");
    assertThat(schemaOperations.listSchemas("MAIN", Optional.empty()))
        .extracting(SchemaInfo::getName)
        .containsExactly("sales");
    assertThat(schemaOperations.updateSchema("Main.Sales", new UpdateSchema().newName("Q1")))
        .extracting(SchemaInfo::getFullName)
        .isEqualTo("main.q1");
    schemaOperations.deleteSchema("MAIN.Q1", Optional.empty());
    assertThat(schemaOperations.listSchemas("main", Optional.empty())).isEmpty();
  }

  /**
   * A name the schema steps lower-cased alone ends in a final sigma (ς), and a request's full name
   * must reach it as it reaches the same name sent alone.
   */
  @Test
  public void testFullNameFindsAMigratedNameEndingInSigma() throws Exception {
    String id = catalogOperations.createCatalog(new CreateCatalog().name("tmp")).getId();
    try (Session session = testDatabase.sessionFactory().openSession()) {
      Transaction transaction = session.beginTransaction();
      TestDatabase.setColumn(session, CatalogInfoDAO.class, UUID.fromString(id), "name", "ας");
      transaction.commit();
    }
    // The catalog name alone reaches the stored name.
    assertThat(catalogOperations.getCatalog("ΑΣ").getId()).isEqualTo(id);
    schemaOperations.createSchema(new CreateSchema().name("sales").catalogName("ΑΣ"));
    assertThat(schemaOperations.getSchema("ΑΣ.sales").getName()).isEqualTo("sales");
  }

  @Test
  public void testLosingARaceToTheSameNameIsAlreadyExists() throws Exception {
    String catalogId = catalogOperations.createCatalog(new CreateCatalog().name("main")).getId();
    SchemaInfo first =
        schemaOperations.createSchema(new CreateSchema().name("first").catalogName("main"));
    schemaOperations.createSchema(new CreateSchema().name("second").catalogName("main"));
    assertLosesNameRace(
        SchemaInfoDAO.class,
        session ->
            session.persist(
                SchemaInfoDAO.builder()
                    .id(UUID.randomUUID())
                    .name("raced")
                    .catalogId(UUID.fromString(catalogId))
                    .build()),
        () -> schemaOperations.createSchema(new CreateSchema().name("raced").catalogName("main")),
        ErrorCode.SCHEMA_ALREADY_EXISTS);
    assertLosesNameRace(
        SchemaInfoDAO.class,
        session ->
            TestDatabase.setColumn(
                session,
                SchemaInfoDAO.class,
                UUID.fromString(first.getSchemaId()),
                "name",
                "renamed"),
        () -> schemaOperations.updateSchema("main.second", new UpdateSchema().newName("renamed")),
        ErrorCode.SCHEMA_ALREADY_EXISTS);
  }

  @Test
  public void testLosingARenameRaceWithPropertiesIsAlreadyExists() throws Exception {
    catalogOperations.createCatalog(new CreateCatalog().name("main"));
    SchemaInfo first =
        schemaOperations.createSchema(new CreateSchema().name("first").catalogName("main"));
    schemaOperations.createSchema(new CreateSchema().name("second").catalogName("main"));
    assertLosesNameRace(
        SchemaInfoDAO.class,
        session ->
            TestDatabase.setColumn(
                session,
                SchemaInfoDAO.class,
                UUID.fromString(first.getSchemaId()),
                "name",
                "renamed"),
        () ->
            schemaOperations.updateSchema(
                "main.second", new UpdateSchema().newName("renamed").properties(Map.of("k", "v"))),
        ErrorCode.SCHEMA_ALREADY_EXISTS);
  }

  /** Properties the database cannot store are a 400 on create and update, and change nothing. */
  @Test
  public void testUnstorablePropertiesAreRejected() throws Exception {
    catalogOperations.createCatalog(new CreateCatalog().name(TestUtils.CATALOG_NAME));
    for (int i = 0; i < TestUtils.UNSTORABLE_PROPERTIES.size(); i++) {
      TestUtils.UnstorableProperties unstorable = TestUtils.UNSTORABLE_PROPERTIES.get(i);
      // A schema per case, so the create of one case does not meet the schema of another.
      String name = TestUtils.SCHEMA_NAME + "_" + i;
      String create =
          String.format(
              "{\"name\":\"%s\",\"catalog_name\":\"%s\",\"properties\":%s}",
              name, TestUtils.CATALOG_NAME, unstorable.json());
      TestUtils.assertHttpApiException(
          TestUtils.sendRaw(serverConfig, "POST", SCHEMAS_PATH, Optional.of(create)),
          ErrorCode.INVALID_ARGUMENT,
          unstorable.message());

      schemaOperations.createSchema(
          new CreateSchema()
              .name(name)
              .catalogName(TestUtils.CATALOG_NAME)
              .properties(Map.of("a", "b")));
      String fullName = TestUtils.CATALOG_NAME + "." + name;
      TestUtils.assertHttpApiException(
          TestUtils.sendRaw(
              serverConfig,
              "PATCH",
              SCHEMAS_PATH + "/" + fullName,
              Optional.of("{\"properties\":" + unstorable.json() + "}")),
          ErrorCode.INVALID_ARGUMENT,
          unstorable.message());
      assertThat(schemaOperations.getSchema(fullName).getProperties()).isEqualTo(Map.of("a", "b"));
    }
  }
}
