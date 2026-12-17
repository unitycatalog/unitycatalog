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
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

public class SdkSchemaCRUDTest extends BaseSchemaCRUDTest {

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
}
