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
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Map;
import java.util.Optional;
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

  /**
   * A comment the schema's comment column cannot store is a 400 on create and update, and changes
   * nothing. The length counts UTF-16 code units, and each of these emoji is two.
   */
  @Test
  public void testUnstorableCommentsAreRejected() throws Exception {
    catalogOperations.createCatalog(new CreateCatalog().name(TestUtils.CATALOG_NAME));
    String longestEmojiComment = Character.toString(0x1F600).repeat(32768);
    CreateSchema create =
        new CreateSchema().name(TestUtils.SCHEMA_NAME).catalogName(TestUtils.CATALOG_NAME);
    String tooLong = "Schema comment cannot be longer than 65536 UTF-16 code units";
    Map<String, String> messagesByComment =
        Map.of(
            "a\0b",
            "Schema comment cannot contain the NUL character (\\u0000)",
            "x".repeat(65537),
            tooLong,
            longestEmojiComment + "x",
            tooLong);

    for (Map.Entry<String, String> unstorable : messagesByComment.entrySet()) {
      TestUtils.assertApiException(
          () -> schemaOperations.createSchema(create.comment(unstorable.getKey())),
          ErrorCode.INVALID_ARGUMENT,
          unstorable.getValue());
    }
    assertThat(schemaOperations.listSchemas(TestUtils.CATALOG_NAME, Optional.empty())).isEmpty();

    // A comment of exactly the limit is stored whole.
    schemaOperations.createSchema(create.comment(longestEmojiComment).properties(Map.of("a", "b")));
    SchemaInfo before = schemaOperations.getSchema(TestUtils.SCHEMA_FULL_NAME);
    assertThat(before.getComment()).isEqualTo(longestEmojiComment);

    for (Map.Entry<String, String> unstorable : messagesByComment.entrySet()) {
      TestUtils.assertApiException(
          () ->
              schemaOperations.updateSchema(
                  TestUtils.SCHEMA_FULL_NAME,
                  new UpdateSchema()
                      .newName(TestUtils.SCHEMA_NEW_NAME)
                      .comment(unstorable.getKey())
                      .properties(Map.of("a", "changed"))),
          ErrorCode.INVALID_ARGUMENT,
          unstorable.getValue());
      assertThat(schemaOperations.getSchema(TestUtils.SCHEMA_FULL_NAME)).isEqualTo(before);
    }
  }
}
