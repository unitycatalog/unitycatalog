package io.unitycatalog.server.base.schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.SchemaInfo;
import io.unitycatalog.client.model.UpdateCatalog;
import io.unitycatalog.client.model.UpdateSchema;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

public abstract class BaseSchemaCRUDTest extends BaseSchemaCRUDTestEnv {

  @Test
  public void testSchemaCRUDL() throws ApiException {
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
