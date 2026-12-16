package io.unitycatalog.server.service;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_FULL_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.api.CatalogsApi;
import io.unitycatalog.client.api.FunctionsApi;
import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateFunction;
import io.unitycatalog.client.model.CreateFunctionRequest;
import io.unitycatalog.client.model.FunctionParameterInfos;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.client.model.UpdateCatalog;
import io.unitycatalog.client.model.UpdateFunction;
import io.unitycatalog.client.model.UpdateSchema;
import io.unitycatalog.client.model.UpdateTable;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.function.SdkFunctionOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.nio.file.Files;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class TagAuthorizationTest extends SdkAccessControlBaseCRUDTest {
  private static final String API = "/api/2.1/unity-catalog";
  private static final String MEMBER = "tag-writer@localhost";

  private int request(ServerConfig config, String method, String path, String body)
      throws Exception {
    return TestUtils.sendRaw(config, method, API + path, Optional.ofNullable(body)).statusCode();
  }

  @Test
  void applyTagOrOwnershipAllowsWritesAndOthersAreDenied() throws Exception {
    createTestUser(MEMBER, "Tag writer");
    ServerConfig member = createTestUserServerConfig(MEMBER);
    createExternalTable(
        new TablesApi(adminApiClient),
        CATALOG_NAME,
        SCHEMA_NAME,
        "tag_table",
        Files.createTempDirectory(testDirectoryRoot, "tag_table").toString());
    createFunction();
    List<SecurableType> types =
        List.of(
            SecurableType.TABLE,
            SecurableType.FUNCTION,
            SecurableType.SCHEMA,
            SecurableType.CATALOG);
    List<String> names =
        List.of(
            SCHEMA_FULL_NAME + ".tag_table",
            SCHEMA_FULL_NAME + ".tag_function",
            SCHEMA_FULL_NAME,
            CATALOG_NAME);
    List<String> routes = List.of("tables", "functions", "schemas", "catalogs");
    for (int i = 0; i < types.size(); i++) {
      String path = "/" + routes.get(i) + "/" + names.get(i) + "/tags/finance";
      assertThat(request(member, "PUT", path, "{}")).as(types.get(i).toString()).isEqualTo(403);
      assertThat(request(member, "DELETE", path, null)).as(types.get(i).toString()).isEqualTo(403);
      grantPermissions(MEMBER, types.get(i), names.get(i), Privileges.APPLY_TAG);
      assertThat(request(member, "PUT", path, "{}")).as(types.get(i).toString()).isEqualTo(200);
      assertThat(request(member, "DELETE", path, null)).as(types.get(i).toString()).isEqualTo(200);
    }
    grantPermissions(MEMBER, SecurableType.METASTORE, METASTORE_NAME, Privileges.CREATE_CATALOG);
    new SdkCatalogOperations(TestUtils.createApiClient(member))
        .createCatalog(new CreateCatalog().name("owned"));
    assertThat(request(member, "PUT", "/catalogs/owned/tags/finance", "{}")).isEqualTo(200);
    assertThat(request(member, "DELETE", "/catalogs/owned/tags/finance", null)).isEqualTo(200);
  }

  @Test
  void objectOwnersMayTagWithoutApplyTag() throws Exception {
    String owner = "tag-owner@localhost";
    createTestUser(owner, "Tag owner");
    ServerConfig ownerConfig = createTestUserServerConfig(owner);
    createExternalTable(
        new TablesApi(adminApiClient),
        CATALOG_NAME,
        SCHEMA_NAME,
        "tag_table",
        Files.createTempDirectory(testDirectoryRoot, "owner_table").toString());
    createFunction();
    String table = SCHEMA_FULL_NAME + ".tag_table";
    String function = SCHEMA_FULL_NAME + ".tag_function";
    new TablesApi(adminApiClient).updateTable(table, new UpdateTable().owner(owner));
    new FunctionsApi(adminApiClient).updateFunction(function, new UpdateFunction().owner(owner));
    new SchemasApi(adminApiClient).updateSchema(SCHEMA_FULL_NAME, new UpdateSchema().owner(owner));
    new CatalogsApi(adminApiClient).updateCatalog(CATALOG_NAME, new UpdateCatalog().owner(owner));
    List<String> paths =
        List.of(
            "/tables/" + table,
            "/functions/" + function,
            "/schemas/" + SCHEMA_FULL_NAME,
            "/catalogs/" + CATALOG_NAME);
    for (String resource : paths) {
      String path = resource + "/tags/finance";
      assertThat(request(ownerConfig, "PUT", path, "{}")).as(resource).isEqualTo(200);
      assertThat(request(ownerConfig, "DELETE", path, null)).as(resource).isEqualTo(200);
    }
  }

  @Test
  void reverseLookupIncludesReadableFunctionsWithoutConversionFailure() throws Exception {
    createTestUser(MEMBER, "Tag reader");
    ServerConfig member = createTestUserServerConfig(MEMBER);
    createFunction();
    String name = SCHEMA_FULL_NAME + ".tag_function";
    assertThat(request(adminConfig, "PUT", "/functions/" + name + "/tags/finance", "{}"))
        .isEqualTo(200);
    grantPermissions(MEMBER, SecurableType.CATALOG, CATALOG_NAME, Privileges.USE_CATALOG);
    grantPermissions(MEMBER, SecurableType.SCHEMA, SCHEMA_FULL_NAME, Privileges.USE_SCHEMA);
    grantPermissions(MEMBER, SecurableType.FUNCTION, name, Privileges.EXECUTE);
    var response =
        TestUtils.sendRaw(member, "GET", API + "/tags?tag_key=finance", Optional.empty());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    assertThat(response.body()).contains(name);
  }

  private void createFunction() throws Exception {
    CreateFunction function =
        new CreateFunction()
            .name("tag_function")
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .parameterStyle(CreateFunction.ParameterStyleEnum.S)
            .isDeterministic(true)
            .dataType(ColumnTypeName.DOUBLE)
            .fullDataType("DOUBLE")
            .isNullCall(false)
            .routineBody(CreateFunction.RoutineBodyEnum.SQL)
            .routineDefinition("1.0")
            .securityType(CreateFunction.SecurityTypeEnum.DEFINER)
            .specificName("tag_function")
            .sqlDataAccess(CreateFunction.SqlDataAccessEnum.CONTAINS_SQL)
            .inputParams(new FunctionParameterInfos().parameters(List.of()));
    new SdkFunctionOperations(adminApiClient)
        .createFunction(new CreateFunctionRequest().functionInfo(function));
  }
}
