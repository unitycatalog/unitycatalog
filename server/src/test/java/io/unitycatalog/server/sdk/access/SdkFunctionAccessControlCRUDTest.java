package io.unitycatalog.server.sdk.access;

import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static io.unitycatalog.server.utils.TestUtils.assertPermissionDenied;
import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.api.FunctionsApi;
import io.unitycatalog.client.api.MetastoresApi;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateFunction;
import io.unitycatalog.client.model.CreateFunctionRequest;
import io.unitycatalog.client.model.FunctionInfo;
import io.unitycatalog.client.model.FunctionParameterInfo;
import io.unitycatalog.client.model.FunctionParameterInfos;
import io.unitycatalog.client.model.FunctionParameterMode;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.client.model.UpdateFunction;
import io.unitycatalog.server.auth.JCasbinAuthorizer;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.util.List;
import java.util.UUID;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

/**
 * SDK-based access control tests for Function CRUD operations.
 *
 * <p>This test class verifies:
 *
 * <ul>
 *   <li>Function creation requires USE CATALOG and USE SCHEMA permissions
 *   <li>Function listing is filtered based on ownership
 *   <li>Function get requires ownership
 *   <li>Function delete requires ownership
 * </ul>
 */
public class SdkFunctionAccessControlCRUDTest extends SdkAccessControlBaseCRUDTest {

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.POLICY_REFRESH_ENABLED.getKey(), "true");
    serverProperties.setProperty(Property.POLICY_REFRESH_INTERVAL.getKey(), "PT24H");
    serverProperties.setProperty(Property.POLICY_REFRESH_MIN_PROBE_INTERVAL.getKey(), "PT0S");
  }

  private static final FunctionParameterInfos TEST_PARAMS =
      new FunctionParameterInfos()
          .parameters(
              List.of(
                  new FunctionParameterInfo()
                      .name("param1")
                      .typeName(ColumnTypeName.INT)
                      .typeText("INT")
                      .typeJson("{\"type\": \"integer\"}")
                      .position(0)
                      .parameterMode(FunctionParameterMode.IN)));

  @Test
  @SneakyThrows
  public void testFunctionAccess() {
    createCommonTestUsers();
    setupCommonCatalogAndSchema();

    ServerConfig principal1Config = createTestUserServerConfig(PRINCIPAL_1);
    ServerConfig principal2Config = createTestUserServerConfig(PRINCIPAL_2);

    FunctionsApi principal1FunctionsApi =
        new FunctionsApi(TestUtils.createApiClient(principal1Config));
    FunctionsApi principal2FunctionsApi =
        new FunctionsApi(TestUtils.createApiClient(principal2Config));

    // create function -> principal-1 owns the schema -> allow
    CreateFunctionRequest createFunction1 = newCreateFunctionRequest("fun_pr1");
    FunctionInfo function1Info = principal1FunctionsApi.createFunction(createFunction1);
    assertThat(function1Info).isNotNull();
    assertThat(function1Info.getName()).isEqualTo("fun_pr1");

    // create function -> no privileges -> deny
    CreateFunctionRequest createFunction2 = newCreateFunctionRequest("fun_pr2");
    assertPermissionDenied(() -> principal2FunctionsApi.createFunction(createFunction2));

    // create function without function_info -> rejected before the catalog and schema are looked up
    assertApiException(
        () -> principal1FunctionsApi.createFunction(new CreateFunctionRequest()),
        ErrorCode.INVALID_ARGUMENT,
        "function_info is required.");

    // list functions -> no privileges -> allow - filtered list
    List<FunctionInfo> principal2Functions =
        listAllFunctions(principal2FunctionsApi, "cat_pr1", "sch_pr1");
    assertThat(principal2Functions).isEmpty();

    // list functions -> owner -> allow - filtered
    List<FunctionInfo> principal1Functions =
        listAllFunctions(principal1FunctionsApi, "cat_pr1", "sch_pr1");
    assertThat(principal1Functions).hasSize(1);
    assertThat(principal1Functions.get(0).getName()).isEqualTo("fun_pr1");

    // get function -> no privileges -> denied
    assertPermissionDenied(
        () ->
            principal2FunctionsApi.getFunction(
                "cat_pr1.sch_pr1.fun_pr1", /* includeBrowse= */ false));

    // get function -> owner -> allow
    FunctionInfo functionInfo =
        principal1FunctionsApi.getFunction("cat_pr1.sch_pr1.fun_pr1", /* includeBrowse= */ false);
    assertThat(functionInfo).isNotNull();
    assertThat(functionInfo.getName()).isEqualTo("fun_pr1");

    // delete function -> no privileges -> denied
    assertPermissionDenied(() -> principal2FunctionsApi.deleteFunction("cat_pr1.sch_pr1.fun_pr1"));

    // delete function -> owner -> allow
    principal1FunctionsApi.deleteFunction("cat_pr1.sch_pr1.fun_pr1");

    List<FunctionInfo> functionsAfterDelete =
        listAllFunctions(principal1FunctionsApi, "cat_pr1", "sch_pr1");
    assertThat(functionsAfterDelete).isEmpty();

    // USE CATALOG + USE SCHEMA but no CREATE FUNCTION cannot create a function; granting CREATE
    // FUNCTION unblocks it (creation requires CREATE_FUNCTION, not merely USE SCHEMA).
    grantPermissions(PRINCIPAL_2, SecurableType.CATALOG, "cat_pr1", Privileges.USE_CATALOG);
    grantPermissions(PRINCIPAL_2, SecurableType.SCHEMA, "cat_pr1.sch_pr1", Privileges.USE_SCHEMA);
    CreateFunctionRequest createFunctionCf = newCreateFunctionRequest("fun_cf");
    assertPermissionDenied(() -> principal2FunctionsApi.createFunction(createFunctionCf));
    grantPermissions(
        PRINCIPAL_2, SecurableType.SCHEMA, "cat_pr1.sch_pr1", Privileges.CREATE_FUNCTION);
    FunctionInfo createdCf = principal2FunctionsApi.createFunction(createFunctionCf);
    assertThat(createdCf.getName()).isEqualTo("fun_cf");

    // principal-1 owns the catalog/schema but not the function; a catalog/schema owner governs
    // children, so it can still delete it.
    principal1FunctionsApi.deleteFunction("cat_pr1.sch_pr1.fun_cf");
  }

  @Test
  @SneakyThrows
  public void ownershipTransferRefreshesNewAdminPrivileges() {
    String managerId = createTestUser(PRINCIPAL_1).getId();
    String recipientId = createTestUser(PRINCIPAL_2).getId();
    setupCommonCatalogAndSchema();
    String fullName = "cat_pr1.sch_pr1.transfer";
    FunctionsApi functions =
        new FunctionsApi(TestUtils.createApiClient(createTestUserServerConfig(PRINCIPAL_1)));
    FunctionInfo function = functions.createFunction(newCreateFunctionRequest("transfer"));
    UpdateFunction update = new UpdateFunction().owner(PRINCIPAL_2);
    assertPermissionDenied(() -> functions.updateFunction(fullName, update));

    UUID metastoreId =
        UUID.fromString(new MetastoresApi(adminApiClient).summary().getMetastoreId());
    try (JCasbinAuthorizer other =
        new JCasbinAuthorizer(hibernateConfigurator, new ServerProperties(serverProperties))) {
      other.grantAuthorization(UUID.fromString(managerId), metastoreId, Privileges.OWNER);
      assertThat(functions.updateFunction(fullName, update).getOwner()).isEqualTo(PRINCIPAL_2);
    }
    assertThat(new FunctionsApi(adminApiClient).getFunction(fullName, false).getOwner())
        .isEqualTo(PRINCIPAL_2);
    assertOwnerGrants(function.getFunctionId(), recipientId);
  }

  private static CreateFunctionRequest newCreateFunctionRequest(String name) {
    return new CreateFunctionRequest()
        .functionInfo(
            new CreateFunction()
                .name(name)
                .catalogName("cat_pr1")
                .schemaName("sch_pr1")
                .parameterStyle(CreateFunction.ParameterStyleEnum.S)
                .isDeterministic(true)
                .isNullCall(false)
                .securityType(CreateFunction.SecurityTypeEnum.DEFINER)
                .specificName(name)
                .dataType(ColumnTypeName.INT)
                .fullDataType("INT")
                .inputParams(TEST_PARAMS)
                .externalLanguage("python")
                .routineBody(CreateFunction.RoutineBodyEnum.EXTERNAL)
                .routineDefinition("return x"));
  }
}
