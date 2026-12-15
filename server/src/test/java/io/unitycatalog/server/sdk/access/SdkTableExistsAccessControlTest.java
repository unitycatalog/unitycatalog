package io.unitycatalog.server.sdk.access;

import static io.unitycatalog.server.utils.TestUtils.assertHttpApiException;
import static io.unitycatalog.server.utils.TestUtils.assertPermissionDenied;
import static io.unitycatalog.server.utils.TestUtils.sendRawGet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.client.api.CatalogsApi;
import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.PermissionsChange;
import io.unitycatalog.client.model.Privilege;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.client.model.UpdateCatalog;
import io.unitycatalog.client.model.UpdatePermissions;
import io.unitycatalog.client.model.UpdateSchema;
import io.unitycatalog.client.model.UpdateTable;
import io.unitycatalog.control.model.UserResource;
import io.unitycatalog.server.UnityCatalogServer;
import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter.Mode;
import io.unitycatalog.server.auth.decorator.ResultFilter;
import io.unitycatalog.server.auth.decorator.UnityAccessDecorator;
import io.unitycatalog.server.auth.decorator.UnityAccessEvaluator;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.service.TableService;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.utils.ObjectName;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.lang.reflect.Field;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Verifies table existence checks against persisted grants and authenticated HTTP requests. */
public class SdkTableExistsAccessControlTest extends SdkAccessControlBaseCRUDTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String TABLES_PATH = "/api/2.1/unity-catalog/tables/";

  private ServerConfig regularConfig;
  private TablesApi regularTables;
  private UUID regularUserId;

  @BeforeEach
  void createFixture() throws Exception {
    regularUserId = UUID.fromString(createTestUser(REGULAR_1).getId());
    regularConfig = createTestUserServerConfig(REGULAR_1);
    regularTables = new TablesApi(TestUtils.createApiClient(regularConfig));
    createExternalTable(
        new TablesApi(adminApiClient),
        TestUtils.CATALOG_NAME,
        TestUtils.SCHEMA_NAME,
        TestUtils.TABLE_NAME,
        testDirectoryRoot.resolve("external").toString());
  }

  @ParameterizedTest
  @EnumSource(
      value = SecurableType.class,
      names = {"CATALOG", "SCHEMA", "TABLE"})
  void ownershipHonorsHierarchy(SecurableType ownerType) throws Exception {
    switch (ownerType) {
      case CATALOG ->
          new CatalogsApi(adminApiClient)
              .updateCatalog(TestUtils.CATALOG_NAME, new UpdateCatalog().owner(REGULAR_1));
      case SCHEMA ->
          new SchemasApi(adminApiClient)
              .updateSchema(TestUtils.SCHEMA_FULL_NAME, new UpdateSchema().owner(REGULAR_1));
      case TABLE ->
          new TablesApi(adminApiClient)
              .updateTable(TestUtils.TABLE_FULL_NAME, new UpdateTable().owner(REGULAR_1));
      default -> throw new IllegalArgumentException("Unexpected owner type: " + ownerType);
    }

    if (ownerType != SecurableType.CATALOG) {
      assertDenied();
      if (ownerType == SecurableType.TABLE) {
        grantPermissions(
            REGULAR_1, SecurableType.SCHEMA, TestUtils.SCHEMA_FULL_NAME, Privileges.USE_SCHEMA);
        assertDenied();
        revoke(SecurableType.SCHEMA, TestUtils.SCHEMA_FULL_NAME, Privilege.USE_SCHEMA);
      }
      grantPermissions(
          REGULAR_1, SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privileges.USE_CATALOG);
      if (ownerType == SecurableType.TABLE) {
        assertDenied();
        grantPermissions(
            REGULAR_1, SecurableType.SCHEMA, TestUtils.SCHEMA_FULL_NAME, Privileges.USE_SCHEMA);
      }
    }
    assertExists(regularConfig, TestUtils.TABLE_FULL_NAME, true);
  }

  @Test
  void tableExistsAcceptsAnAuthenticatedSessionCookie() throws Exception {
    var request =
        java.net.http.HttpRequest.newBuilder(
                URI.create(
                    adminConfig.getServerUrl()
                        + TABLES_PATH
                        + TestUtils.TABLE_FULL_NAME
                        + "/exists"))
            .header("Cookie", "UC_TOKEN=" + adminConfig.getAuthToken())
            .GET()
            .build();
    var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(MAPPER.readTree(response.body()).get("table_exists").asBoolean()).isTrue();
  }

  @Test
  void selectRequiresBothUsageGrantsAndModifyDoesNotGrantVisibility() throws Exception {
    grantPermissions(REGULAR_1, SecurableType.TABLE, TestUtils.TABLE_FULL_NAME, Privileges.SELECT);
    assertDenied();
    grantPermissions(
        REGULAR_1, SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privileges.USE_CATALOG);
    assertDenied();
    grantPermissions(
        REGULAR_1, SecurableType.SCHEMA, TestUtils.SCHEMA_FULL_NAME, Privileges.USE_SCHEMA);
    assertExists(regularConfig, TestUtils.TABLE_FULL_NAME, true);
    revoke(SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privilege.USE_CATALOG);
    assertDenied();
    grantPermissions(
        REGULAR_1, SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privileges.USE_CATALOG);
    revoke(SecurableType.TABLE, TestUtils.TABLE_FULL_NAME, Privilege.SELECT);
    assertDenied();
    grantPermissions(REGULAR_1, SecurableType.TABLE, TestUtils.TABLE_FULL_NAME, Privileges.MODIFY);
    assertDenied();
  }

  @Test
  void catalogBrowseDiscoversTablesAndErrorsKeepTheirStatuses() throws Exception {
    assertExists(adminConfig, TestUtils.TABLE_FULL_NAME, true);
    assertDenied();
    for (String fullName :
        List.of(
            "missing_catalog.missing_schema.missing_table",
            TestUtils.CATALOG_NAME + ".missing_schema.missing_table",
            TestUtils.SCHEMA_FULL_NAME + ".missing_table")) {
      assertExists(regularConfig, fullName, false);
    }
    assertHttpApiException(
        sendRawGet(regularConfig, TABLES_PATH + "catalog..table/exists"),
        ErrorCode.INVALID_ARGUMENT);
    assertHttpApiException(
        sendRawGet(
            new ServerConfig(serverConfig.getServerUrl(), ""),
            TABLES_PATH + TestUtils.TABLE_FULL_NAME + "/exists"),
        ErrorCode.UNAUTHENTICATED);

    grantPermissions(REGULAR_1, SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privileges.BROWSE);
    assertExists(regularConfig, TestUtils.TABLE_FULL_NAME, true);
    revoke(SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privilege.BROWSE);
    assertDenied();
  }

  @ParameterizedTest
  @EnumSource(
      value = Privileges.class,
      names = {"READ_METADATA", "MANAGE"})
  void catalogMetadataPrivilegesDoNotRequireUsageGrants(Privileges privilege) throws Exception {
    assertDenied();
    grantPermissions(REGULAR_1, SecurableType.CATALOG, TestUtils.CATALOG_NAME, privilege);
    assertExists(regularConfig, TestUtils.TABLE_FULL_NAME, true);
    revoke(
        SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privilege.fromValue(privilege.getValue()));
    assertDenied();
  }

  @Test
  void schemaBrowseDoesNotAuthorizeTableExistence() throws Exception {
    UUID schemaId =
        UUID.fromString(
            new SchemasApi(adminApiClient)
                .getSchema(TestUtils.SCHEMA_FULL_NAME, false)
                .getSchemaId());
    UnityCatalogAuthorizer authorizer = getAuthorizer();
    // Model a stored grant that the strict grant API would reject.
    authorizer.grantAuthorization(regularUserId, schemaId, Privileges.BROWSE);
    try {
      assertDenied();
      grantPermissions(REGULAR_1, SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privileges.BROWSE);
      assertExists(regularConfig, TestUtils.TABLE_FULL_NAME, true);
    } finally {
      authorizer.revokeAuthorization(regularUserId, schemaId, Privileges.BROWSE);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"absent", "readable", "hidden", "hidden-after-allow"})
  void deletionDuringAuthorizationRechecksTheCurrentTable(String replacement) throws Exception {
    boolean hiddenAfterAllow = replacement.equals("hidden-after-allow");
    boolean hidden = hiddenAfterAllow || replacement.equals("hidden");
    grantPermissions(
        REGULAR_1, SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privileges.USE_CATALOG);
    grantPermissions(
        REGULAR_1, SecurableType.SCHEMA, TestUtils.SCHEMA_FULL_NAME, Privileges.USE_SCHEMA);
    grantPermissions(REGULAR_1, SecurableType.TABLE, TestUtils.TABLE_FULL_NAME, Privileges.SELECT);
    UnityCatalogAuthorizer real = getAuthorizer();
    UnityCatalogAuthorizer racing = mock(UnityCatalogAuthorizer.class, delegatesTo(real));
    AtomicBoolean deleted = new AtomicBoolean();
    doAnswer(
            invocation -> {
              if (deleted.compareAndSet(false, true)) {
                if (hiddenAfterAllow) {
                  assertThat(delegatesTo(real).answer(invocation)).isEqualTo(true);
                }
                new TablesApi(adminApiClient).deleteTable(TestUtils.TABLE_FULL_NAME);
                if (!replacement.equals("absent")) {
                  createExternalTable(
                      new TablesApi(adminApiClient),
                      TestUtils.CATALOG_NAME,
                      TestUtils.SCHEMA_NAME,
                      TestUtils.TABLE_NAME,
                      testDirectoryRoot.resolve("replacement").toString());
                  if (replacement.equals("readable")) {
                    grantPermissions(
                        REGULAR_1,
                        SecurableType.TABLE,
                        TestUtils.TABLE_FULL_NAME,
                        Privileges.SELECT);
                  }
                }
                if (hiddenAfterAllow) {
                  return true;
                }
              }
              return delegatesTo(real).answer(invocation);
            })
        .when(racing)
        .authorizeAny(
            eq(regularUserId),
            eq(io.unitycatalog.server.model.SecurableType.TABLE),
            any(UUID.class),
            any(Privileges[].class));
    ServerProperties properties = new ServerProperties(serverProperties);
    Repositories repositories =
        new Repositories(
            hibernateConfigurator.getSessionFactory(),
            properties,
            mock(CloudCredentialVendor.class));
    ResultFilter filter =
        new ResultFilter(
            new UnityAccessEvaluator(racing, true),
            regularUserId,
            AuthorizeExpressions.CHECK_TABLE_EXISTS,
            "",
            Map.of(
                io.unitycatalog.server.model.SecurableType.METASTORE,
                repositories.getMetastoreRepository().getMetastoreId()),
            Map.of(),
            repositories.getKeyMapper(),
            Mode.DEFERRED_SINGLE);
    ServiceRequestContext context =
        ServiceRequestContext.of(
            HttpRequest.of(HttpMethod.GET, TABLES_PATH + TestUtils.TABLE_FULL_NAME + "/exists"));
    context.setAttr(UnityAccessDecorator.RESULT_FILTER_ATTR, filter);
    TableService service = new TableService(racing, repositories, properties);
    try (SafeCloseable ignored = context.push()) {
      if (hidden) {
        assertThatThrownBy(() -> service.tableExists(ObjectName.of(TestUtils.TABLE_FULL_NAME)))
            .isInstanceOfSatisfying(
                BaseException.class,
                error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED));
      } else {
        var response =
            service.tableExists(ObjectName.of(TestUtils.TABLE_FULL_NAME)).aggregate().join();
        assertThat(MAPPER.readTree(response.contentUtf8()).get("table_exists").asBoolean())
            .isEqualTo(replacement.equals("readable"));
      }
    }
    assertThat(deleted).isTrue();
    assertThat(filter.wasCalled()).isEqualTo(!hidden);
    if (hidden) {
      assertDenied();
    } else {
      assertExists(regularConfig, TestUtils.TABLE_FULL_NAME, replacement.equals("readable"));
    }
  }

  @Test
  void metastoreOwnerDoesNotNeedCatalogOwnership() throws Exception {
    createTestUser(REGULAR_2);
    new CatalogsApi(adminApiClient)
        .updateCatalog(TestUtils.CATALOG_NAME, new UpdateCatalog().owner(REGULAR_2));
    assertExists(adminConfig, TestUtils.TABLE_FULL_NAME, true);
    assertDenied();
  }

  private UnityCatalogAuthorizer getAuthorizer() throws Exception {
    Field field = UnityCatalogServer.class.getDeclaredField("authorizer");
    field.setAccessible(true);
    return (UnityCatalogAuthorizer) field.get(unityCatalogServer);
  }

  @Test
  void authenticationDenialsPrecedeExistenceLookup() throws Exception {
    ServerConfig wrongIssuer =
        new ServerConfig(
            serverConfig.getServerUrl(),
            JWT.create().withIssuer("external").withSubject(REGULAR_1).sign(Algorithm.none()));
    UserResource user = usersApi.getUser(regularUserId.toString());
    usersApi.updateUser(user.getId(), user.active(false));
    try {
      for (String name : List.of(TestUtils.TABLE_FULL_NAME, "missing.schema.table")) {
        assertHttpApiException(
            sendRawGet(wrongIssuer, TABLES_PATH + name + "/exists"), ErrorCode.PERMISSION_DENIED);
        assertHttpApiException(
            sendRawGet(regularConfig, TABLES_PATH + name + "/exists"), ErrorCode.PERMISSION_DENIED);
        assertHttpApiException(
            sendRawGet(
                new ServerConfig(serverConfig.getServerUrl(), ""), TABLES_PATH + name + "/exists"),
            ErrorCode.UNAUTHENTICATED);
      }
    } finally {
      usersApi.updateUser(user.getId(), user.active(true));
    }
  }

  private void assertDenied() throws Exception {
    assertPermissionDenied(() -> regularTables.tableExists(TestUtils.TABLE_FULL_NAME));
    assertHttpApiException(
        sendRawGet(
            regularConfig, TABLES_PATH + TestUtils.TABLE_FULL_NAME + "/exists?include_browse=true"),
        ErrorCode.PERMISSION_DENIED);
  }

  private void assertExists(ServerConfig config, String fullName, boolean expected)
      throws Exception {
    assertThat(
            new TablesApi(TestUtils.createApiClient(config)).tableExists(fullName).getTableExists())
        .isEqualTo(expected);
    HttpResponse<String> response = sendRawGet(config, TABLES_PATH + fullName + "/exists");
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(MAPPER.readTree(response.body()))
        .isEqualTo(MAPPER.createObjectNode().put("table_exists", expected));
  }

  private void revoke(SecurableType type, String fullName, Privilege privilege) throws Exception {
    grantsApi.update(
        type,
        fullName,
        new UpdatePermissions()
            .changes(
                List.of(
                    new PermissionsChange()
                        .principal(REGULAR_1)
                        .add(List.of())
                        .remove(List.of(privilege)))));
  }
}
