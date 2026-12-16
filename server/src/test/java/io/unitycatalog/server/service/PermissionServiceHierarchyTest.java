package io.unitycatalog.server.service;

import static io.unitycatalog.server.model.SecurableType.CATALOG;
import static io.unitycatalog.server.model.SecurableType.CREDENTIAL;
import static io.unitycatalog.server.model.SecurableType.DOMAIN;
import static io.unitycatalog.server.model.SecurableType.EXTERNAL_LOCATION;
import static io.unitycatalog.server.model.SecurableType.FUNCTION;
import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.model.SecurableType.REGISTERED_MODEL;
import static io.unitycatalog.server.model.SecurableType.SCHEMA;
import static io.unitycatalog.server.model.SecurableType.TABLE;
import static io.unitycatalog.server.model.SecurableType.VOLUME;
import static io.unitycatalog.server.persist.model.Privileges.MODIFY;
import static io.unitycatalog.server.persist.model.Privileges.OWNER;
import static io.unitycatalog.server.persist.model.Privileges.SELECT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.server.Server;
import io.unitycatalog.control.model.User;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CatalogInfo;
import io.unitycatalog.server.model.CredentialInfo;
import io.unitycatalog.server.model.ExternalLocationInfo;
import io.unitycatalog.server.model.FunctionInfo;
import io.unitycatalog.server.model.PermissionsList;
import io.unitycatalog.server.model.Privilege;
import io.unitycatalog.server.model.PrivilegeAssignment;
import io.unitycatalog.server.model.RegisteredModelInfo;
import io.unitycatalog.server.model.SchemaInfo;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.VolumeInfo;
import io.unitycatalog.server.persist.CatalogRepository;
import io.unitycatalog.server.persist.CredentialRepository;
import io.unitycatalog.server.persist.DomainRepository;
import io.unitycatalog.server.persist.ExternalLocationRepository;
import io.unitycatalog.server.persist.FunctionRepository;
import io.unitycatalog.server.persist.MetastoreRepository;
import io.unitycatalog.server.persist.ModelRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.SchemaRepository;
import io.unitycatalog.server.persist.TableRepository;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.VolumeRepository;
import io.unitycatalog.server.utils.JsonUtils;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class PermissionServiceHierarchyTest {
  private static final String ALICE = "alice@example.com";
  private static final String BOB = "bob@example.com";
  private static final String DAVE = "dave@example.com";
  private static final String UNKNOWN = "carol@example.com";
  private static final PrivilegeAssignment ALICE_SELECT =
      new PrivilegeAssignment().principal(ALICE).privileges(List.of(Privilege.SELECT));
  private static final PrivilegeAssignment BOB_MODIFY =
      new PrivilegeAssignment().principal(BOB).privileges(List.of(Privilege.MODIFY));
  private static final Map<String, PrivilegeAssignment> ASSIGNMENTS_BY_EMAIL =
      Map.of(ALICE, ALICE_SELECT, BOB, BOB_MODIFY);

  private final UnityCatalogAuthorizer authorizer = mock();
  private final UserRepository users = mock();
  private final UUID principalId = UUID.randomUUID();
  private final UUID otherPrincipalId = UUID.randomUUID();
  private final UUID daveId = UUID.randomUUID();
  private final Map<SecurableType, UUID> resources =
      Arrays.stream(SecurableType.values())
          .collect(Collectors.toMap(type -> type, type -> UUID.randomUUID()));
  private final Map<SecurableType, String> names =
      Map.of(
          METASTORE, "metastore",
          CATALOG, "analytics",
          SCHEMA, "analytics.reports",
          TABLE, "analytics.reports.orders",
          FUNCTION, "analytics.reports.total",
          VOLUME, "analytics.reports.files",
          REGISTERED_MODEL, "analytics.reports.forecast",
          EXTERNAL_LOCATION, "landing",
          CREDENTIAL, "landing_role",
          DOMAIN, "finance");
  private PermissionService service;

  @BeforeEach
  public void setUp() {
    Repositories repositories = mock();
    MetastoreRepository metastores = mock();
    CatalogRepository catalogs = mock();
    SchemaRepository schemas = mock();
    TableRepository tables = mock();
    FunctionRepository functions = mock();
    VolumeRepository volumes = mock();
    ModelRepository models = mock();
    ExternalLocationRepository externalLocations = mock();
    CredentialRepository credentials = mock();
    DomainRepository domains = mock();
    when(repositories.getUserRepository()).thenReturn(users);
    when(repositories.getMetastoreRepository()).thenReturn(metastores);
    when(repositories.getCatalogRepository()).thenReturn(catalogs);
    when(repositories.getSchemaRepository()).thenReturn(schemas);
    when(repositories.getTableRepository()).thenReturn(tables);
    when(repositories.getFunctionRepository()).thenReturn(functions);
    when(repositories.getVolumeRepository()).thenReturn(volumes);
    when(repositories.getModelRepository()).thenReturn(models);
    when(repositories.getExternalLocationRepository()).thenReturn(externalLocations);
    when(repositories.getCredentialRepository()).thenReturn(credentials);
    when(repositories.getDomainRepository()).thenReturn(domains);
    when(domains.readableUuid(names.get(DOMAIN))).thenReturn(Optional.of(resources.get(DOMAIN)));
    when(users.findPrincipalId()).thenReturn(principalId);
    when(users.getUser(principalId.toString())).thenReturn(new User().email(ALICE));
    when(users.getUser(otherPrincipalId.toString())).thenReturn(new User().email(BOB));
    when(users.getUserByEmail(ALICE)).thenReturn(new User().id(principalId.toString()));
    when(users.getUserByEmail(BOB)).thenReturn(new User().id(otherPrincipalId.toString()));
    when(users.getUserByEmail(DAVE)).thenReturn(new User().id(daveId.toString()));
    when(users.getUserByEmail(UNKNOWN))
        .thenThrow(new BaseException(ErrorCode.NOT_FOUND, "User not found: " + UNKNOWN));
    when(metastores.getMetastoreId()).thenReturn(resources.get(METASTORE));
    when(catalogs.getCatalog(names.get(CATALOG))).thenReturn(new CatalogInfo().id(id(CATALOG)));
    when(schemas.getSchema(names.get(SCHEMA))).thenReturn(new SchemaInfo().schemaId(id(SCHEMA)));
    when(tables.getTable(names.get(TABLE))).thenReturn(new TableInfo().tableId(id(TABLE)));
    when(functions.getFunction(names.get(FUNCTION)))
        .thenReturn(new FunctionInfo().functionId(id(FUNCTION)));
    when(volumes.getVolume(names.get(VOLUME))).thenReturn(new VolumeInfo().volumeId(id(VOLUME)));
    when(models.getRegisteredModel(names.get(REGISTERED_MODEL)))
        .thenReturn(new RegisteredModelInfo().id(id(REGISTERED_MODEL)));
    when(externalLocations.getExternalLocation(names.get(EXTERNAL_LOCATION)))
        .thenReturn(new ExternalLocationInfo().id(id(EXTERNAL_LOCATION)));
    when(credentials.getCredential(names.get(CREDENTIAL)))
        .thenReturn(new CredentialInfo().id(id(CREDENTIAL)));
    when(authorizer.getHierarchyParent(resources.get(TABLE))).thenReturn(resources.get(SCHEMA));
    when(authorizer.getHierarchyParent(resources.get(SCHEMA))).thenReturn(resources.get(CATALOG));
    service = new PermissionService(authorizer, repositories, mock(ServerProperties.class));
  }

  @ParameterizedTest
  @CsvSource({
    "TABLE, SCHEMA, true",
    "TABLE, SCHEMA, false",
    "TABLE, CATALOG, true",
    "TABLE, CATALOG, false",
    "SCHEMA, CATALOG, true",
    "SCHEMA, CATALOG, false",
    "CATALOG, CATALOG, true",
    "CATALOG, CATALOG, false"
  })
  public void ownershipChecksUseAncestorTypes(
      SecurableType resourceType, SecurableType ownerType, boolean allowed) throws Exception {
    UUID resourceId = resources.get(resourceType);
    when(authorizer.authorize(principalId, ownerType, resources.get(ownerType), OWNER))
        .thenReturn(allowed);
    when(authorizer.listAuthorizations(resourceId))
        .thenReturn(Map.of(principalId, List.of(SELECT), otherPrincipalId, List.of(SELECT)));
    when(authorizer.listAuthorizations(principalId, resourceId)).thenReturn(List.of(SELECT));

    HttpResponse response =
        switch (resourceType) {
          case TABLE -> service.getTableAuthorization(names.get(TABLE), Optional.empty());
          case SCHEMA -> service.getSchemaAuthorization(names.get(SCHEMA), Optional.empty());
          case CATALOG -> service.getCatalogAuthorization(names.get(CATALOG), Optional.empty());
          default ->
              throw new IllegalArgumentException("Unexpected test resource: " + resourceType);
        };
    PermissionsList permissions =
        JsonUtils.getInstance()
            .readValue(response.aggregate().join().contentUtf8(), PermissionsList.class);

    assertThat(permissions.getPrivilegeAssignments())
        .extracting(PrivilegeAssignment::getPrincipal)
        .containsExactlyInAnyOrderElementsOf(allowed ? List.of(ALICE, BOB) : List.of(ALICE));
    verify(authorizer).authorize(principalId, ownerType, resources.get(ownerType), OWNER);
  }

  @Test
  public void principalParameterFiltersEverySecurableType() throws Exception {
    Arrays.stream(SecurableType.values())
        .forEach(type -> stubGrantsAndCallerVisibility(type, /* canReadAllGrants= */ true));

    Server server =
        Server.builder()
            .http(0)
            .annotatedService()
            .pathPrefix("/permissions")
            .exceptionHandlers(service.exceptionHandler())
            .build(service)
            .build();
    server.start().join();
    try {
      WebClient client = WebClient.of("http://127.0.0.1:" + server.activeLocalPort());
      for (SecurableType type : SecurableType.values()) {
        String path = "/permissions/" + type.getValue() + "/" + names.get(type);
        assertThat(getPermissions(client, path + "?principal=" + BOB))
            .as(path)
            .containsExactly(BOB_MODIFY);
        assertThat(getPermissions(client, path + "?principal=" + DAVE)).as(path).isEmpty();
        assertThat(client.get(path + "?principal=").aggregate().join().status())
            .as(path)
            .isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(client.get(path + "?principal=" + UNKNOWN).aggregate().join().status())
            .as(path)
            .isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(getPermissions(client, path))
            .as(path)
            .containsExactlyInAnyOrder(ALICE_SELECT, BOB_MODIFY);
      }
    } finally {
      server.stop().join();
    }
  }

  /**
   * The caller is alice. A principal that names no user is NOT_FOUND before visibility is checked,
   * and a caller without read-all access may name only themselves.
   */
  @ParameterizedTest
  @CsvSource({
    "true, alice@example.com, alice@example.com,",
    "true, bob@example.com, bob@example.com,",
    "true, dave@example.com, '',",
    "true, carol@example.com, , NOT_FOUND",
    "true, '', , NOT_FOUND",
    "false, alice@example.com, alice@example.com,",
    "false, bob@example.com, , PERMISSION_DENIED",
    "false, dave@example.com, , PERMISSION_DENIED",
    "false, carol@example.com, , NOT_FOUND",
    "false, '', , NOT_FOUND"
  })
  public void principalParameterOnlyNarrowsTheGrantsTheCallerCanSee(
      boolean canReadAllGrants, String principal, String expectedEmails, ErrorCode expectedError)
      throws Exception {
    stubGrantsAndCallerVisibility(CATALOG, canReadAllGrants);
    if (expectedError != null) {
      assertThatThrownBy(
              () -> service.getCatalogAuthorization(names.get(CATALOG), Optional.of(principal)))
          .isInstanceOfSatisfying(
              BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(expectedError));
      verify(authorizer, never()).listAuthorizations(any());
      verify(authorizer, never()).listAuthorizations(any(), any());
      return;
    }
    List<String> expected =
        Arrays.stream(expectedEmails.split(" ")).filter(e -> !e.isEmpty()).toList();

    HttpResponse response =
        service.getCatalogAuthorization(names.get(CATALOG), Optional.of(principal));
    PermissionsList permissions =
        JsonUtils.getInstance()
            .readValue(response.aggregate().join().contentUtf8(), PermissionsList.class);

    assertThat(permissions.getPrivilegeAssignments())
        .containsExactlyInAnyOrderElementsOf(
            expected.stream().map(ASSIGNMENTS_BY_EMAIL::get).toList());
    Map.of(ALICE, principalId, BOB, otherPrincipalId).entrySet().stream()
        .filter(user -> !expected.contains(user.getKey()))
        .forEach(user -> verify(users, never()).getUser(user.getValue().toString()));
  }

  private void stubGrantsAndCallerVisibility(SecurableType type, boolean canReadAllGrants) {
    UUID resourceId = resources.get(type);
    when(authorizer.authorize(principalId, METASTORE, resources.get(METASTORE), OWNER))
        .thenReturn(canReadAllGrants);
    when(authorizer.listAuthorizations(resourceId))
        .thenReturn(Map.of(principalId, List.of(SELECT), otherPrincipalId, List.of(MODIFY)));
    when(authorizer.listAuthorizations(principalId, resourceId)).thenReturn(List.of(SELECT));
  }

  private static List<PrivilegeAssignment> getPermissions(WebClient client, String path)
      throws Exception {
    AggregatedHttpResponse response = client.get(path).aggregate().join();
    assertThat(response.status()).isEqualTo(HttpStatus.OK);
    return JsonUtils.getInstance()
        .readValue(response.contentUtf8(), PermissionsList.class)
        .getPrivilegeAssignments();
  }

  private String id(SecurableType type) {
    return resources.get(type).toString();
  }
}
