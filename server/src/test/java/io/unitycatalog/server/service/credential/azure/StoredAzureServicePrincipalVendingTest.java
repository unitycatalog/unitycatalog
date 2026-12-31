package io.unitycatalog.server.service.credential.azure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.CatalogsApi;
import io.unitycatalog.client.api.CredentialsApi;
import io.unitycatalog.client.api.ExternalLocationsApi;
import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.model.AzureServicePrincipalRequest;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateCredentialRequest;
import io.unitycatalog.client.model.CreateExternalLocation;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.CredentialPurpose;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.GenerateTemporaryPathCredential;
import io.unitycatalog.client.model.PathOperation;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.TemporaryCredentials;
import io.unitycatalog.server.base.BaseCRUDTest;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.secret.CredentialSecretStore;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.service.credential.aws.AwsCredentialVendor;
import io.unitycatalog.server.service.credential.gcp.GcpCredentialVendor;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Vends through the real {@link AzureCredentialVendor} and {@link
 * AzureCredentialGenerator.DatalakeCredentialGenerator} from an {@code azure_service_principal}
 * credential created through the API, using a stub Azure HTTP client in place of Entra and Storage.
 */
public class StoredAzureServicePrincipalVendingTest extends BaseCRUDTest {
  private static final String CREDENTIAL_NAME = "azure_sp_credential";
  private static final String DIRECTORY_ID = "00000000-0000-0000-0000-000000000001";
  private static final String APPLICATION_ID = "00000000-0000-0000-0000-000000000002";
  private static final String CLIENT_SECRET = "test-azure-client-secret";
  private static final String LEGACY_DIRECTORY_ID = "00000000-0000-0000-0000-000000000003";
  private static final String LEGACY_APPLICATION_ID = "00000000-0000-0000-0000-000000000004";
  private static final String LEGACY_CLIENT_SECRET = "legacy-azure-client-secret";
  private static final String STATIC_ACCOUNT = "precedenceacct";
  private static final String STATIC_TENANT_ID = "00000000-0000-0000-0000-000000000091";
  private static final String STATIC_CLIENT_ID = "00000000-0000-0000-0000-000000000092";
  private static final String STATIC_CLIENT_SECRET = "static-adls-client-secret";
  private static final String LOCATION =
      "abfss://uc-container@uctestacct.dfs.core.windows.net/data";
  private static final Instant T0 = Instant.parse("2026-06-01T12:00:00Z");
  private static final String PROVIDER_DETAIL = "Azure provider diagnostic for test";

  private final StubAzureHttpClient stubAzure = new StubAzureHttpClient();
  private TemporaryCredentialsApi temporaryCredentialsApi;

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig serverConfig) {
    return new SdkCatalogOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    setCredentialEncryptionKey();
    serverProperties.setProperty("adls.storageAccountName.0", STATIC_ACCOUNT);
    serverProperties.setProperty("adls.tenantId.0", STATIC_TENANT_ID);
    serverProperties.setProperty("adls.clientId.0", STATIC_CLIENT_ID);
    serverProperties.setProperty("adls.clientSecret.0", STATIC_CLIENT_SECRET);
    serverProperties.setProperty("adls.testMode.0", "false");
  }

  @Override
  protected void setUpCredentialOperations(ServerProperties serverProperties) {
    AzureCredentialVendor azure =
        new AzureCredentialVendor(
            serverProperties,
            CredentialSecretStore.from(serverProperties),
            () -> new AzureCredentialVendor.SharedHttpClient(stubAzure.httpClient(), null),
            Clock.fixed(T0, ZoneOffset.UTC));
    cloudCredentialVendor =
        new CloudCredentialVendor(
            new AwsCredentialVendor(serverProperties),
            azure,
            new GcpCredentialVendor(serverProperties));
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    stubAzure.reset();
    var apiClient = TestUtils.createApiClient(serverConfig);
    temporaryCredentialsApi = new TemporaryCredentialsApi(apiClient);
    try {
      new CredentialsApi(apiClient)
          .createCredential(
              new CreateCredentialRequest()
                  .name(CREDENTIAL_NAME)
                  .purpose(CredentialPurpose.STORAGE)
                  .azureServicePrincipal(
                      new AzureServicePrincipalRequest()
                          .directoryId(DIRECTORY_ID)
                          .applicationId(APPLICATION_ID)
                          .clientSecret(CLIENT_SECRET)));
      new ExternalLocationsApi(apiClient)
          .createExternalLocation(
              new CreateExternalLocation()
                  .name("azure_location")
                  .url(LOCATION)
                  .credentialName(CREDENTIAL_NAME));
    } catch (ApiException e) {
      throw new IllegalStateException(e);
    }
  }

  private TemporaryCredentials vend(String url, PathOperation operation) throws ApiException {
    return temporaryCredentialsApi.generateTemporaryPathCredentials(
        new GenerateTemporaryPathCredential().url(url).operation(operation));
  }

  @Test
  public void testStoredAzureCredentialVending() throws ApiException {
    String path = LOCATION + "/table1";
    TemporaryCredentials read = vend(path, PathOperation.PATH_READ);
    assertThat(read.getAzureUserDelegationSas()).isNotNull();
    assertThat(read.getExpirationTime()).isEqualTo(T0.plusSeconds(50 * 60).toEpochMilli());
    assertThat(StubAzureHttpClient.parseQueryParams(read.getAzureUserDelegationSas().getSasToken()))
        .containsEntry("sp", "rl")
        .containsEntry("sr", "d")
        .containsEntry("spr", "https");

    TemporaryCredentials readWrite = vend(path, PathOperation.PATH_READ_WRITE);
    assertThat(
            StubAzureHttpClient.parseQueryParams(
                readWrite.getAzureUserDelegationSas().getSasToken()))
        .containsEntry("sp", "rcwdlm")
        .containsEntry("sr", "d")
        .containsEntry("spr", "https");

    // Entra received the stored directory_id, application_id, and decrypted client_secret, and
    // the UDK was cached across both requests.
    assertThat(stubAzure.entraTokenPaths)
        .containsExactly("/" + DIRECTORY_ID + "/oauth2/v2.0/token");
    assertThat(stubAzure.entraTokenParams).hasSize(1);
    assertThat(stubAzure.entraTokenParams.get(0))
        .containsEntry("client_id", APPLICATION_ID)
        .containsEntry("client_secret", CLIENT_SECRET);
    assertThat(stubAzure.storageHosts).containsExactly("uctestacct.blob.core.windows.net");

    stubAzure.reset();
    checkStoredCredentialTakesPrecedenceOverStaticAdlsConfigAndFallsBack();
    stubAzure.reset();
    checkCredentialOfAnotherTypeIsNotNamedInTheError();
    checkAbfsSchemeUnderStoredCredentialIsRefusedWithoutFallback();
    checkPathsOutsideTheLocationAreRefused();
  }

  private void checkStoredCredentialTakesPrecedenceOverStaticAdlsConfigAndFallsBack()
      throws ApiException {
    var apiClient = TestUtils.createApiClient(serverConfig);
    String managedLocation = "abfss://uc-container@" + STATIC_ACCOUNT + ".dfs.core.windows.net/sp";
    new ExternalLocationsApi(apiClient)
        .createExternalLocation(
            new CreateExternalLocation()
                .name("azure_precedence_location")
                .url(managedLocation)
                .credentialName(CREDENTIAL_NAME));

    // A path under the external location uses the stored service principal over static adls.*.
    TemporaryCredentials stored = vend(managedLocation + "/table1", PathOperation.PATH_READ);
    assertThat(
            StubAzureHttpClient.parseQueryParams(stored.getAzureUserDelegationSas().getSasToken()))
        .containsEntry("skoid", "oid-" + STATIC_ACCOUNT)
        .containsEntry("sp", "rl");
    assertThat(stubAzure.entraTokenPaths)
        .containsExactly("/" + DIRECTORY_ID + "/oauth2/v2.0/token");
    assertThat(stubAzure.entraTokenParams).hasSize(1);
    assertThat(stubAzure.entraTokenParams.get(0))
        .containsEntry("client_id", APPLICATION_ID)
        .containsEntry("client_secret", CLIENT_SECRET);

    // A path on the same account outside any external location falls back to static adls.*.
    TemporaryCredentials fallback =
        vend(
            "abfss://uc-container@" + STATIC_ACCOUNT + ".dfs.core.windows.net/legacy/table1",
            PathOperation.PATH_READ);
    assertThat(
            StubAzureHttpClient.parseQueryParams(
                fallback.getAzureUserDelegationSas().getSasToken()))
        .containsEntry("skoid", "oid-" + STATIC_ACCOUNT)
        .containsEntry("sp", "rl");
    assertThat(stubAzure.entraTokenPaths)
        .containsExactly(
            "/" + DIRECTORY_ID + "/oauth2/v2.0/token",
            "/" + STATIC_TENANT_ID + "/oauth2/v2.0/token");
    assertThat(stubAzure.entraTokenParams).hasSize(2);
    assertThat(stubAzure.entraTokenParams.get(1))
        .containsEntry("client_id", STATIC_CLIENT_ID)
        .containsEntry("client_secret", STATIC_CLIENT_SECRET);
  }

  private void checkCredentialOfAnotherTypeIsNotNamedInTheError() throws ApiException {
    var apiClient = TestUtils.createApiClient(serverConfig);
    new CredentialsApi(apiClient)
        .createCredential(
            new CreateCredentialRequest()
                .name("aws_role_for_azure")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(
                    new io.unitycatalog.client.model.AwsIamRoleRequest()
                        .roleArn("arn:aws:iam::123456789012:role/r")));
    new ExternalLocationsApi(apiClient)
        .createExternalLocation(
            new CreateExternalLocation()
                .name("azure_location_with_aws_role")
                .url("abfss://uc-container@uctestacct.dfs.core.windows.net/aws")
                .credentialName("aws_role_for_azure"));

    assertThatThrownBy(
            () ->
                vend(
                    "abfss://uc-container@uctestacct.dfs.core.windows.net/aws/table",
                    PathOperation.PATH_READ))
        .isInstanceOfSatisfying(
            ApiException.class,
            e -> {
              assertThat(e.getCode()).isEqualTo(400);
              assertThat(e.getResponseBody())
                  .contains("FAILED_PRECONDITION", "Contact the server administrator")
                  .doesNotContain("aws_role_for_azure");
            });
    assertThat(stubAzure.entraTokenPaths).isEmpty();
  }

  private void checkAbfsSchemeUnderStoredCredentialIsRefusedWithoutFallback() throws ApiException {
    var apiClient = TestUtils.createApiClient(serverConfig);
    String managedLocation =
        "abfss://uc-container@" + STATIC_ACCOUNT + ".dfs.core.windows.net/abfs-check";
    new ExternalLocationsApi(apiClient)
        .createExternalLocation(
            new CreateExternalLocation()
                .name("azure_abfs_check_location")
                .url(managedLocation)
                .credentialName(CREDENTIAL_NAME));
    String encodedLocation =
        "abfss://uc-container@" + STATIC_ACCOUNT + ".dfs.core.windows.net/root%2Dencoded";
    assertThatThrownBy(
            () ->
                new ExternalLocationsApi(apiClient)
                    .createExternalLocation(
                        new CreateExternalLocation()
                            .name("azure_encoded_location")
                            .url(encodedLocation)
                            .credentialName(CREDENTIAL_NAME)))
        .isInstanceOfSatisfying(
            ApiException.class,
            e -> {
              assertThat(e.getCode()).isEqualTo(400);
              assertThat(e.getResponseBody()).contains("INVALID_ARGUMENT", "percent escapes");
            });

    // The legacy row gets its own service principal, whose generator is still cold, so the
    // Entra request for it can come neither from a cached key nor from the static adls.* setup.
    UUID legacyCredentialId =
        UUID.fromString(
            new CredentialsApi(apiClient)
                .createCredential(
                    new CreateCredentialRequest()
                        .name("azure_sp_legacy_credential")
                        .purpose(CredentialPurpose.STORAGE)
                        .azureServicePrincipal(
                            new AzureServicePrincipalRequest()
                                .directoryId(LEGACY_DIRECTORY_ID)
                                .applicationId(LEGACY_APPLICATION_ID)
                                .clientSecret(LEGACY_CLIENT_SECRET)))
                .getId());

    // Simulate a legacy location created before the API rejected escaped Azure paths.
    TransactionManager.executeWithTransaction(
        hibernateConfigurator.getSessionFactory(),
        session -> {
          session.persist(
              ExternalLocationDAO.builder()
                  .id(UUID.randomUUID())
                  .name("azure_encoded_location")
                  .url(encodedLocation)
                  .credentialId(legacyCredentialId)
                  .createdAt(new Date())
                  .build());
          return null;
        },
        "Failed to seed legacy percent-encoded Azure external location",
        /* readOnly= */ false);

    for (String abfsUrl :
        new String[] {
          "abfs://uc-container@uctestacct.dfs.core.windows.net/data/table1",
          "abfs://uc-container@" + STATIC_ACCOUNT + ".dfs.core.windows.net/abfs-check/table1"
        }) {
      assertThatThrownBy(() -> vend(abfsUrl, PathOperation.PATH_READ))
          .as("vending %s", abfsUrl)
          .isInstanceOfSatisfying(
              ApiException.class,
              e -> {
                assertThat(e.getCode()).isEqualTo(400);
                assertThat(e.getResponseBody()).contains("INVALID_ARGUMENT");
              });
    }
    // Percent-encoded request or stored-location aliases fail closed with HTTP 403 rather than
    // falling back to static adls.* configuration.
    for (String aliasedUrl :
        new String[] {
          "abfss://uc-container@" + STATIC_ACCOUNT + ".dfs.core.windows.net/%61bfs-check/table1",
          "abfss://uc-container@" + STATIC_ACCOUNT + ".dfs.core.windows.net/root-encoded/table1"
        }) {
      assertThatThrownBy(() -> vend(aliasedUrl, PathOperation.PATH_READ))
          .as("vending %s", aliasedUrl)
          .isInstanceOfSatisfying(
              ApiException.class,
              e -> {
                assertThat(e.getCode()).isEqualTo(403);
                assertThat(e.getResponseBody()).contains("PERMISSION_DENIED");
              });
    }
    assertThat(stubAzure.entraTokenPaths).isEmpty();
    assertThat(stubAzure.storageHosts).isEmpty();

    // Creating an external table at abfs:// under an azure_service_principal location fails at
    // create time with HTTP 400 rather than leaving an unreadable table.
    new CatalogsApi(apiClient).createCatalog(new CreateCatalog().name("abfs_cat"));
    new SchemasApi(apiClient)
        .createSchema(new CreateSchema().name("abfs_sch").catalogName("abfs_cat"));
    assertThatThrownBy(
            () ->
                new TablesApi(apiClient)
                    .createTable(
                        new CreateTable()
                            .name("abfs_tbl")
                            .catalogName("abfs_cat")
                            .schemaName("abfs_sch")
                            .columns(
                                List.of(
                                    new ColumnInfo()
                                        .name("id")
                                        .typeText("INTEGER")
                                        .typeJson(
                                            "{\"name\":\"id\",\"type\":\"integer\","
                                                + "\"nullable\":false,\"metadata\":{}}")
                                        .typeName(ColumnTypeName.INT)
                                        .position(0)
                                        .nullable(false)))
                            .tableType(TableType.EXTERNAL)
                            .storageLocation(
                                "abfs://uc-container@uctestacct.dfs.core.windows.net/data/table1")
                            .dataSourceFormat(DataSourceFormat.DELTA)))
        .isInstanceOfSatisfying(
            ApiException.class,
            e -> {
              assertThat(e.getCode()).isEqualTo(400);
              assertThat(e.getResponseBody()).contains("INVALID_ARGUMENT").contains("abfss://");
            });

    // A stored encoded location still vends through its own service principal.
    TemporaryCredentials legacy = vend(encodedLocation + "/table1", PathOperation.PATH_READ);
    assertThat(
            StubAzureHttpClient.parseQueryParams(legacy.getAzureUserDelegationSas().getSasToken()))
        .containsEntry("skoid", "oid-" + STATIC_ACCOUNT);
    assertThat(stubAzure.entraTokenPaths)
        .containsExactly("/" + LEGACY_DIRECTORY_ID + "/oauth2/v2.0/token");
    assertThat(stubAzure.entraTokenParams).hasSize(1);
    assertThat(stubAzure.entraTokenParams.get(0)).containsEntry("client_id", LEGACY_APPLICATION_ID);
    stubAzure.reset();
  }

  @Test
  public void testEntraAndStorageFailuresMapErrorCodesWithoutStaticFallback(@TempDir Path logDir)
      throws Exception {
    Path config = logDir.resolve("log4j2.properties");
    String settings = Files.readString(Path.of("etc/conf/server.log4j2.properties"));
    Files.writeString(config, settings.replace("etc/logs", logDir.toString()));
    LoggerContext loggerContext = (LoggerContext) LogManager.getContext(false);
    var previousConfig = loggerContext.getConfiguration();
    try {
      Configurator.reconfigure(config.toUri());
      checkEntraAndStorageFailures();
      assertThat(Files.readString(logDir.resolve("server.log")))
          .doesNotContain(PROVIDER_DETAIL, CLIENT_SECRET, DIRECTORY_ID, APPLICATION_ID)
          .contains(
              "Azure user delegation key request failed", "FAILED_PRECONDITION", "UNAVAILABLE");
    } finally {
      loggerContext.setConfiguration(previousConfig);
    }
  }

  private void checkEntraAndStorageFailures() throws ApiException {
    var apiClient = TestUtils.createApiClient(serverConfig);
    String managedLocation = "abfss://uc-container@" + STATIC_ACCOUNT + ".dfs.core.windows.net/err";
    new ExternalLocationsApi(apiClient)
        .createExternalLocation(
            new CreateExternalLocation()
                .name("azure_err_location")
                .url(managedLocation)
                .credentialName(CREDENTIAL_NAME));
    String path = managedLocation + "/table1";

    // 1. Entra rejects the stored credential -> FAILED_PRECONDITION (HTTP 400), no static fallback.
    stubAzure.failEntraToken(
        401,
        "{\"error\":\"invalid_client\",\"error_description\":\"" + PROVIDER_DETAIL + "\"}",
        Map.of());
    assertThatThrownBy(() -> vend(path, PathOperation.PATH_READ))
        .isInstanceOfSatisfying(
            ApiException.class,
            e -> {
              assertThat(e.getCode()).isEqualTo(400);
              assertThat(e.getResponseBody())
                  .contains("FAILED_PRECONDITION")
                  .doesNotContain(CLIENT_SECRET, CREDENTIAL_NAME, DIRECTORY_ID, APPLICATION_ID);
            });
    assertThat(stubAzure.entraTokenPaths)
        .isNotEmpty()
        .allMatch(p -> p.equals("/" + DIRECTORY_ID + "/oauth2/v2.0/token"));

    // 2. Transient Entra 503 failure -> UNAVAILABLE (HTTP 503), no static fallback.
    stubAzure.reset();
    stubAzure.failEntraToken(
        503,
        "{\"error\":\"temporarily_unavailable\",\"error_description\":\"" + PROVIDER_DETAIL + "\"}",
        Map.of("Retry-After", "0"));
    assertThatThrownBy(() -> vend(path, PathOperation.PATH_READ))
        .isInstanceOfSatisfying(
            ApiException.class,
            e -> {
              assertThat(e.getCode()).isEqualTo(503);
              assertThat(e.getResponseBody())
                  .contains("UNAVAILABLE")
                  .doesNotContain(CLIENT_SECRET, CREDENTIAL_NAME, DIRECTORY_ID, APPLICATION_ID);
            });
    assertThat(stubAzure.entraTokenPaths)
        .isNotEmpty()
        .allMatch(p -> p.equals("/" + DIRECTORY_ID + "/oauth2/v2.0/token"));

    // 3. Azure Storage rejects UDK request with 403 -> FAILED_PRECONDITION (HTTP 400), no fallback.
    stubAzure.reset();
    stubAzure.failStorage(
        403,
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>"
            + "<Error><Code>AuthorizationPermissionMismatch</Code>"
            + "<Message>"
            + PROVIDER_DETAIL
            + "</Message></Error>",
        Map.of("x-ms-error-code", "AuthorizationPermissionMismatch"));
    assertThatThrownBy(() -> vend(path, PathOperation.PATH_READ))
        .isInstanceOfSatisfying(
            ApiException.class,
            e -> {
              assertThat(e.getCode()).isEqualTo(400);
              assertThat(e.getResponseBody())
                  .contains("FAILED_PRECONDITION")
                  .doesNotContain(CLIENT_SECRET, CREDENTIAL_NAME, DIRECTORY_ID, APPLICATION_ID);
            });
    assertThat(stubAzure.entraTokenPaths)
        .containsExactly("/" + DIRECTORY_ID + "/oauth2/v2.0/token");
    assertThat(stubAzure.storageHosts).containsExactly(STATIC_ACCOUNT + ".blob.core.windows.net");
  }

  private void checkPathsOutsideTheLocationAreRefused() {
    for (String url :
        List.of(
            "abfss://uc-container@uctestacct.dfs.core.windows.net/data2/table",
            "abfss://uc-container@uctestacct.dfs.core.windows.net/data_archive/table",
            "abfss://uc-container@uctestacct.dfs.core.windows.net/dat",
            "abfss://uc-container@uctestacct.dfs.core.windows.net",
            "abfss://uc-container@uctestacct.dfs.core.windows.net/",
            "abfss://uc-container@uctestacct.dfs.core.windows.net/other/table",
            "abfss://uc-container@uctestacct.dfs.core.windows.net/data/../other/table",
            "abfss://other-container@uctestacct.dfs.core.windows.net/data/table",
            "abfss://uc-container@otheracct.dfs.core.windows.net/data/table",
            "s3://uc-container/data/table",
            "gs://uc-container/data/table")) {
      assertThatThrownBy(() -> vend(url, PathOperation.PATH_READ))
          .as("vending %s", url)
          .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.getCode()).isEqualTo(400));
    }
    assertThat(stubAzure.entraTokenPaths).isEmpty();
  }
}
