package io.unitycatalog.server.service.credential.azure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.CredentialsApi;
import io.unitycatalog.client.api.ExternalLocationsApi;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.model.AzureServicePrincipalRequest;
import io.unitycatalog.client.model.CreateCredentialRequest;
import io.unitycatalog.client.model.CreateExternalLocation;
import io.unitycatalog.client.model.CredentialPurpose;
import io.unitycatalog.client.model.GenerateTemporaryPathCredential;
import io.unitycatalog.client.model.PathOperation;
import io.unitycatalog.client.model.TemporaryCredentials;
import io.unitycatalog.server.base.BaseCRUDTest;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.utils.TestUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Verifies end-to-end through the HTTP API that a path under an {@code azure_service_principal}
 * external location returns HTTP 501 ({@code UNIMPLEMENTED}) without falling back to static {@code
 * adls.*} server configuration, while an uncovered path on the same storage account still uses the
 * static {@code adls.*} configuration.
 */
public class StoredAzureServicePrincipalVendingTest extends BaseCRUDTest {
  private static final String CREDENTIAL_NAME = "azure_sp_credential";
  private static final String LOCATION =
      "abfss://uc-container@uctestacct.dfs.core.windows.net/data";

  private TemporaryCredentialsApi temporaryCredentialsApi;

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig serverConfig) {
    return new SdkCatalogOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    setCredentialEncryptionKey();
    serverProperties.setProperty("adls.storageAccountName.0", "uctestacct");
    serverProperties.setProperty("adls.tenantId.0", "static-tenant");
    serverProperties.setProperty("adls.clientId.0", "static-client");
    serverProperties.setProperty("adls.clientSecret.0", "static-secret");
    serverProperties.setProperty("adls.testMode.0", "true");
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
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
                          .directoryId("00000000-0000-0000-0000-000000000001")
                          .applicationId("00000000-0000-0000-0000-000000000002")
                          .clientSecret("test-azure-client-secret")));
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

  @Test
  public void testStoredAzureServicePrincipalReturns501WithoutFallingBackToAdlsConfig()
      throws ApiException {
    // An uncovered path on the same storage account uses the static adls.* configuration.
    TemporaryCredentials staticCred =
        temporaryCredentialsApi.generateTemporaryPathCredentials(
            new GenerateTemporaryPathCredential()
                .url("abfss://uc-container@uctestacct.dfs.core.windows.net/legacy/table1")
                .operation(PathOperation.PATH_READ));
    assertThat(staticCred.getAzureUserDelegationSas().getSasToken())
        .isEqualTo("static-tenant/static-client/static-secret");

    // A path covered by the azure_service_principal external location fails with HTTP 501
    // (UNIMPLEMENTED) and does not fall back to adls.*.
    assertThatThrownBy(
            () ->
                temporaryCredentialsApi.generateTemporaryPathCredentials(
                    new GenerateTemporaryPathCredential()
                        .url(LOCATION + "/table1")
                        .operation(PathOperation.PATH_READ)))
        .isInstanceOfSatisfying(
            ApiException.class,
            e -> {
              assertThat(e.getCode()).isEqualTo(501);
              assertThat(e.getResponseBody()).contains("UNIMPLEMENTED");
            });

    // A percent escape is part of the literal folder name, so %64ata is not the stored data
    // location and the request uses the static adls.* configuration.
    assertThat(
            temporaryCredentialsApi
                .generateTemporaryPathCredentials(
                    new GenerateTemporaryPathCredential()
                        .url("abfss://uc-container@uctestacct.dfs.core.windows.net/%64ata/table1")
                        .operation(PathOperation.PATH_READ))
                .getAzureUserDelegationSas()
                .getSasToken())
        .isEqualTo("static-tenant/static-client/static-secret");

    // A stored location with an escape names that literal folder: the same spelling is covered, and
    // the decoded spelling is another folder that uses static adls.* configuration.
    String encodedLocation = "abfss://uc-container@uctestacct.dfs.core.windows.net/root%2Dencoded";
    new ExternalLocationsApi(TestUtils.createApiClient(serverConfig))
        .createExternalLocation(
            new CreateExternalLocation()
                .name("azure_encoded_location")
                .url(encodedLocation)
                .credentialName(CREDENTIAL_NAME));
    assertThatThrownBy(
            () ->
                temporaryCredentialsApi.generateTemporaryPathCredentials(
                    new GenerateTemporaryPathCredential()
                        .url(encodedLocation + "/table1")
                        .operation(PathOperation.PATH_READ)))
        .isInstanceOfSatisfying(
            ApiException.class,
            e -> {
              assertThat(e.getCode()).isEqualTo(501);
              assertThat(e.getResponseBody()).contains("UNIMPLEMENTED");
            });
    assertThat(
            temporaryCredentialsApi
                .generateTemporaryPathCredentials(
                    new GenerateTemporaryPathCredential()
                        .url(
                            "abfss://uc-container@uctestacct.dfs.core.windows.net/root-encoded/table1")
                        .operation(PathOperation.PATH_READ))
                .getAzureUserDelegationSas()
                .getSasToken())
        .isEqualTo("static-tenant/static-client/static-secret");
  }
}
