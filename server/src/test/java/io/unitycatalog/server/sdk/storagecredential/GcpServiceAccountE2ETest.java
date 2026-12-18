package io.unitycatalog.server.sdk.storagecredential;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.auth.oauth2.ComputeEngineCredentials;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.ExternalLocationsApi;
import io.unitycatalog.client.model.CreateCredentialRequest;
import io.unitycatalog.client.model.CreateExternalLocation;
import io.unitycatalog.client.model.CredentialInfo;
import io.unitycatalog.client.model.CredentialPurpose;
import io.unitycatalog.client.model.ExternalLocationInfo;
import io.unitycatalog.client.model.GcpServiceAccountRequest;
import io.unitycatalog.client.model.UpdateCredentialRequest;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.base.credential.CredentialOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * End-to-end server test for {@code gcp_service_account} storage credentials without {@code
 * server.credential-encryption-key} configured.
 */
public class GcpServiceAccountE2ETest extends BaseServerTest {
  private static final String MASTER_SA_EMAIL = "uc-master@uc-project.iam.gserviceaccount.com";
  private static final String DATA_SA_EMAIL = "data-sa@customer-project.iam.gserviceaccount.com";
  private static final String ROTATED_SA_EMAIL =
      "data-sa-v2@customer-project.iam.gserviceaccount.com";

  private CredentialOperations credentialOperations;
  private ExternalLocationsApi externalLocationsApi;

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    ComputeEngineCredentials adc = mock(ComputeEngineCredentials.class);
    when(adc.getAccount()).thenReturn(MASTER_SA_EMAIL);
    gcpApplicationDefaultCredentials = () -> adc;
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    var apiClient = TestUtils.createApiClient(serverConfig);
    credentialOperations = new SdkCredentialOperations(apiClient);
    externalLocationsApi = new ExternalLocationsApi(apiClient);
  }

  @Test
  public void testGcpServiceAccountEndToEndLifecycle() throws ApiException {
    CredentialInfo created =
        credentialOperations.createCredential(
            new CreateCredentialRequest()
                .name("gcs_sa")
                .purpose(CredentialPurpose.STORAGE)
                .comment("keyless gcs")
                .gcpServiceAccount(
                    new GcpServiceAccountRequest().serviceAccountEmail(DATA_SA_EMAIL)));
    assertThat(created.getGcpServiceAccount().getServiceAccountEmail()).isEqualTo(DATA_SA_EMAIL);
    assertThat(created.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
        .isEqualTo(MASTER_SA_EMAIL);

    // Get and list both return the target SA and the server's master SA email.
    assertThat(credentialOperations.getCredential("gcs_sa")).isEqualTo(created);
    assertThat(credentialOperations.listCredentials(Optional.empty(), CredentialPurpose.STORAGE))
        .contains(created);

    // Duplicate service_account_email returns HTTP 409 Conflict.
    assertThatThrownBy(
            () ->
                credentialOperations.createCredential(
                    new CreateCredentialRequest()
                        .name("gcs_sa_dup")
                        .purpose(CredentialPurpose.STORAGE)
                        .gcpServiceAccount(
                            new GcpServiceAccountRequest().serviceAccountEmail(DATA_SA_EMAIL))))
        .isInstanceOf(ApiException.class)
        .satisfies(e -> assertThat(((ApiException) e).getCode()).isEqualTo(409));

    // External location binds cleanly to gs:// path.
    ExternalLocationInfo loc =
        externalLocationsApi.createExternalLocation(
            new CreateExternalLocation()
                .name("gcs_loc")
                .url("gs://customer-bucket/warehouse")
                .credentialName("gcs_sa"));
    assertThat(loc.getCredentialName()).isEqualTo("gcs_sa");

    // Update target service_account_email in place while used by the external location.
    CredentialInfo updated =
        credentialOperations.updateCredential(
            "gcs_sa",
            new UpdateCredentialRequest()
                .gcpServiceAccount(
                    new GcpServiceAccountRequest().serviceAccountEmail(ROTATED_SA_EMAIL)));
    assertThat(updated.getGcpServiceAccount().getServiceAccountEmail()).isEqualTo(ROTATED_SA_EMAIL);
    assertThat(updated.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
        .isEqualTo(MASTER_SA_EMAIL);

    // Clean up external location and credential.
    externalLocationsApi.deleteExternalLocation("gcs_loc", false);
    credentialOperations.deleteCredential("gcs_sa", Optional.empty());
  }
}
