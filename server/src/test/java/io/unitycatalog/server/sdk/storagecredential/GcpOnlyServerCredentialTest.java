package io.unitycatalog.server.sdk.storagecredential;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.CreateCredentialRequest;
import io.unitycatalog.client.model.CredentialInfo;
import io.unitycatalog.client.model.CredentialPurpose;
import io.unitycatalog.client.model.GcpServiceAccountKeyRequest;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.base.credential.CredentialOperations;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A server that only has the credential encryption key configured (as in the Helm chart with only
 * the Secret set) can create and read {@code gcp_service_account_key} credentials.
 */
public class GcpOnlyServerCredentialTest extends BaseServerTest {
  private CredentialOperations credentialOperations;

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(
        Property.CREDENTIAL_ENCRYPTION_KEY.getKey(), TestUtils.CREDENTIAL_ENCRYPTION_KEY);
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    credentialOperations = new SdkCredentialOperations(TestUtils.createApiClient(serverConfig));
  }

  @Test
  public void testGcpCredentialWorksWithOnlyEncryptionKeySet() throws ApiException {
    CredentialInfo created =
        credentialOperations.createCredential(
            new CreateCredentialRequest()
                .name("gcp_cred")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccountKey(
                    new GcpServiceAccountKeyRequest()
                        .email("uc-test@my-project.iam.gserviceaccount.com")
                        .privateKeyId("0123456789abcdef")
                        .privateKey(TestUtils.generatePkcs8PrivateKeyPem())));
    assertThat(credentialOperations.getCredential("gcp_cred")).isEqualTo(created);
  }
}
