package io.unitycatalog.server.sdk.storagecredential;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.CreateCredentialRequest;
import io.unitycatalog.client.model.CredentialInfo;
import io.unitycatalog.client.model.CredentialPurpose;
import io.unitycatalog.client.model.GcpServiceAccountKeyRequest;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.base.credential.CredentialOperations;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.secret.EncryptedCredentialSecretStore;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A server that only has the credential encryption key configured (as in the Helm chart with only
 * the Secret set) can create and read {@code gcp_service_account_key} credentials, and rotate that
 * key across a restart.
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
    CredentialInfo created = createGcpCredential(TestUtils.generatePkcs8PrivateKeyPem());
    assertThat(credentialOperations.getCredential("gcp_cred")).isEqualTo(created);
  }

  @Test
  public void testRestartReencryptsSecretsWithTheRotatedKey() throws Exception {
    String privateKey = TestUtils.generatePkcs8PrivateKeyPem();
    CredentialInfo created = createGcpCredential(privateKey);
    String oldKey = TestUtils.CREDENTIAL_ENCRYPTION_KEY;
    String newKey = Base64.getEncoder().encodeToString(new byte[32]);
    EncryptedCredentialSecretStore rotatedStore =
        new EncryptedCredentialSecretStore(Optional.of(newKey), List.of(oldKey));
    assertThat(storedCredential().hasOutdatedSecret(rotatedStore)).isTrue();

    serverProperties.setProperty(Property.CREDENTIAL_ENCRYPTION_KEY.getKey(), newKey);
    serverProperties.setProperty(Property.CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS.getKey(), oldKey);
    restartServer();
    assertThat(storedCredential().hasOutdatedSecret(rotatedStore)).isFalse();

    // The old key can now be dropped.
    serverProperties.remove(Property.CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS.getKey());
    restartServer();
    assertThat(
            storedCredential()
                .getGcpPrivateKey(new EncryptedCredentialSecretStore(Optional.of(newKey))))
        .isEqualTo(privateKey);
    assertThat(
            new SdkCredentialOperations(TestUtils.createApiClient(serverConfig))
                .getCredential("gcp_cred"))
        .isEqualTo(created);
  }

  private CredentialInfo createGcpCredential(String privateKey) throws ApiException {
    return credentialOperations.createCredential(
        new CreateCredentialRequest()
            .name("gcp_cred")
            .purpose(CredentialPurpose.STORAGE)
            .gcpServiceAccountKey(
                new GcpServiceAccountKeyRequest()
                    .email("uc-test@my-project.iam.gserviceaccount.com")
                    .privateKeyId("0123456789abcdef")
                    .privateKey(privateKey)));
  }

  /** The stored row, read from the database rather than through the server. */
  private CredentialDAO storedCredential() {
    try (Session session = testDatabase.sessionFactory().openSession()) {
      return session
          .createQuery("FROM CredentialDAO WHERE name = 'gcp_cred'", CredentialDAO.class)
          .getSingleResult();
    }
  }
}
