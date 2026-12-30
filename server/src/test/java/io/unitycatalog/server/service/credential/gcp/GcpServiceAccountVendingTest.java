package io.unitycatalog.server.service.credential.gcp;

import static io.unitycatalog.server.utils.TestUtils.assertPermissionDenied;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.auth.ServiceAccountSigner;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.CredentialsApi;
import io.unitycatalog.client.api.ExternalLocationsApi;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.model.CreateCredentialRequest;
import io.unitycatalog.client.model.CreateExternalLocation;
import io.unitycatalog.client.model.CredentialPurpose;
import io.unitycatalog.client.model.GcpServiceAccountRequest;
import io.unitycatalog.client.model.GenerateTemporaryPathCredential;
import io.unitycatalog.client.model.PathOperation;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.client.model.TemporaryCredentials;
import io.unitycatalog.client.model.UpdateCredentialRequest;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.secret.CredentialSecretStore;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.service.credential.aws.AwsCredentialVendor;
import io.unitycatalog.server.service.credential.azure.AzureCredentialVendor;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * End-to-end server test for vending temporary GCS credentials from a {@code gcp_service_account}
 * storage credential through the real {@link GcpCredentialVendor}, using an injectable fake Google
 * HTTP transport and UC authorization enabled.
 */
public class GcpServiceAccountVendingTest extends SdkAccessControlBaseCRUDTest {
  private static final String CREDENTIAL_NAME = "gcs_keyless_cred";
  private static final String LOCATION_NAME = "gcs_keyless_loc";
  private static final String LOCATION_URL = "gs://uc-keyless-bucket/data";
  private static final String MASTER_SA_EMAIL = "uc-master@uc-project.iam.gserviceaccount.com";
  private static final String DATA_SA_EMAIL = "data-sa@customer-project.iam.gserviceaccount.com";
  private static final String ROTATED_SA_EMAIL =
      "data-sa-v2@customer-project.iam.gserviceaccount.com";

  private static final String READER_EMAIL = "gcp-reader@example.com";
  private static final String WRITER_EMAIL = "gcp-writer@example.com";
  private static final String UNAUTHORIZED_EMAIL = "gcp-unauthorized@example.com";

  private FakeGoogleTransport fakeGoogle;
  private CredentialsApi adminCredentialsApi;
  private TemporaryCredentialsApi readerTempCredsApi;
  private TemporaryCredentialsApi writerTempCredsApi;
  private TemporaryCredentialsApi unauthorizedTempCredsApi;

  private static final class FakeGoogleTransport extends MockHttpTransport {
    final List<String> urls = new CopyOnWriteArrayList<>();
    final List<String> bodies = new CopyOnWriteArrayList<>();
    final List<String> authHeaders = new CopyOnWriteArrayList<>();

    void clear() {
      urls.clear();
      bodies.clear();
      authHeaders.clear();
    }

    @Override
    public LowLevelHttpRequest buildRequest(String method, String url) {
      return new MockLowLevelHttpRequest(url) {
        @Override
        public LowLevelHttpResponse execute() throws java.io.IOException {
          urls.add(url);
          bodies.add(getContentAsString());
          authHeaders.add(getFirstHeaderValue("Authorization"));
          boolean isSts = url.contains("sts.googleapis.com");
          String body =
              isSts
                  ? "{\"access_token\": \"downscoped-sa-token\", \"expires_in\": 3600,"
                      + " \"token_type\": \"Bearer\","
                      + " \"issued_token_type\":"
                      + " \"urn:ietf:params:oauth:token-type:access_token\"}"
                  : "{\"accessToken\": \"impersonated-sa-token\", \"expireTime\":"
                      + " \"2099-01-01T00:00:00Z\"}";
          return new MockLowLevelHttpResponse()
              .setStatusCode(200)
              .setContentType("application/json")
              .setContent(body);
        }
      };
    }
  }

  private static final class StubMasterAdc extends GoogleCredentials
      implements ServiceAccountSigner {
    @Override
    public String getAccount() {
      return MASTER_SA_EMAIL;
    }

    @Override
    public byte[] sign(byte[] toSign) {
      throw new UnsupportedOperationException("not used in impersonation flow");
    }

    @Override
    public GoogleCredentials createScoped(Collection<String> scopes) {
      return this;
    }

    @Override
    public AccessToken refreshAccessToken() {
      return new AccessToken("adc-master-token", new Date(Long.MAX_VALUE));
    }
  }

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    gcpApplicationDefaultCredentials = StubMasterAdc::new;
  }

  @Override
  protected void setUpCredentialOperations(ServerProperties serverProperties) {
    fakeGoogle = new FakeGoogleTransport();
    GcpCredentialVendor gcp =
        new GcpCredentialVendor(
            serverProperties,
            CredentialSecretStore.from(serverProperties),
            null,
            gcpApplicationDefaultCredentials,
            () -> fakeGoogle);
    cloudCredentialVendor =
        new CloudCredentialVendor(
            new AwsCredentialVendor(serverProperties),
            new AzureCredentialVendor(serverProperties),
            gcp);
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    adminCredentialsApi = new CredentialsApi(adminApiClient);
    ExternalLocationsApi adminLocationsApi = new ExternalLocationsApi(adminApiClient);
    try {
      adminCredentialsApi.createCredential(
          new CreateCredentialRequest()
              .name(CREDENTIAL_NAME)
              .purpose(CredentialPurpose.STORAGE)
              .gcpServiceAccount(
                  new GcpServiceAccountRequest().serviceAccountEmail(DATA_SA_EMAIL)));
      adminLocationsApi.createExternalLocation(
          new CreateExternalLocation()
              .name(LOCATION_NAME)
              .url(LOCATION_URL)
              .credentialName(CREDENTIAL_NAME));

      createTestUser(READER_EMAIL);
      createTestUser(WRITER_EMAIL);
      createTestUser(UNAUTHORIZED_EMAIL);

      grantPermissions(
          READER_EMAIL, SecurableType.EXTERNAL_LOCATION, LOCATION_NAME, Privileges.READ_FILES);
      grantPermissions(
          WRITER_EMAIL,
          SecurableType.EXTERNAL_LOCATION,
          LOCATION_NAME,
          Privileges.READ_FILES,
          Privileges.WRITE_FILES);

      readerTempCredsApi =
          new TemporaryCredentialsApi(
              TestUtils.createApiClient(createTestUserServerConfig(READER_EMAIL)));
      writerTempCredsApi =
          new TemporaryCredentialsApi(
              TestUtils.createApiClient(createTestUserServerConfig(WRITER_EMAIL)));
      unauthorizedTempCredsApi =
          new TemporaryCredentialsApi(
              TestUtils.createApiClient(createTestUserServerConfig(UNAUTHORIZED_EMAIL)));
      fakeGoogle.clear();
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private static TemporaryCredentials vend(
      TemporaryCredentialsApi api, String url, PathOperation operation) throws ApiException {
    return api.generateTemporaryPathCredentials(
        new GenerateTemporaryPathCredential().url(url).operation(operation));
  }

  @Test
  public void testKeylessVendingScopesTokenByPathAndPrivilege() throws ApiException {
    String readPath = LOCATION_URL + "/table1";
    TemporaryCredentials readCreds = vend(readerTempCredsApi, readPath, PathOperation.PATH_READ);
    assertThat(readCreds.getGcpOauthToken().getOauthToken()).isEqualTo("downscoped-sa-token");
    assertThat(readCreds.getExpirationTime()).isGreaterThan(System.currentTimeMillis());

    assertThat(fakeGoogle.urls).hasSize(2);
    assertThat(fakeGoogle.urls.get(0))
        .contains("iamcredentials.googleapis.com")
        .contains("/serviceAccounts/" + DATA_SA_EMAIL + ":generateAccessToken");
    assertThat(fakeGoogle.authHeaders.get(0)).isEqualTo("Bearer adc-master-token");
    String readExchange = URLDecoder.decode(fakeGoogle.bodies.get(1), StandardCharsets.UTF_8);
    assertThat(readExchange)
        .contains("impersonated-sa-token")
        .contains("projects/_/buckets/uc-keyless-bucket")
        .contains("roles/storage.objectViewer")
        .contains("objects/data/table1");

    // Write privilege maps to roles/storage.objectAdmin scoped to the requested path.
    fakeGoogle.clear();
    String writePath = LOCATION_URL + "/table2";
    TemporaryCredentials writeCreds =
        vend(writerTempCredsApi, writePath, PathOperation.PATH_READ_WRITE);
    assertThat(writeCreds.getGcpOauthToken().getOauthToken()).isEqualTo("downscoped-sa-token");
    String writeExchange = URLDecoder.decode(fakeGoogle.bodies.get(1), StandardCharsets.UTF_8);
    assertThat(writeExchange)
        .contains("projects/_/buckets/uc-keyless-bucket")
        .contains("roles/storage.objectAdmin")
        .contains("objects/data/table2");

    // Rotating service_account_email causes subsequent vends to impersonate the new target SA.
    fakeGoogle.clear();
    adminCredentialsApi.updateCredential(
        CREDENTIAL_NAME,
        new UpdateCredentialRequest()
            .gcpServiceAccount(
                new GcpServiceAccountRequest().serviceAccountEmail(ROTATED_SA_EMAIL)));
    vend(readerTempCredsApi, readPath, PathOperation.PATH_READ);
    assertThat(fakeGoogle.urls.get(0))
        .contains("/serviceAccounts/" + ROTATED_SA_EMAIL + ":generateAccessToken");
  }

  @Test
  public void testUnauthorizedCallersAreRejectedWithoutCallingGoogle() {
    String path = LOCATION_URL + "/table1";
    assertPermissionDenied(() -> vend(unauthorizedTempCredsApi, path, PathOperation.PATH_READ));
    assertPermissionDenied(() -> vend(readerTempCredsApi, path, PathOperation.PATH_READ_WRITE));
    assertThat(fakeGoogle.urls).isEmpty();
  }
}
