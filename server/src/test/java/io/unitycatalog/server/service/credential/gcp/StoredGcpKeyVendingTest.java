package io.unitycatalog.server.service.credential.gcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.auth.oauth2.AccessToken;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.CredentialsApi;
import io.unitycatalog.client.api.ExternalLocationsApi;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.model.CreateCredentialRequest;
import io.unitycatalog.client.model.CreateExternalLocation;
import io.unitycatalog.client.model.CredentialPurpose;
import io.unitycatalog.client.model.GenerateTemporaryPathCredential;
import io.unitycatalog.client.model.PathOperation;
import io.unitycatalog.client.model.TemporaryCredentials;
import io.unitycatalog.client.model.UpdateCredentialRequest;
import io.unitycatalog.server.base.BaseCRUDTest;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.model.GcpServiceAccountKeyRequest;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.secret.CredentialSecretStore;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.service.credential.CachingCloudCredentialVendor;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.aws.AwsCredentialVendor;
import io.unitycatalog.server.service.credential.azure.AzureCredentialVendor;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Vends through the real {@link GcpCredentialVendor}, from a service account key created through
 * the API, with a generator in place of Google that returns what it was given.
 */
public class StoredGcpKeyVendingTest extends BaseCRUDTest {
  private static final String CREDENTIAL_NAME = "gcs_credential";
  private static final String EMAIL = "uc-test@my-project.iam.gserviceaccount.com";
  private static final String PRIVATE_KEY_ID = "0123456789abcdef";
  private static final String LOCATION = "gs://uc-test-bucket/data";

  /** The keys the vendor signed in with, as the generator received them. */
  private final List<GcpServiceAccountKeyRequest> keysSeen = new CopyOnWriteArrayList<>();

  private final String privateKey = TestUtils.generatePkcs8PrivateKeyPem();
  private TemporaryCredentialsApi temporaryCredentialsApi;

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig serverConfig) {
    return new SdkCatalogOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(
        ServerProperties.Property.CREDENTIAL_ENCRYPTION_KEY.getKey(),
        TestUtils.CREDENTIAL_ENCRYPTION_KEY);
  }

  @Override
  protected void setUpCredentialOperations(ServerProperties serverProperties) {
    GcpCredentialVendor gcp =
        new GcpCredentialVendor(
            serverProperties,
            CredentialSecretStore.from(serverProperties),
            key -> context -> echo(key, context));
    cloudCredentialVendor =
        new CachingCloudCredentialVendor(
            new AwsCredentialVendor(serverProperties),
            new AzureCredentialVendor(serverProperties),
            gcp,
            serverProperties,
            UnityCatalogMetrics.noop());
  }

  /** A token that says which key it was made for, with what permissions, for which paths. */
  private AccessToken echo(GcpServiceAccountKeyRequest key, CredentialContext context) {
    keysSeen.add(key);
    String value =
        String.join(
            " ",
            key.getEmail(),
            key.getPrivateKeyId(),
            context.getPrivileges().stream().map(Enum::name).sorted().toList().toString(),
            context.getLocations().toString());
    return new AccessToken(value, new Date(System.currentTimeMillis() + 600_000));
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
                  .gcpServiceAccountKey(
                      new io.unitycatalog.client.model.GcpServiceAccountKeyRequest()
                          .email(EMAIL)
                          .privateKeyId(PRIVATE_KEY_ID)
                          .privateKey(privateKey)));
      new ExternalLocationsApi(apiClient)
          .createExternalLocation(
              new CreateExternalLocation()
                  .name("gcs_location")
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
  public void testPathUnderLocationIsVendedFromTheStoredKey() throws Exception {
    String path = LOCATION + "/table";
    TemporaryCredentials read = vend(path, PathOperation.PATH_READ);
    // The generator was asked for the stored key, for reading, for the requested path.
    assertThat(read.getGcpOauthToken().getOauthToken())
        .isEqualTo(EMAIL + " " + PRIVATE_KEY_ID + " [SELECT] [" + path + "]");
    assertThat(read.getExpirationTime()).isGreaterThan(System.currentTimeMillis());

    // A second read hits the cache rather than calling the generator again.
    assertThat(vend(path, PathOperation.PATH_READ).getGcpOauthToken().getOauthToken())
        .isEqualTo(read.getGcpOauthToken().getOauthToken());
    assertThat(keysSeen).hasSize(1);

    // Writing asks the generator for the write privilege.
    assertThat(vend(path, PathOperation.PATH_READ_WRITE).getGcpOauthToken().getOauthToken())
        .contains("UPDATE");

    // The vendor signed in with the key as it was created: the stored copy decrypts to it.
    assertThat(keysSeen)
        .hasSize(2)
        .allSatisfy(
            key -> {
              assertThat(key.getEmail()).isEqualTo(EMAIL);
              assertThat(key.getPrivateKeyId()).isEqualTo(PRIVATE_KEY_ID);
              assertThat(key.getPrivateKey()).isEqualTo(privateKey);
            });

    // Keep the public fields identical so only the encrypted private key changes.
    String replacement = TestUtils.generatePkcs8PrivateKeyPem();
    var update =
        new UpdateCredentialRequest()
            .gcpServiceAccountKey(
                new io.unitycatalog.client.model.GcpServiceAccountKeyRequest()
                    .email(EMAIL)
                    .privateKeyId(PRIVATE_KEY_ID)
                    .privateKey(replacement));
    var response =
        TestUtils.sendRaw(
            serverConfig,
            "PATCH",
            "/api/2.1/unity-catalog/credentials/" + CREDENTIAL_NAME,
            Optional.of(new ObjectMapper().writeValueAsString(update)));
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.body()).contains(PRIVATE_KEY_ID).doesNotContain("\"private_key\"", "BEGIN");

    // Replacing only the private key bypasses the cache and vends from the new key.
    assertThat(vend(path, PathOperation.PATH_READ).getGcpOauthToken().getOauthToken())
        .isEqualTo(EMAIL + " " + PRIVATE_KEY_ID + " [SELECT] [" + path + "]");
    assertThat(keysSeen)
        .extracting(GcpServiceAccountKeyRequest::getPrivateKey)
        .containsExactly(privateKey, privateKey, replacement);
  }

  /**
   * A credential of another type bound to a gs:// location cannot be vended from. Whoever asks for
   * access may not read the credential, so the error names nothing of it.
   */
  @Test
  public void testCredentialOfAnotherTypeIsNotNamedInTheError() throws ApiException {
    var apiClient = TestUtils.createApiClient(serverConfig);
    new CredentialsApi(apiClient)
        .createCredential(
            new CreateCredentialRequest()
                .name("aws_role_credential")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(
                    new io.unitycatalog.client.model.AwsIamRoleRequest()
                        .roleArn("arn:aws:iam::123456789012:role/r")));
    new ExternalLocationsApi(apiClient)
        .createExternalLocation(
            new CreateExternalLocation()
                .name("gcs_location_with_role")
                .url("gs://uc-test-bucket/aws")
                .credentialName("aws_role_credential"));

    assertThatThrownBy(() -> vend("gs://uc-test-bucket/aws/table", PathOperation.PATH_READ))
        .isInstanceOfSatisfying(
            ApiException.class,
            e -> {
              assertThat(e.getResponseBody()).contains("Contact the server administrator");
              assertThat(e.getResponseBody()).doesNotContain("aws_role_credential");
            });
    assertThat(keysSeen).isEmpty();
  }

  @Test
  public void testPathOutsideTheLocationIsNotVended() {
    assertThatThrownBy(() -> vend("gs://uc-test-bucket/other/table", PathOperation.PATH_READ))
        .isInstanceOf(ApiException.class);
    assertThat(keysSeen).isEmpty();
  }

  /**
   * Paths that look like they are under the location but are not, or that try to leave it. None may
   * be vended a token, and each is refused as a bad request.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "gs://uc-test-bucket/data2/table",
        "gs://uc-test-bucket/data_archive/table",
        "gs://uc-test-bucket/dat",
        "gs://uc-test-bucket",
        "gs://uc-test-bucket/",
        "gs://uc-test-bucket/other/table",
        "gs://uc-test-bucket/data/../other/table",
        "gs://uc-test-bucket/data%2F..%2Fother/table",
        "gs://uc-test-bucket/data/./../other/table",
        "gs://other-bucket/data/table",
        "gs://uc-test-bucket.evil.com/data/table",
        "gs://user@uc-test-bucket/data/table",
        "gs://uc-test-bucket:80/data/table",
        "s3://uc-test-bucket/data/table",
        "abfss://data@uc-test-bucket.dfs.core.windows.net/table",
      })
  public void testPathsOutsideTheLocationAreRefused(String url) {
    assertThatThrownBy(() -> vend(url, PathOperation.PATH_READ))
        .as("vending %s", url)
        .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.getCode()).isEqualTo(400));
    assertThat(keysSeen).isEmpty();
  }

  /**
   * {@code ..} written as {@code %2e%2e} is part of the location's literal path, so it is accepted.
   * What the access boundary holds for it is checked in {@code GcpCredentialVendorTest}.
   */
  @Test
  public void testEncodedDotDotIsAcceptedAsALiteralPath() throws ApiException {
    String path = "gs://uc-test-bucket/data/%2e%2e/other/table";

    String token = vend(path, PathOperation.PATH_READ).getGcpOauthToken().getOauthToken();

    assertThat(token).endsWith("[" + path + "]");
  }
}
