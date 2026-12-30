package io.unitycatalog.server.service.credential;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsCredentials;
import io.unitycatalog.server.model.AwsIamRoleRequest;
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.ExternalLocationSettings;
import io.unitycatalog.server.model.S3CompatibleAccessKeyRequest;
import io.unitycatalog.server.model.S3CompatibleSettings;
import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.CredentialDAO.CredentialType;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.secret.EncryptedCredentialSecretStore;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils.LocationCredential;
import io.unitycatalog.server.service.credential.aws.AwsCredentialVendor;
import io.unitycatalog.server.service.credential.aws.S3BucketRegions;
import io.unitycatalog.server.service.credential.aws.S3StorageConfig;
import io.unitycatalog.server.service.credential.azure.ADLSStorageConfig;
import io.unitycatalog.server.service.credential.azure.AzureCredentialVendor;
import io.unitycatalog.server.service.credential.gcp.GcpCredentialVendor;
import io.unitycatalog.server.service.credential.gcp.GcsStorageConfig;
import io.unitycatalog.server.service.credential.gcp.StaticTestingCredentialGenerator;
import io.unitycatalog.server.service.credential.gcp.TestingCredentialGenerator;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.S3CompatibleStaticKeyVending;
import io.unitycatalog.server.utils.TestUtils;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.StsClientBuilder;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;
import software.amazon.awssdk.services.sts.model.StsException;

@ExtendWith(MockitoExtension.class)
public class CloudCredentialVendorTest {
  private static final Instant SESSION_EXPIRATION = Instant.now().plus(Duration.ofHours(1));

  @Mock ServerProperties serverProperties;
  @Mock ExternalLocationUtils externalLocationUtils;
  @Mock S3BucketRegions s3BucketRegions;
  CloudCredentialVendor credentialsOperations;

  // The region S3-compatible storage reports for its bucket when the location configures none.
  private static final String DISCOVERED_REGION = "discovered-region-1";

  private static final EncryptedCredentialSecretStore SECRET_STORE =
      new EncryptedCredentialSecretStore(Optional.of(TestUtils.CREDENTIAL_ENCRYPTION_KEY));

  @BeforeEach
  public void setUp() {
    lenient()
        .when(serverProperties.get(ServerProperties.Property.CREDENTIAL_ENCRYPTION_KEY))
        .thenReturn(TestUtils.CREDENTIAL_ENCRYPTION_KEY);
    // Assumes no external location (or credential)
    locate(Optional.empty());
    lenient()
        .when(s3BucketRegions.getS3CompatibleRegion(any(), any(), anyBoolean()))
        .thenReturn(DISCOVERED_REGION);
    // The server's default mode for key pairs.
    lenient()
        .when(serverProperties.getS3CompatibleStaticKeyVending())
        .thenReturn(S3CompatibleStaticKeyVending.ENDPOINT_ONLY);
  }

  private TemporaryCredentials vendCredential(
      String path, Set<CredentialContext.Privilege> privileges) {
    StorageCredentialVendor storageCredentialVendor =
        new StorageCredentialVendorImpl(
            credentialsOperations, externalLocationUtils, serverProperties, s3BucketRegions);
    return storageCredentialVendor.vendCredential(
        NormalizedURL.from(path), privileges, CredentialUse.CLIENT);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testRegistrationUsesCheckedSnapshotWithoutAnotherLookup(boolean hasCredential) {
    reset(externalLocationUtils);
    Optional<LocationCredential> snapshot =
        hasCredential
            ? Optional.of(
                new LocationCredential(
                    Mockito.mock(ExternalLocationDAO.class), Mockito.mock(CredentialDAO.class)))
            : Optional.empty();
    CloudCredentialVendor cloud = Mockito.mock(CloudCredentialVendor.class);
    TemporaryCredentials expected = new TemporaryCredentials();
    when(cloud.vendCredential(any())).thenReturn(expected);
    StorageCredentialVendor vendor =
        new StorageCredentialVendorImpl(
            cloud, externalLocationUtils, serverProperties, s3BucketRegions);
    NormalizedURL path = NormalizedURL.from("gs://bucket/table");

    assertThat(
            vendor.vendCredential(
                path, CredentialContext.READ_ONLY, CredentialUse.SERVER, snapshot))
        .isSameAs(expected);
    ArgumentCaptor<CredentialContext> context = ArgumentCaptor.forClass(CredentialContext.class);
    verify(cloud).vendCredential(context.capture());
    assertThat(context.getValue().getCredentialDAO())
        .isEqualTo(snapshot.map(LocationCredential::credential));
    verifyNoInteractions(externalLocationUtils);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testRegistrationUsesS3LocationSnapshotWithoutAnotherLookup(boolean isPathStyle) {
    reset(externalLocationUtils);
    CredentialDAO credential = Mockito.mock(CredentialDAO.class);
    when(credential.getCredentialType()).thenReturn(CredentialType.S3_COMPATIBLE);
    var snapshot =
        new LocationCredential(
            ExternalLocationDAO.builder()
                .endpoint(S3_ENDPOINT)
                .pathStyleAccess(isPathStyle)
                .build(),
            credential);
    CloudCredentialVendor cloud = Mockito.mock(CloudCredentialVendor.class);
    TemporaryCredentials expected = new TemporaryCredentials();
    when(cloud.vendCredential(any())).thenReturn(expected);
    StorageCredentialVendor vendor =
        new StorageCredentialVendorImpl(
            cloud, externalLocationUtils, serverProperties, s3BucketRegions);

    assertThat(
            vendor.vendCredential(
                NormalizedURL.from(COMPAT_PATH),
                CredentialContext.READ_ONLY,
                CredentialUse.SERVER,
                Optional.of(snapshot)))
        .isSameAs(expected);
    ArgumentCaptor<CredentialContext> context = ArgumentCaptor.forClass(CredentialContext.class);
    verify(cloud).vendCredential(context.capture());
    assertThat(context.getValue().getCredentialDAO()).containsSame(credential);
    assertThat(context.getValue().getS3Endpoint()).contains(S3_ENDPOINT);
    assertThat(context.getValue().getS3Region()).contains(DISCOVERED_REGION);
    assertThat(context.getValue().getS3PathStyleAccess()).contains(isPathStyle);
    verifyNoInteractions(externalLocationUtils);
  }

  @Test
  public void testRejectsCloudStorageRootBeforeVendingCredentials() {
    reset(externalLocationUtils);
    credentialsOperations = new CloudCredentialVendor(null, null, null);

    assertThatThrownBy(
            () -> vendCredential("s3://storageBase/", Set.of(CredentialContext.Privilege.SELECT)))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("must include a non-empty path prefix")
        .hasMessageContaining("s3://storageBase")
        .extracting(exception -> ((BaseException) exception).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
  }

  @Test
  public void testGenerateS3TemporaryCredentials() {
    final String ACCESS_KEY = "accessKey";
    final String SECRET_KEY = "secretKey";
    final String SESSION_TOKEN = "sessionToken";
    final String S3_REGION = "us-west-2";
    final String ROLE_ARN = "roleArn";
    // Test session key is available
    when(serverProperties.getS3Configurations())
        .thenReturn(
            Map.of(
                NormalizedURL.from("s3://storageBase"),
                S3StorageConfig.builder()
                    .accessKey(ACCESS_KEY)
                    .secretKey(SECRET_KEY)
                    .sessionToken(SESSION_TOKEN)
                    .build()));
    AwsCredentialVendor awsCredentialVendor = new AwsCredentialVendor(serverProperties);
    credentialsOperations = new CloudCredentialVendor(awsCredentialVendor, null, null);
    TemporaryCredentials s3TemporaryCredentials =
        vendCredential("s3://storageBase/abc", Set.of(CredentialContext.Privilege.SELECT));
    assertThat(s3TemporaryCredentials.getAwsTempCredentials())
        .isEqualTo(
            new AwsCredentials()
                .accessKeyId(ACCESS_KEY)
                .secretAccessKey(SECRET_KEY)
                .sessionToken(SESSION_TOKEN));
    // The vended url is the normalized path, not the raw request: a trailing slash is stripped.
    // This fails if the vendor ever echoes the caller-supplied string verbatim.
    assertThat(
            vendCredential("s3://storageBase/abc/", Set.of(CredentialContext.Privilege.SELECT))
                .getUrl())
        .isEqualTo("s3://storageBase/abc");

    // Test when sts client is called
    when(serverProperties.getS3Configurations())
        .thenReturn(
            Map.of(
                NormalizedURL.from("s3://storageBase"),
                S3StorageConfig.builder()
                    .accessKey(ACCESS_KEY)
                    .secretKey(SECRET_KEY)
                    .region(S3_REGION)
                    .awsRoleArn(ROLE_ARN)
                    .build()));
    // A mocked STS client: an error response from STS, and a failure to reach it. Either is the
    // cause of a general error, which the exception handler logs.
    for (SdkException failure :
        List.<SdkException>of(
            StsException.builder().message("not authorized").statusCode(403).build(),
            SdkClientException.create("Unable to connect to sts.us-west-2.amazonaws.com"))) {
      StsClient stsClient = Mockito.mock(StsClient.class);
      when(stsClient.assumeRole(any(AssumeRoleRequest.class))).thenThrow(failure);
      StsClientBuilder stsClientBuilder = Mockito.mock(StsClientBuilder.class);
      when(stsClientBuilder.region(any())).thenReturn(stsClientBuilder);
      when(stsClientBuilder.credentialsProvider(any())).thenReturn(stsClientBuilder);
      when(stsClientBuilder.build()).thenReturn(stsClient);
      credentialsOperations =
          new CloudCredentialVendor(
              new AwsCredentialVendor(serverProperties, () -> stsClientBuilder), null, null);
      assertThatThrownBy(
              () ->
                  vendCredential(
                      "s3://storageBase/abc", Set.of(CredentialContext.Privilege.SELECT)))
          .as(failure.getClass().getSimpleName())
          .isInstanceOf(BaseException.class)
          .hasMessage("Failed to vend temporary storage credentials.")
          .hasCause(failure)
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.INTERNAL);
    }
  }

  @Test
  public void testGenerateAzureTemporaryCredentials() {
    final String CLIENT_ID = "clientId";
    final String CLIENT_SECRET = "clientSecret";
    final String TENANT_ID = "tenantId";
    // Test mode used
    when(serverProperties.getAdlsConfigurations())
        .thenReturn(Map.of("uctest", ADLSStorageConfig.builder().testMode(true).build()));
    AzureCredentialVendor azureCredentialVendor = new AzureCredentialVendor(serverProperties);
    credentialsOperations = new CloudCredentialVendor(null, azureCredentialVendor, null);
    TemporaryCredentials azureTemporaryCredentials =
        vendCredential(
            "abfss://test@uctest.dfs.core.windows.net/abc",
            Set.of(CredentialContext.Privilege.UPDATE));
    assertThat(azureTemporaryCredentials.getAzureUserDelegationSas().getSasToken()).isNotNull();
    assertThatThrownBy(
            () ->
                vendCredential(
                    "abfss://test@unconfigured.dfs.core.windows.net/abc",
                    Set.of(CredentialContext.Privilege.UPDATE)))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("Azure storage account configuration not found")
        .extracting(exception -> ((BaseException) exception).getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);

    // A non-DFS host is rejected with INVALID_ARGUMENT.
    when(serverProperties.getAdlsConfigurations())
        .thenReturn(
            Map.of(
                "uctest",
                ADLSStorageConfig.builder()
                    .testMode(false)
                    .tenantId(TENANT_ID)
                    .clientId(CLIENT_ID)
                    .clientSecret(CLIENT_SECRET)
                    .build()));
    azureCredentialVendor = new AzureCredentialVendor(serverProperties);
    credentialsOperations = new CloudCredentialVendor(null, azureCredentialVendor, null);
    assertThatThrownBy(
            () ->
                vendCredential(
                    "abfss://test@uctest/abc", Set.of(CredentialContext.Privilege.UPDATE)))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
    credentialsOperations.close();
  }

  @Test
  public void testGenerateGcpTemporaryCredentials() {
    // Test mode using a static generator supplied by the test suite
    when(serverProperties.getGcsConfigurations())
        .thenReturn(
            Map.of(
                NormalizedURL.from("gs://uctest"),
                GcsStorageConfig.builder()
                    .bucketPath("gs://uctest")
                    .jsonKeyFilePath("")
                    .credentialGenerator(StaticTestingCredentialGenerator.class.getName())
                    .build()));
    GcpCredentialVendor gcpCredentialVendor = new GcpCredentialVendor(serverProperties);
    credentialsOperations = new CloudCredentialVendor(null, null, gcpCredentialVendor);
    TemporaryCredentials gcpTemporaryCredentials =
        vendCredential("gs://uctest/abc/xyz", Set.of(CredentialContext.Privilege.UPDATE));
    assertThat(gcpTemporaryCredentials.getGcpOauthToken().getOauthToken()).isNotNull();

    // Testing shortcut using the legacy json key sentinel.
    final String testingSentinel = "testing://sentinel";
    when(serverProperties.getGcsConfigurations())
        .thenReturn(
            Map.of(
                NormalizedURL.from("gs://uctest"),
                GcsStorageConfig.builder()
                    .bucketPath("gs://uctest")
                    .jsonKeyFilePath(testingSentinel)
                    .credentialGenerator(TestingCredentialGenerator.class.getName())
                    .build()));
    gcpCredentialVendor = new GcpCredentialVendor(serverProperties);
    credentialsOperations = new CloudCredentialVendor(null, null, gcpCredentialVendor);
    TemporaryCredentials testingSentinelCredentials =
        vendCredential("gs://uctest/abc/xyz", Set.of(CredentialContext.Privilege.SELECT));
    assertThat(testingSentinelCredentials.getGcpOauthToken().getOauthToken())
        .isEqualTo(testingSentinel);

    // Use default creds (expected to fail without real GCP credentials)
    when(serverProperties.getGcsConfigurations())
        .thenReturn(
            Map.of(
                NormalizedURL.from("gs://uctest"),
                GcsStorageConfig.builder().bucketPath("gs://uctest").build()));
    gcpCredentialVendor = new GcpCredentialVendor(serverProperties);
    credentialsOperations = new CloudCredentialVendor(null, null, gcpCredentialVendor);
    assertThatThrownBy(
            () -> vendCredential("gs://uctest/abc/xyz", Set.of(CredentialContext.Privilege.UPDATE)))
        .isInstanceOf(BaseException.class);
  }

  @Test
  public void testMissingGcpBucketConfigurationFails() {
    when(serverProperties.getGcsConfigurations()).thenReturn(Map.of());
    GcpCredentialVendor gcpCredentialVendor = new GcpCredentialVendor(serverProperties);
    credentialsOperations = new CloudCredentialVendor(null, null, gcpCredentialVendor);
    assertThatThrownBy(
            () -> vendCredential("gs://missing/abc", Set.of(CredentialContext.Privilege.UPDATE)))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("Unknown GCS storage configuration");
  }

  @Test
  public void testVendCredentialWithExternalLocationCredential() {
    final String CREDENTIAL_ROLE_ARN = "arn:aws:iam::123456789012:role/external-location-role";
    final String S3_PATH = "s3://my-bucket/path/to/data";
    final String VENDED_ACCESS_KEY = "vendedAccessKey";
    final String VENDED_SECRET_KEY = "vendedSecretKey";
    final String VENDED_SESSION_TOKEN = "vendedSessionToken";

    // Create a CredentialDAO representing the credential associated with an external location
    CredentialDAO credentialDAO =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("test-credential")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn(CREDENTIAL_ROLE_ARN)),
            "test-user",
            SECRET_STORE);
    String expectedExternalId = credentialDAO.getAwsIamRoleResponse().getExternalId();

    // Reset the mock to override the default stub from setUp()
    reset(externalLocationUtils);
    // Mock the external location utils to return this credential for the path
    locate(Optional.of(credentialDAO));

    // No per-bucket configurations needed when using credential from external location
    when(serverProperties.getS3Configurations()).thenReturn(Map.of());
    // Return empty master config
    doReturn(S3StorageConfig.builder().build())
        .when(serverProperties)
        .getS3MasterRoleConfiguration();

    // Create a mock StsClient that captures the AssumeRoleRequest
    StsClient mockStsClient = Mockito.mock(StsClient.class);
    ArgumentCaptor<AssumeRoleRequest> requestCaptor =
        ArgumentCaptor.forClass(AssumeRoleRequest.class);
    Credentials stsCredentials =
        Credentials.builder()
            .accessKeyId(VENDED_ACCESS_KEY)
            .secretAccessKey(VENDED_SECRET_KEY)
            .sessionToken(VENDED_SESSION_TOKEN)
            .expiration(SESSION_EXPIRATION)
            .build();
    when(mockStsClient.assumeRole(requestCaptor.capture()))
        .thenReturn(AssumeRoleResponse.builder().credentials(stsCredentials).build());

    // Mock StsClient.builder() to return our mock StsClient
    StsClientBuilder mockBuilder = Mockito.mock(StsClientBuilder.class);
    when(mockBuilder.region(any())).thenReturn(mockBuilder);
    when(mockBuilder.credentialsProvider(any())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(mockStsClient);

    try (MockedStatic<StsClient> mockedStsClient = Mockito.mockStatic(StsClient.class)) {
      mockedStsClient.when(StsClient::builder).thenReturn(mockBuilder);

      // Create the AwsCredentialVendor - when it lazily initializes the master role generator,
      // it will use the mocked StsClient.builder()
      AwsCredentialVendor awsCredentialVendor = new AwsCredentialVendor(serverProperties);
      credentialsOperations = new CloudCredentialVendor(awsCredentialVendor, null, null);

      // Vend credentials - this should use the master role generator path
      TemporaryCredentials credentials =
          vendCredential(S3_PATH, Set.of(CredentialContext.Privilege.SELECT));

      // Verify the returned credentials match what the mock STS client returned
      assertThat(credentials.getAwsTempCredentials())
          .isEqualTo(
              new AwsCredentials()
                  .accessKeyId(VENDED_ACCESS_KEY)
                  .secretAccessKey(VENDED_SECRET_KEY)
                  .sessionToken(VENDED_SESSION_TOKEN));

      // Verify StsClient.assumeRole was called
      verify(mockStsClient).assumeRole(any(AssumeRoleRequest.class));

      // Verify the AssumeRoleRequest contains the correct roleArn and externalId
      // from the CredentialDAO associated with the external location
      AssumeRoleRequest capturedRequest = requestCaptor.getValue();
      assertThat(capturedRequest.roleArn()).isEqualTo(CREDENTIAL_ROLE_ARN);
      assertThat(capturedRequest.externalId()).isEqualTo(expectedExternalId);
    }
    // Closing the vendor closes the master role's STS client too, and with it the client's own
    // credentials provider, never the one create() shares with every AWS client in the JVM.
    ArgumentCaptor<AwsCredentialsProvider> provider =
        ArgumentCaptor.forClass(AwsCredentialsProvider.class);
    verify(mockBuilder).credentialsProvider(provider.capture());
    assertThat(provider.getValue())
        .isInstanceOf(DefaultCredentialsProvider.class)
        .isNotSameAs(DefaultCredentialsProvider.create());
    verify(mockStsClient, never()).close();
    credentialsOperations.close();
    verify(mockStsClient).close();
  }

  @Test
  public void testClosedVendorBuildsNoNewStsClient() {
    // A vend that would build the master role's or a bucket's STS client after close() fails,
    // since close() has already closed the clients it found.
    reset(externalLocationUtils);
    when(serverProperties.getS3Configurations())
        .thenReturn(
            Map.of(
                NormalizedURL.from("s3://storageBase"),
                S3StorageConfig.builder().region("us-west-2").awsRoleArn("roleArn").build()));
    StsClientBuilder stsClientBuilder = Mockito.mock(StsClientBuilder.class);
    AwsCredentialVendor awsCredentialVendor =
        new AwsCredentialVendor(serverProperties, () -> stsClientBuilder);
    credentialsOperations = new CloudCredentialVendor(awsCredentialVendor, null, null);
    credentialsOperations.close();
    CredentialDAO role =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("role")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")),
            "test-user",
            SECRET_STORE);
    for (Optional<CredentialDAO> credential :
        List.of(Optional.<CredentialDAO>empty(), Optional.of(role))) {
      locate(credential);
      assertThatThrownBy(
              () ->
                  vendCredential(
                      "s3://storageBase/abc", Set.of(CredentialContext.Privilege.SELECT)))
          .as(credential.isPresent() ? "master role" : "bucket")
          .isInstanceOf(BaseException.class)
          .hasMessage("The server is shutting down.")
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.UNAVAILABLE);
    }
    verify(stsClientBuilder, never()).build();
  }

  private static final String S3_ENDPOINT = "http://storage.example.com:9000";
  private static final String COMPAT_PATH = "s3://compat-bucket/data";
  // The key pair that useS3Compatible stores, as a static-key vend returns it.
  private static final AwsCredentials COMPAT_KEY_PAIR =
      new AwsCredentials().accessKeyId("key-id-1").secretAccessKey("key-value-1");
  // What every vend for COMPAT_PATH carries beside the keys: the location's endpoint, the region
  // the
  // storage reports, and virtual-hosted requests, as the location does not say otherwise.
  private static final ExternalLocationSettings COMPAT_SETTINGS =
      new ExternalLocationSettings()
          .s3Compatible(
              new S3CompatibleSettings()
                  .endpoint(S3_ENDPOINT)
                  .region(DISCOVERED_REGION)
                  .pathStyleAccess(false));

  /**
   * Makes the path lookup find {@code credential} through an external location, with the endpoint
   * {@link #S3_ENDPOINT} when the credential is S3-compatible, or no external location when empty.
   */
  private void locate(Optional<CredentialDAO> credential) {
    doReturn(
            credential.map(
                dao ->
                    new LocationCredential(
                        ExternalLocationDAO.builder()
                            .name("location")
                            .endpoint(
                                dao.getCredentialType() == CredentialType.S3_COMPATIBLE
                                    ? S3_ENDPOINT
                                    : null)
                            .build(),
                        dao)))
        .when(externalLocationUtils)
        .getExternalLocationCredentialForPath(any());
  }

  /**
   * The region is looked up, and the vend says to send requests, as the location addresses them.
   */
  @Test
  public void testS3CompatibleVendUsesTheLocationAddressingStyle() {
    for (boolean isPathStyle : List.of(true, false)) {
      CredentialDAO credentialDAO =
          useS3Compatible(
              new S3CompatibleAccessKeyRequest()
                  .accessKeyId("key-id-1")
                  .secretAccessKey("key-value-1"));
      // The same location, with the addressing style under test.
      reset(externalLocationUtils);
      doReturn(
              Optional.of(
                  new LocationCredential(
                      ExternalLocationDAO.builder()
                          .name("location")
                          .endpoint(S3_ENDPOINT)
                          .pathStyleAccess(isPathStyle)
                          .build(),
                      credentialDAO)))
          .when(externalLocationUtils)
          .getExternalLocationCredentialForPath(any());
      credentialsOperations =
          new CloudCredentialVendor(new AwsCredentialVendor(serverProperties), null, null);
      assertThat(
              vendCredential(COMPAT_PATH, CredentialContext.READ_ONLY)
                  .getExternalLocationSettings()
                  .getS3Compatible()
                  .getPathStyleAccess())
          .isEqualTo(isPathStyle);
      verify(s3BucketRegions).getS3CompatibleRegion(S3_ENDPOINT, "compat-bucket", isPathStyle);
    }
  }

  /** Points every path at an external location on S3-compatible storage with this key pair. */
  private CredentialDAO useS3Compatible(S3CompatibleAccessKeyRequest s3Compatible) {
    // A spy, so tests can check when the secret is loaded.
    CredentialDAO credentialDAO =
        spy(
            CredentialDAO.from(
                new CreateCredentialRequest()
                    .name("compat-credential")
                    .purpose(CredentialPurpose.STORAGE)
                    .s3CompatibleAccessKey(s3Compatible),
                "test-user",
                SECRET_STORE));
    reset(externalLocationUtils);
    locate(Optional.of(credentialDAO));
    when(serverProperties.getS3Configurations()).thenReturn(Map.of());
    // The master AWS identity and region must not be used for S3-compatible storage.
    doReturn(
            S3StorageConfig.builder()
                .region("us-west-2")
                .accessKey("master-key-id")
                .secretKey("master-key-value")
                .build())
        .when(serverProperties)
        .getS3MasterRoleConfiguration();
    return credentialDAO;
  }

  // AssumeRole goes to the STS endpoint, or to the location's endpoint when the credential has
  // none.
  @ParameterizedTest
  @NullSource
  @ValueSource(strings = "http://sts.storage.example.com:9000")
  public void testS3CompatibleAssumesRoleOnItsOwnStsEndpoint(String stsEndpoint) {
    final String ROLE_ARN = "arn:aws:iam::123456789012:role/compat-role";
    useS3Compatible(
        new S3CompatibleAccessKeyRequest()
            .accessKeyId("key-id-1")
            .secretAccessKey("key-value-1")
            .stsEndpoint(stsEndpoint)
            .roleArn(ROLE_ARN));

    StsClient mockStsClient = Mockito.mock(StsClient.class);
    ArgumentCaptor<AssumeRoleRequest> requestCaptor =
        ArgumentCaptor.forClass(AssumeRoleRequest.class);
    when(mockStsClient.assumeRole(requestCaptor.capture()))
        .thenReturn(
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId("vended-id")
                        .secretAccessKey("vended-value")
                        .sessionToken("vended-session")
                        .expiration(SESSION_EXPIRATION)
                        .build())
                .build());
    StsClientBuilder mockBuilder = Mockito.mock(StsClientBuilder.class);
    when(mockBuilder.region(any())).thenReturn(mockBuilder);
    when(mockBuilder.credentialsProvider(any())).thenReturn(mockBuilder);
    when(mockBuilder.endpointOverride(any())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(mockStsClient);
    ArgumentCaptor<AwsCredentialsProvider> providerCaptor =
        ArgumentCaptor.forClass(AwsCredentialsProvider.class);

    // A credential with role_arn vends sessions to clients even in the default endpoint-only
    // mode, which holds back only key pairs.
    try (MockedStatic<StsClient> mockedStsClient = Mockito.mockStatic(StsClient.class)) {
      mockedStsClient.when(StsClient::builder).thenReturn(mockBuilder);
      credentialsOperations =
          new CloudCredentialVendor(new AwsCredentialVendor(serverProperties), null, null);
      TemporaryCredentials credentials =
          vendCredential(COMPAT_PATH, Set.of(CredentialContext.Privilege.SELECT));

      assertThat(credentials.getAwsTempCredentials())
          .isEqualTo(
              new AwsCredentials()
                  .accessKeyId("vended-id")
                  .secretAccessKey("vended-value")
                  .sessionToken("vended-session"));
      assertThat(credentials.getExternalLocationSettings()).isEqualTo(COMPAT_SETTINGS);
      assertThat(credentials.getUrl()).isEqualTo(COMPAT_PATH);

      // S3-compatible STS publishes no session policy limit, so a policy longer than AWS STS
      // allows is still sent.
      vendCredential(
          COMPAT_PATH + "/" + "r".repeat(600),
          Set.of(CredentialContext.Privilege.SELECT, CredentialContext.Privilege.UPDATE));
      assertThat(requestCaptor.getValue().policy().length()).isGreaterThan(2048);
    }
    assertThat(requestCaptor.getAllValues())
        .hasSize(2)
        .allSatisfy(
            request -> {
              assertThat(request.roleArn()).isEqualTo(ROLE_ARN);
              assertThat(request.policy()).contains("arn:aws:s3:::compat-bucket/data");
              assertThat(signingKeyId(request)).isEqualTo("key-id-1");
              assertThat(signer(request).resolveCredentials().secretAccessKey())
                  .isEqualTo("key-value-1");
            });
    verify(mockBuilder)
        .endpointOverride(URI.create(stsEndpoint == null ? S3_ENDPOINT : stsEndpoint));
    // STS runs on the storage, so AssumeRole is signed with the storage's region.
    verify(mockBuilder).region(Region.of(DISCOVERED_REGION));
    // The client holds no keys; the request is signed with the credential's key pair.
    verify(mockBuilder).credentialsProvider(providerCaptor.capture());
    assertThat(providerCaptor.getValue()).isInstanceOf(AnonymousCredentialsProvider.class);
    // Closing the vendor, as the server does on shutdown, closes its STS client. A call after that
    // uses a client of its own, which it closes too.
    verify(mockStsClient, never()).close();
    credentialsOperations.close();
    verify(mockStsClient).close();
    // A failed close of that client is logged, and the call keeps its credentials.
    doThrow(new IllegalStateException("close failed")).when(mockStsClient).close();
    try (MockedStatic<StsClient> mockedStsClient = Mockito.mockStatic(StsClient.class)) {
      mockedStsClient.when(StsClient::builder).thenReturn(mockBuilder);
      assertThat(
              vendCredential(COMPAT_PATH, Set.of(CredentialContext.Privilege.SELECT))
                  .getAwsTempCredentials()
                  .getAccessKeyId())
          .isEqualTo("vended-id");
    }
    verify(mockStsClient, times(2)).close();
  }

  // A per-bucket config with s3.endpoint.N assumes its role at that endpoint, signed with its own
  // key pair, and vends the endpoint, its configured region and path-style requests; without one,
  // AWS STS and no settings.
  @ParameterizedTest
  @NullSource
  @ValueSource(strings = S3_ENDPOINT)
  public void testPerBucketEndpointAssumesRoleAndIsVended(String endpoint) {
    final String ROLE_ARN = "arn:aws:iam::000000000000:role/bucket-role";
    when(serverProperties.getS3Configurations())
        .thenReturn(
            Map.of(
                NormalizedURL.from("s3://compat-bucket"),
                S3StorageConfig.builder()
                    .bucketPath("s3://compat-bucket")
                    .region("us-east-1")
                    .awsRoleArn(ROLE_ARN)
                    .accessKey("bucket-key-id")
                    .secretKey("bucket-key-value")
                    .endpoint(endpoint)
                    .stsEndpoint(endpoint)
                    .build()));
    StsClient mockStsClient = Mockito.mock(StsClient.class);
    ArgumentCaptor<AssumeRoleRequest> requestCaptor =
        ArgumentCaptor.forClass(AssumeRoleRequest.class);
    when(mockStsClient.assumeRole(requestCaptor.capture()))
        .thenReturn(
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId("vended-id")
                        .secretAccessKey("vended-value")
                        .sessionToken("vended-session")
                        .expiration(SESSION_EXPIRATION)
                        .build())
                .build());
    StsClientBuilder mockBuilder = Mockito.mock(StsClientBuilder.class);
    when(mockBuilder.region(any())).thenReturn(mockBuilder);
    when(mockBuilder.credentialsProvider(any())).thenReturn(mockBuilder);
    lenient().when(mockBuilder.endpointOverride(any())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(mockStsClient);
    credentialsOperations =
        new CloudCredentialVendor(
            new AwsCredentialVendor(serverProperties, () -> mockBuilder), null, null);

    TemporaryCredentials credentials =
        vendCredential(COMPAT_PATH, Set.of(CredentialContext.Privilege.SELECT));

    assertThat(credentials.getAwsTempCredentials().getSessionToken()).isEqualTo("vended-session");
    assertThat(requestCaptor.getValue().roleArn()).isEqualTo(ROLE_ARN);
    verify(mockBuilder).region(Region.US_EAST_1);
    ArgumentCaptor<AwsCredentialsProvider> providerCaptor =
        ArgumentCaptor.forClass(AwsCredentialsProvider.class);
    verify(mockBuilder).credentialsProvider(providerCaptor.capture());
    assertThat(providerCaptor.getValue().resolveCredentials().accessKeyId())
        .isEqualTo("bucket-key-id");
    // The configured region is used rather than looked up.
    verifyNoInteractions(s3BucketRegions);
    if (endpoint == null) {
      verify(mockBuilder, never()).endpointOverride(any());
      assertThat(credentials.getExternalLocationSettings()).isNull();
    } else {
      verify(mockBuilder).endpointOverride(URI.create(endpoint));
      assertThat(credentials.getExternalLocationSettings())
          .isEqualTo(
              new ExternalLocationSettings()
                  .s3Compatible(
                      new S3CompatibleSettings()
                          .endpoint(endpoint)
                          .region("us-east-1")
                          .pathStyleAccess(true)));
    }
  }

  private static AwsCredentialsProvider signer(AssumeRoleRequest request) {
    return request
        .overrideConfiguration()
        .flatMap(AwsRequestOverrideConfiguration::credentialsProvider)
        .orElseThrow();
  }

  private static String signingKeyId(AssumeRoleRequest request) {
    return signer(request).resolveCredentials().accessKeyId();
  }

  @Test
  public void testS3CompatibleStsGeneratorPerSigningRegion() {
    // One credential used for storage in two regions gets an STS client for each.
    useS3Compatible(
        new S3CompatibleAccessKeyRequest()
            .accessKeyId("key-id-1")
            .secretAccessKey("key-value-1")
            .stsEndpoint("http://storage.example.com:9000")
            .roleArn("arn:aws:iam::123456789012:role/compat-role"));
    StsClient mockStsClient = Mockito.mock(StsClient.class);
    when(mockStsClient.assumeRole(any(AssumeRoleRequest.class)))
        .thenReturn(
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId("vended-id")
                        .secretAccessKey("v")
                        .sessionToken("t")
                        .expiration(SESSION_EXPIRATION)
                        .build())
                .build());
    StsClientBuilder mockBuilder = Mockito.mock(StsClientBuilder.class);
    when(mockBuilder.region(any())).thenReturn(mockBuilder);
    when(mockBuilder.credentialsProvider(any())).thenReturn(mockBuilder);
    when(mockBuilder.endpointOverride(any())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(mockStsClient);
    when(s3BucketRegions.getS3CompatibleRegion(any(), any(), anyBoolean()))
        .thenReturn("region-a", "region-b", "region-a");

    try (MockedStatic<StsClient> mockedStsClient = Mockito.mockStatic(StsClient.class)) {
      mockedStsClient.when(StsClient::builder).thenReturn(mockBuilder);
      credentialsOperations =
          new CloudCredentialVendor(new AwsCredentialVendor(serverProperties), null, null);
      for (int i = 0; i < 3; i++) {
        vendCredential(COMPAT_PATH, CredentialContext.READ_ONLY);
      }
    }
    verify(mockBuilder).region(Region.of("region-a"));
    verify(mockBuilder).region(Region.of("region-b"));
    verify(mockBuilder, times(2)).build();
  }

  @Test
  public void testS3CompatiblePrnRoleVendsWithPrnSessionPolicy() {
    String rolePrn = "prn::iam:array-id/local:obj-account-id/42:role/vend";
    String stsEndpoint = "https://sts.flashblade.example.com";
    useS3Compatible(
        new S3CompatibleAccessKeyRequest()
            .accessKeyId("key-id-1")
            .secretAccessKey("key-value-1")
            .stsEndpoint(stsEndpoint)
            .roleArn(rolePrn));
    StsClient mockStsClient = Mockito.mock(StsClient.class);
    ArgumentCaptor<AssumeRoleRequest> requestCaptor =
        ArgumentCaptor.forClass(AssumeRoleRequest.class);
    when(mockStsClient.assumeRole(requestCaptor.capture()))
        .thenReturn(
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId("vended-id")
                        .secretAccessKey("vended-value")
                        .sessionToken("vended-session")
                        .expiration(SESSION_EXPIRATION)
                        .build())
                .build());
    StsClientBuilder mockBuilder = Mockito.mock(StsClientBuilder.class);
    when(mockBuilder.region(any())).thenReturn(mockBuilder);
    when(mockBuilder.credentialsProvider(any())).thenReturn(mockBuilder);
    when(mockBuilder.endpointOverride(any())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(mockStsClient);

    try (MockedStatic<StsClient> mockedStsClient = Mockito.mockStatic(StsClient.class)) {
      mockedStsClient.when(StsClient::builder).thenReturn(mockBuilder);
      credentialsOperations =
          new CloudCredentialVendor(new AwsCredentialVendor(serverProperties), null, null);
      TemporaryCredentials credentials =
          vendCredential(COMPAT_PATH, Set.of(CredentialContext.Privilege.UPDATE));
      assertThat(credentials.getAwsTempCredentials().getAccessKeyId()).isEqualTo("vended-id");
    }

    AssumeRoleRequest assumeRoleRequest = requestCaptor.getValue();
    assertThat(assumeRoleRequest.roleArn()).isEqualTo(rolePrn);
    assertThat(assumeRoleRequest.policy())
        .contains("\"prn::s3:array-id/local:obj-account-id/42:compat-bucket/data/*\"")
        .contains("\"prn::s3:array-id/local:obj-account-id/42:compat-bucket/data\"")
        .contains("\"prn::s3:array-id/local:obj-account-id/42:compat-bucket\"")
        .doesNotContain("arn:")
        .doesNotContain("kms:");
    verify(mockBuilder).endpointOverride(URI.create(stsEndpoint));
  }

  @Test
  public void testS3CompatibleSignsWithTheCredentialVersionItRead() {
    String stsEndpoint = "http://storage.example.com:9000";
    String roleArn = "arn:aws:iam::123456789012:role/compat-role";
    CredentialDAO credentialDAO =
        useS3Compatible(
            new S3CompatibleAccessKeyRequest()
                .accessKeyId("key-id-1")
                .secretAccessKey("key-value-1")
                .stsEndpoint(stsEndpoint)
                .roleArn(roleArn));
    // The same credential as a request read it before the updates below.
    S3CompatibleAccessKeyRequest firstVersion =
        new S3CompatibleAccessKeyRequest()
            .accessKeyId("key-id-1")
            .secretAccessKey("key-value-1")
            .stsEndpoint(stsEndpoint)
            .roleArn(roleArn);
    CredentialDAO earlierRead =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("compat-credential")
                .purpose(CredentialPurpose.STORAGE)
                .s3CompatibleAccessKey(firstVersion),
            "test-user",
            SECRET_STORE);
    // Stored again under the credential's id, which the stored value is bound to.
    earlierRead.setId(credentialDAO.getId());
    earlierRead.setS3CompatibleAccessKey(firstVersion, SECRET_STORE);
    List<StsClient> clients = List.of(Mockito.mock(StsClient.class), Mockito.mock(StsClient.class));
    List<AssumeRoleRequest> requests = new ArrayList<>();
    for (StsClient client : clients) {
      when(client.assumeRole(any(AssumeRoleRequest.class)))
          .thenAnswer(
              invocation -> {
                requests.add(invocation.getArgument(0));
                return AssumeRoleResponse.builder()
                    .credentials(
                        Credentials.builder()
                            .accessKeyId("vended-id")
                            .secretAccessKey("v")
                            .sessionToken("t")
                            .expiration(SESSION_EXPIRATION)
                            .build())
                    .build();
              });
    }
    StsClientBuilder mockBuilder = Mockito.mock(StsClientBuilder.class);
    when(mockBuilder.region(any())).thenReturn(mockBuilder);
    when(mockBuilder.credentialsProvider(any())).thenReturn(mockBuilder);
    when(mockBuilder.endpointOverride(any())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(clients.get(0), clients.get(1));

    try (MockedStatic<StsClient> mockedStsClient = Mockito.mockStatic(StsClient.class)) {
      mockedStsClient.when(StsClient::builder).thenReturn(mockBuilder);
      credentialsOperations =
          new CloudCredentialVendor(new AwsCredentialVendor(serverProperties), null, null);
      vendCredential(COMPAT_PATH, CredentialContext.READ_ONLY);

      // A new key pair needs no new client: the request carries it.
      credentialDAO.setS3CompatibleAccessKey(
          new S3CompatibleAccessKeyRequest()
              .accessKeyId("key-id-2")
              .secretAccessKey("key-value-2")
              .stsEndpoint(stsEndpoint)
              .roleArn(roleArn),
          SECRET_STORE);
      vendCredential(COMPAT_PATH, CredentialContext.READ_ONLY);

      // A request that read the credential before that update signs with the key pair it read.
      locate(Optional.of(earlierRead));
      vendCredential(COMPAT_PATH, CredentialContext.READ_ONLY);

      // Another STS endpoint gets its own client, and the request goes there with its own keys.
      credentialDAO.setS3CompatibleAccessKey(
          new S3CompatibleAccessKeyRequest()
              .accessKeyId("key-id-3")
              .secretAccessKey("key-value-3")
              .stsEndpoint("http://sts.other.example.com:9000")
              .roleArn(roleArn),
          SECRET_STORE);
      locate(Optional.of(credentialDAO));
      vendCredential(COMPAT_PATH, CredentialContext.READ_ONLY);
    }
    assertThat(requests.stream().map(CloudCredentialVendorTest::signingKeyId))
        .containsExactly("key-id-1", "key-id-2", "key-id-1", "key-id-3");
    verify(mockBuilder, times(2)).build();
    verify(mockBuilder).endpointOverride(URI.create("http://storage.example.com:9000"));
    verify(mockBuilder).endpointOverride(URI.create("http://sts.other.example.com:9000"));
    verify(clients.get(0), times(3)).assumeRole(any(AssumeRoleRequest.class));
    verify(clients.get(1)).assumeRole(any(AssumeRoleRequest.class));
    verify(clients.get(0), never()).close();
  }

  @Test
  public void testS3CompatibleStsFailureReturnsGeneralError() {
    useS3Compatible(
        new S3CompatibleAccessKeyRequest()
            .accessKeyId("key-id-1")
            .secretAccessKey("key-value-1")
            .stsEndpoint("http://sts.storage.example.com:9000")
            .roleArn("arn:aws:iam::123456789012:role/compat-role"));
    StsClient mockStsClient = Mockito.mock(StsClient.class);
    when(mockStsClient.assumeRole(any(AssumeRoleRequest.class)))
        .thenThrow(
            StsException.builder()
                .message("invalid condition key 'kms:ViaService'")
                .statusCode(400)
                .build())
        // An STS other than AWS may answer without credentials, or with an empty element.
        .thenReturn(AssumeRoleResponse.builder().build())
        .thenReturn(AssumeRoleResponse.builder().credentials(Credentials.builder().build()).build())
        // A session without an expiration would never be renewed, and a blank key is no key.
        .thenReturn(
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId("id")
                        .secretAccessKey("v")
                        .sessionToken("t")
                        .build())
                .build())
        .thenReturn(
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId(" ")
                        .secretAccessKey("v")
                        .sessionToken("t")
                        .expiration(SESSION_EXPIRATION)
                        .build())
                .build());
    StsClientBuilder mockBuilder = Mockito.mock(StsClientBuilder.class);
    when(mockBuilder.region(any())).thenReturn(mockBuilder);
    when(mockBuilder.credentialsProvider(any())).thenReturn(mockBuilder);
    when(mockBuilder.endpointOverride(any())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(mockStsClient);

    try (MockedStatic<StsClient> mockedStsClient = Mockito.mockStatic(StsClient.class)) {
      mockedStsClient.when(StsClient::builder).thenReturn(mockBuilder);
      credentialsOperations =
          new CloudCredentialVendor(new AwsCredentialVendor(serverProperties), null, null);

      // The storage's response text stays in the server log.
      assertThatThrownBy(
              () -> vendCredential(COMPAT_PATH, Set.of(CredentialContext.Privilege.SELECT)))
          .isInstanceOf(BaseException.class)
          .hasMessage("Failed to vend temporary storage credentials.")
          .hasCauseInstanceOf(StsException.class);
      for (int i = 0; i < 4; i++) {
        assertThatThrownBy(
                () -> vendCredential(COMPAT_PATH, Set.of(CredentialContext.Privilege.SELECT)))
            .isInstanceOf(BaseException.class)
            .hasMessage("Failed to vend temporary storage credentials.");
      }
    }
  }

  @Test
  public void testUnreadableSecretReturnsGeneralError() {
    // The reason names the server's key, so the caller gets the general error; the server logs it.
    useS3Compatible(
        new S3CompatibleAccessKeyRequest().accessKeyId("key-id-1").secretAccessKey("key-value-1"));
    when(serverProperties.getS3CompatibleStaticKeyVending())
        .thenReturn(S3CompatibleStaticKeyVending.STATIC_KEY);
    when(serverProperties.get(ServerProperties.Property.CREDENTIAL_ENCRYPTION_KEY))
        .thenReturn(Base64.getEncoder().encodeToString(new byte[32]));
    credentialsOperations =
        new CloudCredentialVendor(new AwsCredentialVendor(serverProperties), null, null);

    assertThatThrownBy(() -> vendCredential(COMPAT_PATH, CredentialContext.READ_ONLY))
        .isInstanceOf(BaseException.class)
        .hasMessage("Failed to vend temporary storage credentials.")
        .cause()
        .hasMessageContaining("encrypted with key");
  }

  // The bucket is checked as written, before the region lookup, also for endpoint-only vends.
  @Test
  public void testS3CompatibleEscapedBucketIsRefusedBeforeTheRegionLookup() {
    useS3Compatible(
        new S3CompatibleAccessKeyRequest().accessKeyId("key-id-1").secretAccessKey("key-value-1"));
    credentialsOperations =
        new CloudCredentialVendor(new AwsCredentialVendor(serverProperties), null, null);

    assertThatThrownBy(
            () ->
                vendCredential(
                    "s3://%63ompat-bucket/data", Set.of(CredentialContext.Privilege.SELECT)))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
    verify(s3BucketRegions, never()).getS3CompatibleRegion(any(), any(), anyBoolean());
  }

  @Test
  public void testS3CompatibleLocationWithoutAnEndpointIsNotVended() {
    // Creating and updating a location require the endpoint; a row without one is the server's
    // own inconsistency, and vending keys without an endpoint would send them to AWS S3.
    CredentialDAO credentialDAO =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("compat-credential")
                .purpose(CredentialPurpose.STORAGE)
                .s3CompatibleAccessKey(
                    new S3CompatibleAccessKeyRequest()
                        .accessKeyId("key-id-1")
                        .secretAccessKey("key-value-1")),
            "test-user",
            SECRET_STORE);
    reset(externalLocationUtils);
    doReturn(
            Optional.of(
                new LocationCredential(
                    ExternalLocationDAO.builder().name("location").build(), credentialDAO)))
        .when(externalLocationUtils)
        .getExternalLocationCredentialForPath(any());

    assertThatThrownBy(() -> vendCredential(COMPAT_PATH, CredentialContext.READ_ONLY))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "External location 'location' has an s3_compatible_access_key credential but no"
                + " endpoint.")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INTERNAL);
    verify(s3BucketRegions, never()).getS3CompatibleRegion(any(), any(), anyBoolean());
  }

  private record StaticKeyCase(
      S3CompatibleStaticKeyVending mode, CredentialUse use, AwsCredentials expected) {}

  @Test
  public void testS3CompatibleWithoutAssumeRoleVendsPerServerMode() {
    List<StaticKeyCase> cases =
        List.of(
            // Clients get only the location's settings, and use their own keys.
            new StaticKeyCase(
                S3CompatibleStaticKeyVending.ENDPOINT_ONLY,
                CredentialUse.CLIENT,
                /* expected= */ null),
            new StaticKeyCase(
                S3CompatibleStaticKeyVending.STATIC_KEY, CredentialUse.CLIENT, COMPAT_KEY_PAIR),
            // The server, and the storage cleanup it runs, always need usable keys.
            new StaticKeyCase(
                S3CompatibleStaticKeyVending.ENDPOINT_ONLY, CredentialUse.SERVER, COMPAT_KEY_PAIR),
            new StaticKeyCase(
                S3CompatibleStaticKeyVending.STATIC_KEY, CredentialUse.SERVER, COMPAT_KEY_PAIR),
            new StaticKeyCase(
                S3CompatibleStaticKeyVending.ENDPOINT_ONLY,
                CredentialUse.cleanup(UUID.randomUUID()),
                COMPAT_KEY_PAIR),
            new StaticKeyCase(
                S3CompatibleStaticKeyVending.STATIC_KEY,
                CredentialUse.cleanup(UUID.randomUUID()),
                COMPAT_KEY_PAIR));
    for (StaticKeyCase c : cases) {
      when(serverProperties.getS3CompatibleStaticKeyVending()).thenReturn(c.mode());
      CredentialDAO credentialDAO =
          useS3Compatible(
              new S3CompatibleAccessKeyRequest()
                  .accessKeyId("key-id-1")
                  .secretAccessKey("key-value-1"));
      credentialsOperations =
          new CloudCredentialVendor(new AwsCredentialVendor(serverProperties), null, null);
      StorageCredentialVendor vendor =
          new StorageCredentialVendorImpl(
              credentialsOperations, externalLocationUtils, serverProperties, s3BucketRegions);
      long before = System.currentTimeMillis();
      TemporaryCredentials credentials =
          vendor.vendCredential(
              NormalizedURL.from(COMPAT_PATH), CredentialContext.READ_ONLY, c.use());

      assertThat(credentials.getAwsTempCredentials()).as(c.toString()).isEqualTo(c.expected());
      assertThat(credentials.getExternalLocationSettings())
          .as(c.toString())
          .isEqualTo(COMPAT_SETTINGS);
      assertThat(credentials.getUrl()).as(c.toString()).isEqualTo(COMPAT_PATH);
      // Only a vend that returns the key pair loads the secret from its store.
      verify(credentialDAO, times(c.expected() == null ? 0 : 1)).getS3SecretAccessKey(any());
      // What every caller gets, the key pair or only the location's settings, carries the lifetime
      // of an STS session, so it vends again and picks up an updated key pair or endpoint.
      long lifetime = Duration.ofHours(1).toMillis();
      assertThat(credentials.getExpirationTime())
          .as(c.toString())
          .isBetween(before + lifetime, System.currentTimeMillis() + lifetime);
    }
  }

  private CachingCloudCredentialVendor s3CompatibleCache() {
    when(serverProperties.getStorageCredentialCacheMaxAge()).thenReturn(Duration.ofMinutes(30));
    when(serverProperties.getStorageCredentialCacheMaxSize()).thenReturn(100);
    return spy(
        new CachingCloudCredentialVendor(
            serverProperties, new UnityCatalogMetrics(new SimpleMeterRegistry())));
  }

  // The server and a static-key client share one cached vend: the secret is loaded once, and the
  // hit returns the key pair with the same expiration.
  @Test
  public void testS3CompatibleKeyPairVendIsSharedByServerAndClient() {
    when(serverProperties.getS3CompatibleStaticKeyVending())
        .thenReturn(S3CompatibleStaticKeyVending.STATIC_KEY);
    CredentialDAO shared =
        useS3Compatible(
            new S3CompatibleAccessKeyRequest()
                .accessKeyId("key-id-1")
                .secretAccessKey("key-value-1"));
    StorageCredentialVendor cached =
        new StorageCredentialVendorImpl(
            s3CompatibleCache(), externalLocationUtils, serverProperties, s3BucketRegions);
    long before = System.currentTimeMillis();
    TemporaryCredentials server =
        cached.vendCredential(
            NormalizedURL.from(COMPAT_PATH), CredentialContext.READ_ONLY, CredentialUse.SERVER);
    long lifetime = Duration.ofHours(1).toMillis();
    assertThat(server.getAwsTempCredentials()).isEqualTo(COMPAT_KEY_PAIR);
    assertThat(server.getExpirationTime())
        .isBetween(before + lifetime, System.currentTimeMillis() + lifetime);

    TemporaryCredentials client =
        cached.vendCredential(
            NormalizedURL.from(COMPAT_PATH), CredentialContext.READ_ONLY, CredentialUse.CLIENT);
    assertThat(client.getAwsTempCredentials()).isEqualTo(COMPAT_KEY_PAIR);
    assertThat(client.getExpirationTime()).isEqualTo(server.getExpirationTime());
    verify(shared, times(1)).getS3SecretAccessKey(any());
  }

  // In endpoint-only mode a client never gets the key pair that the server's vend cached: its
  // requests return before the cache.
  @Test
  public void testS3CompatibleEndpointOnlyClientBypassesTheCache() {
    when(serverProperties.getS3CompatibleStaticKeyVending())
        .thenReturn(S3CompatibleStaticKeyVending.ENDPOINT_ONLY);
    CredentialDAO endpointOnly =
        useS3Compatible(
            new S3CompatibleAccessKeyRequest()
                .accessKeyId("key-id-1")
                .secretAccessKey("key-value-1"));
    CachingCloudCredentialVendor cache = s3CompatibleCache();
    StorageCredentialVendor endpointOnlyVendor =
        new StorageCredentialVendorImpl(
            cache, externalLocationUtils, serverProperties, s3BucketRegions);
    for (CredentialUse use :
        List.of(CredentialUse.CLIENT, CredentialUse.SERVER, CredentialUse.CLIENT)) {
      TemporaryCredentials vended =
          endpointOnlyVendor.vendCredential(
              NormalizedURL.from(COMPAT_PATH), CredentialContext.READ_ONLY, use);
      // A client gets only the location's settings; everyone gets them.
      assertThat(vended.getAwsTempCredentials())
          .as(use.toString())
          .isEqualTo(use == CredentialUse.CLIENT ? null : COMPAT_KEY_PAIR);
      assertThat(vended.getExternalLocationSettings())
          .as(use.toString())
          .isEqualTo(COMPAT_SETTINGS);
    }
    verify(cache, times(1)).vendCredential(any());
    verify(endpointOnly, times(1)).getS3SecretAccessKey(any());
  }

  @Test
  public void testGovCloudRoleArnUsesAwsUsGovS3ArnsInSessionPolicy() throws Exception {
    final String CREDENTIAL_ROLE_ARN =
        "arn:aws-us-gov:iam::123456789012:role/external-location-role";
    final String S3_PATH = "s3://gov-bucket/path/to/data";

    CredentialDAO credentialDAO =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("test-credential")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn(CREDENTIAL_ROLE_ARN)),
            "test-user",
            SECRET_STORE);

    reset(externalLocationUtils);
    locate(Optional.of(credentialDAO));

    when(serverProperties.getS3Configurations()).thenReturn(Map.of());
    // Master region intentionally commercial: the assumed role ARN must still select aws-us-gov.
    doReturn(S3StorageConfig.builder().region("us-east-1").build())
        .when(serverProperties)
        .getS3MasterRoleConfiguration();

    StsClient mockStsClient = Mockito.mock(StsClient.class);
    ArgumentCaptor<AssumeRoleRequest> requestCaptor =
        ArgumentCaptor.forClass(AssumeRoleRequest.class);
    Credentials stsCredentials =
        Credentials.builder()
            .accessKeyId("vendedAccessKey")
            .secretAccessKey("vendedSecretKey")
            .sessionToken("vendedSessionToken")
            .expiration(SESSION_EXPIRATION)
            .build();
    when(mockStsClient.assumeRole(requestCaptor.capture()))
        .thenReturn(AssumeRoleResponse.builder().credentials(stsCredentials).build());

    StsClientBuilder mockBuilder = Mockito.mock(StsClientBuilder.class);
    when(mockBuilder.region(any())).thenReturn(mockBuilder);
    when(mockBuilder.credentialsProvider(any())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(mockStsClient);

    try (MockedStatic<StsClient> mockedStsClient = Mockito.mockStatic(StsClient.class)) {
      mockedStsClient.when(StsClient::builder).thenReturn(mockBuilder);

      AwsCredentialVendor awsCredentialVendor = new AwsCredentialVendor(serverProperties);
      credentialsOperations = new CloudCredentialVendor(awsCredentialVendor, null, null);

      vendCredential(S3_PATH, Set.of(CredentialContext.Privilege.SELECT));

      AssumeRoleRequest capturedRequest = requestCaptor.getValue();
      assertThat(capturedRequest.policy())
          .contains("arn:aws-us-gov:s3:::gov-bucket")
          .doesNotContain("arn:aws:s3:::gov-bucket");
      assertThat(
              new ObjectMapper()
                  .readTree(capturedRequest.policy())
                  .findPath("kms:ViaService")
                  .asText())
          .isEqualTo("s3.*.amazonaws.com");
    }
  }
}
