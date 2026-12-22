package io.unitycatalog.server.base.credential;

import static io.unitycatalog.server.utils.TestUtils.COMMENT;
import static io.unitycatalog.server.utils.TestUtils.COMMENT2;
import static io.unitycatalog.server.utils.TestUtils.TEST_AWS_MASTER_ROLE_ARN;
import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.AwsIamRoleRequest;
import io.unitycatalog.client.model.AzureServicePrincipalRequest;
import io.unitycatalog.client.model.AzureServicePrincipalResponse;
import io.unitycatalog.client.model.CreateCredentialRequest;
import io.unitycatalog.client.model.CreateExternalLocation;
import io.unitycatalog.client.model.CredentialInfo;
import io.unitycatalog.client.model.CredentialPurpose;
import io.unitycatalog.client.model.ExternalLocationInfo;
import io.unitycatalog.client.model.GcpServiceAccountKeyRequest;
import io.unitycatalog.client.model.GcpServiceAccountKeyResponse;
import io.unitycatalog.client.model.S3CompatibleAccessKeyRequest;
import io.unitycatalog.client.model.S3CompatibleAccessKeyResponse;
import io.unitycatalog.client.model.UpdateCredentialRequest;
import io.unitycatalog.client.model.UpdateExternalLocation;
import io.unitycatalog.server.base.BaseCRUDTest;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.externallocation.ExternalLocationOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public abstract class BaseCredentialCRUDTest extends BaseCRUDTest {
  private static final String CREDENTIAL_NAME = "uc_testcredential";
  private static final String NEW_CREDENTIAL_NAME = CREDENTIAL_NAME + "_new";
  private static final String DUMMY_ROLE_ARN = "arn:aws:iam::123456789012:role/role-name";
  private static final String NEW_ROLE_ARN = "arn:aws:iam::987654321098:role/new-role-name";
  public static final String NOT_AN_HTTP_URL =
      " must be an http or https URL with a host (a host name holds only letters, digits, '-'"
          + " and '.') and, if any, a port from 1 to 65535.";
  private static final String EXTERNAL_LOCATION_NAME = "uc_testexternallocation";
  private static final String URL = "s3://unitycatalog-test";
  protected CredentialOperations credentialOperations;
  protected ExternalLocationOperations externalLocationOperations;

  protected abstract CredentialOperations createCredentialOperations(ServerConfig config);

  protected abstract ExternalLocationOperations createExternalLocationOperations(
      ServerConfig config);

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(
        ServerProperties.Property.AWS_MASTER_ROLE_ARN.getKey(), TEST_AWS_MASTER_ROLE_ARN);
    setCredentialEncryptionKey();
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    credentialOperations = createCredentialOperations(serverConfig);
    externalLocationOperations = createExternalLocationOperations(serverConfig);
  }

  @Test
  public void testStorageCredentialCRUD() throws ApiException {
    // Create a storage credential
    CreateCredentialRequest createCredentialRequest =
        new CreateCredentialRequest()
            .name(CREDENTIAL_NAME)
            .comment(COMMENT)
            .purpose(CredentialPurpose.STORAGE)
            .awsIamRole(new AwsIamRoleRequest().roleArn(DUMMY_ROLE_ARN));

    CredentialInfo credentialInfo = credentialOperations.createCredential(createCredentialRequest);
    assertThat(credentialInfo.getName()).isEqualTo(CREDENTIAL_NAME);
    assertThat(credentialInfo.getComment()).isEqualTo(COMMENT);
    assertThat(credentialInfo.getPurpose()).isEqualTo(CredentialPurpose.STORAGE);
    assertThat(credentialInfo.getAwsIamRole().getRoleArn()).isEqualTo(DUMMY_ROLE_ARN);
    assertThat(credentialInfo.getAwsIamRole().getExternalId()).isNotEmpty();
    assertDoesNotThrow(() -> UUID.fromString(credentialInfo.getAwsIamRole().getExternalId()));
    assertThat(credentialInfo.getAwsIamRole().getUnityCatalogIamArn())
        .isEqualTo(TEST_AWS_MASTER_ROLE_ARN);

    // List storage credentials
    assertThat(credentialOperations.listCredentials(Optional.empty(), CredentialPurpose.STORAGE))
        .contains(credentialInfo);

    // Get storage credential
    assertThat(credentialOperations.getCredential(CREDENTIAL_NAME)).isEqualTo(credentialInfo);

    // Update storage credential
    UpdateCredentialRequest updateCredentialRequest =
        new UpdateCredentialRequest()
            .newName(NEW_CREDENTIAL_NAME)
            .comment(COMMENT2)
            .awsIamRole(new AwsIamRoleRequest().roleArn(NEW_ROLE_ARN));

    CredentialInfo updatedCredentialInfo =
        credentialOperations.updateCredential(CREDENTIAL_NAME, updateCredentialRequest);
    assertThat(updatedCredentialInfo.getName()).isEqualTo(NEW_CREDENTIAL_NAME);
    assertThat(updatedCredentialInfo.getComment()).isEqualTo(COMMENT2);
    assertThat(updatedCredentialInfo.getAwsIamRole().getRoleArn()).isEqualTo(NEW_ROLE_ARN);
    assertThat(updatedCredentialInfo.getAwsIamRole().getExternalId()).isNotEmpty();
    assertDoesNotThrow(
        () -> UUID.fromString(updatedCredentialInfo.getAwsIamRole().getExternalId()));
    assertThat(updatedCredentialInfo.getAwsIamRole().getExternalId())
        .isNotEqualTo(credentialInfo.getAwsIamRole().getExternalId());
    assertThat(updatedCredentialInfo.getAwsIamRole().getUnityCatalogIamArn())
        .isEqualTo(TEST_AWS_MASTER_ROLE_ARN);

    // Repeating the role keeps the external ID that the role's trust policy names.
    UpdateCredentialRequest sameRole =
        new UpdateCredentialRequest().awsIamRole(new AwsIamRoleRequest().roleArn(NEW_ROLE_ARN));
    assertThat(credentialOperations.updateCredential(NEW_CREDENTIAL_NAME, sameRole).getAwsIamRole())
        .isEqualTo(updatedCredentialInfo.getAwsIamRole());

    // Delete storage credential
    credentialOperations.deleteCredential(NEW_CREDENTIAL_NAME, Optional.empty());
    assertThatThrownBy(() -> credentialOperations.getCredential(NEW_CREDENTIAL_NAME))
        .isInstanceOf(ApiException.class);
  }

  @Test
  public void testS3CompatibleCredential() throws ApiException {
    List<InvalidCreate> invalidCreates =
        List.of(
            new InvalidCreate(
                request(keyPair()).awsIamRole(new AwsIamRoleRequest().roleArn(DUMMY_ROLE_ARN)),
                "Specify exactly one of aws_iam_role, s3_compatible_access_key,"
                    + " gcp_service_account_key and azure_service_principal."),
            new InvalidCreate(
                request(null),
                "Specify exactly one of aws_iam_role, s3_compatible_access_key,"
                    + " gcp_service_account_key and azure_service_principal."),
            new InvalidCreate(
                request(keyPair().roleArn("uc-tables")),
                "s3_compatible_access_key.role_arn must be the ARN of the role to assume, such as"
                    + " arn:aws:iam:::role/uc-tables."),
            new InvalidCreate(
                request(keyPair().roleArn("")),
                "s3_compatible_access_key.role_arn must be the ARN of the role to assume"),
            new InvalidCreate(
                request(keyPair().accessKeyId(null)),
                "s3_compatible_access_key.access_key_id is required."),
            new InvalidCreate(
                request(keyPair().secretAccessKey(null)),
                "s3_compatible_access_key.secret_access_key is required."),
            // STS is on only with role_arn; an endpoint alone would turn on nothing.
            new InvalidCreate(
                request(keyPair().stsEndpoint("https://sts.example.com")),
                "s3_compatible_access_key.sts_endpoint is allowed only with role_arn."),
            // The endpoint forms of the location's endpoint (BaseExternalLocationCRUDTest) apply.
            new InvalidCreate(
                request(keyPair().stsEndpoint("storage.example.com").roleArn(DUMMY_ROLE_ARN)),
                "Invalid s3_compatible_access_key.sts_endpoint:" + NOT_AN_HTTP_URL),
            new InvalidCreate(
                request(
                    keyPair().stsEndpoint("https://sts.example.com/sts/").roleArn(DUMMY_ROLE_ARN)),
                "Invalid s3_compatible_access_key.sts_endpoint: must be"
                    + " http[s]://host[:port], without a path."),
            new InvalidCreate(
                request(
                    keyPair()
                        .stsEndpoint("https://sts.example.com/?token=value")
                        .roleArn(DUMMY_ROLE_ARN)),
                "Invalid s3_compatible_access_key.sts_endpoint: must not contain user"
                    + " info, a query or a fragment."));
    for (InvalidCreate c : invalidCreates) {
      assertApiException(
          () -> credentialOperations.createCredential(c.request()),
          ErrorCode.INVALID_ARGUMENT,
          c.error());
    }

    // Without role_arn, the key pair is the credential's only identity.
    CredentialInfo created = credentialOperations.createCredential(request(keyPair()));
    assertThat(created.getS3CompatibleAccessKey())
        .isEqualTo(new S3CompatibleAccessKeyResponse().accessKeyId("key-id-1"));
    assertThat(created.getAwsIamRole()).isNull();
    assertThat(credentialOperations.getCredential(CREDENTIAL_NAME)).isEqualTo(created);
    CredentialInfo other =
        credentialOperations.createCredential(request(keyPair()).name(NEW_CREDENTIAL_NAME));
    // A rejected update keeps the stored credential. Both types are refused before the new name is
    // looked up, so the clash with the other credential's name does not decide the error.
    assertApiException(
        () ->
            credentialOperations.updateCredential(
                CREDENTIAL_NAME,
                new UpdateCredentialRequest()
                    .newName(NEW_CREDENTIAL_NAME)
                    .s3CompatibleAccessKey(keyPair())
                    .awsIamRole(new AwsIamRoleRequest().roleArn(DUMMY_ROLE_ARN))),
        ErrorCode.INVALID_ARGUMENT,
        "Specify only one of aws_iam_role and s3_compatible_access_key.");
    assertApiException(
        () ->
            credentialOperations.updateCredential(
                CREDENTIAL_NAME,
                new UpdateCredentialRequest()
                    .s3CompatibleAccessKey(keyPair().secretAccessKey(null))),
        ErrorCode.INVALID_ARGUMENT,
        "s3_compatible_access_key.secret_access_key is required.");
    assertThat(credentialOperations.getCredential(CREDENTIAL_NAME)).isEqualTo(created);
    assertThat(credentialOperations.getCredential(NEW_CREDENTIAL_NAME)).isEqualTo(other);
    credentialOperations.deleteCredential(NEW_CREDENTIAL_NAME, Optional.empty());

    // An update replaces the whole s3_compatible_access_key, or switches a credential that no
    // external location uses to another type. sts_endpoint is returned as set, with its scheme
    // and host in lowercase: without one, AssumeRole goes to the endpoint of the path's external
    // location at vend time.
    for (String stsEndpoint : Arrays.asList("HTTP://STS.Example:9000", null)) {
      CredentialInfo withSts =
          credentialOperations.updateCredential(
              CREDENTIAL_NAME,
              new UpdateCredentialRequest()
                  .s3CompatibleAccessKey(keyPair().stsEndpoint(stsEndpoint).roleArn(S3_ROLE_ARN)));
      S3CompatibleAccessKeyResponse expected =
          new S3CompatibleAccessKeyResponse()
              .accessKeyId("key-id-1")
              .stsEndpoint(stsEndpoint == null ? null : "http://sts.example:9000")
              .roleArn(S3_ROLE_ARN);
      assertThat(withSts.getS3CompatibleAccessKey()).isEqualTo(expected);
      assertThat(credentialOperations.getCredential(CREDENTIAL_NAME).getS3CompatibleAccessKey())
          .isEqualTo(expected);
    }
    CredentialInfo onAws =
        credentialOperations.updateCredential(
            CREDENTIAL_NAME,
            new UpdateCredentialRequest()
                .awsIamRole(new AwsIamRoleRequest().roleArn(DUMMY_ROLE_ARN)));
    assertThat(onAws.getS3CompatibleAccessKey()).isNull();
    assertThat(onAws.getAwsIamRole().getRoleArn()).isEqualTo(DUMMY_ROLE_ARN);
    credentialOperations.deleteCredential(CREDENTIAL_NAME, Optional.empty());
  }

  @Test
  public void testLongS3CompatibleCredential() throws ApiException {
    // Longer than MySQL's tinytext (255 bytes) once stored, with non-ASCII text, on every database.
    String roleArn = "arn:aws:iam::123456789012:role/réle-" + "r".repeat(1000);
    CredentialInfo created =
        credentialOperations.createCredential(
            request(keyPair().stsEndpoint("Http://S3:9000").roleArn(roleArn)));
    assertThat(created.getS3CompatibleAccessKey().getRoleArn()).isEqualTo(roleArn);
    // Stored with its scheme and host in lowercase.
    assertThat(created.getS3CompatibleAccessKey().getStsEndpoint()).isEqualTo(S3_ENDPOINT);
    assertThat(credentialOperations.getCredential(CREDENTIAL_NAME)).isEqualTo(created);
    assertThat(credentialOperations.listCredentials(Optional.empty(), CredentialPurpose.STORAGE))
        .contains(created);

    String updatedName = roleArn + "-2";
    CredentialInfo updated =
        credentialOperations.updateCredential(
            CREDENTIAL_NAME,
            new UpdateCredentialRequest()
                .s3CompatibleAccessKey(keyPair().stsEndpoint(S3_ENDPOINT).roleArn(updatedName)));
    assertThat(updated.getS3CompatibleAccessKey().getRoleArn()).isEqualTo(updatedName);
    assertThat(credentialOperations.getCredential(CREDENTIAL_NAME)).isEqualTo(updated);
    credentialOperations.deleteCredential(CREDENTIAL_NAME, Optional.empty());
  }

  @Test
  public void testGcpServiceAccountKeyCredential() throws ApiException {
    String privateKey = TestUtils.generatePkcs8PrivateKeyPem();
    String missing = "gcp_service_account_key.%s is required.";
    List<InvalidCreate> invalidCreates =
        List.of(
            new InvalidCreate(
                gcpRequest(privateKey).awsIamRole(new AwsIamRoleRequest().roleArn(DUMMY_ROLE_ARN)),
                "Specify exactly one of aws_iam_role, s3_compatible_access_key,"
                    + " gcp_service_account_key and azure_service_principal."),
            new InvalidCreate(gcpRequest(privateKey, " "), String.format(missing, "email")),
            new InvalidCreate(
                gcpRequest(privateKey).gcpServiceAccountKey(gcpKey(privateKey).privateKeyId(null)),
                String.format(missing, "private_key_id")),
            new InvalidCreate(
                gcpRequest(privateKey).gcpServiceAccountKey(gcpKey(null)),
                String.format(missing, "private_key")),
            new InvalidCreate(
                gcpRequest("not-a-key"),
                "gcp_service_account_key.private_key is not a PEM-encoded PKCS#8 private key."),
            new InvalidCreate(
                gcpRequest(privateKey, "e".repeat(1025)),
                "gcp_service_account_key.email is longer than 1024 characters."),
            new InvalidCreate(
                gcpRequest(privateKey)
                    .gcpServiceAccountKey(gcpKey(privateKey).privateKeyId("k".repeat(1025))),
                "gcp_service_account_key.private_key_id is longer than 1024 characters."),
            new InvalidCreate(
                gcpRequest("p".repeat(4097)),
                "gcp_service_account_key.private_key is longer than 4096 characters."),
            // At the limit the length passes, so the next check, the key's format, is the one that
            // fails.
            new InvalidCreate(
                gcpRequest("p".repeat(4096)),
                "gcp_service_account_key.private_key is not a PEM-encoded PKCS#8 private key."));
    for (InvalidCreate c : invalidCreates) {
      assertApiException(
          () -> credentialOperations.createCredential(c.request()),
          ErrorCode.INVALID_ARGUMENT,
          c.error());
    }
    // An email, key id, and valid private key of exactly the limit are accepted.
    String maxLengthPrivateKey = privateKey + "\n".repeat(4096 - privateKey.length());
    credentialOperations.createCredential(
        gcpRequest(maxLengthPrivateKey)
            .gcpServiceAccountKey(
                gcpKey(maxLengthPrivateKey)
                    .email("e".repeat(1024))
                    .privateKeyId("k".repeat(1024))));
    credentialOperations.deleteCredential(CREDENTIAL_NAME, Optional.empty());
    // A rejected key is left out of the message.
    assertThatThrownBy(() -> credentialOperations.createCredential(gcpRequest("not-a-key")))
        .isInstanceOf(ApiException.class)
        .extracting(e -> ((ApiException) e).getResponseBody())
        .asString()
        .doesNotContain("not-a-key");

    // The private key is write-only: every read returns the email and key id only.
    CredentialInfo created = credentialOperations.createCredential(gcpRequest(privateKey));
    GcpServiceAccountKeyResponse expected =
        new GcpServiceAccountKeyResponse().email(GCP_EMAIL).privateKeyId(GCP_PRIVATE_KEY_ID);
    assertThat(created.getGcpServiceAccountKey()).isEqualTo(expected);
    assertThat(created.getAwsIamRole()).isNull();
    assertThat(credentialOperations.getCredential(CREDENTIAL_NAME)).isEqualTo(created);
    assertThat(credentialOperations.listCredentials(Optional.empty(), CredentialPurpose.STORAGE))
        .contains(created);

    // Its key cannot be changed through update, nor can it become another type, since its
    // locations are gs:// paths.
    assertApiException(
        () ->
            credentialOperations.updateCredential(
                CREDENTIAL_NAME,
                new UpdateCredentialRequest()
                    .awsIamRole(new AwsIamRoleRequest().roleArn(DUMMY_ROLE_ARN))),
        ErrorCode.INVALID_ARGUMENT,
        "is a gcp_service_account_key credential, so aws_iam_role and s3_compatible_access_key"
            + " cannot be set on it.");
    assertThat(
            credentialOperations
                .updateCredential(CREDENTIAL_NAME, new UpdateCredentialRequest().comment(COMMENT))
                .getGcpServiceAccountKey())
        .isEqualTo(expected);

    // Its external locations must be gs:// paths.
    String gsUrl = "gs://unitycatalog-test";
    String notGs =
        "Storage credential 'uc_testcredential' is a gcp_service_account_key credential, so its"
            + " external locations must be gs:// paths: ";
    assertApiException(
        () ->
            externalLocationOperations.createExternalLocation(
                new CreateExternalLocation()
                    .name(EXTERNAL_LOCATION_NAME)
                    .url(URL)
                    .credentialName(CREDENTIAL_NAME)),
        ErrorCode.INVALID_ARGUMENT,
        notGs + URL);
    externalLocationOperations.createExternalLocation(
        new CreateExternalLocation()
            .name(EXTERNAL_LOCATION_NAME)
            .url(gsUrl)
            .credentialName(CREDENTIAL_NAME));
    assertApiException(
        () ->
            externalLocationOperations.updateExternalLocation(
                EXTERNAL_LOCATION_NAME, new UpdateExternalLocation().url(URL)),
        ErrorCode.INVALID_ARGUMENT,
        notGs + URL);
    assertThat(externalLocationOperations.getExternalLocation(EXTERNAL_LOCATION_NAME).getUrl())
        .isEqualTo(gsUrl);
    // An S3-compatible credential would strand the gs:// location, as it would an AWS one.
    assertApiException(
        () ->
            credentialOperations.updateCredential(
                CREDENTIAL_NAME, new UpdateCredentialRequest().s3CompatibleAccessKey(keyPair())),
        ErrorCode.INVALID_ARGUMENT,
        "is a gcp_service_account_key credential");
    externalLocationOperations.deleteExternalLocation(EXTERNAL_LOCATION_NAME, Optional.empty());
    credentialOperations.deleteCredential(CREDENTIAL_NAME, Optional.empty());
  }

  private static final String GCP_EMAIL = "uc-test@my-project.iam.gserviceaccount.com";
  private static final String GCP_PRIVATE_KEY_ID = "0123456789abcdef";

  private static GcpServiceAccountKeyRequest gcpKey(String privateKey) {
    return new GcpServiceAccountKeyRequest()
        .email(GCP_EMAIL)
        .privateKeyId(GCP_PRIVATE_KEY_ID)
        .privateKey(privateKey);
  }

  private static CreateCredentialRequest gcpRequest(String privateKey) {
    return new CreateCredentialRequest()
        .name(CREDENTIAL_NAME)
        .purpose(CredentialPurpose.STORAGE)
        .gcpServiceAccountKey(gcpKey(privateKey));
  }

  private static CreateCredentialRequest gcpRequest(String privateKey, String email) {
    return gcpRequest(privateKey).gcpServiceAccountKey(gcpKey(privateKey).email(email));
  }

  @Test
  public void testAzureServicePrincipalCredential() throws Exception {
    String missing = "azure_service_principal.%s is required.";
    List<InvalidCreate> invalidCreates =
        List.of(
            new InvalidCreate(
                azureRequest().awsIamRole(new AwsIamRoleRequest().roleArn(DUMMY_ROLE_ARN)),
                "Specify exactly one of aws_iam_role, s3_compatible_access_key,"
                    + " gcp_service_account_key and azure_service_principal."),
            new InvalidCreate(
                azureRequest().azureServicePrincipal(azureSp().directoryId(" ")),
                String.format(missing, "directory_id")),
            new InvalidCreate(
                azureRequest().azureServicePrincipal(azureSp().applicationId(null)),
                String.format(missing, "application_id")),
            new InvalidCreate(
                azureRequest().azureServicePrincipal(azureSp().clientSecret(null)),
                String.format(missing, "client_secret")),
            new InvalidCreate(
                azureRequest().azureServicePrincipal(azureSp().clientSecret(" ")),
                String.format(missing, "client_secret")),
            new InvalidCreate(
                azureRequest().azureServicePrincipal(azureSp().directoryId("d".repeat(1025))),
                "azure_service_principal.directory_id is longer than 1024 characters."),
            new InvalidCreate(
                azureRequest().azureServicePrincipal(azureSp().applicationId("a".repeat(1025))),
                "azure_service_principal.application_id is longer than 1024 characters."),
            new InvalidCreate(
                azureRequest().azureServicePrincipal(azureSp().clientSecret("s".repeat(4097))),
                "azure_service_principal.client_secret is longer than 4096 characters."));
    for (InvalidCreate c : invalidCreates) {
      assertApiException(
          () -> credentialOperations.createCredential(c.request()),
          ErrorCode.INVALID_ARGUMENT,
          c.error());
    }
    // Boundary lengths are accepted.
    credentialOperations.createCredential(
        azureRequest()
            .azureServicePrincipal(
                azureSp()
                    .directoryId("d".repeat(1024))
                    .applicationId("a".repeat(1024))
                    .clientSecret("s".repeat(4096))));
    credentialOperations.deleteCredential(CREDENTIAL_NAME, Optional.empty());

    // The client secret is write-only: redacted in toString(), still serialized in request JSON,
    // and never returned in responses.
    assertThat(azureSp().toString()).doesNotContain(AZURE_CLIENT_SECRET);
    assertThat(azureRequest().toString()).doesNotContain(AZURE_CLIENT_SECRET);
    assertThat(new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(azureRequest()))
        .contains(AZURE_CLIENT_SECRET);
    CredentialInfo created = credentialOperations.createCredential(azureRequest());
    AzureServicePrincipalResponse expected =
        new AzureServicePrincipalResponse()
            .directoryId(AZURE_DIRECTORY_ID)
            .applicationId(AZURE_APPLICATION_ID);
    assertThat(created.getAzureServicePrincipal()).isEqualTo(expected);
    assertThat(created.getAwsIamRole()).isNull();
    assertThat(created.getGcpServiceAccountKey()).isNull();
    assertThat(credentialOperations.getCredential(CREDENTIAL_NAME)).isEqualTo(created);
    assertThat(credentialOperations.listCredentials(Optional.empty(), CredentialPurpose.STORAGE))
        .contains(created);

    // Its secret cannot be changed through update, nor can it become another type.
    assertApiException(
        () ->
            credentialOperations.updateCredential(
                CREDENTIAL_NAME,
                new UpdateCredentialRequest()
                    .awsIamRole(new AwsIamRoleRequest().roleArn(DUMMY_ROLE_ARN))),
        ErrorCode.INVALID_ARGUMENT,
        "is an azure_service_principal credential, so aws_iam_role and s3_compatible_access_key"
            + " cannot be set on it.");
    assertThat(
            credentialOperations
                .updateCredential(CREDENTIAL_NAME, new UpdateCredentialRequest().comment(COMMENT))
                .getAzureServicePrincipal())
        .isEqualTo(expected);

    // Its external locations must be abfss:// paths on an Azure Data Lake Storage Gen2 DFS host.
    String abfssUrl = "abfss://container@myaccount.dfs.core.windows.net/data";
    String notAbfss =
        "Storage credential 'uc_testcredential' is an azure_service_principal credential, so its"
            + " external locations must be"
            + " abfss://<container>@<account>.dfs.core.windows.net/<path> or"
            + " abfss://<container>@<account>.z<nn>.dfs.storage.azure.net/<path> with a lowercase"
            + " host and no port, query, or fragment.";
    for (String badUrl :
        List.of(
            URL,
            "gs://unitycatalog-test",
            "abfs://container@myaccount.dfs.core.windows.net/data",
            "abfss://container@myaccount.blob.core.windows.net/data")) {
      assertApiException(
          () ->
              externalLocationOperations.createExternalLocation(
                  new CreateExternalLocation()
                      .name(EXTERNAL_LOCATION_NAME)
                      .url(badUrl)
                      .credentialName(CREDENTIAL_NAME)),
          ErrorCode.INVALID_ARGUMENT,
          notAbfss);
    }
    // A URL with embedded credentials is rejected without echoing the password or raw URL.
    String secretUrl = "abfss://container:super-secret-pw@myaccount.dfs.core.windows.net/data";
    assertThatThrownBy(
            () ->
                externalLocationOperations.createExternalLocation(
                    new CreateExternalLocation()
                        .name(EXTERNAL_LOCATION_NAME)
                        .url(secretUrl)
                        .credentialName(CREDENTIAL_NAME)))
        .isInstanceOf(ApiException.class)
        .extracting(e -> ((ApiException) e).getResponseBody())
        .asString()
        .contains(notAbfss)
        .doesNotContain("super-secret-pw")
        .doesNotContain(secretUrl);
    externalLocationOperations.createExternalLocation(
        new CreateExternalLocation()
            .name(EXTERNAL_LOCATION_NAME)
            .url(abfssUrl)
            .credentialName(CREDENTIAL_NAME));
    assertApiException(
        () ->
            externalLocationOperations.updateExternalLocation(
                EXTERNAL_LOCATION_NAME, new UpdateExternalLocation().url(URL)),
        ErrorCode.INVALID_ARGUMENT,
        notAbfss);
    assertThat(externalLocationOperations.getExternalLocation(EXTERNAL_LOCATION_NAME).getUrl())
        .isEqualTo(abfssUrl);

    // Changing an external location's credentialName to or from azure_service_principal enforces
    // the abfss:// DFS URL rule for compatible and incompatible URLs.
    String awsCredName = "aws_switch_cred";
    String s3LocationName = "s3_switch_loc";
    credentialOperations.createCredential(
        new CreateCredentialRequest()
            .name(awsCredName)
            .purpose(CredentialPurpose.STORAGE)
            .awsIamRole(new AwsIamRoleRequest().roleArn(DUMMY_ROLE_ARN)));
    externalLocationOperations.createExternalLocation(
        new CreateExternalLocation().name(s3LocationName).url(URL).credentialName(awsCredName));
    // Incompatible URL: switching an s3:// location to azure_service_principal fails.
    assertApiException(
        () ->
            externalLocationOperations.updateExternalLocation(
                s3LocationName, new UpdateExternalLocation().credentialName(CREDENTIAL_NAME)),
        ErrorCode.INVALID_ARGUMENT,
        notAbfss);
    assertThat(externalLocationOperations.getExternalLocation(s3LocationName).getCredentialName())
        .isEqualTo(awsCredName);
    // Compatible URL: switching an abfss:// location from azure_service_principal to AWS role
    // and back to azure_service_principal succeeds.
    assertThat(
            externalLocationOperations
                .updateExternalLocation(
                    EXTERNAL_LOCATION_NAME,
                    new UpdateExternalLocation().credentialName(awsCredName))
                .getCredentialName())
        .isEqualTo(awsCredName);
    assertThat(
            externalLocationOperations
                .updateExternalLocation(
                    EXTERNAL_LOCATION_NAME,
                    new UpdateExternalLocation().credentialName(CREDENTIAL_NAME))
                .getCredentialName())
        .isEqualTo(CREDENTIAL_NAME);
    externalLocationOperations.deleteExternalLocation(s3LocationName, Optional.empty());
    credentialOperations.deleteCredential(awsCredName, Optional.empty());

    assertApiException(
        () ->
            credentialOperations.updateCredential(
                CREDENTIAL_NAME, new UpdateCredentialRequest().s3CompatibleAccessKey(keyPair())),
        ErrorCode.INVALID_ARGUMENT,
        "is an azure_service_principal credential");
    externalLocationOperations.deleteExternalLocation(EXTERNAL_LOCATION_NAME, Optional.empty());
    credentialOperations.deleteCredential(CREDENTIAL_NAME, Optional.empty());
  }

  private static final String AZURE_DIRECTORY_ID = "00000000-0000-0000-0000-000000000001";
  private static final String AZURE_APPLICATION_ID = "00000000-0000-0000-0000-000000000002";
  private static final String AZURE_CLIENT_SECRET = "test-azure-client-secret";

  private static AzureServicePrincipalRequest azureSp() {
    return new AzureServicePrincipalRequest()
        .directoryId(AZURE_DIRECTORY_ID)
        .applicationId(AZURE_APPLICATION_ID)
        .clientSecret(AZURE_CLIENT_SECRET);
  }

  private static CreateCredentialRequest azureRequest() {
    return new CreateCredentialRequest()
        .name(CREDENTIAL_NAME)
        .purpose(CredentialPurpose.STORAGE)
        .azureServicePrincipal(azureSp());
  }

  private record InvalidCreate(CreateCredentialRequest request, String error) {}

  private static final String S3_ENDPOINT = "http://s3:9000";
  private static final String S3_ROLE_ARN = "arn:aws:iam::1:role/r";

  private static S3CompatibleAccessKeyRequest keyPair() {
    return new S3CompatibleAccessKeyRequest()
        .accessKeyId("key-id-1")
        .secretAccessKey("key-value-1");
  }

  private static CreateCredentialRequest request(S3CompatibleAccessKeyRequest accessKey) {
    return new CreateCredentialRequest()
        .name(CREDENTIAL_NAME)
        .purpose(CredentialPurpose.STORAGE)
        .s3CompatibleAccessKey(accessKey);
  }

  @Test
  public void testCredentialDeletion() throws ApiException {
    // Test 1: Credential with external location - delete without force should fail
    String credentialWithExternalLocationName = CREDENTIAL_NAME + "_with_el";
    CreateCredentialRequest createCredentialRequest =
        new CreateCredentialRequest()
            .name(credentialWithExternalLocationName)
            .purpose(CredentialPurpose.STORAGE)
            .awsIamRole(new AwsIamRoleRequest().roleArn(DUMMY_ROLE_ARN));
    credentialOperations.createCredential(createCredentialRequest);

    // Create an external location that uses this credential
    CreateExternalLocation createExternalLocation =
        new CreateExternalLocation()
            .name(EXTERNAL_LOCATION_NAME)
            .url(URL)
            .credentialName(credentialWithExternalLocationName);
    externalLocationOperations.createExternalLocation(createExternalLocation);

    // Try to delete credential without force - should fail
    assertApiException(
        () ->
            credentialOperations.deleteCredential(
                credentialWithExternalLocationName, Optional.empty()),
        ErrorCode.INVALID_ARGUMENT,
        "Credential still used by external location");

    // Delete with force should succeed
    credentialOperations.deleteCredential(credentialWithExternalLocationName, Optional.of(true));
    assertThat(externalLocationOperations.getExternalLocation(EXTERNAL_LOCATION_NAME))
        .returns(URL, ExternalLocationInfo::getUrl)
        .returns(null, ExternalLocationInfo::getCredentialName);
    // Clean up the external location
    externalLocationOperations.deleteExternalLocation(EXTERNAL_LOCATION_NAME, Optional.of(true));

    // Test 2: Credential without external location - delete without force should succeed
    String credentialWithoutExternalLocationName = CREDENTIAL_NAME + "_without_el";
    createCredentialRequest.setName(credentialWithoutExternalLocationName);
    credentialOperations.createCredential(createCredentialRequest);

    // Delete without force should succeed
    credentialOperations.deleteCredential(credentialWithoutExternalLocationName, Optional.empty());
  }

  /** Renaming a credential to its current name is not a conflict, as for tables. */
  @Test
  public void testRenameCredentialToItsCurrentName() throws ApiException {
    CredentialInfo created =
        credentialOperations.createCredential(
            new CreateCredentialRequest()
                .name(CREDENTIAL_NAME)
                .comment(COMMENT)
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn(DUMMY_ROLE_ARN)));

    CredentialInfo updated =
        credentialOperations.updateCredential(
            CREDENTIAL_NAME,
            new UpdateCredentialRequest().newName(CREDENTIAL_NAME).comment(COMMENT2));
    assertThat(updated.getId()).isEqualTo(created.getId());
    assertThat(updated.getName()).isEqualTo(CREDENTIAL_NAME);
    assertThat(updated.getComment()).isEqualTo(COMMENT2);

    // The new name is validated even when it equals the name in the request path.
    assertApiException(
        () ->
            credentialOperations.updateCredential(
                "bad name", new UpdateCredentialRequest().newName("bad name")),
        ErrorCode.INVALID_ARGUMENT,
        "Invalid name 'bad name': a name can contain only ASCII letters, digits, underscores (_),"
            + " hyphens (-) and at signs (@)");
  }
}
