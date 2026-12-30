package io.unitycatalog.server.persist.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsIamRoleRequest;
import io.unitycatalog.server.model.AwsIamRoleResponse;
import io.unitycatalog.server.model.AzureServicePrincipalRequest;
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CredentialInfo;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.GcpServiceAccountKeyRequest;
import io.unitycatalog.server.model.GcpServiceAccountRequest;
import io.unitycatalog.server.model.S3CompatibleAccessKeyRequest;
import io.unitycatalog.server.model.S3CompatibleAccessKeyResponse;
import io.unitycatalog.server.persist.secret.EncryptedCredentialSecretStore;
import io.unitycatalog.server.utils.TestUtils;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

public class CredentialDAOTest {
  private static final String ROLE_ARN = "arn:aws:iam::123456789012:role/role-name";
  private static final EncryptedCredentialSecretStore SECRET_STORE =
      new EncryptedCredentialSecretStore(Optional.of(TestUtils.CREDENTIAL_ENCRYPTION_KEY));

  private static CredentialDAO s3CompatibleDao(S3CompatibleAccessKeyRequest s3Compatible) {
    return CredentialDAO.from(
        new CreateCredentialRequest()
            .name("compat")
            .purpose(CredentialPurpose.STORAGE)
            .s3CompatibleAccessKey(s3Compatible),
        "caller",
        SECRET_STORE);
  }

  @Test
  public void testWriteOnlyFieldIsStoredButNotInResponse() throws Exception {
    S3CompatibleAccessKeyRequest request =
        new S3CompatibleAccessKeyRequest()
            .accessKeyId("key-id-1")
            .secretAccessKey("write-only-value");
    CredentialDAO dao = s3CompatibleDao(request);

    assertThat(dao.getS3SecretAccessKey(SECRET_STORE)).isEqualTo("write-only-value");
    // Stored encrypted: a server with another key cannot read it.
    EncryptedCredentialSecretStore otherKey =
        new EncryptedCredentialSecretStore(
            Optional.of(Base64.getEncoder().encodeToString(new byte[32])));
    assertThatThrownBy(() -> dao.getS3SecretAccessKey(otherKey)).isInstanceOf(BaseException.class);
    // Check the serialized response: the client model has no field for this value, so a
    // client-side read would drop it silently.
    CredentialInfo info = dao.toCredentialInfo(Optional.empty());
    String json = new ObjectMapper().writeValueAsString(info);
    assertThat(json).doesNotContain("write-only-value").doesNotContain("secret_access_key");
    assertThat(info.getS3CompatibleAccessKey().getAccessKeyId()).isEqualTo("key-id-1");
    // The vend cache keys on the fingerprint of the stored value: the same value has the same
    // one, and the key pair stored again (with a fresh nonce) has another.
    String one = "{\"access_key_id\":\"key-id-1\"}";
    String two = "{\"access_key_id\":\"key-id-2\"}";
    assertThat(CredentialDAO.builder().credential(one).build().getCredentialFingerprint())
        .isEqualTo(CredentialDAO.builder().credential(one).build().getCredentialFingerprint())
        .isNotEqualTo(CredentialDAO.builder().credential(two).build().getCredentialFingerprint());
    assertThat(s3CompatibleDao(request).getCredentialFingerprint())
        .isNotEqualTo(dao.getCredentialFingerprint());
  }

  @Test
  public void testGcpPrivateKeyIsStoredEncryptedAndNotInResponse() throws Exception {
    String privateKey = TestUtils.generatePkcs8PrivateKeyPem();
    CredentialDAO dao =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("gcs")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccountKey(
                    new GcpServiceAccountKeyRequest()
                        .email("uc-test@my-project.iam.gserviceaccount.com")
                        .privateKeyId("key-id-1")
                        .privateKey(privateKey)),
            "caller",
            SECRET_STORE);

    assertThat(dao.getGcpPrivateKey(SECRET_STORE)).isEqualTo(privateKey);
    // What the database holds is not the key, and another key does not read it.
    assertThat(dao.getCredentialType())
        .isEqualTo(CredentialDAO.CredentialType.GCP_SERVICE_ACCOUNT_KEY);
    assertThat(storedJson(dao)).doesNotContain("BEGIN").contains("\"private_key\":\"v1:");
    EncryptedCredentialSecretStore otherKey =
        new EncryptedCredentialSecretStore(
            Optional.of(Base64.getEncoder().encodeToString(new byte[32])));
    assertThatThrownBy(() -> dao.getGcpPrivateKey(otherKey)).isInstanceOf(BaseException.class);
    // The response has the email and key id only.
    String json = new ObjectMapper().writeValueAsString(dao.toCredentialInfo(Optional.empty()));
    assertThat(json).doesNotContain("private_key\":").doesNotContain("BEGIN");
    assertThat(dao.toCredentialInfo(Optional.empty()).getGcpServiceAccountKey().getPrivateKeyId())
        .isEqualTo("key-id-1");
  }

  @Test
  public void testAzureClientSecretIsStoredEncryptedAndNotInResponse() throws Exception {
    String clientSecret = "super-secret-azure-value";
    CredentialDAO dao =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("azure-sp")
                .purpose(CredentialPurpose.STORAGE)
                .azureServicePrincipal(
                    new AzureServicePrincipalRequest()
                        .directoryId("00000000-0000-0000-0000-000000000001")
                        .applicationId("00000000-0000-0000-0000-000000000002")
                        .clientSecret(clientSecret)),
            "caller",
            SECRET_STORE);

    assertThat(dao.getAzureClientSecret(SECRET_STORE)).isEqualTo(clientSecret);
    assertThat(dao.getCredentialType())
        .isEqualTo(CredentialDAO.CredentialType.AZURE_SERVICE_PRINCIPAL);
    assertThat(storedJson(dao)).doesNotContain(clientSecret).contains("\"client_secret\":\"v1:");
    EncryptedCredentialSecretStore otherKey =
        new EncryptedCredentialSecretStore(
            Optional.of(Base64.getEncoder().encodeToString(new byte[32])));
    assertThatThrownBy(() -> dao.getAzureClientSecret(otherKey)).isInstanceOf(BaseException.class);
    String json = new ObjectMapper().writeValueAsString(dao.toCredentialInfo(Optional.empty()));
    assertThat(json).doesNotContain("client_secret").doesNotContain(clientSecret);
    assertThat(dao.toCredentialInfo(Optional.empty()).getAzureServicePrincipal().getDirectoryId())
        .isEqualTo("00000000-0000-0000-0000-000000000001");
    assertThat(dao.toCredentialInfo(Optional.empty()).getAzureServicePrincipal().getApplicationId())
        .isEqualTo("00000000-0000-0000-0000-000000000002");
  }

  @Test
  public void testAzureServicePrincipalNeedsTheServerKey() {
    assertThatThrownBy(
            () ->
                CredentialDAO.from(
                    new CreateCredentialRequest()
                        .name("azure-sp")
                        .purpose(CredentialPurpose.STORAGE)
                        .azureServicePrincipal(
                            new AzureServicePrincipalRequest()
                                .directoryId("00000000-0000-0000-0000-000000000001")
                                .applicationId("00000000-0000-0000-0000-000000000002")
                                .clientSecret("secret")),
                    "caller",
                    new EncryptedCredentialSecretStore(Optional.empty())))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION));
  }

  @Test
  public void testGcpKeyNeedsTheServerKey() {
    assertThatThrownBy(
            () ->
                CredentialDAO.from(
                    new CreateCredentialRequest()
                        .name("gcs")
                        .purpose(CredentialPurpose.STORAGE)
                        .gcpServiceAccountKey(
                            new GcpServiceAccountKeyRequest()
                                .email("uc-test@my-project.iam.gserviceaccount.com")
                                .privateKeyId("key-id-1")
                                .privateKey(TestUtils.generatePkcs8PrivateKeyPem())),
                    "caller",
                    new EncryptedCredentialSecretStore(Optional.empty())))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);
  }

  /** Keys that are not usable, built from parts so that no PEM header is a literal. */
  static Stream<String> badGcpKeys() {
    String begin = "-----BEGIN " + "PRIVATE" + " KEY-----\n";
    String end = "-----END " + "PRIVATE" + " KEY-----\n";
    return Stream.of(
        "", "   ", "not-a-key", begin + end, begin + "AAAA\n" + end, "{\"private_key\": \"x\"}");
  }

  @ParameterizedTest
  @MethodSource("badGcpKeys")
  public void testBadGcpKeysAreRefusedWithoutEchoingThem(String privateKey) {
    assertThatThrownBy(() -> gcsDao(privateKey))
        .isInstanceOf(BaseException.class)
        .satisfies(
            e -> {
              assertThat(((BaseException) e).getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
              // The rejected value is not part of the message.
              if (!privateKey.isBlank()) {
                assertThat(e.getMessage()).doesNotContain(privateKey.trim());
              }
            });
  }

  @Test
  public void testGcpKeysThatAreNotRsaPkcs8AreRefused() throws Exception {
    // Signing in with a service account key needs an RSA key in PKCS#8.
    KeyPairGenerator ec = KeyPairGenerator.getInstance("EC");
    ec.initialize(256);
    String ecPem = pem("PRIVATE" + " KEY", ec.generateKeyPair().getPrivate().getEncoded());
    assertThatThrownBy(() -> gcsDao(ecPem)).satisfies(DAO_REFUSAL);
    // A PEM labeled as PKCS#1 ("RSA PRIVATE KEY") is refused by its label: Google issues PKCS#8.
    KeyPairGenerator rsa = KeyPairGenerator.getInstance("RSA");
    rsa.initialize(2048);
    String pkcs1Pem = pem("RSA PRIVATE" + " KEY", rsa.generateKeyPair().getPrivate().getEncoded());
    assertThatThrownBy(() -> gcsDao(pkcs1Pem)).satisfies(DAO_REFUSAL);
  }

  private static final Consumer<Throwable> DAO_REFUSAL =
      e ->
          assertThat(e)
              .isInstanceOfSatisfying(
                  BaseException.class,
                  b -> assertThat(b.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));

  private static String pem(String label, byte[] der) {
    return "-----BEGIN "
        + label
        + "-----\n"
        + Base64.getMimeEncoder(64, "\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII))
            .encodeToString(der)
        + "\n-----END "
        + label
        + "-----\n";
  }

  private static CredentialDAO gcsDao(String privateKey) {
    return CredentialDAO.from(
        new CreateCredentialRequest()
            .name("gcs")
            .purpose(CredentialPurpose.STORAGE)
            .gcpServiceAccountKey(
                new GcpServiceAccountKeyRequest()
                    .email("uc-test@my-project.iam.gserviceaccount.com")
                    .privateKeyId("key-id-1")
                    .privateKey(privateKey)),
        "caller",
        SECRET_STORE);
  }

  private static String storedJson(CredentialDAO dao) throws Exception {
    java.lang.reflect.Field field = CredentialDAO.class.getDeclaredField("credential");
    field.setAccessible(true);
    return (String) field.get(dao);
  }

  @Test
  public void testMissingStoredValueIsReportedByName() {
    CredentialDAO dao =
        CredentialDAO.builder()
            .id(UUID.randomUUID())
            .name("compat")
            .credentialType(CredentialDAO.CredentialType.S3_COMPATIBLE)
            .credential("{\"access_key_id\":\"key-id-1\"}")
            .build();
    assertThatThrownBy(() -> dao.getS3SecretAccessKey(SECRET_STORE))
        .isInstanceOf(BaseException.class)
        .hasMessage("Storage credential 'compat' has no stored secret_access_key.");
  }

  @Test
  public void testStoredValueThatIsNotAnObjectIsRefused() {
    CredentialDAO dao =
        CredentialDAO.builder()
            .id(UUID.randomUUID())
            .name("compat")
            .credentialType(CredentialDAO.CredentialType.S3_COMPATIBLE)
            .credential("[\"key-id-1\"]")
            .build();
    // The server's own data, so an internal error rather than a caller's invalid argument.
    assertThatThrownBy(dao::getS3CompatibleAccessKeyResponse)
        .isInstanceOf(BaseException.class)
        .hasMessage("Stored credential 'compat' of type S3_COMPATIBLE cannot be read.")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INTERNAL);
  }

  @Test
  public void testStoredValueOfTheWrongShapeIsAnInternalError() {
    CredentialDAO dao =
        CredentialDAO.builder()
            .id(UUID.randomUUID())
            .name("compat")
            .credentialType(CredentialDAO.CredentialType.S3_COMPATIBLE)
            .credential("{\"access_key_id\":\"key-id-1\",\"role_arn\":{\"not\":\"text\"}}")
            .build();
    assertThatThrownBy(dao::getS3CompatibleAccessKeyResponse)
        .isInstanceOf(BaseException.class)
        .hasMessage("Stored credential 'compat' of type S3_COMPATIBLE cannot be read.")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INTERNAL);
  }

  @Test
  public void testStsEndpointIsStoredOnlyWhenSet() {
    S3CompatibleAccessKeyRequest keyPair =
        new S3CompatibleAccessKeyRequest().accessKeyId("key-id-1").secretAccessKey("key-value-1");

    assertThat(s3CompatibleDao(keyPair).getS3CompatibleAccessKeyResponse())
        .isEqualTo(new S3CompatibleAccessKeyResponse().accessKeyId("key-id-1"));
    assertThat(s3CompatibleDao(keyPair.roleArn(ROLE_ARN)).getS3CompatibleAccessKeyResponse())
        .isEqualTo(new S3CompatibleAccessKeyResponse().accessKeyId("key-id-1").roleArn(ROLE_ARN));
    assertThat(
            s3CompatibleDao(keyPair.stsEndpoint("https://sts.example.com"))
                .getS3CompatibleAccessKeyResponse())
        .isEqualTo(
            new S3CompatibleAccessKeyResponse()
                .accessKeyId("key-id-1")
                .stsEndpoint("https://sts.example.com")
                .roleArn(ROLE_ARN));
  }

  @Test
  public void testS3CompatiblePrnRoleValidation() {
    String validPrn = "prn::iam:array-id/local:obj-account-id/42:role/vend";
    S3CompatibleAccessKeyRequest prnRequest =
        new S3CompatibleAccessKeyRequest()
            .accessKeyId("key-id-1")
            .secretAccessKey("key-value-1")
            .stsEndpoint("https://sts.example.com")
            .roleArn(validPrn);
    assertThat(s3CompatibleDao(prnRequest).getS3CompatibleAccessKeyResponse())
        .isEqualTo(
            new S3CompatibleAccessKeyResponse()
                .accessKeyId("key-id-1")
                .stsEndpoint("https://sts.example.com")
                .roleArn(validPrn));

    for (String invalid :
        List.of(
            "prn:",
            "prn:foo",
            "prn::iam:array-id/local:role/vend",
            "prn:::array-id/local:obj-account-id/42:role/vend",
            "prn::iam:array-id/local:obj-account-id/42:",
            "prn::iam:*:*:role/vend",
            "prn:*:iam:array-id/local:obj-account-id/42:role/vend",
            "prn::iam:array-id/?:obj-account-id/42:role/vend",
            "prn::iam:array-id/local:${aws:username}:role/vend")) {
      assertThatThrownBy(
              () ->
                  s3CompatibleDao(
                      new S3CompatibleAccessKeyRequest()
                          .accessKeyId("key-id-1")
                          .secretAccessKey("key-value-1")
                          .roleArn(invalid)))
          .as(invalid)
          .satisfies(DAO_REFUSAL);
    }
  }

  @Test
  public void testCredentialStoredBeforeS3CompatibleStillReads() {
    // The blob shape persisted by servers predating s3_compatible_access_key.
    CredentialDAO dao =
        CredentialDAO.builder()
            .id(UUID.randomUUID())
            .name("aws")
            .purpose(CredentialPurpose.STORAGE)
            .credentialType(CredentialDAO.CredentialType.AWS_IAM_ROLE)
            .credential("{\"role_arn\":\"" + ROLE_ARN + "\",\"external_id\":\"ext-id\"}")
            .createdAt(new Date())
            .build();

    assertThat(dao.getAwsIamRoleResponse().getRoleArn()).isEqualTo(ROLE_ARN);
    assertThat(dao.getAwsIamRoleResponse().getExternalId()).isEqualTo("ext-id");
    assertThat(dao.toCredentialInfo(Optional.empty()).getS3CompatibleAccessKey()).isNull();
  }

  @Test
  public void testExternalIdIsKeptForTheSameRoleAndGeneratedOtherwise() {
    CredentialDAO dao =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("aws")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn(ROLE_ARN)),
            "caller",
            SECRET_STORE);
    String externalId = dao.getAwsIamRoleResponse().getExternalId();
    assertThat(externalId).isNotBlank();

    dao.setAwsIamRole(new AwsIamRoleRequest().roleArn(ROLE_ARN));
    assertThat(dao.getAwsIamRoleResponse())
        .isEqualTo(new AwsIamRoleResponse().roleArn(ROLE_ARN).externalId(externalId));

    String otherRoleArn = "arn:aws:iam::123456789012:role/other-role";
    dao.setAwsIamRole(new AwsIamRoleRequest().roleArn(otherRoleArn));
    assertThat(dao.getAwsIamRoleResponse().getRoleArn()).isEqualTo(otherRoleArn);
    assertThat(dao.getAwsIamRoleResponse().getExternalId()).isNotBlank().isNotEqualTo(externalId);

    // A role that becomes another type of credential and then the same role again gets a new
    // external ID: the stored credential no longer holds the old one.
    dao.setAwsIamRole(new AwsIamRoleRequest().roleArn(ROLE_ARN));
    String beforeConversion = dao.getAwsIamRoleResponse().getExternalId();
    dao.setS3CompatibleAccessKey(
        new S3CompatibleAccessKeyRequest().accessKeyId("key-id-1").secretAccessKey("secret"),
        SECRET_STORE);
    dao.setAwsIamRole(new AwsIamRoleRequest().roleArn(ROLE_ARN));
    assertThat(dao.getAwsIamRoleResponse().getRoleArn()).isEqualTo(ROLE_ARN);
    assertThat(dao.getAwsIamRoleResponse().getExternalId())
        .isNotBlank()
        .isNotEqualTo(beforeConversion);

    // A role stored without an external ID gets one when the same role is set again.
    CredentialDAO withoutExternalId =
        CredentialDAO.builder()
            .id(UUID.randomUUID())
            .name("aws")
            .purpose(CredentialPurpose.STORAGE)
            .credentialType(CredentialDAO.CredentialType.AWS_IAM_ROLE)
            .credential("{\"role_arn\":\"" + ROLE_ARN + "\"}")
            .createdAt(new Date())
            .build();
    withoutExternalId.setAwsIamRole(new AwsIamRoleRequest().roleArn(ROLE_ARN));
    assertThat(withoutExternalId.getAwsIamRoleResponse().getRoleArn()).isEqualTo(ROLE_ARN);
    assertThat(withoutExternalId.getAwsIamRoleResponse().getExternalId()).isNotBlank();
  }

  @Test
  public void testUpdateOfAnUnreadableStoredRoleFails() throws Exception {
    // Replacing it would drop the external ID that the role's trust policy may name.
    CredentialDAO dao =
        CredentialDAO.builder()
            .id(UUID.randomUUID())
            .name("aws")
            .purpose(CredentialPurpose.STORAGE)
            .credentialType(CredentialDAO.CredentialType.AWS_IAM_ROLE)
            .credential("not json")
            .createdAt(new Date())
            .build();

    assertThatThrownBy(() -> dao.setAwsIamRole(new AwsIamRoleRequest().roleArn(ROLE_ARN)))
        .isInstanceOf(BaseException.class)
        .hasMessage("Stored credential 'aws' of type AWS_IAM_ROLE cannot be read.")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INTERNAL);
    // The stored value is left as it was.
    assertThat(storedJson(dao)).isEqualTo("not json");
    assertThat(dao.getCredentialType()).isEqualTo(CredentialDAO.CredentialType.AWS_IAM_ROLE);
  }

  @Test
  public void testAzureServicePrincipalRequestRedactsClientSecretInToString() throws Exception {
    AzureServicePrincipalRequest sp =
        new AzureServicePrincipalRequest()
            .directoryId("00000000-0000-0000-0000-000000000001")
            .applicationId("00000000-0000-0000-0000-000000000002")
            .clientSecret("top-secret-azure-value");
    CreateCredentialRequest req =
        new CreateCredentialRequest()
            .name("azure-sp")
            .purpose(CredentialPurpose.STORAGE)
            .azureServicePrincipal(sp);

    assertThat(sp.toString()).doesNotContain("top-secret-azure-value");
    assertThat(req.toString()).doesNotContain("top-secret-azure-value");
    assertThat(new ObjectMapper().writeValueAsString(req)).contains("top-secret-azure-value");
  }

  @Test
  public void testGcpServiceAccountDoesNotNeedServerKeyAndNormalizesEmail() throws Exception {
    CredentialDAO dao =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("gcs_impersonated")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccount(
                    new GcpServiceAccountRequest()
                        .serviceAccountEmail("Data-SA@My-Project.iam.gserviceaccount.com")),
            "caller",
            new EncryptedCredentialSecretStore(Optional.empty()));

    assertThat(dao.getCredentialType()).isEqualTo(CredentialDAO.CredentialType.GCP_SERVICE_ACCOUNT);
    assertThat(dao.getGcpServiceAccountResponse().getServiceAccountEmail())
        .isEqualTo("data-sa@my-project.iam.gserviceaccount.com");
    assertThat(dao.getGcpServiceAccountResponse().getUnityCatalogServiceAccountEmail()).isNull();

    CredentialInfo withMaster =
        dao.toCredentialInfo(
            Optional.empty(), Optional.of("uc-master@uc-project.iam.gserviceaccount.com"));
    assertThat(withMaster.getGcpServiceAccount().getServiceAccountEmail())
        .isEqualTo("data-sa@my-project.iam.gserviceaccount.com");
    assertThat(withMaster.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
        .isEqualTo("uc-master@uc-project.iam.gserviceaccount.com");
    assertThat(
            dao.toCredentialInfo(Optional.empty())
                .getGcpServiceAccount()
                .getUnityCatalogServiceAccountEmail())
        .isNull();

    String initialFingerprint = dao.getCredentialFingerprint();
    dao.setGcpServiceAccount(
        new GcpServiceAccountRequest()
            .serviceAccountEmail("DATA-SA@MY-PROJECT.IAM.GSERVICEACCOUNT.COM"));
    assertThat(dao.getCredentialFingerprint()).isEqualTo(initialFingerprint);

    dao.setGcpServiceAccount(
        new GcpServiceAccountRequest()
            .serviceAccountEmail("other-sa@my-project.iam.gserviceaccount.com"));
    assertThat(dao.getCredentialFingerprint()).isNotEqualTo(initialFingerprint);
  }

  static Stream<String> invalidGcpServiceAccountEmails() {
    return Stream.of(
        null,
        "",
        "   ",
        "not-an-email",
        "my-project.svc.id.goog",
        "@my-project.iam.gserviceaccount.com",
        "sa@",
        "sa@no-dot",
        "sa..two@my-project.iam.gserviceaccount.com",
        "sa @my-project.iam.gserviceaccount.com",
        "sa/../../other@my-project.iam.gserviceaccount.com",
        "sa?foo=bar@my-project.iam.gserviceaccount.com",
        "sa%2Fbar@my-project.iam.gserviceaccount.com",
        "a".repeat(1000) + "@my-project.iam.gserviceaccount.com");
  }

  @ParameterizedTest
  @MethodSource("invalidGcpServiceAccountEmails")
  public void testGcpServiceAccountRejectsInvalidEmail(String email) {
    assertThatThrownBy(
            () ->
                CredentialDAO.from(
                    new CreateCredentialRequest()
                        .name("gcs_bad")
                        .purpose(CredentialPurpose.STORAGE)
                        .gcpServiceAccount(
                            new GcpServiceAccountRequest().serviceAccountEmail(email)),
                    "caller",
                    SECRET_STORE))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
  }

  @Test
  public void testGcpServiceAccountCannotBeCombinedWithOtherCredentialTypes() {
    assertThatThrownBy(
            () ->
                CredentialDAO.from(
                    new CreateCredentialRequest()
                        .name("both")
                        .purpose(CredentialPurpose.STORAGE)
                        .awsIamRole(new AwsIamRoleRequest().roleArn(ROLE_ARN))
                        .gcpServiceAccount(
                            new GcpServiceAccountRequest()
                                .serviceAccountEmail("data@proj.iam.gserviceaccount.com")),
                    "caller",
                    SECRET_STORE))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
  }
}
