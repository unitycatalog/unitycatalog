package io.unitycatalog.server.persist;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsIamRoleRequest;
import io.unitycatalog.server.model.AzureServicePrincipalRequest;
import io.unitycatalog.server.model.CreateCatalog;
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CreateExternalLocation;
import io.unitycatalog.server.model.CreateSchema;
import io.unitycatalog.server.model.CreateTable;
import io.unitycatalog.server.model.CredentialInfo;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.ExternalLocationInfo;
import io.unitycatalog.server.model.GcpServiceAccountKeyRequest;
import io.unitycatalog.server.model.GcpServiceAccountRequest;
import io.unitycatalog.server.model.S3CompatibleAccessKeyRequest;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.model.UpdateCredentialRequest;
import io.unitycatalog.server.model.UpdateExternalLocation;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.secret.CredentialSecretStore;
import io.unitycatalog.server.persist.secret.CredentialSecretStore.SecretContext;
import io.unitycatalog.server.persist.secret.EncryptedCredentialSecretStore;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.GcpApplicationDefaultCredentials;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import jakarta.persistence.LockModeType;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.hibernate.Session;
import org.hibernate.Transaction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Checks when credential changes store secret values in their store. */
class CredentialRepositoryTest {
  @TempDatabase private TestDatabase testDatabase;

  private final RecordingSecretStore secretStore = new RecordingSecretStore();
  private Repositories repositories;
  private CredentialRepository credentialRepository;
  private SafeCloseable requestContext;

  /** Keeps values in memory. */
  private static class RecordingSecretStore implements CredentialSecretStore {
    private final List<String> stored = new ArrayList<>();

    @Override
    public String store(String secret, SecretContext context) {
      stored.add(secret);
      return "test:" + (stored.size() - 1);
    }

    @Override
    public String load(String storedValue, SecretContext context) {
      return stored.get(Integer.parseInt(storedValue.substring("test:".length())));
    }
  }

  @BeforeEach
  void setUp() {
    requestContext = ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push();
    repositories =
        new Repositories(testDatabase.sessionFactory(), new ServerProperties(new Properties()));
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    credentialRepository =
        new CredentialRepository(
            repositories,
            testDatabase.sessionFactory(),
            new ServerProperties(new Properties()),
            secretStore);
  }

  @AfterEach
  void tearDown() {
    repositories.getOwnedCloudCredentialVendor().ifPresent(CloudCredentialVendor::close);
    requestContext.close();
  }

  @Test
  void testCredentialChangesWithoutTheEncryptionKey() {
    // Created with a key; the server then restarts without one, as the server builds its store
    // from the properties.
    credentialRepository.addCredential(
        new CreateCredentialRequest()
            .name("compat")
            .purpose(CredentialPurpose.STORAGE)
            .s3CompatibleAccessKey(s3Compatible("value")));
    repositoryWithKey(Optional.of(TestUtils.CREDENTIAL_ENCRYPTION_KEY))
        .addCredential(
            new CreateCredentialRequest()
                .name("gcp")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccountKey(gcpKey(TestUtils.generatePkcs8PrivateKeyPem())));
    ServerProperties noKey = new ServerProperties(new Properties());
    CredentialRepository withoutKey =
        new CredentialRepository(
            repositories,
            testDatabase.sessionFactory(),
            noKey,
            EncryptedCredentialSecretStore.from(noKey));

    assertThat(withoutKey.getCredential("compat").getS3CompatibleAccessKey().getAccessKeyId())
        .isEqualTo("key-id");
    assertThat(
            withoutKey
                .listCredentials(
                    Optional.of(CredentialPurpose.STORAGE), Optional.empty(), Optional.empty())
                .getCredentials())
        .extracting(CredentialInfo::getName)
        .contains("compat");
    CredentialInfo renamed =
        withoutKey.updateCredential(
            "compat", new UpdateCredentialRequest().newName("renamed").comment("comment"));
    assertThat(renamed.getComment()).isEqualTo("comment");
    assertThat(renamed.getS3CompatibleAccessKey().getAccessKeyId()).isEqualTo("key-id");
    // A new secret needs the key to be stored, whether in a new credential or an updated one.
    Map<String, String> before = storedCredentials();
    assertThat(before.get("gcp")).contains("\"private_key\":\"v1:");
    for (ThrowingCallable change :
        List.<ThrowingCallable>of(
            () ->
                withoutKey.addCredential(
                    new CreateCredentialRequest()
                        .name("other")
                        .purpose(CredentialPurpose.STORAGE)
                        .s3CompatibleAccessKey(s3Compatible("other"))),
            () ->
                withoutKey.updateCredential(
                    "renamed",
                    new UpdateCredentialRequest().s3CompatibleAccessKey(s3Compatible("other"))),
            () ->
                withoutKey.updateCredential(
                    "gcp",
                    new UpdateCredentialRequest()
                        .newName("renamed_gcp")
                        .gcpServiceAccountKey(
                            gcpKey(TestUtils.generatePkcs8PrivateKeyPem())
                                .email("other@project.iam.gserviceaccount.com")
                                .privateKeyId("other"))))) {
      assertThatThrownBy(change)
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("server.credential-encryption-key")
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.FAILED_PRECONDITION);
    }
    assertThat(storedCredentials()).isEqualTo(before);
    withoutKey.deleteCredential("renamed", /* force= */ false);
    assertThatThrownBy(() -> withoutKey.getCredential("renamed"))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.NOT_FOUND);
  }

  @Test
  void testCreateWithoutPurposeIsRejected() {
    AwsIamRoleRequest role = new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r");
    List<CreateCredentialRequest> requests =
        List.of(
            new CreateCredentialRequest().name("role_unset").awsIamRole(role),
            new CreateCredentialRequest()
                .name("compat_unset")
                .s3CompatibleAccessKey(s3Compatible("value")));
    for (CreateCredentialRequest request : requests) {
      assertThatThrownBy(() -> credentialRepository.addCredential(request), request.getName())
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
          .hasMessage("purpose is required.");
    }
    assertThat(
            credentialRepository
                .listCredentials(Optional.empty(), Optional.empty(), Optional.empty())
                .getCredentials())
        .isEmpty();
  }

  @Test
  void testLongCommentsAreStored() {
    AwsIamRoleRequest role = new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r");
    assertThat(
            credentialRepository
                .addCredential(
                    new CreateCredentialRequest()
                        .name("commented")
                        .purpose(CredentialPurpose.STORAGE)
                        .awsIamRole(role)
                        .comment(TestUtils.LONG_COMMENT))
                .getComment())
        .isEqualTo(TestUtils.LONG_COMMENT);
    assertThat(credentialRepository.getCredential("commented").getComment())
        .isEqualTo(TestUtils.LONG_COMMENT);
    credentialRepository.updateCredential(
        "commented", new UpdateCredentialRequest().comment(TestUtils.MULTI_BYTE_LONG_COMMENT));
    assertThat(credentialRepository.getCredential("commented").getComment())
        .isEqualTo(TestUtils.MULTI_BYTE_LONG_COMMENT);
  }

  private static S3CompatibleAccessKeyRequest s3Compatible(String secret) {
    return new S3CompatibleAccessKeyRequest().accessKeyId("key-id").secretAccessKey(secret);
  }

  private void createS3Compatible(String name, String secret) {
    credentialRepository.addCredential(
        new CreateCredentialRequest()
            .name(name)
            .purpose(CredentialPurpose.STORAGE)
            .s3CompatibleAccessKey(s3Compatible(secret)));
  }

  private String loadSecret(String name) {
    try (Session session = testDatabase.sessionFactory().openSession()) {
      return credentialRepository.getCredentialDAO(session, name).getS3SecretAccessKey(secretStore);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"credential", "endpoint", "pathStyle", "cancel"})
  void registrationValidatesCapturedCredentialAndCancellation(String changedField) {
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    repositories.getCatalogRepository().addCatalog(new CreateCatalog().name("cat"));
    repositories
        .getSchemaRepository()
        .createSchema(new CreateSchema().catalogName("cat").name("sch"));
    createS3Compatible("compat", "value");
    repositories
        .getExternalLocationRepository()
        .addExternalLocation(
            new CreateExternalLocation()
                .name("location")
                .url("s3://bucket/path")
                .endpoint("http://storage.example.com:9000")
                .credentialName("compat"));
    var metadata = NormalizedURL.from("s3://bucket/path/t/metadata/v1.metadata.json");
    var tables = repositories.getTableRepository();
    var storage = tables.getIcebergRegistrationStorage("cat", "sch", metadata);
    var snapshot = tables.getRegistrationLocationCredential(storage).orElseThrow();
    assertThat(snapshot.credential().getCredentialFingerprint())
        .isEqualTo(storage.credential().orElseThrow().fingerprint());
    if (changedField.equals("cancel")) {
      ServiceRequestContext context = ServiceRequestContext.current();
      context.cancel();
      context.whenRequestCancelled().join();
      assertThatThrownBy(() -> tables.getRegistrationLocationCredential(storage))
          .isInstanceOf(BaseException.class)
          .hasCauseInstanceOf(CancellationException.class);
      return;
    }
    switch (changedField) {
      case "credential" ->
          credentialRepository.updateCredential(
              "compat",
              new UpdateCredentialRequest().s3CompatibleAccessKey(s3Compatible("changed")));
      case "endpoint" ->
          repositories
              .getExternalLocationRepository()
              .updateExternalLocation(
                  "location",
                  new UpdateExternalLocation().endpoint("http://other.example.com:9000"));
      case "pathStyle" ->
          repositories
              .getExternalLocationRepository()
              .updateExternalLocation(
                  "location", new UpdateExternalLocation().pathStyleAccess(true));
      default -> throw new IllegalArgumentException(changedField);
    }

    assertThat(snapshot.credential().getCredentialFingerprint())
        .isEqualTo(storage.credential().orElseThrow().fingerprint());
    assertThat(snapshot.location().getEndpoint()).isEqualTo("http://storage.example.com:9000");
    assertThat(snapshot.location().getS3PathStyleAccess()).isFalse();
    assertThatThrownBy(() -> tables.getRegistrationLocationCredential(storage))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE))
        .hasMessageContaining("storage credential changed");
    assertThatThrownBy(
            () ->
                tables.registerTableForIceberg(
                    new CreateTable()
                        .catalogName("cat")
                        .schemaName("sch")
                        .name("t")
                        .tableType(TableType.MANAGED)
                        .dataSourceFormat(DataSourceFormat.ICEBERG)
                        .columns(List.of())
                        .storageLocation("s3://bucket/path/t")
                        .properties(Map.of()),
                    metadata,
                    storage))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE))
        .hasMessageContaining("storage credential changed");
    try (Session session = testDatabase.sessionFactory().openSession()) {
      assertThat(
              session
                  .createSelectionQuery("SELECT count(*) FROM TableInfoDAO", Long.class)
                  .getSingleResult())
          .isZero();
    }
  }

  @Test
  void testUpdateStoresANewKeyPairAndKeepsItOtherwise() {
    createS3Compatible("credential", "value-0");
    assertThat(loadSecret("credential")).isEqualTo("value-0");

    // A new key pair replaces the stored value.
    credentialRepository.updateCredential(
        "credential", new UpdateCredentialRequest().s3CompatibleAccessKey(s3Compatible("value-1")));
    assertThat(loadSecret("credential")).isEqualTo("value-1");

    // A change that keeps the key pair keeps its value.
    credentialRepository.updateCredential(
        "credential", new UpdateCredentialRequest().newName("renamed").comment("comment"));
    assertThat(loadSecret("renamed")).isEqualTo("value-1");
    assertThat(secretStore.stored).hasSize(2);
  }

  private static GcpServiceAccountKeyRequest gcpKey(String privateKey) {
    return new GcpServiceAccountKeyRequest()
        .email("sa@project.iam.gserviceaccount.com")
        .privateKeyId("key-id")
        .privateKey(privateKey);
  }

  @Test
  void invalidCredentialTypeTakesPrecedenceOverNameConflict() {
    for (String name : List.of("source", "taken")) {
      credentialRepository.addCredential(
          new CreateCredentialRequest()
              .name(name)
              .purpose(CredentialPurpose.STORAGE)
              .s3CompatibleAccessKey(s3Compatible("value")));
    }
    var update =
        new UpdateCredentialRequest()
            .newName("taken")
            .gcpServiceAccountKey(gcpKey(TestUtils.generatePkcs8PrivateKeyPem()));
    assertThatThrownBy(() -> credentialRepository.updateCredential("source", update))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
        .hasMessageContaining("is not a gcp_service_account_key credential");
  }

  @Test
  void replacingGcpKeyRemovesTheOldSecretReference() {
    var key = gcpKey(TestUtils.generatePkcs8PrivateKeyPem());
    credentialRepository.addCredential(
        new CreateCredentialRequest()
            .name("gcp")
            .purpose(CredentialPurpose.STORAGE)
            .gcpServiceAccountKey(key));
    assertThat(storedCredentials().get("gcp")).contains("test:0");
    String fingerprint;
    try (Session session = testDatabase.sessionFactory().openSession()) {
      fingerprint =
          credentialRepository.getCredentialDAO(session, "gcp").getCredentialFingerprint();
    }

    String replacement = TestUtils.generatePkcs8PrivateKeyPem();
    for (var invalid :
        List.of(
            Map.entry("email is required", gcpKey(replacement).email("")),
            Map.entry("PKCS#8", gcpKey("invalid")),
            Map.entry("private_key_id is required", gcpKey(replacement).privateKeyId(null)))) {
      assertThatThrownBy(
              () ->
                  credentialRepository.updateCredential(
                      "gcp",
                      new UpdateCredentialRequest().gcpServiceAccountKey(invalid.getValue())))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
          .hasMessageContaining(invalid.getKey());
      try (Session session = testDatabase.sessionFactory().openSession()) {
        assertThat(
                credentialRepository.getCredentialDAO(session, "gcp").getGcpPrivateKey(secretStore))
            .isEqualTo(key.getPrivateKey());
      }
    }

    credentialRepository.updateCredential(
        "gcp", new UpdateCredentialRequest().gcpServiceAccountKey(gcpKey(replacement)));
    assertThat(storedCredentials().get("gcp")).doesNotContain("test:0", "BEGIN");
    try (Session session = testDatabase.sessionFactory().openSession()) {
      var updated = credentialRepository.getCredentialDAO(session, "gcp");
      assertThat(updated.getCredentialFingerprint()).isNotEqualTo(fingerprint);
      assertThat(updated.getGcpPrivateKey(secretStore)).isEqualTo(replacement);
    }
  }

  private CredentialRepository repositoryWithKey(Optional<String> key) {
    return new CredentialRepository(
        repositories,
        testDatabase.sessionFactory(),
        new ServerProperties(new Properties()),
        new EncryptedCredentialSecretStore(key));
  }

  @Test
  void testUnreadableSecretsAreFoundForAMissingOrChangedKey() {
    Optional<String> key = Optional.of(TestUtils.CREDENTIAL_ENCRYPTION_KEY);
    for (String name : List.of("b_credential", "a_credential")) {
      repositoryWithKey(key)
          .addCredential(
              new CreateCredentialRequest()
                  .name(name)
                  .purpose(CredentialPurpose.STORAGE)
                  .s3CompatibleAccessKey(s3Compatible("value")));
    }
    repositoryWithKey(key)
        .addCredential(
            new CreateCredentialRequest()
                .name("c_gcp_credential")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccountKey(
                    new GcpServiceAccountKeyRequest()
                        .email("sa@project.iam.gserviceaccount.com")
                        .privateKeyId("key-id")
                        .privateKey(TestUtils.generatePkcs8PrivateKeyPem())));
    repositoryWithKey(key)
        .addCredential(
            new CreateCredentialRequest()
                .name("d_azure_credential")
                .purpose(CredentialPurpose.STORAGE)
                .azureServicePrincipal(
                    new AzureServicePrincipalRequest()
                        .directoryId("00000000-0000-0000-0000-000000000001")
                        .applicationId("00000000-0000-0000-0000-000000000002")
                        .clientSecret("azure-secret")));
    // An IAM role holds no secret, so it is never reported.
    repositoryWithKey(key)
        .addCredential(
            new CreateCredentialRequest()
                .name("role")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));

    assertThat(repositoryWithKey(key).findUnreadableSecrets()).isEmpty();
    assertThat(repositoryWithKey(Optional.empty()).findUnreadableSecrets())
        .containsOnlyKeys("a_credential", "b_credential", "c_gcp_credential", "d_azure_credential")
        .allSatisfy(
            (name, failure) ->
                assertThat(failure.getMessage()).contains("no server.credential-encryption-key"));
    assertThat(
            repositoryWithKey(Optional.of(Base64.getEncoder().encodeToString(new byte[32])))
                .findUnreadableSecrets())
        .containsOnlyKeys("a_credential", "b_credential", "c_gcp_credential", "d_azure_credential")
        .allSatisfy(
            (name, failure) -> assertThat(failure.getMessage()).contains("encrypted with key"));
  }

  private CredentialRepository repositoryWithKeys(String key, List<String> previousKeys) {
    return new CredentialRepository(
        repositories,
        testDatabase.sessionFactory(),
        new ServerProperties(new Properties()),
        new EncryptedCredentialSecretStore(Optional.of(key), previousKeys));
  }

  /** The stored credential column of each credential, by name. */
  private Map<String, String> storedCredentials() {
    try (Session session = testDatabase.sessionFactory().openSession()) {
      return session
          .createQuery("SELECT name, credential FROM CredentialDAO", Object[].class)
          .list()
          .stream()
          .collect(Collectors.toMap(row -> (String) row[0], row -> (String) row[1]));
    }
  }

  @Test
  void testStartupReencryptsSecretsStoredWithAPreviousKey() {
    String oldKey = TestUtils.CREDENTIAL_ENCRYPTION_KEY;
    String newKey = Base64.getEncoder().encodeToString(new byte[32]);
    String lostKey = Base64.getEncoder().encodeToString("k".repeat(32).getBytes(UTF_8));
    String privateKey = TestUtils.generatePkcs8PrivateKeyPem();
    repositoryWithKey(Optional.of(oldKey))
        .addCredential(
            new CreateCredentialRequest()
                .name("s3")
                .purpose(CredentialPurpose.STORAGE)
                .s3CompatibleAccessKey(s3Compatible("value")));
    repositoryWithKey(Optional.of(oldKey))
        .addCredential(
            new CreateCredentialRequest()
                .name("gcp")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccountKey(
                    new GcpServiceAccountKeyRequest()
                        .email("sa@project.iam.gserviceaccount.com")
                        .privateKeyId("key-id")
                        .privateKey(privateKey)));
    repositoryWithKey(Optional.of(oldKey))
        .addCredential(
            new CreateCredentialRequest()
                .name("azure")
                .purpose(CredentialPurpose.STORAGE)
                .azureServicePrincipal(
                    new AzureServicePrincipalRequest()
                        .directoryId("00000000-0000-0000-0000-000000000001")
                        .applicationId("00000000-0000-0000-0000-000000000002")
                        .clientSecret("azure-secret-value")));
    // Stored with a key the rotated server does not have: left as it is, and reported.
    repositoryWithKey(Optional.of(lostKey))
        .addCredential(
            new CreateCredentialRequest()
                .name("lost")
                .purpose(CredentialPurpose.STORAGE)
                .s3CompatibleAccessKey(s3Compatible("value")));
    // Not even JSON: also left as it is, and reported.
    createS3Compatible("broken", "value");
    try (Session session = testDatabase.sessionFactory().openSession()) {
      session.beginTransaction();
      session
          .createMutationQuery("UPDATE CredentialDAO SET credential = 'not json' WHERE name = :n")
          .setParameter("n", "broken")
          .executeUpdate();
      session.getTransaction().commit();
    }
    Map<String, String> before = storedCredentials();

    CredentialRepository rotated = repositoryWithKeys(newKey, List.of(oldKey));
    assertThat(rotated.reencryptOutdatedSecrets()).isEqualTo(3);
    Map<String, String> after = storedCredentials();
    String newKeyId = after.get("s3").split("\"secret_access_key\":\"v1:")[1].substring(0, 8);
    assertThat(after.get("s3")).isNotEqualTo(before.get("s3")).contains("key-id");
    assertThat(after.get("gcp")).contains("\"private_key\":\"v1:" + newKeyId + ":");
    assertThat(after.get("azure"))
        .isNotEqualTo(before.get("azure"))
        .contains("\"client_secret\":\"v1:" + newKeyId + ":");
    assertThat(after.get("lost")).isEqualTo(before.get("lost"));
    assertThat(after.get("broken")).isEqualTo("not json");
    // A second start changes nothing.
    assertThat(rotated.reencryptOutdatedSecrets()).isZero();
    assertThat(storedCredentials()).isEqualTo(after);

    // The old key can now be dropped.
    CredentialRepository newKeyOnly = repositoryWithKeys(newKey, List.of());
    assertThat(newKeyOnly.findUnreadableSecrets())
        .containsOnlyKeys("broken", "lost")
        .hasEntrySatisfying(
            "lost",
            failure ->
                assertThat(failure.getMessage())
                    .contains("server.credential-encryption-previous-keys"));
    try (Session session = testDatabase.sessionFactory().openSession()) {
      EncryptedCredentialSecretStore store =
          new EncryptedCredentialSecretStore(Optional.of(newKey));
      assertThat(newKeyOnly.getCredentialDAO(session, "s3").getS3SecretAccessKey(store))
          .isEqualTo("value");
      assertThat(newKeyOnly.getCredentialDAO(session, "gcp").getGcpPrivateKey(store))
          .isEqualTo(privateKey);
      assertThat(newKeyOnly.getCredentialDAO(session, "azure").getAzureClientSecret(store))
          .isEqualTo("azure-secret-value");
    }
  }

  @Test
  void testStartupFailsWhenASecretCannotBeStoredAgain() {
    String oldKey = TestUtils.CREDENTIAL_ENCRYPTION_KEY;
    String newKey = Base64.getEncoder().encodeToString(new byte[32]);
    for (String name : List.of("s3", "s3-other")) {
      repositoryWithKey(Optional.of(oldKey))
          .addCredential(
              new CreateCredentialRequest()
                  .name(name)
                  .purpose(CredentialPurpose.STORAGE)
                  .s3CompatibleAccessKey(s3Compatible("value")));
    }
    Map<String, String> before = storedCredentials();
    // Reads with the previous key and stores the first value again, but not the second: the first
    // is rolled back too.
    AtomicInteger stores = new AtomicInteger();
    EncryptedCredentialSecretStore failingStore =
        new EncryptedCredentialSecretStore(Optional.of(newKey), List.of(oldKey)) {
          @Override
          public String store(String secret, SecretContext context) {
            if (stores.incrementAndGet() == 2) {
              throw new IllegalStateException("store failed");
            }
            return super.store(secret, context);
          }
        };
    CredentialRepository rotated =
        new CredentialRepository(
            repositories,
            testDatabase.sessionFactory(),
            new ServerProperties(new Properties()),
            failingStore);

    assertThatThrownBy(rotated::reencryptOutdatedSecrets).hasStackTraceContaining("store failed");
    assertThat(storedCredentials()).isEqualTo(before);
  }

  /** Creates credential "s3" with its secret stored with {@code key}, and returns its id. */
  private UUID createS3CompatibleWithKey(String key) {
    return UUID.fromString(
        repositoryWithKey(Optional.of(key))
            .addCredential(
                new CreateCredentialRequest()
                    .name("s3")
                    .purpose(CredentialPurpose.STORAGE)
                    .s3CompatibleAccessKey(s3Compatible("value")))
            .getId());
  }

  /**
   * A repository on the database's own lock timeout, which can be to wait forever: the
   * re-encryption must bound its lock waits itself.
   */
  private CredentialRepository repositoryWithStore(CredentialSecretStore store) {
    return new CredentialRepository(
        repositories, testDatabase.sessionFactory(), new ServerProperties(new Properties()), store);
  }

  private enum ConcurrentChange {
    CURRENT_KEY,
    OLD_KEY,
    DELETE
  }

  @ParameterizedTest
  @EnumSource(ConcurrentChange.class)
  void testStartupReencryptionRechecksTheLockedRow(ConcurrentChange change) throws Exception {
    String oldKey = TestUtils.CREDENTIAL_ENCRYPTION_KEY;
    String newKey = Base64.getEncoder().encodeToString(new byte[32]);
    UUID id = createS3CompatibleWithKey(oldKey);
    CredentialRepository rotated = repositoryWithKeys(newKey, List.of(oldKey));

    AtomicReference<String> replacementFingerprint = new AtomicReference<>();
    int reencrypted =
        testDatabase.runBlockedByHeldWrite(
            session -> {
              CredentialDAO dao =
                  session.find(CredentialDAO.class, id, LockModeType.PESSIMISTIC_WRITE);
              if (change == ConcurrentChange.DELETE) {
                session.remove(dao);
              } else {
                String key = change == ConcurrentChange.CURRENT_KEY ? newKey : oldKey;
                dao.setS3CompatibleAccessKey(
                    s3Compatible("replacement"),
                    new EncryptedCredentialSecretStore(Optional.of(key)));
                replacementFingerprint.set(dao.getCredentialFingerprint());
              }
            },
            rotated::reencryptOutdatedSecrets);

    assertThat(reencrypted).isEqualTo(change == ConcurrentChange.OLD_KEY ? 1 : 0);
    try (Session session = testDatabase.sessionFactory().openSession()) {
      CredentialDAO dao = session.find(CredentialDAO.class, id);
      if (change == ConcurrentChange.DELETE) {
        assertThat(dao).isNull();
      } else {
        assertThat(
                dao.getS3SecretAccessKey(new EncryptedCredentialSecretStore(Optional.of(newKey))))
            .isEqualTo("replacement");
        if (change == ConcurrentChange.CURRENT_KEY) {
          assertThat(dao.getCredentialFingerprint()).isEqualTo(replacementFingerprint.get());
        }
      }
    }
  }

  @Test
  void testStartupReencryptionRetriesWhileAnotherServerHoldsTheLock() throws Exception {
    String oldKey = TestUtils.CREDENTIAL_ENCRYPTION_KEY;
    String newKey = Base64.getEncoder().encodeToString(new byte[32]);
    UUID id = createS3CompatibleWithKey(oldKey);
    // The listed row is checked once per attempt before its lock is taken, so a second check means
    // the first attempt gave up waiting for the lock.
    AtomicInteger checks = new AtomicInteger();
    CompletableFuture<Void> retried = new CompletableFuture<>();
    EncryptedCredentialSecretStore store =
        new EncryptedCredentialSecretStore(Optional.of(newKey), List.of(oldKey)) {
          @Override
          public boolean isOutdated(String storedValue) {
            if (checks.incrementAndGet() == 2) {
              retried.complete(null);
            }
            return super.isOutdated(storedValue);
          }
        };
    CredentialRepository rotated = repositoryWithStore(store);

    // Another server holds the row's lock past the first attempt's lock timeout.
    int reencrypted =
        testDatabase.runBlockedByHeldWrite(
            session -> session.find(CredentialDAO.class, id, LockModeType.PESSIMISTIC_WRITE),
            () -> assertThat(retried).succeedsWithin(Duration.ofSeconds(30)),
            rotated::reencryptOutdatedSecrets);

    assertThat(reencrypted).isEqualTo(1);
    try (Session session = testDatabase.sessionFactory().openSession()) {
      assertThat(
              session
                  .find(CredentialDAO.class, id)
                  .getS3SecretAccessKey(new EncryptedCredentialSecretStore(Optional.of(newKey))))
          .isEqualTo("value");
    }
  }

  @Test
  void testStartupContinuesWhenTheLockIsHeldThroughEveryAttempt() {
    String oldKey = TestUtils.CREDENTIAL_ENCRYPTION_KEY;
    UUID id = createS3CompatibleWithKey(oldKey);
    Map<String, String> before = storedCredentials();
    CredentialRepository rotated =
        repositoryWithStore(
            new EncryptedCredentialSecretStore(
                Optional.of(Base64.getEncoder().encodeToString(new byte[32])), List.of(oldKey)));

    // The value stays readable with the previous key, for a later start to re-encrypt.
    try (Session held = testDatabase.sessionFactory().openSession()) {
      Transaction transaction = held.beginTransaction();
      held.find(CredentialDAO.class, id, LockModeType.PESSIMISTIC_WRITE);
      // In another thread, so a lock wait that does not time out fails the test, not hangs it.
      assertThat(
              assertTimeoutPreemptively(Duration.ofSeconds(30), rotated::reencryptOutdatedSecrets))
          .isZero();
      transaction.rollback();
    }
    assertThat(storedCredentials()).isEqualTo(before);
  }

  @Test
  void testTypeChangeWaitsForALocationChangeOnTheCredential() throws Exception {
    // A location change holds the credential's lock while it adds a gs:// location. A concurrent
    // change to s3_compatible_access_key waits for it, then sees the location and is refused.
    credentialRepository.addCredential(
        new CreateCredentialRequest()
            .name("role")
            .purpose(CredentialPurpose.STORAGE)
            .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));
    assertThatThrownBy(
            () ->
                testDatabase.runBlockedByHeldWrite(
                    session -> {
                      CredentialDAO role =
                          credentialRepository.getCredentialDAOForUpdate(session, "role");
                      session.persist(
                          ExternalLocationDAO.builder()
                              .id(UUID.randomUUID())
                              .name("location")
                              .url("gs://bucket/path")
                              .credentialId(role.getId())
                              .build());
                    },
                    () -> {
                      try (SafeCloseable ignored =
                          ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
                        return credentialRepository.updateCredential(
                            "role",
                            new UpdateCredentialRequest()
                                .s3CompatibleAccessKey(s3Compatible("value")));
                      }
                    }))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining(
            "Cannot change the type of credential 'role' while an external location uses it.")
        .hasMessageNotContaining("gs://bucket/path");
  }

  @Test
  void testLocationUpdateWaitsForATypeChangeOnItsCredential() throws Exception {
    // A type change to s3_compatible_access_key holds the credential's lock. A concurrent URL
    // change
    // of a location on that credential waits for it, then sees the new type and is refused.
    Repositories repositories =
        new Repositories(testDatabase.sessionFactory(), new ServerProperties(new Properties()));
    repositories
        .getCredentialRepository()
        .addCredential(
            new CreateCredentialRequest()
                .name("role")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));
    repositories
        .getExternalLocationRepository()
        .addExternalLocation(
            new CreateExternalLocation()
                .name("location")
                .url("s3://bucket/path")
                .credentialName("role"));
    assertThatThrownBy(
            () ->
                testDatabase.runBlockedByHeldWrite(
                    session -> makeS3Compatible(session, repositories, "role"),
                    () -> {
                      try (SafeCloseable ignored =
                          ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
                        return repositories
                            .getExternalLocationRepository()
                            .updateExternalLocation(
                                "location", new UpdateExternalLocation().url("gs://bucket/path"));
                      }
                    }))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("is an s3_compatible_access_key credential");
  }

  /** Changes a credential to s3_compatible_access_key in {@code session}, holding its lock. */
  private static void makeS3Compatible(Session session, Repositories repositories, String name) {
    CredentialDAO credential =
        repositories.getCredentialRepository().getCredentialDAOForUpdate(session, name);
    credential.setS3CompatibleAccessKey(
        s3Compatible("value"),
        new EncryptedCredentialSecretStore(Optional.of(TestUtils.CREDENTIAL_ENCRYPTION_KEY)));
    session.merge(credential);
  }

  @Test
  void testFailedChangesKeepTheCommittedValue() {
    createS3Compatible("credential", "value-0");

    // The name is taken, so the new credential is not persisted.
    assertThatThrownBy(() -> createS3Compatible("credential", "value-1"))
        .isInstanceOf(BaseException.class);

    // An IAM role credential used by a location cannot become an s3_compatible_access_key.
    credentialRepository.addCredential(
        new CreateCredentialRequest()
            .name("role")
            .purpose(CredentialPurpose.STORAGE)
            .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));
    try (Session session = testDatabase.sessionFactory().openSession()) {
      CredentialDAO role = credentialRepository.getCredentialDAO(session, "role");
      session.beginTransaction();
      session.persist(
          ExternalLocationDAO.builder()
              .id(UUID.randomUUID())
              .name("location")
              .url("gs://bucket/path")
              .credentialId(role.getId())
              .build());
      session.getTransaction().commit();
    }
    assertThatThrownBy(
            () ->
                credentialRepository.updateCredential(
                    "role",
                    new UpdateCredentialRequest().s3CompatibleAccessKey(s3Compatible("value-2"))))
        .isInstanceOf(BaseException.class);
    // The refused change left the role as it was.
    try (Session session = testDatabase.sessionFactory().openSession()) {
      CredentialDAO role = credentialRepository.getCredentialDAO(session, "role");
      assertThat(role.getCredentialType()).isEqualTo(CredentialDAO.CredentialType.AWS_IAM_ROLE);
      assertThat(role.getAwsIamRoleResponse().getRoleArn())
          .isEqualTo("arn:aws:iam::123456789012:role/r");
    }

    // The committed credential keeps its value.
    assertThat(loadSecret("credential")).isEqualTo("value-0");
  }

  @Test
  void testLocationUpdateDoesNotWriteBackAStaleUrl() throws Exception {
    // A URL change holds the location's lock. A concurrent comment change waits for it, then reads
    // the new URL, so it does not write the old one back.
    Repositories repositories =
        new Repositories(testDatabase.sessionFactory(), new ServerProperties(new Properties()));
    repositories
        .getCredentialRepository()
        .addCredential(
            new CreateCredentialRequest()
                .name("role")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));
    repositories
        .getExternalLocationRepository()
        .addExternalLocation(
            new CreateExternalLocation()
                .name("location")
                .url("gs://bucket/path")
                .credentialName("role"));
    testDatabase.runBlockedByHeldWrite(
        session ->
            session
                .createQuery(
                    "FROM ExternalLocationDAO WHERE name = :name", ExternalLocationDAO.class)
                .setParameter("name", "location")
                .setLockMode(LockModeType.PESSIMISTIC_WRITE)
                .getSingleResult()
                .setUrl("s3://bucket/path"),
        () -> {
          try (SafeCloseable ignored =
              ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
            return repositories
                .getExternalLocationRepository()
                .updateExternalLocation(
                    "location", new UpdateExternalLocation().comment("comment"));
          }
        });
    assertThat(repositories.getExternalLocationRepository().getExternalLocation("location"))
        .returns("s3://bucket/path", ExternalLocationInfo::getUrl)
        .returns("comment", ExternalLocationInfo::getComment);
  }

  @Test
  void testDeleteByAnOldNameAfterARenameFindsNothing() throws Exception {
    // A delete that read the credential's id waits for its lock while another change commits: a
    // rename, a delete, or a delete and a new credential of the same name. The row it read no
    // longer has the name, or is gone, so the delete finds nothing rather than delete another row.
    CreateCredentialRequest before =
        new CreateCredentialRequest()
            .name("before")
            .purpose(CredentialPurpose.STORAGE)
            .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r"));
    Map<String, Consumer<Session>> changes =
        Map.of(
            "rename",
            session ->
                credentialRepository.getCredentialDAOForUpdate(session, "before").setName("after"),
            "delete",
            session ->
                session.remove(credentialRepository.getCredentialDAOForUpdate(session, "before")),
            "delete and recreate",
            session -> {
              session.remove(credentialRepository.getCredentialDAOForUpdate(session, "before"));
              // Deleted first, as the new row takes the name.
              session.flush();
              session.persist(CredentialDAO.from(before, "test-user", secretStore));
            });
    for (Map.Entry<String, Consumer<Session>> change : changes.entrySet()) {
      String deletedId = credentialRepository.addCredential(before).getId();
      assertThatThrownBy(
              () ->
                  testDatabase.runBlockedByHeldWrite(
                      change.getValue(),
                      () -> credentialRepository.deleteCredential("before", /* force= */ true)))
          .as(change.getKey())
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("Credential not found: before");
      // Whatever holds a name now is left as it is.
      try (Session session = testDatabase.sessionFactory().openSession()) {
        CredentialDAO renamed = credentialRepository.getCredentialDAO(session, "after");
        CredentialDAO recreated = credentialRepository.getCredentialDAO(session, "before");
        switch (change.getKey()) {
          case "rename" -> assertThat(renamed).isNotNull();
          case "delete" -> assertThat(recreated).isNull();
          default -> assertThat(recreated.getId().toString()).isNotEqualTo(deletedId);
        }
      }
      for (String name : List.of("after", "before")) {
        try (Session session = testDatabase.sessionFactory().openSession()) {
          if (credentialRepository.getCredentialDAO(session, name) != null) {
            credentialRepository.deleteCredential(name, /* force= */ true);
          }
        }
      }
    }
  }

  @Test
  void testLockedLookupMatchesNamesAsTheDatabaseDoes() throws Exception {
    // MySQL's default collation finds "MyCred" for "mycred"; the locked read must find the same
    // credential a plain lookup does, on every database, or updates would get NOT_FOUND. The test
    // databases compare names exactly, so on MySQL the column takes the default collation here.
    try (Connection connection = testDatabase.dataSource().getConnection();
        Statement statement = connection.createStatement()) {
      if (connection.getMetaData().getDatabaseProductName().equals("MySQL")) {
        statement.execute(
            "ALTER TABLE uc_credentials MODIFY name varchar(255) NOT NULL"
                + " COLLATE utf8mb4_0900_ai_ci");
      }
    }
    credentialRepository.addCredential(
        new CreateCredentialRequest()
            .name("MyCred")
            .purpose(CredentialPurpose.STORAGE)
            .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));
    try (Session session = testDatabase.sessionFactory().openSession()) {
      session.beginTransaction();
      CredentialDAO plain = credentialRepository.getCredentialDAO(session, "mycred");
      CredentialDAO locked = credentialRepository.getCredentialDAOForUpdate(session, "mycred");
      assertThat(locked == null).isEqualTo(plain == null);
      session.getTransaction().rollback();
    }
  }

  @Test
  void testDeleteWaitsForALocationChangeOnTheCredential() throws Exception {
    // A location change holds the credential's lock while it adds a location. A concurrent delete
    // waits for it, then sees the location and is refused.
    credentialRepository.addCredential(
        new CreateCredentialRequest()
            .name("role")
            .purpose(CredentialPurpose.STORAGE)
            .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));
    assertThatThrownBy(
            () ->
                testDatabase.runBlockedByHeldWrite(
                    session -> {
                      CredentialDAO role =
                          credentialRepository.getCredentialDAOForUpdate(session, "role");
                      session.persist(
                          ExternalLocationDAO.builder()
                              .id(UUID.randomUUID())
                              .name("location")
                              .url("s3://bucket/path")
                              .credentialId(role.getId())
                              .build());
                    },
                    () -> credentialRepository.deleteCredential("role", /* force= */ false)))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("Credential still used by external location 'location'");
  }

  @Test
  void testLocationLockDoesNotBlockACreateOnItsCredential() throws Exception {
    // A location update locks only that location's row, then its credential. A concurrent create
    // on the credential locks the credential, then inserts a location, which the update's lock must
    // not block, or the two would deadlock. On MySQL a locking read by the unindexed name locked
    // every row and gap up to the match, so the location locked here is the one with the highest
    // id, and an insert below it would wait.
    Repositories repositories =
        new Repositories(testDatabase.sessionFactory(), new ServerProperties(new Properties()));
    repositories
        .getCredentialRepository()
        .addCredential(
            new CreateCredentialRequest()
                .name("role")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));
    for (int i = 0; i < 10; i++) {
      repositories
          .getExternalLocationRepository()
          .addExternalLocation(
              new CreateExternalLocation()
                  .name("location" + i)
                  .url("s3://bucket/path" + i)
                  .credentialName("role"));
    }
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try (Session session = testDatabase.sessionFactory().openSession()) {
      String lastName =
          session
              .createSelectionQuery(
                  "SELECT name FROM ExternalLocationDAO ORDER BY id DESC", String.class)
              .setMaxResults(1)
              .getSingleResult();
      session.beginTransaction();
      assertThat(
              repositories
                  .getExternalLocationRepository()
                  .getExternalLocationDAOForUpdate(session, lastName))
          .isNotNull();
      Future<?> locationCreate =
          pool.submit(
              () -> {
                try (SafeCloseable ignored =
                    ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
                  repositories
                      .getExternalLocationRepository()
                      .addExternalLocation(
                          new CreateExternalLocation()
                              .name("new_location")
                              .url("s3://bucket/new")
                              .credentialName("role"));
                }
              });
      locationCreate.get(30, TimeUnit.SECONDS);
      assertThat(repositories.getCredentialRepository().getCredentialDAOForUpdate(session, "role"))
          .isNotNull();
      session.getTransaction().commit();
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void testLocationCreateWaitsForATypeChangeOnItsCredential() throws Exception {
    // A type change to s3_compatible_access_key holds the credential's lock. A concurrent create of
    // a gs:// location on that credential waits for it, then sees the new type and is refused.
    Repositories repositories =
        new Repositories(testDatabase.sessionFactory(), new ServerProperties(new Properties()));
    repositories
        .getCredentialRepository()
        .addCredential(
            new CreateCredentialRequest()
                .name("role")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));
    assertThatThrownBy(
            () ->
                testDatabase.runBlockedByHeldWrite(
                    session -> makeS3Compatible(session, repositories, "role"),
                    () -> {
                      try (SafeCloseable ignored =
                          ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
                        return repositories
                            .getExternalLocationRepository()
                            .addExternalLocation(
                                new CreateExternalLocation()
                                    .name("location")
                                    .url("gs://bucket/path")
                                    .credentialName("role"));
                      }
                    }))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("is an s3_compatible_access_key credential");
  }

  private static GcpApplicationDefaultCredentials mockAdcWithEmail(String masterEmail) {
    ComputeEngineCredentials creds = org.mockito.Mockito.mock(ComputeEngineCredentials.class);
    org.mockito.Mockito.when(creds.getAccount()).thenReturn(masterEmail);
    return () -> creds;
  }

  private CredentialRepository gcpCredentialRepository(GcpApplicationDefaultCredentials adc) {
    return new CredentialRepository(
        repositories,
        testDatabase.sessionFactory(),
        new ServerProperties(new Properties()),
        new EncryptedCredentialSecretStore(Optional.empty()),
        adc);
  }

  @Test
  void testGcpServiceAccountCrudUniquenessAndExternalLocationRules() {
    String masterSa = "uc-master@uc-proj.iam.gserviceaccount.com";
    String dataSa1 = "data-sa-1@customer.iam.gserviceaccount.com";
    String dataSa2 = "data-sa-2@customer.iam.gserviceaccount.com";
    AtomicInteger adcCalls = new AtomicInteger();
    GcpApplicationDefaultCredentials countingAdc =
        () -> {
          adcCalls.incrementAndGet();
          return mockAdcWithEmail(masterSa).load();
        };
    CredentialRepository repo = gcpCredentialRepository(countingAdc);

    // Create succeeds without server.credential-encryption-key and returns master SA email.
    CredentialInfo created =
        repo.addCredential(
            new CreateCredentialRequest()
                .name("gcp_sa_1")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccount(
                    new GcpServiceAccountRequest()
                        .serviceAccountEmail("DATA-SA-1@Customer.iam.gserviceaccount.com")));
    assertThat(created.getGcpServiceAccount().getServiceAccountEmail()).isEqualTo(dataSa1);
    assertThat(created.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
        .isEqualTo(masterSa);

    // getCredentialId, getCredential, listCredentials, and updateCredential are cloud-free:
    // they reuse the cached master SA email without calling ADC again.
    int callsBeforeReads = adcCalls.get();
    assertThat(repo.getCredentialId("gcp_sa_1")).isEqualTo(created.getId());
    assertThat(
            repo.getCredential("gcp_sa_1")
                .getGcpServiceAccount()
                .getUnityCatalogServiceAccountEmail())
        .isEqualTo(masterSa);
    assertThat(
            repo.listCredentials(Optional.empty(), Optional.empty(), Optional.empty())
                .getCredentials())
        .filteredOn(c -> c.getName().equals("gcp_sa_1"))
        .singleElement()
        .satisfies(
            c ->
                assertThat(c.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
                    .isEqualTo(masterSa));
    assertThat(adcCalls.get()).isEqualTo(callsBeforeReads);

    // Duplicate service_account_email (even different case) is rejected without leaking other name.
    assertThatThrownBy(
            () ->
                repo.addCredential(
                    new CreateCredentialRequest()
                        .name("gcp_sa_dup")
                        .purpose(CredentialPurpose.STORAGE)
                        .gcpServiceAccount(
                            new GcpServiceAccountRequest()
                                .serviceAccountEmail(dataSa1.toUpperCase(java.util.Locale.ROOT)))))
        .isInstanceOf(BaseException.class)
        .satisfies(
            e -> {
              BaseException base = (BaseException) e;
              assertThat(base.getErrorCode()).isEqualTo(ErrorCode.ALREADY_EXISTS);
              assertThat(base.getMessage()).doesNotContain("gcp_sa_1");
            });

    // Coexistence with gcp_service_account_key for the same email is allowed (migration path).
    credentialRepository.addCredential(
        new CreateCredentialRequest()
            .name("gcp_static_key")
            .purpose(CredentialPurpose.STORAGE)
            .gcpServiceAccountKey(
                new GcpServiceAccountKeyRequest()
                    .email(dataSa2)
                    .privateKeyId("key-1")
                    .privateKey(TestUtils.generatePkcs8PrivateKeyPem())));
    CredentialInfo created2 =
        repo.addCredential(
            new CreateCredentialRequest()
                .name("gcp_sa_2")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccount(new GcpServiceAccountRequest().serviceAccountEmail(dataSa2)));
    assertThat(created2.getGcpServiceAccount().getServiceAccountEmail()).isEqualTo(dataSa2);

    // External location allows gs:// and rejects s3:// or endpoint.
    ExternalLocationInfo loc =
        repositories
            .getExternalLocationRepository()
            .addExternalLocation(
                new CreateExternalLocation()
                    .name("gcs_impersonated_loc")
                    .url("gs://customer-bucket/data")
                    .credentialName("gcp_sa_1"));
    assertThat(loc.getCredentialName()).isEqualTo("gcp_sa_1");
    assertThatThrownBy(
            () ->
                repositories
                    .getExternalLocationRepository()
                    .addExternalLocation(
                        new CreateExternalLocation()
                            .name("bad_s3_loc")
                            .url("s3://customer-bucket/data")
                            .credentialName("gcp_sa_1")))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("gcp_service_account")
        .hasMessageContaining("gs://");

    // Updating service_account_email to another credential's email fails with ALREADY_EXISTS.
    assertThatThrownBy(
            () ->
                repo.updateCredential(
                    "gcp_sa_1",
                    new UpdateCredentialRequest()
                        .gcpServiceAccount(
                            new GcpServiceAccountRequest().serviceAccountEmail(dataSa2))))
        .isInstanceOf(BaseException.class)
        .satisfies(
            e -> {
              BaseException base = (BaseException) e;
              assertThat(base.getErrorCode()).isEqualTo(ErrorCode.ALREADY_EXISTS);
              assertThat(base.getMessage()).doesNotContain("gcp_sa_2");
            });

    // Updating service_account_email to a new unique email succeeds without calling ADC again.
    int callsBeforeUpdate = adcCalls.get();
    String dataSa3 = "data-sa-3@customer.iam.gserviceaccount.com";
    CredentialInfo updated =
        repo.updateCredential(
            "gcp_sa_1",
            new UpdateCredentialRequest()
                .comment("rotated")
                .gcpServiceAccount(new GcpServiceAccountRequest().serviceAccountEmail(dataSa3)));
    assertThat(updated.getComment()).isEqualTo("rotated");
    assertThat(updated.getGcpServiceAccount().getServiceAccountEmail()).isEqualTo(dataSa3);
    assertThat(updated.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
        .isEqualTo(masterSa);
    assertThat(adcCalls.get()).isEqualTo(callsBeforeUpdate);

    // Updating to same email (idempotent) succeeds.
    CredentialInfo sameEmail =
        repo.updateCredential(
            "gcp_sa_1",
            new UpdateCredentialRequest()
                .gcpServiceAccount(new GcpServiceAccountRequest().serviceAccountEmail(dataSa3)));
    assertThat(sameEmail.getGcpServiceAccount().getServiceAccountEmail()).isEqualTo(dataSa3);

    // Type changes from or to gcp_service_account are rejected.
    assertThatThrownBy(
            () ->
                repo.updateCredential(
                    "gcp_sa_1",
                    new UpdateCredentialRequest()
                        .awsIamRole(
                            new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r"))))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
    assertThatThrownBy(
            () ->
                repo.updateCredential(
                    "gcp_static_key",
                    new UpdateCredentialRequest()
                        .gcpServiceAccount(
                            new GcpServiceAccountRequest()
                                .serviceAccountEmail("new@customer.iam.gserviceaccount.com"))))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
    credentialRepository.addCredential(
        new CreateCredentialRequest()
            .name("aws_role_cred")
            .purpose(CredentialPurpose.STORAGE)
            .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));
    assertThatThrownBy(
            () ->
                repo.updateCredential(
                    "aws_role_cred",
                    new UpdateCredentialRequest()
                        .gcpServiceAccount(
                            new GcpServiceAccountRequest()
                                .serviceAccountEmail("new@customer.iam.gserviceaccount.com"))))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);

    // On a fresh repository (e.g. after a restart or on a read replica):
    // 1. Reading a non-gcp_service_account credential does not invoke ADC.
    // 2. Updating a gcp_service_account credential before the email is cached uses only the cache
    //    (returns null without invoking ADC) so committed updates never block before policy reload.
    // 3. The first get or list on a gcp_service_account credential lazily resolves and caches
    //    unity_catalog_service_account_email for the process, which subsequent list and update
    //    calls reuse.
    AtomicInteger lazyAdcCalls = new AtomicInteger();
    CredentialRepository freshRepo =
        gcpCredentialRepository(
            () -> {
              lazyAdcCalls.incrementAndGet();
              return mockAdcWithEmail(masterSa).load();
            });
    assertThat(freshRepo.getCredential("aws_role_cred").getAwsIamRole()).isNotNull();
    assertThat(lazyAdcCalls).hasValue(0);

    CredentialInfo uncachedUpdate =
        freshRepo.updateCredential(
            "gcp_sa_1", new UpdateCredentialRequest().comment("updated before cache"));
    assertThat(uncachedUpdate.getComment()).isEqualTo("updated before cache");
    assertThat(uncachedUpdate.getGcpServiceAccount().getServiceAccountEmail()).isEqualTo(dataSa3);
    assertThat(uncachedUpdate.getGcpServiceAccount().getUnityCatalogServiceAccountEmail()).isNull();
    assertThat(lazyAdcCalls).hasValue(0);

    CredentialInfo lazilyResolvedRead = freshRepo.getCredential("gcp_sa_1");
    assertThat(lazilyResolvedRead.getGcpServiceAccount().getServiceAccountEmail())
        .isEqualTo(dataSa3);
    assertThat(lazilyResolvedRead.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
        .isEqualTo(masterSa);
    assertThat(lazyAdcCalls).hasValue(1);

    // Subsequent list and update reuse the cached email without calling ADC again.
    assertThat(
            freshRepo
                .listCredentials(Optional.empty(), Optional.empty(), Optional.empty())
                .getCredentials())
        .filteredOn(c -> c.getName().equals("gcp_sa_1"))
        .singleElement()
        .satisfies(
            c ->
                assertThat(c.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
                    .isEqualTo(masterSa));
    CredentialInfo lazilyResolvedUpdate =
        freshRepo.updateCredential(
            "gcp_sa_1", new UpdateCredentialRequest().comment("updated with cached adc"));
    assertThat(lazilyResolvedUpdate.getComment()).isEqualTo("updated with cached adc");
    assertThat(lazilyResolvedUpdate.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
        .isEqualTo(masterSa);
    assertThat(lazyAdcCalls).hasValue(1);

    // On a fresh repository whose ADC load() throws IOException, get/list/update succeed and
    // return null for unity_catalog_service_account_email, backing off instead of retrying on
    // every read.
    AtomicInteger failingAdcCalls = new AtomicInteger();
    CredentialRepository failingAdcRepo =
        gcpCredentialRepository(
            () -> {
              failingAdcCalls.incrementAndGet();
              throw new IOException("metadata unreachable");
            });
    CredentialInfo readWithFailingAdc = failingAdcRepo.getCredential("gcp_sa_1");
    assertThat(readWithFailingAdc.getGcpServiceAccount().getServiceAccountEmail())
        .isEqualTo(dataSa3);
    assertThat(readWithFailingAdc.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
        .isNull();
    assertThat(
            failingAdcRepo
                .listCredentials(Optional.empty(), Optional.empty(), Optional.empty())
                .getCredentials())
        .filteredOn(c -> c.getName().equals("gcp_sa_1"))
        .singleElement()
        .satisfies(
            c ->
                assertThat(c.getGcpServiceAccount().getUnityCatalogServiceAccountEmail()).isNull());
    CredentialInfo updatedWithFailingAdc =
        failingAdcRepo.updateCredential(
            "gcp_sa_1", new UpdateCredentialRequest().comment("updated without adc"));
    assertThat(updatedWithFailingAdc.getComment()).isEqualTo("updated without adc");
    assertThat(updatedWithFailingAdc.getGcpServiceAccount().getServiceAccountEmail())
        .isEqualTo(dataSa3);
    assertThat(updatedWithFailingAdc.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
        .isNull();
    assertThat(failingAdcCalls).hasValue(1);

    // On a fresh repository whose ComputeEngineCredentials.getAccount() throws RuntimeException,
    // reads succeed with null unity_catalog_service_account_email and back off instead of retrying
    // on every read, while update skips ADC lookup altogether and persists the change.
    AtomicInteger failingGetAccountReadCalls = new AtomicInteger();
    ComputeEngineCredentials failingMetadataReadCreds =
        org.mockito.Mockito.mock(ComputeEngineCredentials.class);
    org.mockito.Mockito.when(failingMetadataReadCreds.getAccount())
        .thenAnswer(
            inv -> {
              failingGetAccountReadCalls.incrementAndGet();
              throw new RuntimeException("Connection timed out");
            });
    CredentialRepository failingMetadataReadRepo =
        gcpCredentialRepository(() -> failingMetadataReadCreds);
    assertThat(
            failingMetadataReadRepo
                .getCredential("gcp_sa_1")
                .getGcpServiceAccount()
                .getUnityCatalogServiceAccountEmail())
        .isNull();
    assertThat(
            failingMetadataReadRepo
                .listCredentials(Optional.empty(), Optional.empty(), Optional.empty())
                .getCredentials())
        .filteredOn(c -> c.getName().equals("gcp_sa_1"))
        .singleElement()
        .satisfies(
            c ->
                assertThat(c.getGcpServiceAccount().getUnityCatalogServiceAccountEmail()).isNull());
    assertThat(failingGetAccountReadCalls).hasValue(1);

    AtomicInteger failingGetAccountUpdateCalls = new AtomicInteger();
    ComputeEngineCredentials failingMetadataUpdateCreds =
        org.mockito.Mockito.mock(ComputeEngineCredentials.class);
    org.mockito.Mockito.when(failingMetadataUpdateCreds.getAccount())
        .thenAnswer(
            inv -> {
              failingGetAccountUpdateCalls.incrementAndGet();
              throw new RuntimeException("Connection timed out");
            });
    CredentialRepository failingMetadataUpdateRepo =
        gcpCredentialRepository(() -> failingMetadataUpdateCreds);
    CredentialInfo updatedWithFailingMetadata =
        failingMetadataUpdateRepo.updateCredential(
            "gcp_sa_1", new UpdateCredentialRequest().comment("updated with metadata timeout"));
    assertThat(updatedWithFailingMetadata.getComment()).isEqualTo("updated with metadata timeout");
    assertThat(
            updatedWithFailingMetadata.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
        .isNull();
    assertThat(failingGetAccountUpdateCalls).hasValue(0);
    assertThat(failingMetadataUpdateRepo.getCredential("gcp_sa_1").getComment())
        .isEqualTo("updated with metadata timeout");
    assertThat(failingGetAccountUpdateCalls).hasValue(1);

    // On a fresh repository with non-service-account ADC (e.g., user credentials), the absence of
    // a service account email is cached so subsequent reads do not call ADC again.
    AtomicInteger nonSaAdcCalls = new AtomicInteger();
    CredentialRepository nonSaAdcRepo =
        gcpCredentialRepository(
            () -> {
              nonSaAdcCalls.incrementAndGet();
              return GoogleCredentials.create(new AccessToken("tok", new Date(Long.MAX_VALUE)));
            });
    assertThat(
            nonSaAdcRepo
                .getCredential("gcp_sa_1")
                .getGcpServiceAccount()
                .getUnityCatalogServiceAccountEmail())
        .isNull();
    assertThat(
            nonSaAdcRepo
                .getCredential("gcp_sa_1")
                .getGcpServiceAccount()
                .getUnityCatalogServiceAccountEmail())
        .isNull();
    assertThat(nonSaAdcCalls).hasValue(1);
  }

  @Test
  void testGcpServiceAccountCreateChecksAdcAndMetadataFailures() {
    CredentialRepository missingAdcRepo =
        gcpCredentialRepository(
            () -> {
              throw new IOException("Your default credentials were not found.");
            });
    assertThatThrownBy(
            () ->
                missingAdcRepo.addCredential(
                    new CreateCredentialRequest()
                        .name("no_adc")
                        .purpose(CredentialPurpose.STORAGE)
                        .gcpServiceAccount(
                            new GcpServiceAccountRequest()
                                .serviceAccountEmail("data@customer.iam.gserviceaccount.com"))))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);

    // Transient network errors during ADC load map to UNAVAILABLE, not FAILED_PRECONDITION.
    CredentialRepository transientLoadRepo =
        gcpCredentialRepository(
            () -> {
              throw new SocketTimeoutException("metadata server timed out");
            });
    assertThatThrownBy(
            () ->
                transientLoadRepo.addCredential(
                    new CreateCredentialRequest()
                        .name("adc_timeout")
                        .purpose(CredentialPurpose.STORAGE)
                        .gcpServiceAccount(
                            new GcpServiceAccountRequest()
                                .serviceAccountEmail("data@customer.iam.gserviceaccount.com"))))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.UNAVAILABLE);

    for (int statusCode : List.of(400, 401, 403, 404)) {
      ComputeEngineCredentials permanentMetaError =
          org.mockito.Mockito.mock(ComputeEngineCredentials.class);
      org.mockito.Mockito.when(permanentMetaError.getAccount())
          .thenThrow(
              new RuntimeException(
                  "Error code " + statusCode + " trying to get service accounts from metadata"));
      CredentialRepository permanentMetaRepo = gcpCredentialRepository(() -> permanentMetaError);
      assertThatThrownBy(
              () ->
                  permanentMetaRepo.addCredential(
                      new CreateCredentialRequest()
                          .name("meta_" + statusCode)
                          .purpose(CredentialPurpose.STORAGE)
                          .gcpServiceAccount(
                              new GcpServiceAccountRequest()
                                  .serviceAccountEmail("data@customer.iam.gserviceaccount.com"))))
          .isInstanceOf(BaseException.class)
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.FAILED_PRECONDITION);
    }

    ComputeEngineCredentials transientMetaError =
        org.mockito.Mockito.mock(ComputeEngineCredentials.class);
    org.mockito.Mockito.when(transientMetaError.getAccount())
        .thenThrow(new RuntimeException("Connection timed out"));
    CredentialRepository transientMetaRepo = gcpCredentialRepository(() -> transientMetaError);
    assertThatThrownBy(
            () ->
                transientMetaRepo.addCredential(
                    new CreateCredentialRequest()
                        .name("meta_timeout")
                        .purpose(CredentialPurpose.STORAGE)
                        .gcpServiceAccount(
                            new GcpServiceAccountRequest()
                                .serviceAccountEmail("data@customer.iam.gserviceaccount.com"))))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.UNAVAILABLE);

    // Metadata fallback treats non-DNS network errors (timeouts, connection resets) as transient
    // UNAVAILABLE even when GCE_METADATA_HOST is unset, while UnknownHostException remains
    // FAILED_PRECONDITION.
    for (var entry :
        List.of(
            Map.entry(new SocketTimeoutException("metadata timed out"), ErrorCode.UNAVAILABLE),
            Map.entry(new java.net.SocketException("Connection reset"), ErrorCode.UNAVAILABLE),
            Map.entry(
                new java.net.UnknownHostException("metadata.google.internal"),
                ErrorCode.FAILED_PRECONDITION))) {
      MockHttpTransport failingProbe =
          new MockHttpTransport() {
            @Override
            public LowLevelHttpRequest buildRequest(String method, String url) {
              return new MockLowLevelHttpRequest(url) {
                @Override
                public LowLevelHttpResponse execute() throws IOException {
                  throw entry.getKey();
                }
              };
            }
          };
      CredentialRepository probeRepo =
          gcpCredentialRepository(
              GcpApplicationDefaultCredentials.withMetadataFallback(
                  () -> {
                    throw new IOException("Your default credentials were not found.");
                  },
                  () -> failingProbe,
                  "http://metadata.google.internal",
                  /* metadataHostConfigured= */ false,
                  /* noGceCheck= */ false));
      assertThatThrownBy(
              () ->
                  probeRepo.addCredential(
                      new CreateCredentialRequest()
                          .name("probe_network_err")
                          .purpose(CredentialPurpose.STORAGE)
                          .gcpServiceAccount(
                              new GcpServiceAccountRequest()
                                  .serviceAccountEmail("data@customer.iam.gserviceaccount.com"))))
          .isInstanceOf(BaseException.class)
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(entry.getValue());
    }

    // Metadata fallback recovers once GCE metadata becomes reachable after an initial 503.
    String recoveredMasterSa = "uc-recovered@uc-proj.iam.gserviceaccount.com";
    java.util.concurrent.atomic.AtomicBoolean metadataReady =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    MockHttpTransport fakeMetadata =
        new MockHttpTransport() {
          @Override
          public LowLevelHttpRequest buildRequest(String method, String url) {
            return new MockLowLevelHttpRequest(url) {
              @Override
              public LowLevelHttpResponse execute() {
                if (!metadataReady.get()) {
                  return new MockLowLevelHttpResponse().setStatusCode(503).setContent("starting");
                }
                if (url.contains("service-accounts/default/email")) {
                  return new MockLowLevelHttpResponse()
                      .setStatusCode(200)
                      .addHeader("Metadata-Flavor", "Google")
                      .setContent(recoveredMasterSa);
                }
                if (url.contains("service-accounts")) {
                  return new MockLowLevelHttpResponse()
                      .setStatusCode(200)
                      .addHeader("Metadata-Flavor", "Google")
                      .setContent(
                          "{\"default\":{\"email\":\"" + recoveredMasterSa + "\",\"scopes\":[]}}");
                }
                return new MockLowLevelHttpResponse()
                    .setStatusCode(200)
                    .addHeader("Metadata-Flavor", "Google")
                    .setContent("ok");
              }
            };
          }
        };
    CredentialRepository recoveringRepo =
        gcpCredentialRepository(
            GcpApplicationDefaultCredentials.withMetadataFallback(
                () -> {
                  throw new IOException("Your default credentials were not found.");
                },
                () -> fakeMetadata,
                "http://metadata.google.internal",
                /* metadataHostConfigured= */ false,
                /* noGceCheck= */ false));
    assertThatThrownBy(
            () ->
                recoveringRepo.addCredential(
                    new CreateCredentialRequest()
                        .name("recovered_sa")
                        .purpose(CredentialPurpose.STORAGE)
                        .gcpServiceAccount(
                            new GcpServiceAccountRequest()
                                .serviceAccountEmail("data@customer.iam.gserviceaccount.com"))))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.UNAVAILABLE);

    metadataReady.set(true);
    CredentialInfo createdAfterRecovery =
        recoveringRepo.addCredential(
            new CreateCredentialRequest()
                .name("recovered_sa")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccount(
                    new GcpServiceAccountRequest()
                        .serviceAccountEmail("data@customer.iam.gserviceaccount.com")));
    assertThat(createdAfterRecovery.getGcpServiceAccount().getUnityCatalogServiceAccountEmail())
        .isEqualTo(recoveredMasterSa);
  }

  @Test
  void testConcurrentGcpServiceAccountCreatesSerializeOnUniqueEmail() {
    String masterSa = "uc-master@uc-proj.iam.gserviceaccount.com";
    String contestedEmail = "race-create@customer.iam.gserviceaccount.com";
    CredentialRepository repo = gcpCredentialRepository(mockAdcWithEmail(masterSa));
    CredentialDAO first =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("gcp_race_first")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccount(
                    new GcpServiceAccountRequest().serviceAccountEmail(contestedEmail)),
            "admin",
            new EncryptedCredentialSecretStore(Optional.empty()));

    assertThatThrownBy(
            () ->
                testDatabase.runBlockedByHeldWrite(
                    session -> {
                      repositories.getMetastoreRepository().getMetastoreDAOForUpdate(session);
                      session.persist(first);
                    },
                    () -> {
                      try (SafeCloseable ignored =
                          ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
                        return repo.addCredential(
                            new CreateCredentialRequest()
                                .name("gcp_race_second")
                                .purpose(CredentialPurpose.STORAGE)
                                .gcpServiceAccount(
                                    new GcpServiceAccountRequest()
                                        .serviceAccountEmail(
                                            contestedEmail.toUpperCase(java.util.Locale.ROOT))));
                      }
                    }))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.ALREADY_EXISTS);

    assertThat(repo.getCredential("gcp_race_first").getGcpServiceAccount().getServiceAccountEmail())
        .isEqualTo(contestedEmail);
    assertThatThrownBy(() -> repo.getCredential("gcp_race_second"))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.NOT_FOUND);
  }

  @Test
  void testConcurrentGcpServiceAccountUpdateWaitsAndRejectsClaimedEmail() {
    String masterSa = "uc-master@uc-proj.iam.gserviceaccount.com";
    String initialEmail = "initial-sa@customer.iam.gserviceaccount.com";
    String contestedEmail = "race-update@customer.iam.gserviceaccount.com";
    CredentialRepository repo = gcpCredentialRepository(mockAdcWithEmail(masterSa));
    repo.addCredential(
        new CreateCredentialRequest()
            .name("gcp_update_target")
            .purpose(CredentialPurpose.STORAGE)
            .gcpServiceAccount(new GcpServiceAccountRequest().serviceAccountEmail(initialEmail)));

    CredentialDAO competing =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("gcp_update_claimer")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccount(
                    new GcpServiceAccountRequest().serviceAccountEmail(contestedEmail)),
            "admin",
            new EncryptedCredentialSecretStore(Optional.empty()));

    assertThatThrownBy(
            () ->
                testDatabase.runBlockedByHeldWrite(
                    session -> {
                      repositories.getMetastoreRepository().getMetastoreDAOForUpdate(session);
                      session.persist(competing);
                    },
                    () -> {
                      try (SafeCloseable ignored =
                          ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
                        return repo.updateCredential(
                            "gcp_update_target",
                            new UpdateCredentialRequest()
                                .gcpServiceAccount(
                                    new GcpServiceAccountRequest()
                                        .serviceAccountEmail(
                                            contestedEmail.toUpperCase(java.util.Locale.ROOT))));
                      }
                    }))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.ALREADY_EXISTS);

    // The rejected update left the stored email unchanged.
    assertThat(
            repo.getCredential("gcp_update_target").getGcpServiceAccount().getServiceAccountEmail())
        .isEqualTo(initialEmail);
  }
}
