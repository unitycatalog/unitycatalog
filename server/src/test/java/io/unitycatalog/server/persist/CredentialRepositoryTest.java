package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
import io.unitycatalog.server.model.S3CompatibleAccessKeyRequest;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.model.UpdateCredentialRequest;
import io.unitycatalog.server.model.UpdateExternalLocation;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.secret.CredentialSecretStore;
import io.unitycatalog.server.persist.secret.EncryptedCredentialSecretStore;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.GcpApplicationDefaultCredentials;
import io.unitycatalog.server.utils.GcpServiceAccountKeys;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import jakarta.persistence.LockModeType;
import java.io.IOException;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.hibernate.Session;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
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
  void testS3CompatibleCredentialStaysManageableWithoutTheKey() {
    // Created with a key; the server then restarts without one, as the server builds its store
    // from the properties.
    credentialRepository.addCredential(
        new CreateCredentialRequest()
            .name("compat")
            .purpose(CredentialPurpose.STORAGE)
            .s3CompatibleAccessKey(s3Compatible("value")));
    ServerProperties noKey = new ServerProperties(new Properties());
    CredentialRepository withoutKey =
        new CredentialRepository(
            repositories,
            testDatabase.sessionFactory(),
            noKey,
            EncryptedCredentialSecretStore.from(noKey));

    assertThat(withoutKey.getCredential("compat").getS3CompatibleAccessKey().getAccessKeyId())
        .isEqualTo("key-id");
    assertThat(withoutKey.listCredentials(Optional.empty(), Optional.empty()).getCredentials())
        .extracting(CredentialInfo::getName)
        .contains("compat");
    CredentialInfo renamed =
        withoutKey.updateCredential(
            "compat", new UpdateCredentialRequest().newName("renamed").comment("comment"));
    assertThat(renamed.getComment()).isEqualTo("comment");
    assertThat(renamed.getS3CompatibleAccessKey().getAccessKeyId()).isEqualTo("key-id");
    // A new secret needs the key to be stored, whether in a new credential or an updated one.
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
                    new UpdateCredentialRequest().s3CompatibleAccessKey(s3Compatible("other"))))) {
      assertThatThrownBy(change)
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("server.credential-encryption-key")
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.FAILED_PRECONDITION);
    }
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
                .listCredentials(Optional.empty(), Optional.empty())
                .getCredentials())
        .isEmpty();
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
    // An IAM role holds no secret, so it is never reported.
    repositoryWithKey(key)
        .addCredential(
            new CreateCredentialRequest()
                .name("role")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));

    assertThat(repositoryWithKey(key).findUnreadableSecrets()).isEmpty();
    assertThat(repositoryWithKey(Optional.empty()).findUnreadableSecrets())
        .containsOnlyKeys("a_credential", "b_credential", "c_gcp_credential")
        .allSatisfy(
            (name, failure) ->
                assertThat(failure.getMessage()).contains("no server.credential-encryption-key"));
    assertThat(
            repositoryWithKey(Optional.of(Base64.getEncoder().encodeToString(new byte[32])))
                .findUnreadableSecrets())
        .containsOnlyKeys("a_credential", "b_credential", "c_gcp_credential")
        .allSatisfy(
            (name, failure) -> assertThat(failure.getMessage()).contains("encrypted with key"));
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

  @Test
  void testGcpServerIdentityChecksAdcOnCreateAndResilienceOnRead() throws Exception {
    AtomicInteger adcCalls = new AtomicInteger();
    AtomicReference<GcpApplicationDefaultCredentials> adcBehavior = new AtomicReference<>();
    CredentialRepository repo =
        new CredentialRepository(
            repositories,
            testDatabase.sessionFactory(),
            new ServerProperties(new Properties()),
            new EncryptedCredentialSecretStore(Optional.empty()),
            () -> {
              adcCalls.incrementAndGet();
              return adcBehavior.get().load();
            });

    // 1. Non-GCP credentials never touch ADC.
    repo.addCredential(
        new CreateCredentialRequest()
            .name("aws_only")
            .purpose(CredentialPurpose.STORAGE)
            .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));
    repo.getCredential("aws_only");
    repo.listCredentials(Optional.empty(), Optional.empty());
    assertThat(adcCalls).hasValue(0);

    // 2. Missing ADC fails fast on create without persisting a row.
    adcBehavior.set(
        () -> {
          throw new IOException("Your default credentials were not found.");
        });
    assertThatThrownBy(
            () ->
                repo.addCredential(
                    new CreateCredentialRequest()
                        .name("missing_adc")
                        .purpose(CredentialPurpose.STORAGE)
                        .gcpServerIdentity(Map.of())))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);
    assertThatThrownBy(() -> repo.getCredential("missing_adc"))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.NOT_FOUND);

    // 3. GCE metadata returning 404 for default email fails fast on create.
    MockHttpTransport metadata404 =
        new MockHttpTransport() {
          @Override
          public LowLevelHttpRequest buildRequest(String method, String url) {
            return new MockLowLevelHttpRequest(url) {
              @Override
              public LowLevelHttpResponse execute() {
                return new MockLowLevelHttpResponse().setStatusCode(404).setContent("not found");
              }
            };
          }
        };
    adcBehavior.set(
        () ->
            ComputeEngineCredentials.newBuilder()
                .setHttpTransportFactory(() -> metadata404)
                .build());
    assertThatThrownBy(
            () ->
                repo.addCredential(
                    new CreateCredentialRequest()
                        .name("no_gce_sa")
                        .purpose(CredentialPurpose.STORAGE)
                        .gcpServerIdentity(Map.of())))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);

    // 3b. Transient GCE metadata failure (503) during email lookup maps to UNAVAILABLE.
    MockHttpTransport metadata503 =
        new MockHttpTransport() {
          @Override
          public LowLevelHttpRequest buildRequest(String method, String url) {
            return new MockLowLevelHttpRequest(url) {
              @Override
              public LowLevelHttpResponse execute() {
                return new MockLowLevelHttpResponse()
                    .setStatusCode(503)
                    .setContent("service unavailable");
              }
            };
          }
        };
    adcBehavior.set(
        () ->
            ComputeEngineCredentials.newBuilder()
                .setHttpTransportFactory(() -> metadata503)
                .build());
    assertThatThrownBy(
            () ->
                repo.addCredential(
                    new CreateCredentialRequest()
                        .name("transient_gce_error")
                        .purpose(CredentialPurpose.STORAGE)
                        .gcpServerIdentity(Map.of())))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.UNAVAILABLE);
    assertThatThrownBy(() -> repo.getCredential("transient_gce_error"))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.NOT_FOUND);

    // 4. Service-account ADC succeeds without an encryption key and returns the server SA email.
    String serverEmail = "uc-server@my-project.iam.gserviceaccount.com";
    GoogleCredentials saCreds =
        GcpServiceAccountKeys.credentialsOf(
            new GcpServiceAccountKeyRequest()
                .email(serverEmail)
                .privateKeyId("key-1")
                .privateKey(TestUtils.generatePkcs8PrivateKeyPem()));
    adcBehavior.set(() -> saCreds);
    CredentialInfo created =
        repo.addCredential(
            new CreateCredentialRequest()
                .name("ambient_1")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServerIdentity(Map.of()));
    assertThat(created.getGcpServerIdentity().getUnityCatalogServiceAccountEmail())
        .isEqualTo(serverEmail);
    repo.addCredential(
        new CreateCredentialRequest()
            .name("ambient_2")
            .purpose(CredentialPurpose.STORAGE)
            .gcpServerIdentity(Map.of()));

    // Listing two gcp_server_identity credentials resolves ADC at most once for the page.
    adcCalls.set(0);
    List<CredentialInfo> listed =
        repo.listCredentials(Optional.empty(), Optional.empty()).getCredentials();
    assertThat(adcCalls).hasValue(1);
    assertThat(listed)
        .filteredOn(c -> c.getGcpServerIdentity() != null)
        .hasSize(2)
        .allSatisfy(
            c ->
                assertThat(c.getGcpServerIdentity().getUnityCatalogServiceAccountEmail())
                    .isEqualTo(serverEmail));

    // 5. Non-service-account ADC (e.g. user credentials) still succeeds with email omitted.
    adcBehavior.set(() -> GoogleCredentials.create(new AccessToken("user-token", null)));
    assertThat(
            repo.getCredential("ambient_1")
                .getGcpServerIdentity()
                .getUnityCatalogServiceAccountEmail())
        .isNull();

    // 5b. GKE Workload Identity pool IDs (e.g. my-proj.svc.id.goog) are not service account emails
    // and must be omitted rather than published as unity_catalog_service_account_email.
    MockHttpTransport gkePoolIdTransport =
        new MockHttpTransport() {
          @Override
          public LowLevelHttpRequest buildRequest(String method, String url) {
            return new MockLowLevelHttpRequest(url) {
              @Override
              public LowLevelHttpResponse execute() {
                return new MockLowLevelHttpResponse()
                    .setStatusCode(200)
                    .setContent("my-proj.svc.id.goog");
              }
            };
          }
        };
    adcBehavior.set(
        () ->
            ComputeEngineCredentials.newBuilder()
                .setHttpTransportFactory(() -> gkePoolIdTransport)
                .build());
    assertThat(
            repo.getCredential("ambient_1")
                .getGcpServerIdentity()
                .getUnityCatalogServiceAccountEmail())
        .isNull();

    // 5c. DB-only ID lookup (used by KeyMapper / PermissionService) never calls the ADC loader.
    adcCalls.set(0);
    assertThat(repo.getCredentialId("ambient_1")).isEqualTo(created.getId());
    assertThat(adcCalls).hasValue(0);

    // 6. If ADC becomes unavailable later, get/list/update still succeed (email omitted).
    adcBehavior.set(
        () -> {
          throw new IOException("metadata unreachable");
        });
    assertThat(
            repo.getCredential("ambient_1")
                .getGcpServerIdentity()
                .getUnityCatalogServiceAccountEmail())
        .isNull();
    assertThat(
            repo.updateCredential("ambient_1", new UpdateCredentialRequest().comment("still works"))
                .getComment())
        .isEqualTo("still works");

    // 7. findUnreadableSecrets ignores GCP_SERVER_IDENTITY (it holds no encrypted secret).
    assertThat(repo.findUnreadableSecrets()).isEmpty();
  }
}
