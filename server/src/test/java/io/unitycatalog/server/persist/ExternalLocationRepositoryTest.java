package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.CleanupCredentialDeletedException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsIamRoleRequest;
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CreateExternalLocation;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.ExternalLocationInfo;
import io.unitycatalog.server.model.S3CompatibleAccessKeyRequest;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.model.UpdateCredentialRequest;
import io.unitycatalog.server.model.UpdateExternalLocation;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.MetastoreDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StorageCleanupTaskDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.time.Duration;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import org.hibernate.LockMode;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class ExternalLocationRepositoryTest {
  private static final Duration LEASE = Duration.ofMinutes(5);

  @TempDatabase private TestDatabase testDatabase;

  private Repositories repositories;
  private UUID metastoreId;

  @BeforeEach
  void setUp() {
    repositories =
        new Repositories(testDatabase.sessionFactory(), new ServerProperties(new Properties()));
    metastoreId = repositories.getMetastoreRepository().initMetastoreIfNeeded().getId();
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
      for (String credential : List.of("role", "other_role")) {
        repositories
            .getCredentialRepository()
            .addCredential(
                new CreateCredentialRequest()
                    .name(credential)
                    .purpose(CredentialPurpose.STORAGE)
                    .awsIamRole(
                        new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")));
      }
    }
    create(repositories.getExternalLocationRepository(), "other", "s3://other/path", "other_role");
  }

  /**
   * A change that checks its URL while a create of an overlapping location is not yet committed
   * waits for that create, then is refused, so paths under the created location keep resolving to
   * it alone. The create uses credential {@code role}, and {@code credential} is the one of the
   * racing location.
   */
  @ParameterizedTest(name = "{0} {1} with {2}")
  @CsvSource({
    "create, s3://bucket/a/b, other_role",
    "create, s3://bucket/a, other_role",
    "create, s3://bucket, other_role",
    "create, s3://bucket/a/b, role",
    "update, s3://bucket/a/b, other_role"
  })
  void overlappingChangeRacingACreateIsRefused(String change, String url, String credential)
      throws Exception {
    CountDownLatch paused = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    // Holds the create after it added its location to the session, before it commits.
    OwnershipRepository ownership = spy(repositories.getOwnershipRepository());
    doAnswer(
            invocation -> {
              paused.countDown();
              assertThat(resume.await(30, TimeUnit.SECONDS)).isTrue();
              return invocation.callRealMethod();
            })
        .when(ownership)
        .initializeOwner(any(Session.class), any(UUID.class), any());
    Repositories pausing = spy(repositories);
    doReturn(ownership).when(pausing).getOwnershipRepository();
    ExternalLocationRepository pausedLocations =
        new ExternalLocationRepository(pausing, testDatabase.sessionFactory());
    // Waits for the paused create well past any slow runner, rather than H2's short default.
    ExternalLocationRepository locations = locationsWithLockTimeout(30_000);
    Callable<ExternalLocationInfo> racingChange =
        change.equals("create")
            ? () -> create(locations, "racing", url, credential)
            : () -> updateUrl(locations, "other", url);

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<ExternalLocationInfo> parent =
          executor.submit(() -> create(pausedLocations, "parent", "s3://bucket/a", "role"));
      assertThat(paused.await(30, TimeUnit.SECONDS)).isTrue();
      Future<ExternalLocationInfo> racing = executor.submit(racingChange);
      testDatabase.awaitLockWaitOrDone(racing);
      resume.countDown();

      String parentId = parent.get(30, TimeUnit.SECONDS).getId();
      assertThatThrownBy(() -> racing.get(30, TimeUnit.SECONDS))
          .cause()
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("duplicates or overlaps with existing external location")
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.INVALID_ARGUMENT);
      assertThat(
              new ExternalLocationUtils(testDatabase.sessionFactory())
                  .getMapResourceIdsForPath(NormalizedURL.from("s3://bucket/a/b/table")))
          .containsExactlyEntriesOf(
              Map.of(SecurableType.EXTERNAL_LOCATION, UUID.fromString(parentId)));
    } finally {
      resume.countDown();
      executor.shutdownNow();
    }
  }

  /**
   * A table drop that commits between the two queries of the in-use check, for live tables and for
   * pending cleanups, still keeps the location: the cleanup needs its credential.
   */
  @ParameterizedTest
  @ValueSource(strings = {"delete", "update"})
  void tableDropDuringTheInUseCheckKeepsTheLocation(String change) {
    UUID tableId = seedRegisteredTable("s3://other/path");
    Set<String> queried = new HashSet<>();
    AtomicBoolean dropped = new AtomicBoolean();
    // Drops the table before the second of the two queries, whichever order they run in.
    UnaryOperator<String> dropBetweenQueries =
        sql -> {
          for (String table : List.of("uc_tables", "uc_storage_cleanup_tasks")) {
            if (sql.contains(table)) {
              queried.add(table);
            }
          }
          if (queried.size() == 2 && dropped.compareAndSet(false, true)) {
            repositories.getTableRepository().deleteTable("catalog", "schema", "registered");
          }
          return sql;
        };
    SessionFactory sessionFactory = spy(testDatabase.sessionFactory());
    doAnswer(
            invocation ->
                testDatabase
                    .sessionFactory()
                    .withOptions()
                    .statementInspector(dropBetweenQueries)
                    .openSession())
        .when(sessionFactory)
        .openSession();
    ExternalLocationRepository locations =
        new ExternalLocationRepository(repositories, sessionFactory);

    assertThatThrownBy(
            () -> {
              if (change.equals("delete")) {
                locations.deleteExternalLocation("other", /* force= */ false);
              } else {
                updateUrl(locations, "other", "s3://other/moved");
              }
            })
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("overlaps pending storage cleanup")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);

    assertThat(dropped).isTrue();
    assertThat(repositories.getExternalLocationRepository().getExternalLocation("other").getUrl())
        .isEqualTo("s3://other/path");
    try (Session session = testDatabase.sessionFactory().openSession()) {
      assertThat(session.find(TableInfoDAO.class, tableId)).isNull();
      assertThat(session.find(StorageCleanupTaskDAO.class, tableId)).isNotNull();
    }
  }

  /**
   * A pending cleanup keeps the credential of a location that is deleted or moved away with force,
   * and only that cleanup: one outside the location gets none.
   */
  @ParameterizedTest
  @ValueSource(strings = {"delete", "update", "narrow"})
  void forcedChangeKeepsTheCredentialForPendingCleanups(String change) {
    UUID credentialId = credentialId("other_role");
    UUID inside = seedCleanupTask("s3://other/path/table");
    UUID outside = seedCleanupTask("s3://other/path2/table");

    forceChange(change);

    assertThat(cleanupCredential("s3://other/path/table", inside))
        .hasValueSatisfying(
            found -> {
              assertThat(found.credential().getId()).isEqualTo(credentialId);
              assertThat(found.location().getEndpoint()).isNull();
            });
    assertThat(cleanupCredential("s3://other/path2/table", outside)).isEmpty();
    // Only the cleanup gets it: the path has no credential for anyone else.
    assertThat(
            new ExternalLocationUtils(testDatabase.sessionFactory())
                .getExternalLocationCredentialForPath(NormalizedURL.from("s3://other/path/table")))
        .isEmpty();
  }

  /**
   * A location that is created over the path, or moved there, is used instead of the kept
   * credential, which can then be deleted, with or without force, without losing the cleanup.
   */
  @ParameterizedTest
  @CsvSource({"create, false", "create, true", "move, false", "move, true"})
  void coveringLocationReplacesTheKeptCredential(String change, boolean force) {
    ExternalLocationRepository locations = repositories.getExternalLocationRepository();
    UUID task = seedCleanupTask("s3://other/path/table");
    forceChange("delete");
    if (change.equals("create")) {
      create(locations, "again", "s3://other/path", "role");
    } else {
      create(locations, "again", "s3://elsewhere/path", "role");
      updateUrl(locations, "again", "s3://other/path");
    }
    repositories.getCredentialRepository().deleteCredential("other_role", force);

    assertThat(cleanupCredential("s3://other/path/table", task))
        .hasValueSatisfying(
            found -> assertThat(found.credential().getId()).isEqualTo(credentialId("role")));
  }

  /** The settings that reach S3-compatible storage are on the location, so they are kept too. */
  @Test
  void forcedDeleteKeepsS3CompatibleSettings() {
    UUID task = seedCleanupTask("s3://other/path/table");
    testDatabase
        .sessionFactory()
        .inTransaction(
            session ->
                session
                    .createMutationQuery(
                        "UPDATE ExternalLocationDAO SET endpoint = 'https://s3.example.com',"
                            + " pathStyleAccess = true WHERE name = 'other'")
                    .executeUpdate());

    forceChange("delete");

    assertThat(cleanupCredential("s3://other/path/table", task))
        .hasValueSatisfying(
            found -> {
              assertThat(found.location().getEndpoint()).isEqualTo("https://s3.example.com");
              assertThat(found.location().getS3PathStyleAccess()).isTrue();
            });
  }

  /**
   * A credential that a pending cleanup kept can't be deleted or change type. Deleting it with
   * force abandons the cleanup, but not that of another credential.
   */
  @Test
  void keptCredentialIsProtectedUntilForceDeleted() {
    UUID unrelated = seedCleanupTask("s3://unrelated/table");
    CredentialRepository credentials = repositories.getCredentialRepository();
    UUID task = seedCleanupTask("s3://other/path/table");
    forceChange("delete");

    assertThatThrownBy(() -> credentials.deleteCredential("other_role", /* force= */ false))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("Credential still used by pending storage cleanup")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.PATCH, "/")).push()) {
      UpdateCredentialRequest newType =
          new UpdateCredentialRequest()
              .s3CompatibleAccessKey(
                  new S3CompatibleAccessKeyRequest().accessKeyId("id").secretAccessKey("secret"));
      assertThatThrownBy(() -> credentials.updateCredential("other_role", newType))
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("while a pending storage cleanup uses it")
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.INVALID_ARGUMENT);
      // The same type can still change, such as to rotate the role.
      String role = "arn:aws:iam::123456789012:role/rotated";
      credentials.updateCredential(
          "other_role",
          new UpdateCredentialRequest().awsIamRole(new AwsIamRoleRequest().roleArn(role)));
      assertThat(cleanupCredential("s3://other/path/table", task))
          .hasValueSatisfying(
              found ->
                  assertThat(found.credential().getAwsIamRoleResponse().getRoleArn())
                      .isEqualTo(role));
    }

    credentials.deleteCredential("other_role", /* force= */ true);
    assertThat(findTask(task)).isNull();
    assertThat(findTask(unrelated)).isNotNull();
  }

  /** A registered table's directory stays reserved, so its abandoned task is kept as completed. */
  @Test
  void abandonedRegisteredTableCleanupKeepsItsReservation() {
    UUID task = seedCleanupTask("s3://other/path/table", ManagedResourceType.REGISTERED_TABLE);
    List<UUID> others =
        List.of(
            seedCleanupTask("s3://other/path/a"),
            seedCleanupTask("s3://other/path/b", ManagedResourceType.VOLUME),
            seedCleanupTask("s3://other/path/c", ManagedResourceType.REGISTERED_MODEL));
    forceChange("delete");

    repositories.getCredentialRepository().deleteCredential("other_role", /* force= */ true);

    assertThat(findTask(task).getCompletedAt()).isNotNull();
    assertThat(others).allSatisfy(other -> assertThat(findTask(other)).isNull());
    assertThat(repositories.getStorageCleanupTaskRepository().claim(LEASE, Duration.ZERO))
        .isEmpty();
  }

  /**
   * A cleanup that is running when its credential is deleted with force is kept, since it may still
   * delete files. Its next attempt finds the credential gone, rather than fall back to the server's
   * own configuration, and is abandoned (see StorageCleanupWorkerE2ETest).
   */
  @Test
  void runningCleanupIsNotAbandoned() {
    UUID task = seedCleanupTask("s3://other/path/table");
    forceChange("delete");
    assertThat(repositories.getStorageCleanupTaskRepository().claim(LEASE, Duration.ZERO))
        .hasValueSatisfying(claim -> assertThat(claim.resourceId()).isEqualTo(task));

    repositories.getCredentialRepository().deleteCredential("other_role", /* force= */ true);

    assertThat(findTask(task).getCompletedAt()).isNull();
    assertThatThrownBy(() -> cleanupCredential("s3://other/path/table", task))
        .isInstanceOf(CleanupCredentialDeletedException.class);
  }

  /**
   * A forced location change that races a forced delete of its credential waits for it, then keeps
   * the deleted credential's ID, so the cleanup is abandoned on its next attempt.
   */
  @ParameterizedTest
  @ValueSource(strings = {"delete", "update"})
  void forcedChangeWaitsForAForcedDeleteOfItsCredential(String change) throws Exception {
    UUID credentialId = credentialId("other_role");
    UUID task = seedCleanupTask("s3://other/path/table");

    testDatabase.runBlockedByHeldWrite(
        session -> session.remove(session.find(CredentialDAO.class, credentialId)),
        // Not yet changed: the change locks the credential before the cleanups.
        () -> assertThat(findTask(task).getCredentialId()).isNull(),
        () -> {
          forceChange(change);
          return null;
        });

    assertThat(findTask(task).getCredentialId()).isEqualTo(credentialId);
    assertThatThrownBy(() -> cleanupCredential("s3://other/path/table", task))
        .isInstanceOf(CleanupCredentialDeletedException.class);
  }

  /**
   * A location moved over a pending cleanup with the credential that the cleanup kept, while that
   * credential is deleted with force: both lock the credential before the cleanup, so they take
   * turns instead of deadlocking. The delete starts once the move has changed the cleanup.
   */
  @Test
  void movingALocationDoesNotDeadlockWithAForcedCredentialDelete() throws Exception {
    UUID task = seedCleanupTask("s3://other/path/table");
    forceChange("delete");
    create(repositories.getExternalLocationRepository(), "moving", "s3://moving/path", "role");
    ExecutorService executor = Executors.newSingleThreadExecutor();
    AtomicBoolean cleanupChanged = new AtomicBoolean();
    AtomicReference<Future<UUID>> delete = new AtomicReference<>();
    UnaryOperator<String> deleteAfterCleanupChange =
        sql -> {
          if (cleanupChanged.get() && delete.get() == null) {
            delete.set(
                executor.submit(
                    () ->
                        repositories
                            .getCredentialRepository()
                            .deleteCredential("other_role", /* force= */ true)));
            try {
              testDatabase.awaitLockWaitOrDone(delete.get());
            } catch (InterruptedException e) {
              throw new IllegalStateException(e);
            }
          }
          if (sql.startsWith("update uc_storage_cleanup_tasks")) {
            cleanupChanged.set(true);
          }
          return sql;
        };
    SessionFactory sessionFactory = spy(testDatabase.sessionFactory());
    doAnswer(
            invocation ->
                testDatabase
                    .sessionFactory()
                    .withOptions()
                    .statementInspector(deleteAfterCleanupChange)
                    .openSession())
        .when(sessionFactory)
        .openSession();

    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.PATCH, "/")).push()) {
      new ExternalLocationRepository(repositories, sessionFactory)
          .updateExternalLocation(
              "moving",
              new UpdateExternalLocation()
                  .url("s3://other/path")
                  .credentialName("other_role")
                  .force(true));
      delete.get().get(30, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }

    // The move went first, so the cleanup no longer kept the credential and was not abandoned.
    assertThat(findTask(task))
        .isNotNull()
        .extracting(StorageCleanupTaskDAO::getCredentialId)
        .isNull();
  }

  /** Once the cleanup is done, the credential can be deleted without force. */
  @ParameterizedTest
  @EnumSource(
      value = ManagedResourceType.class,
      names = {"TABLE", "REGISTERED_TABLE"})
  void keptCredentialCanBeDeletedAfterTheCleanup(ManagedResourceType type) {
    UUID task = seedCleanupTask("s3://other/path/table", type);
    forceChange("delete");
    CleanupTaskRepository tasks = repositories.getStorageCleanupTaskRepository();
    UUID leaseToken = tasks.claim(LEASE, Duration.ZERO).orElseThrow().leaseToken();
    assertThat(tasks.finish(task, leaseToken)).isTrue();

    UUID credentialId = credentialId("other_role");
    assertThat(repositories.getCredentialRepository().deleteCredential("other_role", false))
        .isEqualTo(credentialId);
  }

  @Test
  void urlChangesFailWithoutAMetastore() {
    try (Session session = testDatabase.sessionFactory().openSession()) {
      session.beginTransaction();
      session.createMutationQuery("DELETE FROM MetastoreDAO").executeUpdate();
      session.getTransaction().commit();
    }
    ExternalLocationRepository locations = repositories.getExternalLocationRepository();

    for (Callable<ExternalLocationInfo> change :
        List.<Callable<ExternalLocationInfo>>of(
            () -> create(locations, "new", "s3://bucket/new", "role"),
            () -> updateUrl(locations, "other", "s3://other/moved"))) {
      assertThatThrownBy(change::call)
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("No metastore found")
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.INTERNAL);
    }
    assertThat(locations.getExternalLocation("other").getUrl()).isEqualTo("s3://other/path");
  }

  @Test
  void longCommentsAreStored() {
    ExternalLocationRepository locations = repositories.getExternalLocationRepository();
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
      assertThat(
              locations
                  .addExternalLocation(
                      new CreateExternalLocation()
                          .name("commented")
                          .url("s3://bucket/commented")
                          .credentialName("role")
                          .comment(TestUtils.LONG_COMMENT))
                  .getComment())
          .isEqualTo(TestUtils.LONG_COMMENT);
      locations.updateExternalLocation(
          "other", new UpdateExternalLocation().comment(TestUtils.MULTI_BYTE_LONG_COMMENT));
    }
    assertThat(locations.getExternalLocation("commented").getComment())
        .isEqualTo(TestUtils.LONG_COMMENT);
    assertThat(locations.getExternalLocation("other").getComment())
        .isEqualTo(TestUtils.MULTI_BYTE_LONG_COMMENT);
  }

  /**
   * With two metastore rows, creates and URL changes keep working and lock the first row by id, so
   * they still take turns on one row.
   */
  @Test
  void urlChangesLockTheFirstMetastoreRowWhenThereAreTwo() {
    // Sorts before the existing row's random id, which was created first.
    UUID first = new UUID(0, 0);
    testDatabase
        .sessionFactory()
        .inTransaction(session -> session.persist(MetastoreDAO.builder().id(first).build()));
    ExternalLocationRepository locations = locationsWithLockTimeout(50);

    assertThat(create(locations, "new", "s3://bucket/new", "role"))
        .returns("s3://bucket/new", ExternalLocationInfo::getUrl);
    whileMetastoreRowIsLocked(
        first,
        () ->
            assertThatThrownBy(() -> updateUrl(locations, "new", "s3://bucket/moved"))
                .isInstanceOf(BaseException.class)
                .extracting(e -> ((BaseException) e).getErrorCode())
                .isEqualTo(ErrorCode.UNAVAILABLE));
    assertThat(locations.getExternalLocation("new").getUrl()).isEqualTo("s3://bucket/new");
  }

  /**
   * A change of a URL that cannot get the lock in time is refused with UNAVAILABLE, to retry, and
   * changes nothing. An update without a URL, a rename and a delete do not wait for that lock.
   */
  @Test
  void urlChangeLockTimeoutIsUnavailable() {
    ExternalLocationRepository locations = locationsWithLockTimeout(50);
    create(locations, "spare", "s3://spare/path", "role");

    whileMetastoreRowIsLocked(
        metastoreId,
        () -> {
          for (Callable<ExternalLocationInfo> change :
              List.<Callable<ExternalLocationInfo>>of(
                  () -> create(locations, "new", "s3://bucket/new", "role"),
                  () -> updateUrl(locations, "other", "s3://other/moved"))) {
            assertThatThrownBy(change::call)
                .isInstanceOf(BaseException.class)
                .extracting(e -> ((BaseException) e).getErrorCode())
                .isEqualTo(ErrorCode.UNAVAILABLE);
          }
          try (SafeCloseable ignored =
              ServiceRequestContext.of(HttpRequest.of(HttpMethod.PATCH, "/")).push()) {
            assertThat(
                    locations.updateExternalLocation(
                        "other", new UpdateExternalLocation().comment("kept url")))
                .returns("s3://other/path", ExternalLocationInfo::getUrl)
                .returns("kept url", ExternalLocationInfo::getComment);
            assertThat(
                    locations.updateExternalLocation(
                        "spare", new UpdateExternalLocation().newName("renamed")))
                .returns("renamed", ExternalLocationInfo::getName);
            assertThat(locations.deleteExternalLocation("renamed", false).getName())
                .isEqualTo("renamed");
          }
        });
    assertThat(
            repositories
                .getExternalLocationRepository()
                .listExternalLocations(Optional.empty(), Optional.empty())
                .getExternalLocations())
        .extracting(ExternalLocationInfo::getName, ExternalLocationInfo::getUrl)
        .containsExactly(tuple("other", "s3://other/path"));
  }

  /**
   * Stores a registered table under {@code storageRoot}. Its catalog and schema have no storage
   * there, so the table alone keeps the location in use.
   */
  private UUID seedRegisteredTable(String storageRoot) {
    UUID catalogId = UUID.randomUUID();
    UUID schemaId = UUID.randomUUID();
    UUID tableId = UUID.randomUUID();
    testDatabase
        .sessionFactory()
        .inTransaction(
            session -> {
              session.persist(
                  CatalogInfoDAO.builder()
                      .id(catalogId)
                      .name("catalog")
                      .createdAt(new Date())
                      .build());
              session.persist(
                  SchemaInfoDAO.builder()
                      .id(schemaId)
                      .catalogId(catalogId)
                      .name("schema")
                      .createdAt(new Date())
                      .build());
              session.persist(
                  TableInfoDAO.builder()
                      .id(tableId)
                      .schemaId(schemaId)
                      .name("registered")
                      .type(TableType.MANAGED.getValue())
                      .dataSourceFormat(DataSourceFormat.ICEBERG.getValue())
                      .url(storageRoot + "/table")
                      .registrationStorageRoot(storageRoot)
                      .createdAt(new Date())
                      .build());
            });
    return tableId;
  }

  private StorageCleanupTaskDAO findTask(UUID id) {
    try (Session session = testDatabase.sessionFactory().openSession()) {
      return session.find(StorageCleanupTaskDAO.class, id);
    }
  }

  private UUID seedCleanupTask(String storageLocation) {
    return seedCleanupTask(storageLocation, ManagedResourceType.TABLE);
  }

  private UUID seedCleanupTask(String storageLocation, ManagedResourceType type) {
    UUID id = UUID.randomUUID();
    testDatabase
        .sessionFactory()
        .inTransaction(
            session ->
                new StorageCleanupTaskRepository(testDatabase.sessionFactory())
                    .create(session, type, id, "table", storageLocation));
    return id;
  }

  /** Deletes, moves or narrows the location {@code other} with force. */
  private void forceChange(String change) {
    ExternalLocationRepository locations = repositories.getExternalLocationRepository();
    if (change.equals("delete")) {
      locations.deleteExternalLocation("other", /* force= */ true);
      return;
    }
    String url = change.equals("narrow") ? "s3://other/path/deeper" : "s3://other/moved";
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.PATCH, "/")).push()) {
      // The replacement credential is for the new URL; the cleanup needs the old one.
      locations.updateExternalLocation(
          "other", new UpdateExternalLocation().url(url).credentialName("role").force(true));
    }
  }

  private Optional<ExternalLocationUtils.LocationCredential> cleanupCredential(
      String path, UUID taskId) {
    return new ExternalLocationUtils(testDatabase.sessionFactory())
        .getCleanupCredential(NormalizedURL.from(path), taskId);
  }

  private UUID credentialId(String name) {
    return UUID.fromString(repositories.getCredentialRepository().getCredential(name).getId());
  }

  /** An external location repository whose row lock waits time out after {@code millis}. */
  private ExternalLocationRepository locationsWithLockTimeout(int millis) {
    Properties properties = testDatabase.hibernatePropertiesWithLockTimeout(millis);
    return new ExternalLocationRepository(
        repositories, testDatabase.openHibernateConfigurator(properties).getSessionFactory());
  }

  /**
   * Runs {@code checks} while another transaction holds the lock on the metastore row {@code id}.
   */
  private void whileMetastoreRowIsLocked(UUID id, Runnable checks) {
    try (Session held = testDatabase.sessionFactory().openSession()) {
      Transaction transaction = held.beginTransaction();
      try {
        held.createSelectionQuery("FROM MetastoreDAO WHERE id = :id", MetastoreDAO.class)
            .setParameter("id", id)
            .setHibernateLockMode(LockMode.PESSIMISTIC_WRITE)
            .getSingleResult();
        checks.run();
      } finally {
        transaction.rollback();
      }
    }
  }

  private static ExternalLocationInfo create(
      ExternalLocationRepository locations, String name, String url, String credential) {
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
      return locations.addExternalLocation(
          new CreateExternalLocation().name(name).url(url).credentialName(credential));
    }
  }

  private static ExternalLocationInfo updateUrl(
      ExternalLocationRepository locations, String name, String url) {
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.PATCH, "/")).push()) {
      return locations.updateExternalLocation(name, new UpdateExternalLocation().url(url));
    }
  }
}
