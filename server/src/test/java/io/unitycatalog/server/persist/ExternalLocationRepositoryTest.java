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
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsIamRoleRequest;
import io.unitycatalog.server.model.AzureServicePrincipalRequest;
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CreateExternalLocation;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.ExternalLocationInfo;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.model.UpdateExternalLocation;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.MetastoreDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StorageCleanupTaskDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.service.credential.azure.ADLSLocationUtils;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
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
import java.util.function.UnaryOperator;
import org.hibernate.LockMode;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class ExternalLocationRepositoryTest {
  @TempDatabase private TestDatabase testDatabase;

  private static final String AZURE_DATA = "abfss://container@account.dfs.core.windows.net/data";

  private Repositories repositories;
  private UUID metastoreId;

  @BeforeEach
  void setUp() {
    Properties properties = new Properties();
    properties.setProperty("server.credential-encryption-key", TestUtils.CREDENTIAL_ENCRYPTION_KEY);
    repositories =
        new Repositories(testDatabase.sessionFactory(), new ServerProperties(properties));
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

  @ParameterizedTest
  @ValueSource(
      strings = {
        "abfss://container@ACCOUNT.dfs.core.windows.net/data",
        "abfss://container@account.dfs.core.windows.net/dat%61",
        "abfss://container@ACCOUNT.dfs.core.windows.net",
        "abfs://container@ACCOUNT.dfs.core.windows.net/data/sub",
        "abfss://container@account.dfs.core.windows.net/data?x",
        "abfss://container@account.dfs.core.windows.net/data#x"
      })
  void addExternalLocationRejectsAzureAliasSpellings(String aliasUrl) {
    ExternalLocationRepository locations = repositories.getExternalLocationRepository();
    create(locations, "azure", AZURE_DATA, "role");

    assertThatThrownBy(() -> create(locations, "alias", aliasUrl, "role"))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("duplicates or overlaps with existing external location")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);

    assertThat(
            new ExternalLocationUtils(testDatabase.sessionFactory())
                .getExternalLocationCredentialForPath(NormalizedURL.from(AZURE_DATA + "/table")))
        .isPresent();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "abfss://container@ACCOUNT.dfs.core.windows.net/data",
        "abfss://container@ACCOUNT.dfs.core.windows.net",
        "abfs://container@ACCOUNT.dfs.core.windows.net/data/sub",
        "abfss://container@account.dfs.core.windows.net/dat%61",
        "abfss://container@account.dfs.core.windows.net/data?x",
        "abfss://container@account.dfs.core.windows.net/data#x"
      })
  void updateExternalLocationRejectsAzureAliasOfAnotherLocation(String aliasUrl) {
    ExternalLocationRepository locations = repositories.getExternalLocationRepository();
    create(locations, "azure", AZURE_DATA, "role");
    create(
        locations, "azure_other", "abfss://container@account.dfs.core.windows.net/other", "role");

    assertThatThrownBy(() -> updateUrl(locations, "azure_other", aliasUrl))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("duplicates or overlaps with existing external location")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
    assertThat(locations.getExternalLocation("azure_other").getUrl())
        .isEqualTo("abfss://container@account.dfs.core.windows.net/other");
  }

  @Test
  void addExternalLocationRejectsAzureAliasOfStoredEscapedSpelling() {
    ExternalLocationRepository locations = repositories.getExternalLocationRepository();
    create(
        locations, "azure_legacy", "abfss://container@account.dfs.core.windows.net/dat%61", "role");

    assertThatThrownBy(() -> create(locations, "alias", AZURE_DATA, "role"))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("duplicates or overlaps with existing external location")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
  }

  @Test
  void updateExternalLocationAllowsOwnAzureSpellingAndSiblingPaths() {
    ExternalLocationRepository locations = repositories.getExternalLocationRepository();
    create(locations, "azure", "abfss://container@ACCOUNT.dfs.core.windows.net/data", "role");
    assertThat(updateUrl(locations, "azure", AZURE_DATA).getUrl()).isEqualTo(AZURE_DATA);

    create(
        locations, "azure_scheme", "abfs://container@account.dfs.core.windows.net/scheme", "role");
    assertThat(
            updateUrl(
                    locations,
                    "azure_scheme",
                    "abfss://container@account.dfs.core.windows.net/scheme")
                .getUrl())
        .isEqualTo("abfss://container@account.dfs.core.windows.net/scheme");

    create(locations, "azure_sibling", AZURE_DATA + "2", "role");
    assertThat(locations.getExternalLocation("azure").getUrl()).isEqualTo(AZURE_DATA);
    assertThat(locations.getExternalLocation("azure_sibling").getUrl()).isEqualTo(AZURE_DATA + "2");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "abfss://container@account.dfs.core.windows.net/my%20data",
        "abfss://container@account.dfs.core.windows.net/dat%61",
        "abfss://container@account.dfs.core.windows.net/café",
        "abfss://container@account.dfs.core.windows.net/caf%C3%A9"
      })
  void azureServicePrincipalRejectsPathsUsingOrRequiringEscapes(String url) {
    addAzureCredential("azure_sp");
    ExternalLocationRepository locations = repositories.getExternalLocationRepository();

    assertThatThrownBy(() -> create(locations, "escaped", url, "azure_sp"))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("must not contain percent escapes or characters that require them")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);

    create(locations, "clean", AZURE_DATA, "azure_sp");
    assertThatThrownBy(() -> updateUrl(locations, "clean", url))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("must not contain percent escapes or characters that require them")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
    assertThat(locations.getExternalLocation("clean").getUrl()).isEqualTo(AZURE_DATA);

    // A sibling location with this spelling can still be stored with a non-Azure credential.
    String legacyUrl = url.replace("/dat%61", "/legacy%20data");
    create(locations, "legacy_escape", legacyUrl, "role");
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.PATCH, "/")).push()) {
      assertThatThrownBy(
              () ->
                  locations.updateExternalLocation(
                      "legacy_escape", new UpdateExternalLocation().credentialName("azure_sp")))
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("must not contain percent escapes or characters that require them")
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.INVALID_ARGUMENT);
    }
    assertThat(locations.getExternalLocation("legacy_escape").getCredentialName())
        .isEqualTo("role");

    assertThat(ADLSLocationUtils.parseDatalakeLocation(NormalizedURL.from(url)).path())
        .isEqualTo(NormalizedURL.from(url).toUri().getPath());
    assertThat(ADLSLocationUtils.isAbfssDatalakePath(url)).isTrue();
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

  private void addAzureCredential(String name) {
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
      repositories
          .getCredentialRepository()
          .addCredential(
              new CreateCredentialRequest()
                  .name(name)
                  .purpose(CredentialPurpose.STORAGE)
                  .azureServicePrincipal(
                      new AzureServicePrincipalRequest()
                          .directoryId("00000000-0000-0000-0000-000000000001")
                          .applicationId("00000000-0000-0000-0000-000000000002")
                          .clientSecret("azure-secret")));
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
