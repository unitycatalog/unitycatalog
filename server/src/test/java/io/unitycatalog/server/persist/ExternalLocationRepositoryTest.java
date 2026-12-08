package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;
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
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CreateExternalLocation;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.ExternalLocationInfo;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.UpdateExternalLocation;
import io.unitycatalog.server.persist.dao.MetastoreDAO;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.testdatabase.SupportedDatabase;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.hibernate.LockMode;
import org.hibernate.Session;
import org.hibernate.Transaction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ExternalLocationRepositoryTest {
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
      awaitLockWaitOrDone(racing);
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

  /** An external location repository whose row lock waits time out after {@code millis}. */
  private ExternalLocationRepository locationsWithLockTimeout(int millis) {
    Properties properties = testDatabase.hibernateProperties();
    properties.setProperty(
        "hibernate.connection.url",
        testDatabase.jdbcUrl()
            + switch (SupportedDatabase.selected()) {
              case H2 -> ";LOCK_TIMEOUT=" + millis;
              case POSTGRES_18 -> "?options=-c%20lock_timeout%3D" + millis;
              case MYSQL_8 -> "?sessionVariables=innodb_lock_wait_timeout=" + (millis + 999) / 1000;
            });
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

  /** Waits until a connection waits for a row lock, or {@code racing} is done without waiting. */
  private void awaitLockWaitOrDone(Future<?> racing) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (!racing.isDone() && !testDatabase.hasLockWaiter()) {
      if (System.nanoTime() > deadline) {
        fail("The racing change neither finished nor waited for a lock");
      }
      Thread.sleep(100);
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
