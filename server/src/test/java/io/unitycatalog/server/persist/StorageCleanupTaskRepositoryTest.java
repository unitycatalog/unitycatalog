package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.CleanupTaskRepository.Claim;
import io.unitycatalog.server.persist.CleanupTaskRepository.CleanupFailureReport;
import io.unitycatalog.server.persist.dao.StorageCleanupTaskDAO;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.NormalizedURL;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.Date;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.hibernate.event.service.spi.EventListenerRegistry;
import org.hibernate.event.spi.EventType;
import org.hibernate.event.spi.PostLoadEventListener;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

public class StorageCleanupTaskRepositoryTest {
  private static final Duration INITIAL_DELAY = Duration.ofHours(1);
  private static final Duration RETRY_BACKOFF = Duration.ofMinutes(30);
  private static final Duration LEASE_DURATION = Duration.ofMinutes(10);

  private SessionFactory sessionFactory;
  @TempDatabase private TestDatabase testDatabase;
  private StorageCleanupTaskRepository repository;

  @BeforeEach
  void setUpRepository() {
    sessionFactory = testDatabase.sessionFactory();
    repository = new StorageCleanupTaskRepository(sessionFactory);
  }

  @Test
  void createsNormalizedTask() {
    UUID resourceId = UUID.randomUUID();
    Date before = databaseNow();
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session ->
            repository.create(
                session,
                ManagedResourceType.TABLE,
                resourceId,
                "orders",
                "s3://bucket/a/unused/../b/c///"),
        "Failed to create test storage cleanup task",
        /* readOnly= */ false);
    Date after = databaseNow();

    StorageCleanupTaskDAO task = get(resourceId);
    assertThat(task.getId()).isEqualTo(resourceId);
    assertThat(task.getName()).isEqualTo("orders");
    assertThat(task.getStorageLocation()).isEqualTo("s3://bucket/a/b/c");
    assertThat(task.getDeletedAt()).isBetween(before, after);
  }

  @Test
  void createsTaskInCallerTransaction() {
    UUID resourceId = UUID.randomUUID();

    assertThatThrownBy(
            () ->
                TransactionManager.executeWithTransaction(
                    sessionFactory,
                    session -> {
                      repository.create(
                          session,
                          ManagedResourceType.TABLE,
                          resourceId,
                          "orders",
                          "s3://bucket/path");
                      throw new IllegalStateException("rollback");
                    },
                    "Expected rollback",
                    /* readOnly= */ false))
        .isInstanceOf(RuntimeException.class);

    assertThat(find(resourceId)).isEmpty();
  }

  @Test
  void claimsOldestReadyTaskAndRespectsLeases() {
    Date now = databaseNow();
    StorageCleanupTaskDAO earliest =
        create("s3://bucket/earliest", add(now, INITIAL_DELAY.plusMinutes(2).negated()));
    StorageCleanupTaskDAO later =
        create("s3://bucket/later", add(now, INITIAL_DELAY.plusMinutes(1).negated()));
    create("s3://bucket/future", add(now, INITIAL_DELAY.minusMinutes(5).negated()));

    Date beforeClaim = databaseNow();
    Claim first = repository.claim(LEASE_DURATION, INITIAL_DELAY).orElseThrow();
    Date afterClaim = databaseNow();
    assertThat(first.resourceId()).isEqualTo(earliest.getId());
    assertThat(first.resourceType()).isEqualTo(ManagedResourceType.TABLE);
    assertThat(first.storageLocation()).isEqualTo("s3://bucket/earliest");
    assertThat(get(earliest.getId()).getLeaseToken()).isEqualTo(first.leaseToken());
    assertThat(get(earliest.getId()).getLeaseExpiresAt().getTime())
        .isBetween(
            add(beforeClaim, LEASE_DURATION).getTime(), add(afterClaim, LEASE_DURATION).getTime());

    Claim second = repository.claim(LEASE_DURATION, INITIAL_DELAY).orElseThrow();
    assertThat(second.resourceId()).isEqualTo(later.getId());
    assertThat(repository.claim(LEASE_DURATION, INITIAL_DELAY)).isEmpty();
  }

  @Test
  void claimsOldestAvailableTaskAcrossTaskStates() {
    Date now = databaseNow();
    create("s3://bucket/new", add(now, INITIAL_DELAY.negated()));
    StorageCleanupTaskDAO partial =
        create("s3://bucket/partial", add(now, INITIAL_DELAY.negated()));
    StorageCleanupTaskDAO failed = create("s3://bucket/failed", add(now, INITIAL_DELAY.negated()));
    StorageCleanupTaskDAO crashed =
        create("s3://bucket/crashed", add(now, INITIAL_DELAY.negated()));
    setState(partial.getId(), null, add(now, Duration.ofMinutes(-70)), 0);
    setState(failed.getId(), null, add(now, Duration.ofMinutes(-75)), 1);
    setState(crashed.getId(), UUID.randomUUID(), add(now, Duration.ofMinutes(-80)), 0);

    assertThat(repository.claim(LEASE_DURATION, INITIAL_DELAY))
        .get()
        .extracting(Claim::resourceId)
        .isEqualTo(crashed.getId());
  }

  @Test
  void validatesMinimumLeaseDuration() {
    create("s3://bucket/duration");

    for (Duration duration :
        java.util.List.of(Duration.ZERO, Duration.ofNanos(-1), Duration.ofNanos(1))) {
      assertThatThrownBy(() -> repository.claim(duration, Duration.ZERO))
          .isInstanceOfSatisfying(
              BaseException.class,
              exception -> {
                assertThat(exception.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
                assertThat(exception).hasMessage("Lease duration must be at least one millisecond");
              });
    }
    assertThat(repository.claim(Duration.ofMillis(1), Duration.ZERO)).isPresent();
  }

  @Test
  void claimFindsTaskDeletedInSameMillisecondAsClaim() {
    // Regression: claim() built its cutoff with Date.from(now.toInstant()...), which drops the
    // sub-millisecond precision that deletedAt keeps from CURRENT_TIMESTAMP. When the task was
    // deleted in the same millisecond as the claim, the truncated cutoff sat below deletedAt and
    // the task was skipped. Pin the database clock (with a sub-millisecond component) so create and
    // claim resolve to the exact same instant: a millisecond-truncated cutoff would miss the task,
    // a full-precision cutoff includes it.
    StorageCleanupTaskRepository spied = spy(repository);
    Timestamp instant = new Timestamp(1_700_000_000_000L);
    instant.setNanos(500_000); // 0.5 ms past the millisecond boundary
    doReturn(instant).when(spied).currentDatabaseTime(any());

    UUID resourceId = UUID.randomUUID();
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session ->
            spied.create(
                session, ManagedResourceType.TABLE, resourceId, "orders", "s3://bucket/precise"),
        "Failed to create test storage cleanup task",
        /* readOnly= */ false);

    assertThat(spied.claim(LEASE_DURATION, Duration.ZERO))
        .get()
        .extracting(Claim::resourceId)
        .isEqualTo(resourceId);
  }

  @Test
  void rejectsNegativeDelays() {
    assertInvalidArgument(
        () -> repository.claim(LEASE_DURATION, Duration.ofMillis(-1)),
        "Initial cleanup delay cannot be negative");
    assertInvalidArgument(
        () -> new CleanupFailureReport("error", Duration.ofMillis(-1)),
        "Retry backoff cannot be negative");
  }

  @Test
  void onlyOneCompetingClaimSucceeds() throws Exception {
    create("s3://bucket/competing", add(databaseNow(), Duration.ofMinutes(-1)));
    CountDownLatch ready = new CountDownLatch(2);
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      java.util.concurrent.Callable<Optional<Claim>> claim =
          () -> {
            ready.countDown();
            start.await();
            return repository.claim(LEASE_DURATION, Duration.ZERO);
          };
      Future<Optional<Claim>> first = executor.submit(claim);
      Future<Optional<Claim>> second = executor.submit(claim);
      assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
      start.countDown();

      assertThat(
              java.util.List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)))
          .filteredOn(Optional::isPresent)
          .hasSize(1);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  @Timeout(60)
  void claimTakesTheNextTaskWhenAnotherWorkerWinsTheOldest() {
    StorageCleanupTaskDAO oldest =
        create("s3://bucket/oldest", add(databaseNow(), Duration.ofMinutes(-2)));
    StorageCleanupTaskDAO next =
        create("s3://bucket/next", add(databaseNow(), Duration.ofMinutes(-1)));
    // The other worker claims once this claim has read the oldest task, before it updates it.
    AtomicBoolean raced = new AtomicBoolean();
    AtomicReference<Optional<Claim>> winner = new AtomicReference<>();
    PostLoadEventListener otherWorker =
        event -> {
          if (raced.compareAndSet(false, true)) {
            winner.set(repository.claim(LEASE_DURATION, Duration.ZERO));
          }
        };
    sessionFactory
        .unwrap(SessionFactoryImplementor.class)
        .getServiceRegistry()
        .requireService(EventListenerRegistry.class)
        .appendListeners(EventType.POST_LOAD, otherWorker);

    Optional<Claim> loser = repository.claim(LEASE_DURATION, Duration.ZERO);

    assertThat(winner.get()).get().extracting(Claim::resourceId).isEqualTo(oldest.getId());
    assertThat(loser).get().extracting(Claim::resourceId).isEqualTo(next.getId());
    assertThat(repository.claim(LEASE_DURATION, Duration.ZERO)).isEmpty();
  }

  @Test
  void reportsFailure() {
    StorageCleanupTaskDAO task =
        create("s3://bucket/retry", add(databaseNow(), Duration.ofMinutes(-1)));
    Claim first = repository.claim(LEASE_DURATION, Duration.ZERO).orElseThrow();
    Date beforeReport = databaseNow();

    assertThat(
            repository.reportFailure(
                task.getId(),
                first.leaseToken(),
                new CleanupFailureReport("x".repeat(2100), RETRY_BACKOFF)))
        .isTrue();
    Date afterReport = databaseNow();
    StorageCleanupTaskDAO failed = get(task.getId());
    assertThat(failed.getLeaseToken()).isNull();
    assertThat(failed.getLeaseExpiresAt().getTime())
        .isBetween(
            add(beforeReport, RETRY_BACKOFF).getTime(), add(afterReport, RETRY_BACKOFF).getTime());
    assertThat(failed.getFailureCount()).isOne();
    assertThat(failed.getLastError()).hasSize(2048);
    assertThat(repository.claim(LEASE_DURATION, Duration.ZERO)).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(
      value = ManagedResourceType.class,
      names = {"TABLE", "REGISTERED_TABLE"})
  void staleWorkerCannotReportOrFinishReclaimedTask(ManagedResourceType type) {
    StorageCleanupTaskDAO task =
        create("s3://bucket/stale", add(databaseNow(), Duration.ofMinutes(-1)));
    sessionFactory.inTransaction(
        session -> session.get(StorageCleanupTaskDAO.class, task.getId()).setResourceType(type));
    Claim stale = repository.claim(LEASE_DURATION, Duration.ZERO).orElseThrow();
    setState(task.getId(), stale.leaseToken(), add(databaseNow(), Duration.ofMillis(-1)), 0);
    Claim current = repository.claim(LEASE_DURATION, Duration.ZERO).orElseThrow();

    assertThat(
            repository.reportFailure(
                task.getId(), stale.leaseToken(), new CleanupFailureReport("stale", RETRY_BACKOFF)))
        .isFalse();
    assertThat(repository.finish(task.getId(), stale.leaseToken())).isFalse();
    assertThat(repository.finish(task.getId(), current.leaseToken())).isTrue();
    assertThat(repository.finish(task.getId(), stale.leaseToken())).isFalse();
    assertThat(
            repository.reportFailure(
                task.getId(),
                current.leaseToken(),
                new CleanupFailureReport("late", RETRY_BACKOFF)))
        .isFalse();
    assertThat(repository.claim(LEASE_DURATION, Duration.ZERO)).isEmpty();
    if (type == ManagedResourceType.REGISTERED_TABLE) {
      StorageCleanupTaskDAO completed = get(task.getId());
      assertThat(completed.getCompletedAt()).isNotNull();
      assertThat(completed.getLeaseToken()).isNull();
      assertThat(completed.getLeaseExpiresAt()).isNull();
      try (Session session = sessionFactory.openSession()) {
        assertThatThrownBy(
                () ->
                    ExternalLocationUtils.validateNotOverlapWithRegisteredTables(
                        session, NormalizedURL.from(task.getStorageLocation())))
            .isInstanceOfSatisfying(
                BaseException.class,
                e -> {
                  assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
                  assertThat(e).hasMessageContaining("retired directory");
                });
      }
    } else {
      assertThat(find(task.getId())).isEmpty();
    }
  }

  private StorageCleanupTaskDAO create(String location) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session ->
            repository.create(
                session, ManagedResourceType.TABLE, UUID.randomUUID(), "orders", location),
        "Failed to create test storage cleanup task",
        /* readOnly= */ false);
  }

  @Test
  void completedReservationsDoNotBlockReadyTasks() {
    StorageCleanupTaskDAO completed =
        create("s3://bucket/retired", add(databaseNow(), Duration.ofHours(-5)));
    sessionFactory.inTransaction(
        session -> {
          StorageCleanupTaskDAO task = session.get(StorageCleanupTaskDAO.class, completed.getId());
          task.setResourceType(ManagedResourceType.REGISTERED_TABLE);
          task.setCompletedAt(databaseNow());
        });
    StorageCleanupTaskDAO ready =
        create("s3://bucket/ready", add(databaseNow(), INITIAL_DELAY.negated().minusMinutes(1)));

    assertThat(repository.claim(LEASE_DURATION, INITIAL_DELAY).orElseThrow().resourceId())
        .isEqualTo(ready.getId());
  }

  private StorageCleanupTaskDAO create(String location, Date deletedAt) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          StorageCleanupTaskDAO task =
              repository.create(
                  session, ManagedResourceType.TABLE, UUID.randomUUID(), "orders", location);
          task.setDeletedAt(deletedAt);
          return task;
        },
        "Failed to create test storage cleanup task",
        /* readOnly= */ false);
  }

  private StorageCleanupTaskDAO get(UUID resourceId) {
    return find(resourceId).orElseThrow();
  }

  private Optional<StorageCleanupTaskDAO> find(UUID resourceId) {
    try (Session session = sessionFactory.openSession()) {
      return Optional.ofNullable(session.find(StorageCleanupTaskDAO.class, resourceId));
    }
  }

  private Date databaseNow() {
    try (Session session = sessionFactory.openSession()) {
      return session.createQuery("SELECT CURRENT_TIMESTAMP", Date.class).getSingleResult();
    }
  }

  private static void assertInvalidArgument(Runnable action, String message) {
    assertThatThrownBy(action::run)
        .isInstanceOfSatisfying(
            BaseException.class,
            exception -> {
              assertThat(exception.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
              assertThat(exception).hasMessage(message);
            });
  }

  private void setState(UUID resourceId, UUID leaseToken, Date leaseExpiresAt, int failures) {
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          StorageCleanupTaskDAO task = session.find(StorageCleanupTaskDAO.class, resourceId);
          task.setLeaseToken(leaseToken);
          task.setLeaseExpiresAt(leaseExpiresAt);
          task.setFailureCount(failures);
          return null;
        },
        "Failed to set test cleanup task state",
        /* readOnly= */ false);
  }

  private static Date add(Date time, Duration duration) {
    return new Date(Math.addExact(time.getTime(), duration.toMillis()));
  }
}
