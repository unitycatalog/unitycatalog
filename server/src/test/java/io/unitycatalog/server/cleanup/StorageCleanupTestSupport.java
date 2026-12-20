package io.unitycatalog.server.cleanup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import io.unitycatalog.server.audit.AuditRecord;
import io.unitycatalog.server.audit.Auditor;
import io.unitycatalog.server.audit.CapturingAuditSink;
import io.unitycatalog.server.persist.ManagedResourceType;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.dao.StorageCleanupTaskDAO;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Date;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.function.UnaryOperator;
import org.hibernate.SessionFactory;

/** Shared helpers for storage-cleanup tests across the repository, worker, and SDK suites. */
public final class StorageCleanupTestSupport {
  private StorageCleanupTestSupport() {}

  /** Fetches the cleanup task keyed by its resource id, or {@code null} if none is queued. */
  public static StorageCleanupTaskDAO findTask(SessionFactory sessionFactory, UUID resourceId) {
    try (var session = sessionFactory.openSession()) {
      return session.get(StorageCleanupTaskDAO.class, resourceId);
    }
  }

  /**
   * Returns the database's current time, the same clock {@code StorageCleanupTaskRepository} uses
   * for {@code deleted_at}. Bound timestamp assertions with this rather than the JVM clock, which
   * can drift from the database's (e.g. a containerized database on macOS).
   */
  public static Date databaseNow(SessionFactory sessionFactory) {
    try (var session = sessionFactory.openSession()) {
      return session.createQuery("SELECT CURRENT_TIMESTAMP", Date.class).getSingleResult();
    }
  }

  /** Returns all persisted cleanup tasks, including leased and retry-delayed tasks. */
  public static List<StorageCleanupTaskDAO> allTasks(SessionFactory sessionFactory) {
    try (var session = sessionFactory.openSession()) {
      return session.createQuery("FROM StorageCleanupTaskDAO", StorageCleanupTaskDAO.class).list();
    }
  }

  /** Routes audit records to {@link CapturingAuditSink}, starting with none recorded. */
  public static void captureAuditRecords(Properties serverProperties) {
    serverProperties.setProperty(Property.AUDIT_SINK.getKey(), CapturingAuditSink.class.getName());
    CapturingAuditSink.reset();
  }

  /** Repositories that audit to the sink in {@code server.audit.sink}, as the server's do. */
  public static Repositories auditedRepositories(
      SessionFactory sessionFactory, ServerProperties serverProperties) {
    return new Repositories(
        sessionFactory,
        serverProperties,
        /* cloudCredentialVendor= */ null,
        UnaryOperator.identity(),
        /* metrics= */ null,
        Auditor.fromProperties(serverProperties));
  }

  /**
   * Asserts that every queued task has exactly one {@code QUEUE_CLEANUP} record with its ID and
   * location, and that no record exists for a drop that rolled back or queued no task.
   */
  public static void assertQueueCleanupRecordsMatchTasks(SessionFactory sessionFactory) {
    assertThat(CapturingAuditSink.RECORDS)
        .filteredOn(r -> r.getAction() == AuditRecord.Action.QUEUE_CLEANUP)
        .extracting(AuditRecord::getResourceId, AuditRecord::getLocation)
        .containsExactlyInAnyOrderElementsOf(
            allTasks(sessionFactory).stream()
                .map(task -> tuple(task.getId(), task.getStorageLocation()))
                .toList());
  }

  /**
   * Waits until all paths are absent and the task is removed or retains a completed registration
   * reservation, asserting both on timeout.
   */
  public static void awaitCleanup(
      SessionFactory sessionFactory, UUID resourceId, Duration timeout, Path... paths)
      throws InterruptedException {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (System.nanoTime() < deadline) {
      if (allGone(paths) && isComplete(findTask(sessionFactory, resourceId))) {
        return;
      }
      Thread.sleep(10);
    }
    for (Path path : paths) {
      assertThat(path).doesNotExist();
    }
    assertThat(isComplete(findTask(sessionFactory, resourceId))).isTrue();
  }

  private static boolean isComplete(StorageCleanupTaskDAO task) {
    return task == null
        || (task.getResourceType() == ManagedResourceType.REGISTERED_TABLE
            && task.getCompletedAt() != null);
  }

  /** Sets a 10 ms poll interval and 1 ms task-eligibility delay for live-worker tests. */
  public static void configureFastCleanup(Properties serverProperties) {
    serverProperties.setProperty(Property.STORAGE_CLEANUP_POLL_INTERVAL.getKey(), "PT0.01S");
    serverProperties.setProperty(Property.STORAGE_CLEANUP_INITIAL_DELAY.getKey(), "PT0.001S");
  }

  private static boolean allGone(Path... paths) {
    for (Path path : paths) {
      if (!Files.notExists(path)) {
        return false;
      }
    }
    return true;
  }
}
