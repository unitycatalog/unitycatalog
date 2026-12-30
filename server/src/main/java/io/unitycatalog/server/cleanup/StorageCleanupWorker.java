package io.unitycatalog.server.cleanup;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.observability.StorageCleanupMetrics;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.CleanupTaskRepository;
import io.unitycatalog.server.persist.CleanupTaskRepository.Claim;
import io.unitycatalog.server.persist.CleanupTaskRepository.CleanupFailureReport;
import io.unitycatalog.server.persist.ManagedResourceType;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.utils.CooperativeDeadline;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.UriScheme;
import io.unitycatalog.server.utils.ValidationUtils;
import java.io.IOException;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Polls and processes cleanup tasks on one scheduled thread. Storage operations share a cooperative
 * deadline that checks the attempt budget and shutdown interruption.
 */
public final class StorageCleanupWorker implements AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(StorageCleanupWorker.class);

  /** Failures in a row that end a poll: the cause is then likely shared, not one bad task. */
  static final int MAX_CONSECUTIVE_FAILURES = 5;

  private final CleanupTaskRepository taskRepository;
  private final FileOperations fileOperations;
  private final Clock clock;
  private final Duration pollInterval;
  private final Duration leaseDuration;
  private final Duration attemptTimeout;
  private final Duration initialDelay;
  private final Duration retryBackoff;
  private final StorageCleanupMetrics metrics;
  private ScheduledExecutorService executor;

  /**
   * Creates a worker with a cooperative time budget for each cleanup attempt.
   *
   * @param taskRepository repository used to claim and update cleanup tasks
   * @param fileOperations factory for storage operations with fresh credentials
   * @param clock clock used to measure the cleanup attempt's budget
   * @param serverProperties cleanup timing settings, read when the worker is created
   * @param metrics the domain metrics that count each cleanup attempt by result
   */
  public StorageCleanupWorker(
      CleanupTaskRepository taskRepository,
      FileOperations fileOperations,
      Clock clock,
      ServerProperties serverProperties,
      UnityCatalogMetrics metrics) {
    this.taskRepository = Objects.requireNonNull(taskRepository, "taskRepository");
    this.fileOperations = Objects.requireNonNull(fileOperations, "fileOperations");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.pollInterval = serverProperties.getStorageCleanupPollInterval();
    this.leaseDuration = serverProperties.getStorageCleanupLeaseDuration();
    this.attemptTimeout = serverProperties.getStorageCleanupAttemptTimeout();
    this.initialDelay = serverProperties.getStorageCleanupInitialDelay();
    this.retryBackoff = serverProperties.getStorageCleanupRetryBackoff();
    this.metrics = Objects.requireNonNull(metrics, "metrics").getStorageCleanup();
    if (pollInterval.toMillis() <= 0) {
      throw new IllegalArgumentException("Cleanup poll interval must be at least one millisecond");
    }
    ValidationUtils.checkArgument(
        attemptTimeout.toMillis() > 0,
        "Storage cleanup attempt timeout must be at least one millisecond");
    ValidationUtils.checkArgument(
        leaseDuration.compareTo(attemptTimeout) > 0,
        "Storage cleanup lease duration must exceed the attempt timeout");
  }

  /**
   * Starts one daemon thread polling at the configured interval. Calling this while running or
   * still stopping has no effect.
   */
  public synchronized void start() {
    if (executor != null && !executor.isTerminated()) {
      return;
    }
    executor =
        Executors.newSingleThreadScheduledExecutor(
            runnable -> {
              Thread thread = new Thread(runnable, "storage-cleanup-worker");
              thread.setDaemon(true);
              return thread;
            });
    ScheduledExecutorService started = executor;
    long millis = pollInterval.toMillis();
    started.scheduleWithFixedDelay(
        () -> pollQuietly(started), millis, millis, TimeUnit.MILLISECONDS);
  }

  /**
   * Cleans ready tasks one after another until none is ready, an attempt loses its lease, {@link
   * #MAX_CONSECUTIVE_FAILURES} attempts in a row fail, or {@code owner} shuts down. Taking only one
   * task per poll would let a backlog of more drops than polls grow without bound. A failed attempt
   * does not end the poll: its task waits for the retry backoff, so the next claim takes another
   * one. Several failures in a row do end it, so that a storage outage or a revoked credential does
   * not send the whole backlog to storage in one poll; the next poll goes on with the tasks behind
   * them. An attempt that lost its lease left its task ready, so claiming on could take the same
   * task again in a tight loop. The owner is checked rather than the interrupt flag, which a
   * cancelled attempt clears.
   */
  void pollQuietly(ScheduledExecutorService owner) {
    try {
      int consecutiveFailures = 0;
      while (!owner.isShutdown()) {
        Attempt attempt = attempt();
        if (attempt == Attempt.NONE || attempt == Attempt.LEASE_LOST) {
          return;
        }
        consecutiveFailures = attempt == Attempt.FAILED ? consecutiveFailures + 1 : 0;
        if (consecutiveFailures == MAX_CONSECUTIVE_FAILURES) {
          LOGGER.warn(
              "Storage cleanup poll stopped after {} failures in a row; will continue on the next"
                  + " interval",
              consecutiveFailures);
          return;
        }
      }
    } catch (Throwable t) {
      LOGGER.warn("Storage cleanup poll failed; will retry on the next interval", t);
    }
  }

  /**
   * Stops polling and waits up to five seconds for an active attempt. A lingering daemon operation
   * does not block server shutdown; unfinished tasks remain available after their leases expire.
   * The worker may be started again once its previous executor has terminated.
   */
  public synchronized void stop() {
    if (executor == null || executor.isShutdown()) {
      return;
    }
    executor.shutdownNow();
    try {
      if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
        LOGGER.warn("Storage cleanup worker did not stop within 5s");
      }
    } catch (InterruptedException e) {
      // Preserve interruption of the caller waiting for shutdown.
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public void close() {
    stop();
  }

  /**
   * Claims and processes at most one task on the calling thread. Deadline checks apply to storage
   * work; database reporting and completion run after cleanup has returned. Do not call this
   * directly while background polling is running.
   *
   * @return false if no task was claimed; true if a task was claimed, even if it needs a retry
   */
  boolean runOnce() {
    return attempt() != Attempt.NONE;
  }

  private enum Attempt {
    NONE,
    SUCCEEDED,
    /** The task was rescheduled: it is not ready again before the retry backoff has passed. */
    FAILED,
    /** The lease expired before the outcome was recorded, so the task may be ready again now. */
    LEASE_LOST
  }

  private Attempt attempt() {
    Optional<Claim> maybeClaim = taskRepository.claim(leaseDuration, initialDelay);
    if (maybeClaim.isEmpty()) {
      return Attempt.NONE;
    }

    Claim claim = maybeClaim.get();
    CooperativeDeadline deadline =
        new CooperativeDeadline(clock, clock.instant().plus(attemptTimeout));
    try {
      cleanup(claim, deadline);
      boolean finished = taskRepository.finish(claim.resourceId(), claim.leaseToken());
      // Counted by this attempt's outcome, even when finish() returns false because the lease
      // expired: the files were deleted, and a later attempt records its own result.
      metrics.recordSuccess(claim.resourceType());
      return finished ? Attempt.SUCCEEDED : Attempt.LEASE_LOST;
    } catch (Exception exception) {
      // Surface the failure to operators: the DB only keeps a sanitized class-name string, so
      // without this a stuck cleanup is invisible. Location/id are the resource's own managed
      // path, not secrets; the throwable gives the stack trace for debugging.
      LOGGER.warn(
          "Storage cleanup failed for {} {} at {}; will retry after backoff",
          claim.resourceType(),
          claim.resourceId(),
          claim.storageLocation(),
          exception);
      boolean rescheduled;
      try {
        rescheduled =
            taskRepository.reportFailure(
                claim.resourceId(),
                claim.leaseToken(),
                new CleanupFailureReport(safeError(exception), retryBackoff));
      } finally {
        // Count the failure even when reporting it to the database fails.
        metrics.recordFailure(claim.resourceType());
      }
      return rescheduled ? Attempt.FAILED : Attempt.LEASE_LOST;
    }
  }

  /** Deletes the claimed location and verifies that no descendants remain. */
  private void cleanup(Claim claim, CooperativeDeadline deadline) throws IOException {
    NormalizedURL location = validateTask(claim);
    String prefix = location + "/";
    deadline.checkCancelled();
    try (SupportsPrefixOperations prefixOperations =
        claim.resourceType() == ManagedResourceType.REGISTERED_TABLE
                && UriScheme.fromURI(location.toUri()) == UriScheme.FILE
            ? fileOperations.getRegisteredCleanupFileIO(
                location, NormalizedURL.from(claim.storageRoot()), claim.resourceId(), deadline)
            : fileOperations.getCleanupFileIO(location, claim.resourceId(), deadline)) {
      deadline.checkCancelled();
      prefixOperations.deletePrefix(prefix);
      deadline.checkCancelled();
      try (CloseableIterable<FileInfo> remaining =
          CloseableIterable.of(prefixOperations.listPrefix(prefix))) {
        // A file may appear after deletePrefix's final listing. Keep the task if a fresh listing
        // finds one so the next attempt can remove it.
        boolean filesRemain = remaining.iterator().hasNext();
        deadline.checkCancelled();
        if (filesRemain) {
          throw new IllegalStateException("Storage cleanup did not empty the task prefix");
        }
      }
    }
  }

  /** Validates the stored resource and path before storage credentials are requested. */
  private static NormalizedURL validateTask(Claim claim) {
    ManagedResourceType resourceType = Objects.requireNonNull(claim.resourceType(), "resourceType");
    String segment = resourceType.pathSegment();
    NormalizedURL location = NormalizedURL.from(claim.storageLocation());
    URI uri = location.toUri();
    if (claim.resourceId() == null
        || uri.getRawQuery() != null
        || uri.getRawFragment() != null
        || uri.getRawPath() == null
        || uri.getRawPath().isEmpty()
        || uri.getRawPath().equals("/")
        || (resourceType != ManagedResourceType.REGISTERED_TABLE
            && !uri.getRawPath().endsWith("/" + segment + "/" + claim.resourceId()))) {
      throw new IllegalArgumentException(
          "Cleanup task location does not match its " + resourceType + " resource id");
    }
    if (resourceType == ManagedResourceType.REGISTERED_TABLE) {
      NormalizedURL root = NormalizedURL.from(claim.storageRoot());
      if (root == null || !ExternalLocationUtils.isStrictSubpath(location, root)) {
        throw new IllegalArgumentException(
            "Registered cleanup location is outside its original storage boundary");
      }
    }
    return location;
  }

  private static String safeError(Exception exception) {
    // A general error the server chose, such as for a failed AssumeRole, carries the failure as its
    // cause; naming its class keeps the record specific without the failure's message.
    String name =
        exception instanceof BaseException be && exception.getCause() != null
            ? be.getErrorCode() + " caused by " + exception.getCause().getClass().getSimpleName()
            : exception.getClass().getSimpleName();
    return "Storage cleanup failed: " + name;
  }
}
