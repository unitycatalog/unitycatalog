package io.unitycatalog.server.cleanup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.observability.UcMetric;
import io.unitycatalog.server.observability.UcMetricConstants;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.CleanupTaskRepository.Claim;
import io.unitycatalog.server.persist.CleanupTaskRepository.CleanupFailureReport;
import io.unitycatalog.server.persist.ManagedResourceType;
import io.unitycatalog.server.persist.StorageCleanupTaskRepository;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.utils.CooperativeDeadline;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.services.sts.model.StsException;

@SuppressWarnings("unchecked")
class StorageCleanupWorkerTest {
  private static final Duration INTERVAL = Duration.ofMillis(1);
  private static final Duration LEASE_DURATION = Duration.ofMinutes(5);
  private static final Duration ATTEMPT_TIMEOUT = Duration.ofSeconds(20);
  private static final Duration INITIAL_DELAY = Duration.ofHours(1);
  private static final Duration RETRY_BACKOFF = Duration.ofMinutes(1);
  private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
  private static final UUID RESOURCE_ID = UUID.randomUUID();
  private static final UUID LEASE_TOKEN = UUID.randomUUID();
  private static final NormalizedURL LOCATION =
      NormalizedURL.from("s3://bucket/tables/" + RESOURCE_ID);
  private static final String PREFIX = LOCATION + "/";

  private final StorageCleanupTaskRepository taskRepository =
      mock(StorageCleanupTaskRepository.class);
  private final FileOperations fileOperations = mock(FileOperations.class);
  private final SupportsPrefixOperations fileIO = mock(SupportsPrefixOperations.class);
  private final Clock clock = mock(Clock.class);
  private final ServerProperties serverProperties = mock(ServerProperties.class);
  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private StorageCleanupWorker worker;

  @BeforeEach
  void setUp() {
    setClaim(ManagedResourceType.TABLE, LOCATION.toString());
    when(clock.instant()).thenReturn(NOW);
    when(fileOperations.getCleanupFileIO(eq(LOCATION), eq(RESOURCE_ID), any())).thenReturn(fileIO);
    when(fileIO.listPrefix(PREFIX)).thenReturn(List.of());
    when(serverProperties.getStorageCleanupPollInterval()).thenReturn(INTERVAL);
    when(serverProperties.getStorageCleanupLeaseDuration()).thenReturn(LEASE_DURATION);
    when(serverProperties.getStorageCleanupInitialDelay()).thenReturn(INITIAL_DELAY);
    when(serverProperties.getStorageCleanupRetryBackoff()).thenReturn(RETRY_BACKOFF);
    worker = newWorker(ATTEMPT_TIMEOUT);
  }

  @AfterEach
  void closeWorker() {
    worker.close();
  }

  @Test
  void returnsWithoutWorkWhenClaimIsEmpty() {
    when(taskRepository.claim(LEASE_DURATION, INITIAL_DELAY)).thenReturn(Optional.empty());
    assertThat(worker.runOnce()).isFalse();
    verifyNoInteractions(fileOperations);
    // Every result and resource type is registered at startup, with the documented tag values.
    assertThat(registry.get(UcMetric.STORAGE_CLEANUP_ATTEMPTS.getMetricName()).counters())
        .hasSize(2 * ManagedResourceType.values().length)
        .allSatisfy(counter -> assertThat(counter.count()).isZero())
        .extracting(counter -> counter.getId().getTag(UcMetricConstants.RESOURCE_TYPE))
        .containsOnly(
            "table",
            "registered_table",
            "volume",
            "registered_model",
            "model_version",
            "staging_table");
  }

  @Test
  void tagsAttemptsWithTheResourceType() {
    String location = "s3://bucket/" + ManagedResourceType.VOLUME.pathSegment() + "/" + RESOURCE_ID;
    setClaim(ManagedResourceType.VOLUME, location);
    when(fileOperations.getCleanupFileIO(eq(NormalizedURL.from(location)), eq(RESOURCE_ID), any()))
        .thenReturn(fileIO);
    when(fileIO.listPrefix(location + "/")).thenReturn(List.of());

    assertThat(worker.runOnce()).isTrue();

    assertThat(attempts(UcMetricConstants.SUCCESS, "volume")).isEqualTo(1.0);
    assertThat(attempts(UcMetricConstants.SUCCESS, "table")).isZero();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket",
        "gs://bucket",
        "abfs://c@a.dfs.core.windows.net",
        "abfss://c@a.dfs.core.windows.net"
      })
  void deletesRegisteredTableAtItsOriginalLocation(String base) {
    NormalizedURL location = NormalizedURL.from(base + "/warehouse/orders");
    setClaim(ManagedResourceType.REGISTERED_TABLE, location.toString());
    when(fileOperations.getCleanupFileIO(eq(location), eq(RESOURCE_ID), any())).thenReturn(fileIO);
    when(fileIO.listPrefix(location + "/")).thenReturn(List.of());
    assertThat(worker.runOnce()).isTrue();
    verify(fileIO).deletePrefix(location + "/");
    verify(taskRepository).finish(RESOURCE_ID, LEASE_TOKEN);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket",
        "file:///",
        "s3://bucket/table?query=1",
        "s3://bucket/table#fragment"
      })
  void rejectsRegisteredTableCleanupAtInvalidRoots(String location) {
    setClaim(ManagedResourceType.REGISTERED_TABLE, location);
    assertThat(worker.runOnce()).isTrue();
    verifyNoInteractions(fileOperations);
    verify(taskRepository).reportFailure(eq(RESOURCE_ID), eq(LEASE_TOKEN), any());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket",
        "gs://bucket",
        "abfs://c@a.dfs.core.windows.net",
        "abfss://c@a.dfs.core.windows.net",
        "file:///warehouse"
      })
  void rejectsRegisteredCleanupWithoutContainingBoundary(String base) {
    String location = base + "/table";
    for (String boundary : new String[] {null, location, location + "/child", base + "/sibling"}) {
      when(taskRepository.claim(LEASE_DURATION, INITIAL_DELAY))
          .thenReturn(
              Optional.of(
                  new Claim(
                      ManagedResourceType.REGISTERED_TABLE,
                      RESOURCE_ID,
                      location,
                      LEASE_TOKEN,
                      boundary)));
      assertThat(worker.runOnce()).isTrue();
    }
    verifyNoInteractions(fileOperations);
    verify(taskRepository, org.mockito.Mockito.times(4))
        .reportFailure(eq(RESOURCE_ID), eq(LEASE_TOKEN), any());
    verify(taskRepository, never()).finish(any(), any());
  }

  @Test
  void countsSuccessWhenLeaseExpiredBeforeFinish() {
    when(taskRepository.finish(RESOURCE_ID, LEASE_TOKEN)).thenReturn(false);

    assertThat(worker.runOnce()).isTrue();

    verify(taskRepository, never()).reportFailure(any(), any(), any());
    assertThat(attempts(UcMetricConstants.SUCCESS, ManagedResourceType.TABLE)).isEqualTo(1.0);
    assertThat(attempts(UcMetricConstants.FAILURE, ManagedResourceType.TABLE)).isZero();
  }

  @Test
  void countsFailureWhenFinishFails() {
    when(taskRepository.finish(RESOURCE_ID, LEASE_TOKEN))
        .thenThrow(new IllegalStateException("database unavailable"));

    assertThat(worker.runOnce()).isTrue();

    verify(taskRepository).reportFailure(eq(RESOURCE_ID), eq(LEASE_TOKEN), any());
    assertThat(attempts(UcMetricConstants.FAILURE, ManagedResourceType.TABLE)).isEqualTo(1.0);
    assertThat(attempts(UcMetricConstants.SUCCESS, ManagedResourceType.TABLE)).isZero();
  }

  @Test
  void countsFailedAttemptEvenWhenReportingFails() {
    doThrow(new IllegalStateException("boom")).when(fileIO).deletePrefix(PREFIX);
    when(taskRepository.reportFailure(any(), any(), any()))
        .thenThrow(new IllegalStateException("database unavailable"));

    assertThatThrownBy(worker::runOnce).hasMessage("database unavailable");

    assertThat(attempts(UcMetricConstants.FAILURE, ManagedResourceType.TABLE)).isEqualTo(1.0);
  }

  @Test
  void deletesAndVerifiesOnCallingThread() {
    Thread caller = Thread.currentThread();
    doAnswer(
            ignored -> {
              assertThat(Thread.currentThread()).isSameAs(caller);
              return null;
            })
        .when(fileIO)
        .deletePrefix(PREFIX);

    assertThat(worker.runOnce()).isTrue();

    verify(fileIO).deletePrefix(PREFIX);
    verify(fileIO).listPrefix(PREFIX);
    verify(fileIO).close();
    verify(taskRepository).finish(RESOURCE_ID, LEASE_TOKEN);
    verify(taskRepository, never()).reportFailure(any(), any(), any());
    assertThat(attempts(UcMetricConstants.SUCCESS, ManagedResourceType.TABLE)).isEqualTo(1.0);
    assertThat(attempts(UcMetricConstants.FAILURE, ManagedResourceType.TABLE)).isZero();
  }

  @Test
  void closesVerificationListing() throws Exception {
    CloseableIterable<FileInfo> listing = mock(CloseableIterable.class);
    when(listing.iterator()).thenReturn(CloseableIterator.empty());
    when(fileIO.listPrefix(PREFIX)).thenReturn(listing);
    assertThat(worker.runOnce()).isTrue();
    verify(listing).close();
  }

  @Test
  @Timeout(10)
  void pollCleansTheTasksBehindAFailedOne() {
    UUID nextId = UUID.randomUUID();
    NormalizedURL nextLocation = NormalizedURL.from("s3://bucket/tables/" + nextId);
    Claim next =
        new Claim(
            ManagedResourceType.TABLE,
            nextId,
            nextLocation.toString(),
            LEASE_TOKEN,
            "s3://bucket/tables");
    Optional<Claim> failing = taskRepository.claim(LEASE_DURATION, INITIAL_DELAY);
    when(taskRepository.claim(LEASE_DURATION, INITIAL_DELAY))
        .thenReturn(failing, Optional.of(next), Optional.empty());
    when(fileOperations.getCleanupFileIO(eq(nextLocation), eq(nextId), any())).thenReturn(fileIO);
    when(fileIO.listPrefix(nextLocation + "/")).thenReturn(List.of());
    doThrow(new IllegalArgumentException("secret")).when(fileIO).deletePrefix(PREFIX);
    when(taskRepository.reportFailure(eq(RESOURCE_ID), eq(LEASE_TOKEN), any())).thenReturn(true);
    when(taskRepository.finish(nextId, LEASE_TOKEN)).thenReturn(true);

    worker.pollQuietly(mock(ScheduledExecutorService.class));

    verify(taskRepository)
        .reportFailure(
            RESOURCE_ID,
            LEASE_TOKEN,
            new CleanupFailureReport(
                "Storage cleanup failed: IllegalArgumentException", RETRY_BACKOFF));
    verify(taskRepository).finish(nextId, LEASE_TOKEN);
  }

  /** As in a storage outage: the poll must not try the whole backlog. */
  @Test
  @Timeout(10)
  void pollStopsAfterSeveralFailuresInARow() {
    int limit = StorageCleanupWorker.MAX_CONSECUTIVE_FAILURES;
    setReadyTasks(limit + 1);
    doThrow(new IllegalArgumentException("secret")).when(fileIO).deletePrefix(PREFIX);
    when(taskRepository.reportFailure(eq(RESOURCE_ID), eq(LEASE_TOKEN), any())).thenReturn(true);

    worker.pollQuietly(mock(ScheduledExecutorService.class));

    verify(taskRepository, times(limit)).claim(LEASE_DURATION, INITIAL_DELAY);
    verify(taskRepository, times(limit)).reportFailure(eq(RESOURCE_ID), eq(LEASE_TOKEN), any());
  }

  @Test
  @Timeout(10)
  void pollCountsFailuresAgainAfterASuccess() {
    int limit = StorageCleanupWorker.MAX_CONSECUTIVE_FAILURES;
    int tasks = 2 * limit - 1;
    setReadyTasks(tasks);
    AtomicInteger deletes = new AtomicInteger();
    doAnswer(
            invocation -> {
              // Only the middle task succeeds, so neither side reaches the limit.
              if (deletes.incrementAndGet() != limit) {
                throw new IllegalArgumentException("secret");
              }
              return null;
            })
        .when(fileIO)
        .deletePrefix(PREFIX);
    when(taskRepository.reportFailure(eq(RESOURCE_ID), eq(LEASE_TOKEN), any())).thenReturn(true);
    when(taskRepository.finish(RESOURCE_ID, LEASE_TOKEN)).thenReturn(true);

    worker.pollQuietly(mock(ScheduledExecutorService.class));

    assertThat(deletes).hasValue(tasks);
    verify(taskRepository).finish(RESOURCE_ID, LEASE_TOKEN);
  }

  /** The task may be ready again at once, so claiming on could repeat it without an end. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Timeout(10)
  void pollStopsAtAnAttemptThatLostItsLease(boolean failed) {
    if (failed) {
      doThrow(new IllegalArgumentException("secret")).when(fileIO).deletePrefix(PREFIX);
    }
    when(taskRepository.finish(RESOURCE_ID, LEASE_TOKEN)).thenReturn(false);
    when(taskRepository.reportFailure(eq(RESOURCE_ID), eq(LEASE_TOKEN), any())).thenReturn(false);

    worker.pollQuietly(mock(ScheduledExecutorService.class));

    verify(taskRepository).claim(LEASE_DURATION, INITIAL_DELAY);
  }

  @Test
  @Timeout(10)
  void pollStopsClaimingOnceTheWorkerShutsDown() {
    ScheduledExecutorService owner = mock(ScheduledExecutorService.class);
    when(owner.isShutdown()).thenReturn(false, false, true);
    when(taskRepository.finish(RESOURCE_ID, LEASE_TOKEN)).thenReturn(true);

    worker.pollQuietly(owner);

    verify(taskRepository, times(2)).claim(LEASE_DURATION, INITIAL_DELAY);
    verify(taskRepository, times(2)).finish(RESOURCE_ID, LEASE_TOKEN);
  }

  @Test
  void retriesWhenFilesRemain() {
    when(fileIO.listPrefix(PREFIX)).thenReturn(List.of(new FileInfo(PREFIX + "remaining", 1, 1)));
    assertThat(worker.runOnce()).isTrue();
    verifyFailure("Storage cleanup failed: IllegalStateException");
  }

  @Test
  void recordsTheCauseOfAGeneralError() {
    // For example a failed AssumeRole while vending the cleanup credentials.
    doThrow(
            new BaseException(
                ErrorCode.INTERNAL,
                "Failed to vend temporary storage credentials.",
                StsException.builder().message("secret").build()))
        .when(fileIO)
        .deletePrefix(PREFIX);
    assertThat(worker.runOnce()).isTrue();
    verifyFailure("Storage cleanup failed: INTERNAL caused by StsException");
  }

  @Test
  void retriesStorageFailureWithoutItsMessage() {
    doThrow(new IllegalArgumentException("secret")).when(fileIO).deletePrefix(PREFIX);
    assertThat(worker.runOnce()).isTrue();
    verifyFailure("Storage cleanup failed: IllegalArgumentException");
  }

  @Test
  void retriesWhenDeadlineExpiresDuringDeletion() {
    doAnswer(
            ignored -> {
              when(clock.instant()).thenReturn(NOW.plus(ATTEMPT_TIMEOUT));
              return null;
            })
        .when(fileIO)
        .deletePrefix(PREFIX);

    assertThat(worker.runOnce()).isTrue();

    verify(fileIO, never()).listPrefix(PREFIX);
    verify(fileIO).close();
    verifyFailure("Storage cleanup failed: CancellationException");
  }

  @Test
  void checksDeadlineAfterCredentialVending() {
    when(fileOperations.getCleanupFileIO(eq(LOCATION), eq(RESOURCE_ID), any()))
        .thenAnswer(
            ignored -> {
              when(clock.instant()).thenReturn(NOW.plus(ATTEMPT_TIMEOUT));
              return fileIO;
            });

    assertThat(worker.runOnce()).isTrue();

    verify(fileIO, never()).deletePrefix(PREFIX);
    verify(fileIO).close();
    verifyFailure("Storage cleanup failed: CancellationException");
  }

  @Test
  void consumesShutdownInterruptBeforeReporting() {
    doAnswer(
            ignored -> {
              Thread.currentThread().interrupt();
              return null;
            })
        .when(fileIO)
        .deletePrefix(PREFIX);
    when(taskRepository.reportFailure(any(), any(), any()))
        .thenAnswer(
            ignored -> {
              assertThat(Thread.currentThread().isInterrupted()).isFalse();
              return true;
            });

    try {
      assertThat(worker.runOnce()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
      verify(fileIO).close();
      verifyFailure("Storage cleanup failed: CancellationException");
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void stopInterruptsCleanupAndWaitsForReporting() throws Exception {
    CountDownLatch deletionStarted = new CountDownLatch(1);
    when(fileOperations.getCleanupFileIO(eq(LOCATION), eq(RESOURCE_ID), any()))
        .thenAnswer(
            invocation -> {
              CooperativeDeadline deadline = invocation.getArgument(2);
              doAnswer(
                      ignored -> {
                        deletionStarted.countDown();
                        try {
                          new CountDownLatch(1).await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                        }
                        deadline.checkCancelled();
                        return null;
                      })
                  .when(fileIO)
                  .deletePrefix(PREFIX);
              return fileIO;
            });

    worker.start();
    assertThat(deletionStarted.await(5, TimeUnit.SECONDS)).isTrue();
    worker.stop();

    verify(fileIO).close();
    verifyFailure("Storage cleanup failed: CancellationException");
  }

  @Test
  void finishesSuccessfulCleanupEvenIfBudgetExpiresDuringClose() {
    doAnswer(
            ignored -> {
              when(clock.instant()).thenReturn(NOW.plus(ATTEMPT_TIMEOUT));
              return null;
            })
        .when(fileIO)
        .close();

    assertThat(worker.runOnce()).isTrue();

    verify(taskRepository).finish(RESOURCE_ID, LEASE_TOKEN);
    verify(taskRepository, never()).reportFailure(any(), any(), any());
  }

  @Test
  void validatesTaskBeforeCreatingFileIO() {
    setClaim(ManagedResourceType.TABLE, "s3://bucket/volumes/" + RESOURCE_ID);
    assertThat(worker.runOnce()).isTrue();
    verifyNoInteractions(fileOperations);
    verifyFailure("Storage cleanup failed: IllegalArgumentException");
  }

  @ParameterizedTest
  @MethodSource("storageFailures")
  void retriesRegardlessOfStorageFailureType(RuntimeException failure) {
    doThrow(failure).when(fileIO).deletePrefix(PREFIX);
    assertThat(worker.runOnce()).isTrue();
    verifyFailure("Storage cleanup failed: " + failure.getClass().getSimpleName());
  }

  private static List<RuntimeException> storageFailures() {
    return List.of(
        new RuntimeException("boom"),
        new IllegalStateException("boom"),
        new UncheckedIOException(new IOException("boom")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"?query", "#fragment"})
  void rejectsQueryAndFragmentLocations(String suffix) {
    setClaim(ManagedResourceType.TABLE, LOCATION + suffix);
    assertThat(worker.runOnce()).isTrue();
    verifyNoInteractions(fileOperations);
    verifyFailure("Storage cleanup failed: IllegalArgumentException");
  }

  @Test
  void rejectsInvalidAttemptTimeoutAndLeaseMargin() {
    assertThatThrownBy(() -> newWorker(Duration.ZERO))
        .hasMessage("Storage cleanup attempt timeout must be at least one millisecond");
    assertThatThrownBy(() -> newWorker(LEASE_DURATION))
        .hasMessage("Storage cleanup lease duration must exceed the attempt timeout");
  }

  @Test
  void startsPollsAndCloses() throws Exception {
    CompletableFuture<Thread> polled = new CompletableFuture<>();
    when(taskRepository.claim(LEASE_DURATION, INITIAL_DELAY))
        .thenAnswer(
            ignored -> {
              polled.complete(Thread.currentThread());
              return Optional.empty();
            });

    worker.start();
    worker.start();

    Thread pollingThread = polled.get(5, TimeUnit.SECONDS);
    assertThat(pollingThread.isDaemon()).isTrue();
    worker.close();
    pollingThread.join(5000);
    assertThat(pollingThread.isAlive()).isFalse();
  }

  @Test
  void stopsAndRestarts() throws Exception {
    CompletableFuture<Thread> firstPoll = new CompletableFuture<>();
    when(taskRepository.claim(LEASE_DURATION, INITIAL_DELAY))
        .thenAnswer(
            ignored -> {
              firstPoll.complete(Thread.currentThread());
              return Optional.empty();
            });

    worker.start();
    Thread firstThread = firstPoll.get(5, TimeUnit.SECONDS);
    worker.stop();
    firstThread.join(5000);
    assertThat(firstThread.isAlive()).isFalse();

    CompletableFuture<Thread> secondPoll = new CompletableFuture<>();
    when(taskRepository.claim(LEASE_DURATION, INITIAL_DELAY))
        .thenAnswer(
            ignored -> {
              secondPoll.complete(Thread.currentThread());
              return Optional.empty();
            });
    worker.start();
    assertThat(secondPoll.get(5, TimeUnit.SECONDS)).isNotSameAs(firstThread);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void stopReturnsWhilePollIsStuckAndPreventsOverlappingRestart(boolean interruptStop)
      throws Exception {
    CompletableFuture<Thread> pollStarted = new CompletableFuture<>();
    CountDownLatch pollInterrupted = new CountDownLatch(1);
    CountDownLatch releasePoll = new CountDownLatch(1);
    when(taskRepository.claim(LEASE_DURATION, INITIAL_DELAY))
        .thenAnswer(
            ignored -> {
              pollStarted.complete(Thread.currentThread());
              try {
                releasePoll.await();
              } catch (InterruptedException e) {
                pollInterrupted.countDown();
                releasePoll.await();
              }
              return Optional.empty();
            });

    FutureTask<Boolean> stopping =
        new FutureTask<>(
            () -> {
              worker.stop();
              worker.close();
              return Thread.currentThread().isInterrupted();
            });
    Thread stopThread = new Thread(stopping);
    try {
      worker.start();
      Thread pollingThread = pollStarted.get(5, TimeUnit.SECONDS);
      stopThread.start();

      assertThat(pollInterrupted.await(5, TimeUnit.SECONDS)).isTrue();
      if (interruptStop) {
        stopThread.interrupt();
      }
      assertThat(stopping.get(10, TimeUnit.SECONDS)).isEqualTo(interruptStop);
      assertThat(pollingThread.isAlive()).isTrue();

      CompletableFuture<Thread> nextPoll = new CompletableFuture<>();
      doAnswer(
              ignored -> {
                nextPoll.complete(Thread.currentThread());
                return Optional.empty();
              })
          .when(taskRepository)
          .claim(LEASE_DURATION, INITIAL_DELAY);
      worker.start();
      assertThatThrownBy(() -> nextPoll.get(100, TimeUnit.MILLISECONDS))
          .isInstanceOf(TimeoutException.class);

      releasePoll.countDown();
      pollingThread.join(5000);
      assertThat(pollingThread.isAlive()).isFalse();
      worker.start();
      assertThat(nextPoll.get(5, TimeUnit.SECONDS)).isNotSameAs(pollingThread);
    } finally {
      releasePoll.countDown();
      stopThread.join(5000);
      Thread pollingThread = pollStarted.getNow(null);
      if (pollingThread != null) {
        pollingThread.join(5000);
      }
    }
  }

  @Test
  void retriesAfterUnexpectedPollFailure() throws Exception {
    CountDownLatch recovered = new CountDownLatch(1);
    AtomicInteger calls = new AtomicInteger();
    when(taskRepository.claim(LEASE_DURATION, INITIAL_DELAY))
        .thenAnswer(
            ignored -> {
              if (calls.getAndIncrement() == 0) {
                throw new IllegalStateException("first poll failed");
              }
              recovered.countDown();
              return Optional.empty();
            });

    worker.start();

    assertThat(recovered.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(calls).hasValueGreaterThanOrEqualTo(2);
  }

  @Test
  void doesNotOverlapPolls() throws Exception {
    CountDownLatch firstStarted = new CountDownLatch(1);
    CountDownLatch releaseFirst = new CountDownLatch(1);
    CountDownLatch secondFinished = new CountDownLatch(1);
    AtomicInteger calls = new AtomicInteger();
    AtomicInteger active = new AtomicInteger();
    AtomicInteger maximumActive = new AtomicInteger();
    when(taskRepository.claim(LEASE_DURATION, INITIAL_DELAY))
        .thenAnswer(
            ignored -> {
              int call = calls.incrementAndGet();
              maximumActive.accumulateAndGet(active.incrementAndGet(), Math::max);
              try {
                if (call == 1) {
                  firstStarted.countDown();
                  releaseFirst.await();
                } else {
                  secondFinished.countDown();
                }
                return Optional.empty();
              } finally {
                active.decrementAndGet();
              }
            });

    worker.start();
    assertThat(firstStarted.await(5, TimeUnit.SECONDS)).isTrue();
    releaseFirst.countDown();

    assertThat(secondFinished.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(maximumActive).hasValue(1);
  }

  @Test
  void rejectsSubMillisecondIntervals() {
    for (Duration interval : List.of(Duration.ZERO, Duration.ofNanos(1), Duration.ofMillis(-1))) {
      when(serverProperties.getStorageCleanupPollInterval()).thenReturn(interval);
      assertThatThrownBy(() -> newWorker(ATTEMPT_TIMEOUT))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Cleanup poll interval must be at least one millisecond");
    }
    verifyNoInteractions(taskRepository);
  }

  private StorageCleanupWorker newWorker(Duration attemptTimeout) {
    when(serverProperties.getStorageCleanupAttemptTimeout()).thenReturn(attemptTimeout);
    return new StorageCleanupWorker(
        taskRepository, fileOperations, clock, serverProperties, new UnityCatalogMetrics(registry));
  }

  private double attempts(String result, ManagedResourceType type) {
    return attempts(result, type.name().toLowerCase(Locale.ROOT));
  }

  private double attempts(String result, String resourceType) {
    return TestUtils.counterCount(
        registry,
        UcMetric.STORAGE_CLEANUP_ATTEMPTS,
        UcMetricConstants.RESULT,
        result,
        UcMetricConstants.RESOURCE_TYPE,
        resourceType);
  }

  private void setClaim(ManagedResourceType type, String location) {
    when(taskRepository.claim(LEASE_DURATION, INITIAL_DELAY))
        .thenReturn(
            Optional.of(
                new Claim(
                    type,
                    RESOURCE_ID,
                    location,
                    LEASE_TOKEN,
                    type == ManagedResourceType.REGISTERED_TABLE
                        ? location.substring(0, location.lastIndexOf('/'))
                        : null)));
  }

  /** Returns the same claim {@code count} times, then none. */
  private void setReadyTasks(int count) {
    Optional<Claim> claim = taskRepository.claim(LEASE_DURATION, INITIAL_DELAY);
    AtomicInteger claims = new AtomicInteger();
    when(taskRepository.claim(LEASE_DURATION, INITIAL_DELAY))
        .thenAnswer(invocation -> claims.getAndIncrement() < count ? claim : Optional.empty());
    clearInvocations(taskRepository);
  }

  private void verifyFailure(String error) {
    verify(taskRepository)
        .reportFailure(RESOURCE_ID, LEASE_TOKEN, new CleanupFailureReport(error, RETRY_BACKOFF));
    verify(taskRepository, never()).finish(eq(RESOURCE_ID), eq(LEASE_TOKEN));
    assertThat(attempts(UcMetricConstants.FAILURE, ManagedResourceType.TABLE)).isEqualTo(1.0);
    assertThat(attempts(UcMetricConstants.SUCCESS, ManagedResourceType.TABLE)).isZero();
  }
}
