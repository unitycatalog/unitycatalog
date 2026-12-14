package io.unitycatalog.hadoop.internal.fs;

import static io.unitycatalog.hadoop.internal.fs.CredScopedFileSystemCacheTest.init;
import static io.unitycatalog.hadoop.internal.fs.CredScopedFileSystemCacheTest.trackedConf;
import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.hadoop.internal.fs.CredScopedFileSystemCacheTest.CloseTrackingFileSystem;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Verifies where and how often {@link CredScopedFileSystem} closes an unused delegate. */
class CredScopedFileSystemCloseTest {

  private static final URI ROOT = URI.create("file:///tmp");
  private static final Duration TIMEOUT = Duration.ofSeconds(20);
  private static final int RACE_ITERATIONS = 200;

  @AfterEach
  void clearCache() {
    CredScopedFileSystem.clearCacheForTesting();
    CloseTrackingFileSystem.CREATED.clear();
  }

  @Test
  void closingTheLastWrapperOfAnEvictedDelegateClosesItOutsideTheMonitor() throws Exception {
    CredScopedFileSystem wrapper = init(ROOT, hookedConf("tid-release"));
    HookedFileSystem delegate = recordMonitorOnClose(wrapper);

    CredScopedFileSystem.clearCacheForTesting();
    wrapper.close();

    assertClosedOnceOutsideTheMonitor(delegate);
  }

  @Test
  void evictingAnUnusedDelegateClosesItOutsideTheMonitor() throws Exception {
    CredScopedFileSystem wrapper = init(ROOT, hookedConf("tid-evict"));
    HookedFileSystem delegate = recordMonitorOnClose(wrapper);

    wrapper.close();
    CredScopedFileSystem.clearCacheForTesting();

    assertClosedOnceOutsideTheMonitor(delegate);
  }

  @Test
  void concurrentReleaseAndEvictionCloseTheDelegateOnceOutsideTheMonitor() throws Exception {
    CyclicBarrier start = new CyclicBarrier(2);
    ExecutorService evictor = Executors.newSingleThreadExecutor();
    try {
      for (int i = 0; i < RACE_ITERATIONS; i++) {
        CredScopedFileSystem wrapper = init(ROOT, hookedConf("tid-race"));
        HookedFileSystem delegate = recordMonitorOnClose(wrapper);
        Future<?> eviction =
            evictor.submit(
                () -> {
                  start.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                  CredScopedFileSystem.clearCacheForTesting();
                  return null;
                });

        start.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        wrapper.close();
        eviction.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

        assertClosedOnceOutsideTheMonitor(delegate);
      }
    } finally {
      evictor.shutdownNow();
    }
  }

  @Test
  void slowCloseOfOneCollectedWrapperDoesNotStallTheCleanupOfAnother() throws Exception {
    AtomicReference<CredScopedFileSystem> slowWrapper =
        new AtomicReference<>(init(ROOT, hookedConf("tid-slow")));
    AtomicReference<CredScopedFileSystem> otherWrapper =
        new AtomicReference<>(init(ROOT, hookedConf("tid-other")));
    HookedFileSystem slow = (HookedFileSystem) slowWrapper.get().getRawFileSystem();
    HookedFileSystem other = (HookedFileSystem) otherWrapper.get().getRawFileSystem();
    CountDownLatch slowCloseStarted = new CountDownLatch(1);
    CountDownLatch finishSlowClose = new CountDownLatch(1);
    slow.onClose =
        () -> {
          slowCloseStarted.countDown();
          awaitLatch(finishSlowClose);
        };
    CredScopedFileSystem.clearCacheForTesting();
    try {
      slowWrapper.set(null);
      collectGarbageUntil(() -> slowCloseStarted.getCount() == 0);
      assertThat(slowCloseStarted.getCount()).as("slow close not yet started").isZero();

      otherWrapper.set(null);
      collectGarbageUntil(() -> other.closed);

      assertThat(other.closed).as("other delegate closed during the slow close").isTrue();
      assertThat(slow.closed).as("slow close finished early").isFalse();
    } finally {
      finishSlowClose.countDown();
    }
    collectGarbageUntil(() -> slow.closed);
    assertThat(slow.closeCount.get()).isEqualTo(1);
    assertThat(other.closeCount.get()).isEqualTo(1);
  }

  private static Configuration hookedConf(String tableId) {
    Configuration conf = trackedConf(tableId);
    conf.set("fs.file.impl", HookedFileSystem.class.getName());
    return conf;
  }

  /** Records whether the only cached entry's monitor is held while its delegate closes. */
  private static HookedFileSystem recordMonitorOnClose(CredScopedFileSystem wrapper) {
    assertThat(CredScopedFileSystem.CACHE.values()).hasSize(1);
    Object shared = CredScopedFileSystem.CACHE.values().get(0);
    HookedFileSystem delegate = (HookedFileSystem) wrapper.getRawFileSystem();
    delegate.onClose = () -> delegate.closedUnderMonitor = Thread.holdsLock(shared);
    return delegate;
  }

  private static void assertClosedOnceOutsideTheMonitor(HookedFileSystem delegate) {
    assertThat(delegate.closeCount.get()).isEqualTo(1);
    assertThat(delegate.closedUnderMonitor).as("monitor held during the close").isFalse();
  }

  private static void collectGarbageUntil(BooleanSupplier condition) throws Exception {
    long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      System.gc();
      Thread.sleep(50);
    }
  }

  private static void awaitLatch(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** A delegate that runs a test's hook at the start of its close. */
  public static class HookedFileSystem extends CloseTrackingFileSystem {
    volatile Runnable onClose = () -> {};
    volatile boolean closedUnderMonitor;

    @Override
    public void close() throws IOException {
      onClose.run();
      super.close();
    }
  }
}
