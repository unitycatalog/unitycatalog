package io.unitycatalog.client.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class BoundedKeyedCacheEvictionTest {

  @Test
  void evictionListenerRunsAfterTheLoadedKeysLockIsReleased() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    AtomicReference<BoundedKeyedCache<String, String>> cacheRef = new AtomicReference<>();
    AtomicReference<Object> loadedDuringEviction = new AtomicReference<>();
    // The policy rejects every value, so each getOrLoad() takes the key lock. The listener reacts
    // only to A, because the second load of B evicts B's first value.
    BoundedKeyedCache<String, String> cache =
        new BoundedKeyedCache<>(
            1,
            evicted -> {
              if (evicted.equals("value-a")) {
                loadedDuringEviction.set(loadOnAnotherThread(executor, cacheRef.get()));
              }
            },
            value -> false);
    cacheRef.set(cache);
    try {
      cache.put("a", "value-a");

      assertThat(cache.getOrLoad("b", () -> "value-b1")).isEqualTo("value-b1");

      assertThat(loadedDuringEviction.get()).isEqualTo("value-b2");
    } finally {
      executor.shutdownNow();
    }
  }

  /** Returns the value loaded for B, or the exception when B's key lock stays held. */
  private static Object loadOnAnotherThread(
      ExecutorService executor, BoundedKeyedCache<String, String> cache) {
    try {
      return executor.submit(() -> cache.getOrLoad("b", () -> "value-b2")).get(5, TimeUnit.SECONDS);
    } catch (Exception e) {
      return e;
    }
  }
}
