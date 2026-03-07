package com.carrera.dcache.store;

import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class CacheStoreTest {
    private CacheStore cacheStore;

    @BeforeEach
    void setUp() {
        cacheStore = new CacheStore(new HybridDigitalClock());
        cacheStore.init();
    }

    @Test
    void putThenGetReturnsValue() {
        cacheStore.put("key1", "Alice".getBytes(), 6000);
        Optional<CacheEntry> result = cacheStore.get("key1");
        
        assertThat(result).isPresent();
        assertThat(result.get().value()).containsExactly("Alice".getBytes());
    }

    @Test
    void getOnExpiredKeyReturnsMiss() throws InterruptedException {
        cacheStore.put("key1", "Bob".getBytes(), 1);
        Thread.sleep(2);
        Optional<CacheEntry> result = cacheStore.get("key1");

        assertThat(result).isNotPresent();
    }

    @Test
    void deleteCreatesTombstone() {
        cacheStore.put("key1", "Alice".getBytes(), 6000);

        boolean deleted = cacheStore.delete("key1");

        // delete reported success
        assertThat(deleted).isTrue();
        // get returns empty — tombstone is hidden from callers
        assertThat(cacheStore.get("key1")).isNotPresent();
        // but the raw entry is still in the map with isDeleted=true
        CacheEntry raw = cacheStore.getRaw("key1");
        assertThat(raw).isNotNull();
        assertThat(raw.isDeleted()).isTrue();
    }

    @Test
    void casSucceedsWhenVersionMatches() {
        // put a key and capture the version that was assigned
        CacheEntry original = cacheStore.put("key1", "Alice".getBytes(), 6000);
        long version = original.version();

        // CAS with the correct version — should succeed
        boolean result = cacheStore.compareAndSet("key1", version, "Bob".getBytes(), 6000);

        assertThat(result).isTrue();
        // the value should now be "Bob"
        assertThat(cacheStore.get("key1")).isPresent();
        assertThat(cacheStore.get("key1").get().value()).containsExactly("Bob".getBytes());
    }

    @Test
    void casFailsWhenVersionMismatch() {
        cacheStore.put("key1", "Alice".getBytes(), 6000);

        // pass a wrong version
        boolean result = cacheStore.compareAndSet("key1", 999L, "Bob".getBytes(), 6000);

        assertThat(result).isFalse();
        // value must be unchanged
        assertThat(cacheStore.get("key1").get().value()).containsExactly("Alice".getBytes());
    }

    @Test
    void casOnNonExistentKeyFails() {
        // key never put — CAS must fail
        boolean result = cacheStore.compareAndSet("ghost", 1L, "value".getBytes(), 6000);

        assertThat(result).isFalse();
    }

    @Test
    void concurrentPutsOnDifferentKeysDoNotInterfere() throws InterruptedException {
        // Spin up 10 threads, each writing 100 unique keys.
        // After all threads finish, every key must be readable with no corruption.
        int threadCount = 10;
        int keysPerThread = 100;

        // CountDownLatch is a barrier — all threads wait at the gate until we
        // call latch.countDown(), then they all start simultaneously.
        // This maximises the chance of exposing concurrency bugs.
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    startGate.await(); // wait for all threads to be ready
                    for (int k = 0; k < keysPerThread; k++) {
                        String key = "thread-" + threadId + "-key-" + k;
                        cacheStore.put(key, key.getBytes(), 60000);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneLatch.countDown(); // signal this thread is done
                }
            });
        }

        startGate.countDown();  // release all threads at once
        doneLatch.await();      // wait for all threads to finish
        executor.shutdown();

        // every key must be present and correct
        for (int t = 0; t < threadCount; t++) {
            for (int k = 0; k < keysPerThread; k++) {
                String key = "thread-" + t + "-key-" + k;
                Optional<CacheEntry> result = cacheStore.get(key);
                assertThat(result)
                    .as("key %s should be present", key)
                    .isPresent();
                assertThat(result.get().value())
                    .as("value for key %s should match", key)
                    .containsExactly(key.getBytes());
            }
        }
    }
}
