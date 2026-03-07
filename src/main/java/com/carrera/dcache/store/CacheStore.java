package com.carrera.dcache.store;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;

@Component
@RequiredArgsConstructor
public class CacheStore {

    private final HybridDigitalClock clock;
    private final ConcurrentHashMap<String, CacheEntry> store = new ConcurrentHashMap<>();

    public Optional<CacheEntry> get(String key) {
        CacheEntry entry = store.get(key);
        if (entry == null || entry.isDeleted()) {
            return Optional.empty();
        }
        if (entry.expiresAt() > 0 && System.currentTimeMillis() > entry.expiresAt()) {
            store.remove(key);
            return Optional.empty();
        }
        return Optional.of(entry);
    }

    public CacheEntry put(String key, byte[] value, long ttl) {
        long version = clock.tick();
        long now = System.currentTimeMillis();
        long expiresAt = ttl > 0 ? now + ttl : 0;

        CacheEntry newEntry = new CacheEntry(
                key, value, version, now, expiresAt, "node1", false
        );

        store.put(key, newEntry);
        return newEntry;
    }

    public boolean delete(String key) {
        CacheEntry entry = store.get(key);
        long now = System.currentTimeMillis();

        if (entry == null) {
            return false;
        }

        long newExpiry = now + 72 * 60 * 60 * 1000L;
        long newVersion = clock.tick();
        CacheEntry deletedEntry = new CacheEntry(
                key, new byte[0], newVersion, now, newExpiry, entry.nodeId(), true
        );
        store.put(key, deletedEntry);

        return true;
    }

    public boolean compareAndSet(String key, long expectedVersion, byte[] newValue, long ttl) {
        boolean[] succeeded = {false};

        store.compute(key, (k, existing) -> {
            if (existing == null || existing.isDeleted() || existing.version() != expectedVersion) {
                return existing;
            }

            succeeded[0] = true;
            long newVersion = clock.tick();
            long now = System.currentTimeMillis();
            long expiresAt = ttl > 0 ? now + ttl : 0;
            return new CacheEntry(key, newValue, newVersion, now, expiresAt, existing.nodeId(), false);
        });

        return succeeded[0];
    }

    // package-private — for testing only. Returns raw entry including tombstones.
    CacheEntry getRaw(String key) {
        return store.get(key);
    }
}
