package com.carrera.dcache.store;

import java.util.Optional;
import java.util.Set;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;

@Component
@RequiredArgsConstructor
public class CacheStore {

    private final HybridDigitalClock clock;
    private Cache<String, CacheEntry> store;

    @PostConstruct
    public void init() {
        store = Caffeine.newBuilder()
                .maximumSize(maxEntries)
                .build();
    }

    @Value("${dcache.store.max-entries:100000}")
    private long maxEntries = 100_000;

    @Value("${dcache.node.id:node-1}")
    private String nodeId;

    private volatile boolean rejectWrites = false;

    public void setRejectWrites(boolean rejectWrites) {
        this.rejectWrites = rejectWrites;
    }

    public Optional<CacheEntry> get(String key) {
        CacheEntry entry = store.getIfPresent(key);
        if (entry == null || entry.isDeleted()) {
            return Optional.empty();
        }
        if (entry.expiresAt() > 0 && System.currentTimeMillis() > entry.expiresAt()) {
            store.invalidate(key);
            return Optional.empty();
        }
        return Optional.of(entry);
    }

    /**
     * Generate a new version without writing anything.
     * Used by ReplicationCoordinator to create a single canonical version
     * before fanning out a write to all replicas.
     */
    public long generateVersion() {
        return clock.tick();
    }

    public CacheEntry put(String key, byte[] value, long ttl) {
        if (rejectWrites) {
            throw new IllegalStateException("Write rejected: memory pressure");
        }
        long version = clock.tick();
        long now = System.currentTimeMillis();
        long expiresAt = ttl > 0 ? now + ttl : 0;

        CacheEntry newEntry = new CacheEntry(
                key, value, version, now, expiresAt, nodeId, false
        );

        store.put(key, newEntry);
        return newEntry;
    }

    /**
     * Write with an explicit pre-generated version (no new clock tick).
     * Used by the coordinator for its own local write when a canonical version
     * was already generated via generateVersion().
     */
    public CacheEntry putWithVersion(String key, byte[] value, long version, long ttl) {
        if (rejectWrites) {
            throw new IllegalStateException("Write rejected: memory pressure");
        }
        long now = System.currentTimeMillis();
        long expiresAt = ttl > 0 ? now + ttl : 0;

        CacheEntry newEntry = new CacheEntry(
                key, value, version, now, expiresAt, nodeId, false
        );

        store.put(key, newEntry);
        return newEntry;
    }

    /**
     * LWW merge: write only if the incoming version is strictly newer than
     * what is currently stored.  Uses compute() for atomicity.
     * Used by replicas when receiving a replicated PUT.
     */
    public CacheEntry putIfNewer(String key, byte[] value, long version, long ttl) {
        if (rejectWrites) {
            throw new IllegalStateException("Write rejected: memory pressure");
        }
        long now = System.currentTimeMillis();
        long expiresAt = ttl > 0 ? now + ttl : 0;

        CacheEntry incoming = new CacheEntry(
                key, value, version, now, expiresAt, nodeId, false
        );

        store.asMap().compute(key, (k, existing) -> {
            if (existing == null || version > existing.version()) {
                return incoming;
            }
            return existing; // existing is newer or equal — keep it
        });

        // Return the authoritative incoming entry so callers can read back the version
        return incoming;
    }

    public boolean delete(String key) {
        CacheEntry entry = store.getIfPresent(key);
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

        store.asMap().compute(key, (k, existing) -> {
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
        return store.getIfPresent(key);
    }

    // For TTLExpiryTask to call — removes expired entries from the map
    public Set<String> keySet() {
        return store.asMap().keySet();
    }

    public void removeIfExpired(String key) {
        CacheEntry entry = store.getIfPresent(key);
        if (entry != null && entry.expiresAt() > 0 && System.currentTimeMillis() > entry.expiresAt()) {
            store.invalidate(key);
        }
    }

    public void evictEntries(int count) {
        store.policy().eviction().ifPresent(e ->
            e.coldest(count).keySet().forEach(store::invalidate)
        );
    }
}
