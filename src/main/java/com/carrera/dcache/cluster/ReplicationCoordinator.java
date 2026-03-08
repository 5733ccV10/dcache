package com.carrera.dcache.cluster;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.carrera.dcache.grpc.generated.InternalCacheServiceGrpc;
import com.carrera.dcache.grpc.generated.InternalDeleteRequest;
import com.carrera.dcache.grpc.generated.InternalGetRequest;
import com.carrera.dcache.grpc.generated.InternalGetResponse;
import com.carrera.dcache.grpc.generated.InternalPutRequest;
import com.carrera.dcache.store.CacheEntry;
import com.carrera.dcache.store.CacheStore;
import com.google.protobuf.ByteString;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;

/**
 * Coordinates replicated reads and writes across the preference list.
 *
 * Write flow:
 *   1. Compute preference list from the ring (N nodes)
 *   2. Fire N parallel writes — local CacheStore if target is self, gRPC otherwise
 *   3. Return success when W acks arrive
 *   4. Fail fast when failures exceed N-W (can never reach W)
 *
 * Read flow:
 *   1. Same preference list
 *   2. Fire N parallel reads
 *   3. Return when R responses arrive, pick highest HLC version
 *   4. Fail fast when failures exceed N-R
 *
 * CAS flow:
 *   1. Preference list[0] is the coordinator — only it performs the compare
 *   2. If self is coordinator: local CAS, then blind PUT to W-1 others
 *   3. If self is not coordinator: forward entire CAS to coordinator (single hop)
 */
@Slf4j
@Component
public class ReplicationCoordinator {

    private final ConsistentHashRing hashRing;
    private final NodeClient nodeClient;
    private final CacheStore cacheStore;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    @Value("${dcache.node.id}")
    private String nodeId;

    @Value("${dcache.replication.n:3}")
    private int N;

    @Value("${dcache.replication.w:2}")
    private int W;

    @Value("${dcache.replication.r:2}")
    private int R;

    public ReplicationCoordinator(ConsistentHashRing hashRing, NodeClient nodeClient, CacheStore cacheStore) {
        this.hashRing = hashRing;
        this.nodeClient = nodeClient;
        this.cacheStore = cacheStore;
    }

    // ---- WRITE (PUT) -------------------------------------------------------

    /**
     * Replicated put: writes to N nodes, returns when W ack.
     *
     * A single canonical version is generated upfront by this coordinator so
     * every replica stores the exact same version for this write. Replicas apply
     * LWW (putIfNewer) so out-of-order replication packets cannot overwrite newer
     * data.
     *
     * @return the CacheEntry representing the write (with the canonical version)
     * @throws ReplicationException if W acks cannot be reached
     */
    public CacheEntry replicatedPut(String key, byte[] value, long ttlSeconds) {
        List<String> preferenceList = hashRing.getPreferenceList(key, N);
        int effectiveW = Math.min(W, preferenceList.size());

        if (preferenceList.isEmpty()) {
            throw new ReplicationException("No nodes available in the ring");
        }

        // Generate ONE canonical version before touching any node.
        // All replicas will store this exact version so LWW comparisons are meaningful.
        long canonicalVersion = cacheStore.generateVersion();

        CompletableFuture<CacheEntry> resultFuture = new CompletableFuture<>();
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failCount = new AtomicInteger(0);
        int maxFailures = preferenceList.size() - effectiveW;

        for (String targetNode : preferenceList) {
            CompletableFuture.runAsync(() -> {
                try {
                    CacheEntry entry;
                    if (targetNode.equals(nodeId)) {
                        // local write — use putWithVersion so we don't tick the clock again
                        entry = cacheStore.putWithVersion(key, value, canonicalVersion, ttlSeconds * 1000);
                    } else {
                        // remote write via internal gRPC — pass canonical version so replica uses putIfNewer
                        InternalCacheServiceGrpc.InternalCacheServiceBlockingStub stub = nodeClient.getStub(targetNode);
                        if (stub == null) {
                            throw new RuntimeException("No connection to " + targetNode);
                        }
                        var response = stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                                .put(InternalPutRequest.newBuilder()
                                        .setKey(key)
                                        .setValue(ByteString.copyFrom(value))
                                        .setTtlSeconds(ttlSeconds)
                                        .setVersion(canonicalVersion)
                                        .build());
                        entry = new CacheEntry(key, value, response.getVersion(), 0, 0, targetNode, false);
                    }

                    int acks = successCount.incrementAndGet();
                    if (acks == effectiveW) {
                        resultFuture.complete(entry);
                    }
                } catch (Exception e) {
                    log.warn("Replication PUT to {} failed for key {}: {}", targetNode, key, e.getMessage());
                    int failures = failCount.incrementAndGet();
                    if (failures > maxFailures) {
                        resultFuture.completeExceptionally(
                                new ReplicationException("Cannot reach W=" + effectiveW + " acks for PUT on key " + key));
                    }
                }
            }, executor);
        }

        try {
            return resultFuture.get(5, TimeUnit.SECONDS);
        } catch (ReplicationException e) {
            throw e;
        } catch (Exception e) {
            if (e.getCause() instanceof ReplicationException re) throw re;
            throw new ReplicationException("Replication PUT timed out for key " + key);
        }
    }

    // ---- READ (GET) --------------------------------------------------------

    /**
     * Replicated get: reads from N nodes, returns the highest-version response
     * once R responses arrive.
     */
    public Optional<CacheEntry> replicatedGet(String key) {
        List<String> preferenceList = hashRing.getPreferenceList(key, N);
        int effectiveR = Math.min(R, preferenceList.size());

        if (preferenceList.isEmpty()) {
            return Optional.empty();
        }

        // Collect responses from R nodes, pick highest version
        CompletableFuture<Optional<CacheEntry>> resultFuture = new CompletableFuture<>();
        AtomicInteger responseCount = new AtomicInteger(0);
        AtomicInteger failCount = new AtomicInteger(0);
        int maxFailures = preferenceList.size() - effectiveR;

        // Thread-safe list to collect successful responses
        List<CacheEntry> responses = java.util.Collections.synchronizedList(new ArrayList<>());

        for (String targetNode : preferenceList) {
            CompletableFuture.runAsync(() -> {
                try {
                    CacheEntry entry;
                    if (targetNode.equals(nodeId)) {
                        // local read
                        entry = cacheStore.get(key).orElse(null);
                    } else {
                        // remote read via internal gRPC
                        InternalCacheServiceGrpc.InternalCacheServiceBlockingStub stub = nodeClient.getStub(targetNode);
                        if (stub == null) {
                            throw new RuntimeException("No connection to " + targetNode);
                        }
                        InternalGetResponse response = stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                                .get(InternalGetRequest.newBuilder().setKey(key).build());
                        if (response.getFound()) {
                            entry = new CacheEntry(key, response.getValue().toByteArray(),
                                    response.getVersion(), 0, 0, targetNode, false);
                        } else {
                            entry = null;
                        }
                    }

                    if (entry != null) {
                        responses.add(entry);
                    }
                    int count = responseCount.incrementAndGet();
                    if (count == effectiveR) {
                        // Pick the response with the highest version
                        Optional<CacheEntry> best = responses.stream()
                                .max((a, b) -> Long.compare(a.version(), b.version()));
                        resultFuture.complete(best);
                    }
                } catch (Exception e) {
                    log.warn("Replication GET from {} failed for key {}: {}", targetNode, key, e.getMessage());
                    int failures = failCount.incrementAndGet();
                    if (failures > maxFailures) {
                        // Can't reach R responses — complete with whatever we have
                        Optional<CacheEntry> best = responses.stream()
                                .max((a, b) -> Long.compare(a.version(), b.version()));
                        resultFuture.complete(best.isPresent() ? best : Optional.empty());
                    }
                }
            }, executor);
        }

        try {
            return resultFuture.get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            // Timeout or interruption — return whatever we have
            log.warn("Replication GET timed out for key {}", key);
            return responses.stream()
                    .max((a, b) -> Long.compare(a.version(), b.version()));
        }
    }

    // ---- DELETE -------------------------------------------------------------

    /**
     * Replicated delete: sends delete to N nodes, returns when W ack.
     */
    public boolean replicatedDelete(String key) {
        List<String> preferenceList = hashRing.getPreferenceList(key, N);
        int effectiveW = Math.min(W, preferenceList.size());

        if (preferenceList.isEmpty()) {
            return false;
        }

        CompletableFuture<Boolean> resultFuture = new CompletableFuture<>();
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failCount = new AtomicInteger(0);
        int maxFailures = preferenceList.size() - effectiveW;

        for (String targetNode : preferenceList) {
            CompletableFuture.runAsync(() -> {
                try {
                    if (targetNode.equals(nodeId)) {
                        cacheStore.delete(key);
                    } else {
                        InternalCacheServiceGrpc.InternalCacheServiceBlockingStub stub = nodeClient.getStub(targetNode);
                        if (stub == null) {
                            throw new RuntimeException("No connection to " + targetNode);
                        }
                        stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                                .delete(InternalDeleteRequest.newBuilder().setKey(key).build());
                    }

                    int acks = successCount.incrementAndGet();
                    if (acks == effectiveW) {
                        resultFuture.complete(true);
                    }
                } catch (Exception e) {
                    log.warn("Replication DELETE to {} failed for key {}: {}", targetNode, key, e.getMessage());
                    int failures = failCount.incrementAndGet();
                    if (failures > maxFailures) {
                        resultFuture.complete(false);
                    }
                }
            }, executor);
        }

        try {
            return resultFuture.get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            log.warn("Replication DELETE timed out for key {}", key);
            return false;
        }
    }

    // ---- CAS ---------------------------------------------------------------

    /**
     * Replicated CAS: the first node in the preference list (coordinator) does
     * the atomic compare locally. If it passes, the new value is replicated as a
     * blind PUT to W-1 other nodes.
     *
     * If this node is not the coordinator, forward the entire CAS to the coordinator.
     *
     * @return CASResult with success/failure and the actual version
     */
    public CASResult replicatedCAS(String key, long expectedVersion, byte[] newValue, long ttlSeconds) {
        List<String> preferenceList = hashRing.getPreferenceList(key, N);

        if (preferenceList.isEmpty()) {
            return new CASResult(false, 0);
        }

        String coordinator = preferenceList.get(0);

        if (!coordinator.equals(nodeId)) {
            // Forward entire CAS to the coordinator node
            InternalCacheServiceGrpc.InternalCacheServiceBlockingStub stub = nodeClient.getStub(coordinator);
            if (stub == null) {
                // Can't reach coordinator — fail
                return new CASResult(false, 0);
            }
            try {
                var response = stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                        .cAS(com.carrera.dcache.grpc.generated.InternalCASRequest.newBuilder()
                                .setKey(key)
                                .setExpectedVersion(expectedVersion)
                                .setNewValue(ByteString.copyFrom(newValue))
                                .setTtlSeconds(ttlSeconds)
                                .build());
                return new CASResult(response.getSuccess(), response.getActualVersion());
            } catch (Exception e) {
                log.warn("CAS forward to coordinator {} failed for key {}: {}", coordinator, key, e.getMessage());
                return new CASResult(false, 0);
            }
        }

        // We ARE the coordinator — do local CAS
        boolean success = cacheStore.compareAndSet(key, expectedVersion, newValue, ttlSeconds * 1000);
        long actualVersion = cacheStore.get(key)
                .map(CacheEntry::version)
                .orElse(0L);

        if (!success) {
            return new CASResult(false, actualVersion);
        }

        // CAS passed locally — replicate as blind PUT to W-1 other nodes
        int effectiveW = Math.min(W, preferenceList.size());
        int needFromOthers = effectiveW - 1; // we already count as 1 ack

        if (needFromOthers > 0 && preferenceList.size() > 1) {
            AtomicInteger acks = new AtomicInteger(0);
            AtomicInteger fails = new AtomicInteger(0);
            List<String> replicas = preferenceList.subList(1, preferenceList.size());
            int maxFails = replicas.size() - needFromOthers;

            CompletableFuture<Void> replicationDone = new CompletableFuture<>();

            for (String replica : replicas) {
                CompletableFuture.runAsync(() -> {
                    try {
                        InternalCacheServiceGrpc.InternalCacheServiceBlockingStub stub = nodeClient.getStub(replica);
                        if (stub == null) {
                            throw new RuntimeException("No connection to " + replica);
                        }
                        stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                                .put(InternalPutRequest.newBuilder()
                                        .setKey(key)
                                        .setValue(ByteString.copyFrom(newValue))
                                        .setTtlSeconds(ttlSeconds)
                                        .setVersion(actualVersion) // canonical version from the local CAS for LWW
                                        .build());

                        if (acks.incrementAndGet() >= needFromOthers) {
                            replicationDone.complete(null);
                        }
                    } catch (Exception e) {
                        log.warn("CAS replication PUT to {} failed for key {}: {}", replica, key, e.getMessage());
                        if (fails.incrementAndGet() > maxFails) {
                            replicationDone.completeExceptionally(
                                    new ReplicationException("CAS replication failed for key " + key));
                        }
                    }
                }, executor);
            }

            try {
                replicationDone.get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("CAS replication did not reach W for key {}: {}", key, e.getMessage());
                // CAS itself succeeded locally — we return success but log the replication gap
            }
        }

        return new CASResult(true, actualVersion);
    }

    @PreDestroy
    public void shutdown() {
        executor.shutdown();
    }

    // ---- Inner types -------------------------------------------------------

    public record CASResult(boolean success, long actualVersion) {}

    public static class ReplicationException extends RuntimeException {
        public ReplicationException(String message) {
            super(message);
        }
    }
}
