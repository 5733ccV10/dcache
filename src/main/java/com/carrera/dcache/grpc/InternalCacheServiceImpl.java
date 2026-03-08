package com.carrera.dcache.grpc;

import java.util.Optional;

import com.carrera.dcache.grpc.generated.InternalCASRequest;
import com.carrera.dcache.grpc.generated.InternalCASResponse;
import com.carrera.dcache.grpc.generated.InternalCacheServiceGrpc;
import com.carrera.dcache.grpc.generated.InternalDeleteRequest;
import com.carrera.dcache.grpc.generated.InternalDeleteResponse;
import com.carrera.dcache.grpc.generated.InternalGetRequest;
import com.carrera.dcache.grpc.generated.InternalGetResponse;
import com.carrera.dcache.grpc.generated.InternalPutRequest;
import com.carrera.dcache.grpc.generated.InternalPutResponse;
import com.carrera.dcache.store.CacheEntry;
import com.carrera.dcache.store.CacheStore;
import com.google.protobuf.ByteString;

import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Handles node-to-node (internal) gRPC calls.
 *
 * Unlike CacheServiceImpl, there is NO ring lookup here.
 * The caller has already decided this node owns the key.
 * This handler simply reads/writes the local CacheStore.
 *
 * Runs on port dcache.node.internal-grpc-port (default 7071).
 * Never exposed to external clients.
 */
@Slf4j
@RequiredArgsConstructor
public class InternalCacheServiceImpl extends InternalCacheServiceGrpc.InternalCacheServiceImplBase {

    private final CacheStore cacheStore;

    @Override
    public void put(InternalPutRequest request, StreamObserver<InternalPutResponse> responseObserver) {
        try {
            CacheEntry entry;
            long incomingVersion = request.getVersion();
            if (incomingVersion > 0) {
                // Coordinator sent a canonical version — apply LWW: only overwrite if newer.
                // This prevents out-of-order replication packets from clobbering newer data.
                entry = cacheStore.putIfNewer(
                        request.getKey(),
                        request.getValue().toByteArray(),
                        incomingVersion,
                        request.getTtlSeconds() * 1000
                );
            } else {
                // version == 0: old routing path (Phase 7 direct forward, no replication).
                // Generate a new version locally — safe because this is a non-replicated write.
                entry = cacheStore.put(
                        request.getKey(),
                        request.getValue().toByteArray(),
                        request.getTtlSeconds() * 1000
                );
            }
            responseObserver.onNext(InternalPutResponse.newBuilder()
                    .setVersion(entry.version())
                    .build());
            responseObserver.onCompleted();
        } catch (IllegalStateException e) {
            // memory pressure — propagate error back to coordinator
            responseObserver.onError(io.grpc.Status.RESOURCE_EXHAUSTED
                    .withDescription(e.getMessage())
                    .asRuntimeException());
        }
    }

    @Override
    public void get(InternalGetRequest request, StreamObserver<InternalGetResponse> responseObserver) {
        Optional<CacheEntry> result = cacheStore.get(request.getKey());

        InternalGetResponse response;
        if (result.isPresent()) {
            CacheEntry entry = result.get();
            response = InternalGetResponse.newBuilder()
                    .setFound(true)
                    .setValue(ByteString.copyFrom(entry.value()))
                    .setVersion(entry.version())
                    .build();
        } else {
            response = InternalGetResponse.newBuilder()
                    .setFound(false)
                    .build();
        }

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void delete(InternalDeleteRequest request, StreamObserver<InternalDeleteResponse> responseObserver) {
        cacheStore.delete(request.getKey());
        responseObserver.onNext(InternalDeleteResponse.newBuilder()
                .setDeleted(true)
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void cAS(InternalCASRequest request, StreamObserver<InternalCASResponse> responseObserver) {
        boolean success = cacheStore.compareAndSet(
                request.getKey(),
                request.getExpectedVersion(),
                request.getNewValue().toByteArray(),
                request.getTtlSeconds() * 1000
        );
        long actualVersion = cacheStore.get(request.getKey())
                .map(CacheEntry::version)
                .orElse(0L);
        responseObserver.onNext(InternalCASResponse.newBuilder()
                .setSuccess(success)
                .setActualVersion(actualVersion)
                .build());
        responseObserver.onCompleted();
    }
}
