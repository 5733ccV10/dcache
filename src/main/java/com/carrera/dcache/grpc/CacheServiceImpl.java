package com.carrera.dcache.grpc;

import java.util.Optional;

import org.springframework.beans.factory.annotation.Value;

import com.carrera.dcache.cluster.ConsistentHashRing;
import com.carrera.dcache.cluster.NodeClient;
import com.carrera.dcache.grpc.generated.CASRequest;
import com.carrera.dcache.grpc.generated.CASResponse;
import com.carrera.dcache.grpc.generated.CacheServiceGrpc;
import com.carrera.dcache.grpc.generated.DeleteRequest;
import com.carrera.dcache.grpc.generated.DeleteResponse;
import com.carrera.dcache.grpc.generated.GetBatchRequest;
import com.carrera.dcache.grpc.generated.GetBatchResponse;
import com.carrera.dcache.grpc.generated.GetRequest;
import com.carrera.dcache.grpc.generated.GetResponse;
import com.carrera.dcache.grpc.generated.InternalCASRequest;
import com.carrera.dcache.grpc.generated.InternalCacheServiceGrpc;
import com.carrera.dcache.grpc.generated.InternalDeleteRequest;
import com.carrera.dcache.grpc.generated.InternalGetRequest;
import com.carrera.dcache.grpc.generated.InternalPutRequest;
import com.carrera.dcache.grpc.generated.PutRequest;
import com.carrera.dcache.grpc.generated.PutResponse;
import com.carrera.dcache.store.CacheEntry;
import com.carrera.dcache.store.CacheStore;
import com.google.protobuf.ByteString;

import java.util.concurrent.TimeUnit;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;
import net.devh.boot.grpc.server.service.GrpcService;

@GrpcService
@RequiredArgsConstructor
public class CacheServiceImpl extends CacheServiceGrpc.CacheServiceImplBase {

    private static final int  MAX_KEY_BYTES   = 256;
    private static final int  MAX_VALUE_BYTES = 1024 * 1024;       // 1 MB
    private static final long MAX_TTL_SECONDS = 30L * 24 * 60 * 60; // 30 days

    private final CacheStore cacheStore;
    private final ConsistentHashRing hashRing;
    private final NodeClient nodeClient;

    @Value("${dcache.node.id}")
    private String nodeId;

    @Override
    public void get(GetRequest request, StreamObserver<GetResponse> responseObserver) {
        String key = request.getKey();

        if (!validateKey(key, responseObserver)) return;

        // routing: find which node owns this key
        String owner = hashRing.getNode(key);
        if (owner != null && !owner.equals(nodeId)) {
            InternalCacheServiceGrpc.InternalCacheServiceBlockingStub stub = nodeClient.getStub(owner);
            if (stub != null) {
                try {
                    var fwd = stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                            .get(InternalGetRequest.newBuilder().setKey(key).build());
                    responseObserver.onNext(GetResponse.newBuilder()
                            .setFound(fwd.getFound())
                            .setValue(fwd.getValue())
                            .setVersion(fwd.getVersion())
                            .build());
                    responseObserver.onCompleted();
                } catch (StatusRuntimeException e) {
                    responseObserver.onError(e);
                }
                return;
            }
            // stub null = gossip lag, fall through to local
        }

        Optional<CacheEntry> result = cacheStore.get(key);

        GetResponse response;
        if (result.isPresent()) {
            CacheEntry entry = result.get();
            response = GetResponse.newBuilder()
                    .setFound(true)
                    .setValue(ByteString.copyFrom(entry.value()))
                    .setVersion(entry.version())
                    .build();
        } else {
            response = GetResponse.newBuilder()
                    .setFound(false)
                    .build();
        }

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void put(PutRequest request, StreamObserver<PutResponse> responseObserver) {
        String key        = request.getKey();
        byte[] value      = request.getValue().toByteArray();
        long   ttlSeconds = request.getTtlSeconds();

        if (!validateKey(key, responseObserver))               return;
        if (!validateValue(value, responseObserver))           return;
        if (!validateTtl(ttlSeconds, responseObserver))        return;

        // routing: find which node owns this key
        String owner = hashRing.getNode(key);
        if (owner != null && !owner.equals(nodeId)) {
            InternalCacheServiceGrpc.InternalCacheServiceBlockingStub stub = nodeClient.getStub(owner);
            if (stub != null) {
                try {
                    var fwd = stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                            .put(InternalPutRequest.newBuilder()
                            .setKey(key)
                            .setValue(request.getValue())
                            .setTtlSeconds(ttlSeconds)
                            .build());
                    responseObserver.onNext(PutResponse.newBuilder()
                            .setVersion(fwd.getVersion())
                            .build());
                    responseObserver.onCompleted();
                } catch (StatusRuntimeException e) {
                    responseObserver.onError(e);
                }
                return;
            }
            // stub null = gossip lag, fall through to local
        }

        CacheEntry entry;
        try {
            entry = cacheStore.put(key, value, ttlSeconds * 1000);
        } catch (IllegalStateException e) {
            responseObserver.onError(Status.RESOURCE_EXHAUSTED
                    .withDescription("Server is under memory pressure, try again later")
                    .asRuntimeException());
            return;
        }

        responseObserver.onNext(PutResponse.newBuilder()
                .setVersion(entry.version())
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void delete(DeleteRequest request, StreamObserver<DeleteResponse> responseObserver) {
        String key = request.getKey();

        if (!validateKey(key, responseObserver)) return;

        // routing: find which node owns this key
        String owner = hashRing.getNode(key);
        if (owner != null && !owner.equals(nodeId)) {
            InternalCacheServiceGrpc.InternalCacheServiceBlockingStub stub = nodeClient.getStub(owner);
            if (stub != null) {
                try {
                    var fwd = stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                            .delete(InternalDeleteRequest.newBuilder().setKey(key).build());
                    responseObserver.onNext(DeleteResponse.newBuilder()
                            .setDeleted(fwd.getDeleted())
                            .build());
                    responseObserver.onCompleted();
                } catch (StatusRuntimeException e) {
                    responseObserver.onError(e);
                }
                return;
            }
            // stub null = gossip lag, fall through to local
        }

        boolean deleted = cacheStore.delete(key);

        responseObserver.onNext(DeleteResponse.newBuilder()
                .setDeleted(deleted)
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void getBatch(GetBatchRequest request, StreamObserver<GetBatchResponse> responseObserver) {
        GetBatchResponse.Builder responseBuilder = GetBatchResponse.newBuilder();

        for (String key : request.getKeysList()) {
            Optional<CacheEntry> result = cacheStore.get(key);
            GetResponse entryResponse;
            if (result.isPresent()) {
                CacheEntry entry = result.get();
                entryResponse = GetResponse.newBuilder()
                        .setFound(true)
                        .setValue(ByteString.copyFrom(entry.value()))
                        .setVersion(entry.version())
                        .build();
            } else {
                entryResponse = GetResponse.newBuilder()
                        .setFound(false)
                        .build();
            }
            responseBuilder.putResults(key, entryResponse);
        }

        responseObserver.onNext(responseBuilder.build());
        responseObserver.onCompleted();
    }

    @Override
    public void cAS(CASRequest request, StreamObserver<CASResponse> responseObserver) {
        String key             = request.getKey();
        long   expectedVersion = request.getExpectedVersion();
        byte[] newValue        = request.getNewValue().toByteArray();
        long   ttlSeconds      = request.getTtlSeconds();

        if (!validateKey(key, responseObserver))        return;
        if (!validateValue(newValue, responseObserver)) return;
        if (!validateTtl(ttlSeconds, responseObserver)) return;

        // routing: find which node owns this key
        String owner = hashRing.getNode(key);
        if (owner != null && !owner.equals(nodeId)) {
            InternalCacheServiceGrpc.InternalCacheServiceBlockingStub stub = nodeClient.getStub(owner);
            if (stub != null) {
                try {
                    var fwd = stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                            .cAS(InternalCASRequest.newBuilder()
                            .setKey(key)
                            .setExpectedVersion(expectedVersion)
                            .setNewValue(request.getNewValue())
                            .setTtlSeconds(ttlSeconds)
                            .build());
                    responseObserver.onNext(CASResponse.newBuilder()
                            .setSuccess(fwd.getSuccess())
                            .setActualVersion(fwd.getActualVersion())
                            .build());
                    responseObserver.onCompleted();
                } catch (StatusRuntimeException e) {
                    responseObserver.onError(e);
                }
                return;
            }
            // stub null = gossip lag, fall through to local
        }

        boolean success = cacheStore.compareAndSet(key, expectedVersion, newValue, ttlSeconds * 1000);

        // read back the actual version so the caller knows what's there on failure
        long actualVersion = cacheStore.get(key)
                .map(CacheEntry::version)
                .orElse(0L);

        responseObserver.onNext(CASResponse.newBuilder()
                .setSuccess(success)
                .setActualVersion(actualVersion)
                .build());
        responseObserver.onCompleted();
    }

    private boolean validateKey(String key, StreamObserver<?> observer) {
        if (key == null || key.isEmpty()) {
            observer.onError(Status.INVALID_ARGUMENT
                    .withDescription("key cannot be empty")
                    .asRuntimeException());
            return false;
        }
        if (key.getBytes().length > MAX_KEY_BYTES) {
            observer.onError(Status.INVALID_ARGUMENT
                    .withDescription("key exceeds 256 bytes")
                    .asRuntimeException());
            return false;
        }
        return true;
    }

    private boolean validateValue(byte[] value, StreamObserver<?> observer) {
        if (value.length > MAX_VALUE_BYTES) {
            observer.onError(Status.INVALID_ARGUMENT
                    .withDescription("value exceeds 1 MB")
                    .asRuntimeException());
            return false;
        }
        return true;
    }

    private boolean validateTtl(long ttlSeconds, StreamObserver<?> observer) {
        if (ttlSeconds < 0) {
            observer.onError(Status.INVALID_ARGUMENT
                    .withDescription("ttl cannot be negative")
                    .asRuntimeException());
            return false;
        }
        if (ttlSeconds > MAX_TTL_SECONDS) {
            observer.onError(Status.INVALID_ARGUMENT
                    .withDescription("ttl exceeds 30 days")
                    .asRuntimeException());
            return false;
        }
        return true;
    }
}
