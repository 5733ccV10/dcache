package com.carrera.dcache.grpc;

import java.util.Optional;

import com.carrera.dcache.cluster.ReplicationCoordinator;
import com.carrera.dcache.cluster.ReplicationCoordinator.CASResult;
import com.carrera.dcache.grpc.generated.CASRequest;
import com.carrera.dcache.grpc.generated.CASResponse;
import com.carrera.dcache.grpc.generated.CacheServiceGrpc;
import com.carrera.dcache.grpc.generated.DeleteRequest;
import com.carrera.dcache.grpc.generated.DeleteResponse;
import com.carrera.dcache.grpc.generated.GetBatchRequest;
import com.carrera.dcache.grpc.generated.GetBatchResponse;
import com.carrera.dcache.grpc.generated.GetRequest;
import com.carrera.dcache.grpc.generated.GetResponse;
import com.carrera.dcache.grpc.generated.PutRequest;
import com.carrera.dcache.grpc.generated.PutResponse;
import com.carrera.dcache.store.CacheEntry;
import com.carrera.dcache.store.CacheStore;
import com.google.protobuf.ByteString;

import io.grpc.Status;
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
    private final ReplicationCoordinator replicationCoordinator;

    @Override
    public void get(GetRequest request, StreamObserver<GetResponse> responseObserver) {
        String key = request.getKey();

        if (!validateKey(key, responseObserver)) return;

        try {
            Optional<CacheEntry> result = replicationCoordinator.replicatedGet(key);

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
        } catch (Exception e) {
            responseObserver.onError(Status.UNAVAILABLE
                    .withDescription("Replication read failed: " + e.getMessage())
                    .asRuntimeException());
        }
    }

    @Override
    public void put(PutRequest request, StreamObserver<PutResponse> responseObserver) {
        String key        = request.getKey();
        byte[] value      = request.getValue().toByteArray();
        long   ttlSeconds = request.getTtlSeconds();

        if (!validateKey(key, responseObserver))               return;
        if (!validateValue(value, responseObserver))           return;
        if (!validateTtl(ttlSeconds, responseObserver))        return;

        try {
            CacheEntry entry = replicationCoordinator.replicatedPut(key, value, ttlSeconds);

            responseObserver.onNext(PutResponse.newBuilder()
                    .setVersion(entry.version())
                    .build());
            responseObserver.onCompleted();
        } catch (ReplicationCoordinator.ReplicationException e) {
            responseObserver.onError(Status.UNAVAILABLE
                    .withDescription("Replication write failed: " + e.getMessage())
                    .asRuntimeException());
        } catch (IllegalStateException e) {
            responseObserver.onError(Status.RESOURCE_EXHAUSTED
                    .withDescription("Server is under memory pressure, try again later")
                    .asRuntimeException());
        }
    }

    @Override
    public void delete(DeleteRequest request, StreamObserver<DeleteResponse> responseObserver) {
        String key = request.getKey();

        if (!validateKey(key, responseObserver)) return;

        try {
            boolean deleted = replicationCoordinator.replicatedDelete(key);

            responseObserver.onNext(DeleteResponse.newBuilder()
                    .setDeleted(deleted)
                    .build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(Status.UNAVAILABLE
                    .withDescription("Replication delete failed: " + e.getMessage())
                    .asRuntimeException());
        }
    }

    @Override
    public void getBatch(GetBatchRequest request, StreamObserver<GetBatchResponse> responseObserver) {
        // getBatch uses local-only reads for now (GAP-002: routing deferred)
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

        try {
            CASResult result = replicationCoordinator.replicatedCAS(key, expectedVersion, newValue, ttlSeconds);

            responseObserver.onNext(CASResponse.newBuilder()
                    .setSuccess(result.success())
                    .setActualVersion(result.actualVersion())
                    .build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(Status.UNAVAILABLE
                    .withDescription("Replication CAS failed: " + e.getMessage())
                    .asRuntimeException());
        }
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
