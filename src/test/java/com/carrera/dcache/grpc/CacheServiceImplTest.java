package com.carrera.dcache.grpc;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.carrera.dcache.cluster.ConsistentHashRing;
import com.carrera.dcache.cluster.NodeClient;
import com.carrera.dcache.cluster.ReplicationCoordinator;
import com.carrera.dcache.grpc.generated.DeleteRequest;
import com.carrera.dcache.grpc.generated.DeleteResponse;
import com.carrera.dcache.grpc.generated.GetRequest;
import com.carrera.dcache.grpc.generated.GetResponse;
import com.carrera.dcache.grpc.generated.PutRequest;
import com.carrera.dcache.grpc.generated.PutResponse;
import com.carrera.dcache.store.CacheStore;
import com.carrera.dcache.store.HybridDigitalClock;
import com.google.protobuf.ByteString;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

class CacheServiceImplTest {

    private CacheServiceImpl service;

    @BeforeEach
    void setUp() {
        CacheStore store = new CacheStore(new HybridDigitalClock());
        store.init();
        ConsistentHashRing ring = new ConsistentHashRing();
        NodeClient nodeClient = new NodeClient();
        ReplicationCoordinator coordinator = new ReplicationCoordinator(ring, nodeClient, store);
        service = new CacheServiceImpl(store, coordinator);
    }

    // ---- Empty key --------------------------------------------------------

    @Test
    void emptyKeyOnGetReturnsInvalidArgument() {
        CapturingObserver<GetResponse> observer = new CapturingObserver<>();
        service.get(GetRequest.newBuilder().setKey("").build(), observer);

        assertInvalidArgument(observer);
    }

    @Test
    void emptyKeyOnPutReturnsInvalidArgument() {
        CapturingObserver<PutResponse> observer = new CapturingObserver<>();
        service.put(PutRequest.newBuilder()
                .setKey("")
                .setValue(ByteString.copyFromUtf8("Alice"))
                .setTtlSeconds(60)
                .build(), observer);

        assertInvalidArgument(observer);
    }

    @Test
    void emptyKeyOnDeleteReturnsInvalidArgument() {
        CapturingObserver<DeleteResponse> observer = new CapturingObserver<>();
        service.delete(DeleteRequest.newBuilder().setKey("").build(), observer);

        assertInvalidArgument(observer);
    }

    // ---- Key too long -----------------------------------------------------

    @Test
    void keyOver256BytesReturnsInvalidArgument() {
        String longKey = "x".repeat(257);
        CapturingObserver<GetResponse> observer = new CapturingObserver<>();
        service.get(GetRequest.newBuilder().setKey(longKey).build(), observer);

        assertInvalidArgument(observer);
    }

    // ---- Value too large --------------------------------------------------

    @Test
    void valueOver1MbReturnsInvalidArgument() {
        byte[] bigValue = new byte[1024 * 1024 + 1]; // 1MB + 1 byte
        CapturingObserver<PutResponse> observer = new CapturingObserver<>();
        service.put(PutRequest.newBuilder()
                .setKey("key1")
                .setValue(ByteString.copyFrom(bigValue))
                .setTtlSeconds(60)
                .build(), observer);

        assertInvalidArgument(observer);
    }

    // ---- TTL out of range -------------------------------------------------

    @Test
    void negativeTtlReturnsInvalidArgument() {
        CapturingObserver<PutResponse> observer = new CapturingObserver<>();
        service.put(PutRequest.newBuilder()
                .setKey("key1")
                .setValue(ByteString.copyFromUtf8("Alice"))
                .setTtlSeconds(-1)
                .build(), observer);

        assertInvalidArgument(observer);
    }

    @Test
    void ttlOver30DaysReturnsInvalidArgument() {
        long over30Days = 30L * 24 * 60 * 60 + 1;
        CapturingObserver<PutResponse> observer = new CapturingObserver<>();
        service.put(PutRequest.newBuilder()
                .setKey("key1")
                .setValue(ByteString.copyFromUtf8("Alice"))
                .setTtlSeconds(over30Days)
                .build(), observer);

        assertInvalidArgument(observer);
    }

    // ---- Helper -----------------------------------------------------------

    private void assertInvalidArgument(CapturingObserver<?> observer) {
        assertThat(observer.error).isNotNull();
        assertThat(observer.error).isInstanceOf(StatusRuntimeException.class);
        assertThat(((StatusRuntimeException) observer.error).getStatus().getCode())
                .isEqualTo(Status.INVALID_ARGUMENT.getCode());
    }

    /**
     * A simple StreamObserver that captures whatever the service sends to it.
     * No gRPC server needed — we call the service method directly and inspect
     * what ended up in this observer.
     */
    private static class CapturingObserver<T> implements StreamObserver<T> {
        final List<T> responses = new ArrayList<>();
        Throwable error;
        boolean completed;

        @Override public void onNext(T value)     { responses.add(value); }
        @Override public void onError(Throwable t) { error = t; }
        @Override public void onCompleted()        { completed = true; }
    }
}
