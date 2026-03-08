package com.carrera.dcache.grpc;

import java.io.IOException;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.carrera.dcache.store.CacheStore;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Starts a second gRPC server dedicated to internal node-to-node traffic.
 *
 * WHY a separate server?
 *   - Separation of concerns: client-facing API (port 9090) vs cluster-internal API (port 7071)
 *   - In the future we can apply different auth, rate-limiting, or TLS policies per port
 *   - Keeps internal traffic invisible to external clients
 *
 * The Spring Boot gRPC starter manages the external server (port 9090).
 * We start this one manually using the raw gRPC ServerBuilder API.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class InternalGrpcServer {

    private final CacheStore cacheStore;

    @Value("${dcache.node.internal-grpc-port:7071}")
    private int internalGrpcPort;

    private Server server;

    @PostConstruct
    public void start() throws IOException {
        server = ServerBuilder.forPort(internalGrpcPort)
                .addService(new InternalCacheServiceImpl(cacheStore))
                .build()
                .start();

        log.info("Internal gRPC server started on port {}", internalGrpcPort);
    }

    @PreDestroy
    public void stop() {
        if (server != null) {
            log.info("Shutting down internal gRPC server");
            server.shutdown();
        }
    }
}
