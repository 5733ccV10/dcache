package com.carrera.dcache.cluster;

import java.util.concurrent.ConcurrentHashMap;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.carrera.dcache.grpc.generated.InternalCacheServiceGrpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;

/**
 * Manages outbound gRPC connections to peer nodes.
 *
 * Think of this as a phone book:
 *   addNode("node-2", "node-2:7070")  → opens a connection to node-2:7071
 *   getStub("node-2")                 → returns the stub to call methods on node-2
 *   removeNode("node-2")              → closes the connection
 *
 * GossipManager calls addNode/removeNode as nodes join and die.
 * CacheServiceImpl calls getStub when it needs to forward a request.
 *
 * One ManagedChannel per peer — gRPC channels are long-lived, multiplexed,
 * and expensive to create. We open one and reuse it for all calls to that node.
 */
@Slf4j
@Component
public class NodeClient {

    // All nodes use the same internal gRPC port (7071 by default).
    // We derive the gRPC address by taking the gossip host and using this port.
    @Value("${dcache.node.internal-grpc-port:7071}")
    private int internalGrpcPort;

    // nodeId → open channel  (e.g. "node-2" → channel to node-2:7071)
    private final ConcurrentHashMap<String, ManagedChannel> channels = new ConcurrentHashMap<>();

    // nodeId → blocking stub  (the object you call put/get/delete on)
    private final ConcurrentHashMap<String, InternalCacheServiceGrpc.InternalCacheServiceBlockingStub> stubs
            = new ConcurrentHashMap<>();

    /**
     * Open a gRPC connection to a newly discovered peer.
     * gossipAddress is in the format "node-2:7070" — we extract the host and
     * connect to internalGrpcPort (7071) instead.
     */
    public void addNode(String nodeId, String gossipAddress) {
        if (stubs.containsKey(nodeId)) return; // already connected

        String host = gossipAddress.split(":")[0]; // "node-2"
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress(host, internalGrpcPort)
                .usePlaintext() // no TLS for now — internal cluster traffic only
                .build();

        channels.put(nodeId, channel);
        stubs.put(nodeId, InternalCacheServiceGrpc.newBlockingStub(channel));
        log.info("Opened internal gRPC connection to {} at {}:{}", nodeId, host, internalGrpcPort);
    }

    /**
     * Close the connection to a node that has been marked DEAD.
     */
    public void removeNode(String nodeId) {
        ManagedChannel channel = channels.remove(nodeId);
        stubs.remove(nodeId);
        if (channel != null) {
            channel.shutdown();
            log.info("Closed internal gRPC connection to {}", nodeId);
        }
    }

    /**
     * Returns the stub for a peer node, or null if not connected yet.
     * Callers should fall back to local storage if null (gossip lag edge case).
     */
    public InternalCacheServiceGrpc.InternalCacheServiceBlockingStub getStub(String nodeId) {
        return stubs.get(nodeId);
    }

    @PreDestroy
    public void shutdown() {
        channels.values().forEach(ManagedChannel::shutdown);
    }
}
