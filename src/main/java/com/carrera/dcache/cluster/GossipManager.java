package com.carrera.dcache.cluster;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class GossipManager {

    private final ConsistentHashRing hashRing;
    private final NodeClient nodeClient;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${dcache.node.id}")
    private String nodeId;

    @Value("${dcache.node.address}")
    private String address;

    @Value("${dcache.node.seeds:}")
    private String seeds;

    @Value("${dcache.node.gossip-port:7070}")
    private int gossipPort;

    private final ConcurrentHashMap<String, MembershipEntry> membership = new ConcurrentHashMap<>();

    @PostConstruct
    void init() {
        membership.put(nodeId, new MembershipEntry(
                nodeId, address, NodeState.ALIVE, 0, System.currentTimeMillis()
        ));
        hashRing.addNode(nodeId);

        // start UDP listener on a background thread
        Thread listenerThread = new Thread(this::listenForGossip, "gossip-listener");
        listenerThread.setDaemon(true);  // dies when the JVM shuts down
        listenerThread.start();

        // contact seed nodes so they know we exist
        if (!seeds.isBlank()) {
            for (String seed : seeds.split(",")) {
                sendMembership(seed.trim());
            }
        }
    }

    @Scheduled(fixedDelay = 1000)
    void gossipRound() {
        // 1. increment own heartbeat
        MembershipEntry self = membership.get(nodeId);
        membership.put(nodeId, new MembershipEntry(
                nodeId, address, NodeState.ALIVE, self.heartbeat() + 1, System.currentTimeMillis()
        ));

        // 2. pick 2 random alive peers
        List<MembershipEntry> peers = membership.values().stream()
                .filter(e -> !e.nodeId().equals(nodeId))
                .filter(e -> e.state() != NodeState.DEAD)
                .collect(Collectors.toList());

        Collections.shuffle(peers);

        peers.stream().limit(2).forEach(peer -> sendMembership(peer.address()));
    }

    @Scheduled(fixedDelay = 1000)
    void checkFailures() {
        long now = System.currentTimeMillis();

        membership.forEach((id, entry) -> {
            if (id.equals(nodeId)) return; // never mark ourselves dead

            long silenceSecs = (now - entry.timestamp()) / 1000;

            if (entry.state() == NodeState.ALIVE && silenceSecs >= 10) {
                log.warn("Node {} is SUSPECT (silent for {}s)", id, silenceSecs);
                membership.put(id, new MembershipEntry(
                        id, entry.address(), NodeState.SUSPECT,
                        entry.heartbeat(), entry.timestamp()
                ));
            } else if (entry.state() == NodeState.SUSPECT && silenceSecs >= 40) {
                log.warn("Node {} is DEAD (silent for {}s) — removing from ring", id, silenceSecs);
                membership.put(id, new MembershipEntry(
                        id, entry.address(), NodeState.DEAD,
                        entry.heartbeat(), entry.timestamp()
                ));
                hashRing.removeNode(id);
                nodeClient.removeNode(id);
            }
        });
    }

    // ----- UDP send -----

    private void sendMembership(String targetAddress) {
        try {
            String[] parts = targetAddress.split(":");
            InetAddress ip = InetAddress.getByName(parts[0]);
            int port = Integer.parseInt(parts[1]);

            byte[] data = objectMapper.writeValueAsBytes(membership);
            DatagramSocket socket = new DatagramSocket();
            socket.send(new DatagramPacket(data, data.length, ip, port));
            socket.close();
        } catch (IOException e) {
            log.debug("Failed to gossip to {}: {}", targetAddress, e.getMessage());
        }
    }

    // ----- UDP receive -----

    private void listenForGossip() {
        try (DatagramSocket socket = new DatagramSocket(gossipPort)) {
            byte[] buffer = new byte[65535];
            while (!Thread.currentThread().isInterrupted()) {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.receive(packet);  // blocks until a packet arrives
                byte[] data = Arrays.copyOf(packet.getData(), packet.getLength());
                handleIncomingGossip(data);
            }
        } catch (IOException e) {
            log.error("Gossip listener failed: {}", e.getMessage());
        }
    }

    private void handleIncomingGossip(byte[] data) {
        try {
            Map<String, MembershipEntry> incoming = objectMapper.readValue(
                    data, new TypeReference<Map<String, MembershipEntry>>() {}
            );

            incoming.forEach((id, remoteEntry) -> {
                MembershipEntry localEntry = membership.get(id);

                if (localEntry == null) {
                    // brand new node we've never seen — add it
                    log.info("Discovered new node: {}", id);
                    membership.put(id, remoteEntry);
                    if (remoteEntry.state() == NodeState.ALIVE) {
                        hashRing.addNode(id);
                        nodeClient.addNode(id, remoteEntry.address());
                    }
                } else if (localEntry.state() == NodeState.DEAD
                        && remoteEntry.state() == NodeState.ALIVE) {
                    // node restarted — heartbeat reset to 0, accept unconditionally
                    log.info("Node {} restarted (heartbeat reset) — re-adding to ring", id);
                    membership.put(id, new MembershipEntry(
                            id, remoteEntry.address(), NodeState.ALIVE,
                            remoteEntry.heartbeat(), System.currentTimeMillis()
                    ));
                    hashRing.addNode(id);
                    nodeClient.removeNode(id);  // close stale channel from before restart
                    nodeClient.addNode(id, remoteEntry.address());
                } else if (remoteEntry.heartbeat() > localEntry.heartbeat()) {
                    // their info is fresher — update
                    membership.put(id, new MembershipEntry(
                            id, remoteEntry.address(), remoteEntry.state(),
                            remoteEntry.heartbeat(), System.currentTimeMillis()
                    ));
                }
            });
        } catch (IOException e) {
            log.debug("Failed to parse gossip packet: {}", e.getMessage());
        }
    }
}
