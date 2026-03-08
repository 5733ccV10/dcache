package com.carrera.dcache.cluster;

import java.nio.charset.StandardCharsets;
import java.util.Map.Entry;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

import org.springframework.stereotype.Component;

import com.google.common.hash.Hashing;

@Component
public class ConsistentHashRing {
    private final TreeMap<Long, String> ring = new TreeMap<>();
    private final AtomicLong version = new AtomicLong(0);
    private static final int VIRTUAL_NODES = 256;

    public void addNode(String nodeId) {
        for (int i = 0; i < VIRTUAL_NODES; i++) {
            long position = hash(nodeId + "-" + i);
            ring.put(position, nodeId);
        }

        version.incrementAndGet();
    }

    public void removeNode(String nodeId) {
        for (int i = 0; i < VIRTUAL_NODES; i++) {
            long position = hash(nodeId + "-" + i);
            ring.remove(position);
        }

        version.incrementAndGet();
    }

    public String getNode(String key) {
        if (ring.isEmpty()) {
            return null;
        }
        long position = hash(key);
        Entry<Long, String> v_node = ring.ceilingEntry(position);

        if (v_node == null) {
            return ring.firstEntry().getValue();
        }

        return v_node.getValue();
    }

    public long getRingVersion() {
        return version.get();
    }

    private long hash(String input) {
        return Hashing.murmur3_128().hashString(input, StandardCharsets.UTF_8).asLong();
    }
}
