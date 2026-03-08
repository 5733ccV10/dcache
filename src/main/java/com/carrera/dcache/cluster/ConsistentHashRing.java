package com.carrera.dcache.cluster;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map.Entry;
import java.util.Set;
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

    /**
     * Returns the preference list for the given key: the N distinct physical
     * nodes responsible for storing replicas, in clockwise order from the
     * key's hash position.
     *
     * Walks the ring clockwise, skipping duplicate physical nodes (from
     * virtual nodes), and wraps around. If the cluster has fewer physical
     * nodes than n, returns however many exist.
     */
    public List<String> getPreferenceList(String key, int n) {
        List<String> preferenceList = new ArrayList<>();
        if (ring.isEmpty()) {
            return preferenceList;
        }

        Set<String> seen = new HashSet<>();
        long position = hash(key);

        // Walk clockwise from the key's position (tailMap gives entries >= position)
        for (Entry<Long, String> entry : ring.tailMap(position, true).entrySet()) {
            if (seen.add(entry.getValue())) {
                preferenceList.add(entry.getValue());
                if (preferenceList.size() == n) return preferenceList;
            }
        }

        // Wrap around: walk from the start of the ring
        for (Entry<Long, String> entry : ring.entrySet()) {
            if (seen.add(entry.getValue())) {
                preferenceList.add(entry.getValue());
                if (preferenceList.size() == n) return preferenceList;
            }
        }

        return preferenceList;
    }

    /**
     * Returns the number of distinct physical nodes currently in the ring.
     */
    public int getPhysicalNodeCount() {
        return (int) ring.values().stream().distinct().count();
    }

    public long getRingVersion() {
        return version.get();
    }

    private long hash(String input) {
        return Hashing.murmur3_128().hashString(input, StandardCharsets.UTF_8).asLong();
    }
}
