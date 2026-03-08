package com.carrera.dcache.cluster;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class ConsistentHashRingTest {

    private ConsistentHashRing consistentHashRing;

    @BeforeEach
    void setUp() {
        consistentHashRing = new ConsistentHashRing();
    }

    @Test
    void addNodeAddsToRing() {
        consistentHashRing.addNode("node1");
        consistentHashRing.addNode("node2");
        consistentHashRing.addNode("node3");

        String first = consistentHashRing.getNode("user:42");
        String second = consistentHashRing.getNode("user:42");
        String third = consistentHashRing.getNode("user:42");

        assertThat(first).isEqualTo(second).isEqualTo(third);
    }

    @Test
    void removeNodeRemovesFromRing() {
        consistentHashRing.addNode("node1");
        consistentHashRing.addNode("node2");
        consistentHashRing.addNode("node3");

        String before = consistentHashRing.getNode("user:42");
        consistentHashRing.removeNode(before);
        String after = consistentHashRing.getNode("user:42");

        assertThat(before).isNotEqualTo(after);
    }

    @Test
    void getNodeReturnsNullWhenRingIsEmpty() {
        String node = consistentHashRing.getNode("user:42");
        assertThat(node).isNull();
    }

    @Test
    void ringVersionIncrementsOnChange() {
        long initialVersion = consistentHashRing.getRingVersion();
        consistentHashRing.addNode("node1");
        assertThat(consistentHashRing.getRingVersion()).isEqualTo(initialVersion + 1);

        consistentHashRing.removeNode("node1");
        assertThat(consistentHashRing.getRingVersion()).isEqualTo(initialVersion + 2);

        consistentHashRing.getNode("user:42");
        assertThat(consistentHashRing.getRingVersion()).isEqualTo(initialVersion + 2);
    }

    @Test
    void keysAreDistributedEvenlyAcrossNodes() {
        consistentHashRing.addNode("node-1");
        consistentHashRing.addNode("node-2");
        consistentHashRing.addNode("node-3");

        Map<String, Integer> counts = new HashMap<>();
        counts.put("node-1", 0);
        counts.put("node-2", 0);
        counts.put("node-3", 0);

        for (int i = 0; i < 10_000; i++) {
            String node = consistentHashRing.getNode("key-" + i);
            counts.put(node, counts.get(node) + 1);
        }

        assertThat(counts.get("node-1")).isBetween(2500, 4500);
        assertThat(counts.get("node-2")).isBetween(2500, 4500);
        assertThat(counts.get("node-3")).isBetween(2500, 4500);
    }
}
