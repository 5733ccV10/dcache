package com.carrera.dcache.cluster;

import com.fasterxml.jackson.annotation.JsonProperty;

public record MembershipEntry(
        @JsonProperty("nodeId")    String nodeId,
        @JsonProperty("address")   String address,
        @JsonProperty("state")     NodeState state,
        @JsonProperty("heartbeat") long heartbeat,
        @JsonProperty("timestamp") long timestamp
) {}
