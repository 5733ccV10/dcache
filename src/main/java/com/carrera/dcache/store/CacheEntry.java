package com.carrera.dcache.store;

public record CacheEntry(String key, byte[] value, long version, long createdAt, long expiresAt, String nodeId, boolean isDeleted) {}