package com.carrera.dcache.store;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;

@Component
@RequiredArgsConstructor
public class MemoryPressureTask {
    private final CacheStore cacheStore;

    @Scheduled(fixedDelay = 5000)
    public void checkMemoryPressure() {
        Runtime runtime = Runtime.getRuntime();
        double usedMemory = (double) (runtime.totalMemory() - runtime.freeMemory()) / runtime.maxMemory();

        if (usedMemory >= 0.90) {
            cacheStore.setRejectWrites(true);
            cacheStore.evictEntries(300);
        } else if (usedMemory >= 0.85) {
            cacheStore.setRejectWrites(false);
            cacheStore.evictEntries(100);
        } else {
            cacheStore.setRejectWrites(false);
        }
    }
}
