package com.carrera.dcache.store;

import java.util.Set;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;

@Component
@RequiredArgsConstructor
public class TTLExpiryTask {
    private final CacheStore cacheStore;

    @Scheduled(fixedDelay = 500)
    public void evictExpiredEntries() {
        Set<String> keys = cacheStore.keySet();
        Object[] keyArray = keys.toArray();

        if (keyArray.length == 0) return;

        int sampleSize = Math.max(1, keyArray.length / 5);
        
        for (int i = 0; i < sampleSize; i++) {
            String key = (String) keyArray[(int) (Math.random() * keyArray.length)];
            cacheStore.removeIfExpired(key);
        }
    }
}
