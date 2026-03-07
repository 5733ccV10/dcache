package com.carrera.dcache.store;

import java.util.concurrent.atomic.AtomicLong;

import org.springframework.stereotype.Component;

@Component
public class HybridDigitalClock {
    private final AtomicLong state = new AtomicLong(0);
    
    public long tick() {
        long now = System.currentTimeMillis();

        while (true) { 
            long current = state.get();
            long lastPhysical = current >> 16;
            long counter = current & 0xFFFF;

            long newPhysical, newCounter;
            if (now > lastPhysical) {
                newPhysical = now;
                newCounter = 0;
            } else {
                newPhysical = lastPhysical;
                newCounter = counter + 1;
            }
            long newState = (newPhysical << 16) | newCounter;
            if (state.compareAndSet(current, newState)) {
                return newState;
            }           
        }
    }
}
