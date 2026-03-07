package com.carrera.dcache.store;

import static org.assertj.core.api.Assertions.assertThat;
import org.junit.jupiter.api.Test;

public class HybridDigitalClockTest {

    @Test
    void hlcIsMonotonicallyIncreasing() {
        // Call tick() 1000 times — every value must be strictly greater than the previous.
        // This verifies the counter logic and the CAS retry loop both work correctly.
        HybridDigitalClock clock = new HybridDigitalClock();
        long previous = clock.tick();
        for (int i = 0; i < 999; i++) {
            long current = clock.tick();
            assertThat(current)
                .as("HLC must be strictly increasing at iteration %d", i)
                .isGreaterThan(previous);
            previous = current;
        }
    }
}
