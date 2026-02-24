package com.fanout.sink;

import java.util.concurrent.Semaphore;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class TokenBucketRateLimiter {
    private final Semaphore semaphore;
    private final int maxPermits;

    public TokenBucketRateLimiter(int permitsPerSecond) {
        this.maxPermits = permitsPerSecond;
        // Start with full permits
        this.semaphore = new Semaphore(permitsPerSecond);

        // Schedule a task to replenish permits every second
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
        scheduler.scheduleAtFixedRate(() -> {
            // Replenish permits up to maxPermits
            int currentPermits = semaphore.availablePermits();
            if (currentPermits < maxPermits) {
                semaphore.release(maxPermits - currentPermits);
            }
        }, 1, 1, TimeUnit.SECONDS);
    }

    public void acquire() {
        try {
            // Blocks until a permit is available
            semaphore.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}