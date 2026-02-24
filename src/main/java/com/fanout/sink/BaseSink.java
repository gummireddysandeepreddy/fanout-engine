package com.fanout.sink;

import com.fanout.model.DataRecord;
import com.fanout.transformation.Transformer;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
public abstract class BaseSink {

    @Getter private final String name;
    private final Transformer transformer;
    private final TokenBucketRateLimiter rateLimiter;
    
    // Observability counters 
    @Getter private final AtomicInteger successCount = new AtomicInteger(0);
    @Getter private final AtomicInteger failureCount = new AtomicInteger(0);

    public BaseSink(String name, int rateLimit, Transformer transformer) {
        this.name = name;
        this.rateLimiter = new TokenBucketRateLimiter(rateLimit);
        this.transformer = transformer;
    }

    /**
     * The main entry point for the Orchestrator.
     * Handles Transformation -> Throttling -> Retry Logic.
     */
    public void process(DataRecord record) {
        // 1. Transform the data
        Object transformedPayload = transformer.transform(record);

        // 2. Throttle (Block if rate limit exceeded) 
        rateLimiter.acquire();

        // 3. Retry Logic (Max 3 retries) 
        int attempts = 0;
        boolean sent = false;
        while (attempts < 3 && !sent) {
            try {
                attempts++;
                writeToSink(transformedPayload);
                sent = true;
                successCount.incrementAndGet();
            } catch (Exception e) {
                log.warn("Sink [{}] failed for record {} (Attempt {}/3): {}", 
                         name, record.getSequenceId(), attempts, e.getMessage());
                
                // Exponential backoff could go here, for now we do a small sleep
                try { Thread.sleep(100 * attempts); } catch (InterruptedException ignored) {}
            }
        }

        if (!sent) {
            failureCount.incrementAndGet();
            log.error("Sink [{}] permanently failed for record {}", name, record.getSequenceId());
            // In a real app, send to DLQ (Dead Letter Queue) here 
        }
    }

    // Abstract method for concrete sinks to implement the specific IO
    protected abstract void writeToSink(Object payload) throws Exception;
}