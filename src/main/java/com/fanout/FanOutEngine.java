package com.fanout;

import com.fanout.config.AppConfig;
import com.fanout.ingestion.FileIngestionService;
import com.fanout.model.DataRecord;
import com.fanout.sink.BaseSink;
import com.fanout.sink.Sinks;
import com.fanout.transformation.TransformerFactory;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
public class FanOutEngine {

    private final List<BaseSink> sinks = new ArrayList<>();
    // Use Virtual Threads for high-throughput I/O
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    
    // Backpressure: Limit concurrent active records to prevent OOM
    // 2000 active records * 4 sinks = ~8000 virtual threads max
    private final Semaphore backpressureValve = new Semaphore(2000);
    
    private final AtomicLong totalProcessed = new AtomicLong(0);
    private long startTime;
	
	private ScheduledExecutorService monitor;

    public void run(String configPath) {
        log.info("Starting Fan-Out Engine...");
        
        // 1. Load Configuration
        AppConfig config;
        try {
            config = AppConfig.load(configPath);
        } catch (IOException e) {
            log.error("Failed to load configuration", e);
            return;
        }

        // 2. Initialize Sinks
        initializeSinks(config);

        // 3. Start Observability Monitor (Status updates every 5s)
        startMonitor();

        // 4. Start Ingestion (The Producer)
        FileIngestionService ingestionService = new FileIngestionService();
        startTime = System.currentTimeMillis();

        try (var stream = ingestionService.readJsonStream(config.getInputFilePath())) {
            stream.forEach(record -> {
                try {
                    // BACKPRESSURE: Block here if too many tasks are active
                    backpressureValve.acquire();
                    
                    // Spawn a Virtual Thread to handle this record
                    executor.submit(() -> processRecord(record));
                    
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.warn("Ingestion interrupted");
                }
            });
        }

        // 5. Graceful Shutdown
        shutdown();
    }

    private void processRecord(DataRecord record) {
        try {
            // FAN-OUT: Send to all sinks in parallel using standard CompletableFuture
            // This replaces the experimental StructuredTaskScope
            List<CompletableFuture<Void>> futures = new ArrayList<>();

            for (BaseSink sink : sinks) {
                // Submit task to the Virtual Thread executor
                futures.add(CompletableFuture.runAsync(() -> sink.process(record), executor));
            }

            // Wait for all sinks to finish processing this record
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
            
            totalProcessed.incrementAndGet();
        } finally {
            // Release permit so the reader can read the next record
            backpressureValve.release();
        }
    }

    private void initializeSinks(AppConfig config) {
        for (AppConfig.SinkConfig sc : config.getSinks()) {
            var transformer = TransformerFactory.getTransformer(sc.getType());
            
            BaseSink sink = switch (sc.getType().toUpperCase()) {
                case "REST" -> new Sinks.RestSink(sc.getName(), sc.getUrl(), sc.getRateLimitRequestPerSecond(), transformer);
                case "GRPC" -> new Sinks.GrpcSink(sc.getName(), sc.getRateLimitRequestPerSecond(), transformer);
                case "MQ"   -> new Sinks.MQSink(sc.getName(), sc.getTopic(), sc.getRateLimitRequestPerSecond(), transformer);
                case "DB"   -> new Sinks.DbSink(sc.getName(), sc.getTable(), sc.getRateLimitRequestPerSecond(), transformer);
                default -> throw new IllegalArgumentException("Unknown sink type: " + sc.getType());
            };
            
            sinks.add(sink);
            log.info("Initialized Sink: {} [{}]", sink.getName(), sc.getType());
        }
    }

    private void startMonitor() {
        monitor = Executors.newSingleThreadScheduledExecutor();
        monitor.scheduleAtFixedRate(() -> {
            long elapsedSeconds = (System.currentTimeMillis() - startTime) / 1000;
            if (elapsedSeconds == 0) elapsedSeconds = 1;
            
            long count = totalProcessed.get();
            long throughput = count / elapsedSeconds;

            StringBuilder status = new StringBuilder();
            status.append(String.format("\n--- Status (T+%ds) ---\n", elapsedSeconds));
            status.append(String.format("Total Processed: %d | Avg Throughput: %d rec/s\n", count, throughput));
            
            for (BaseSink sink : sinks) {
                status.append(String.format(" - %s: Success=%d | Fail=%d\n", 
                        sink.getName(), sink.getSuccessCount().get(), sink.getFailureCount().get()));
            }
            status.append("----------------------\n");
            
            System.out.println(status);
        }, 5, 5, TimeUnit.SECONDS);
    }

    private void shutdown() {
        log.info("Ingestion complete. Waiting for pending tasks...");
        try {
            // Wait for active tasks to drain
            backpressureValve.acquire(2000); 
            executor.shutdown();
            executor.awaitTermination(1, TimeUnit.MINUTES);
			if (monitor != null) {
				monitor.shutdownNow();
			}
        } catch (InterruptedException e) {
            log.error("Shutdown interrupted", e);
        }
        
        long duration = (System.currentTimeMillis() - startTime) / 1000;
        log.info("Finished processing {} records in {} seconds.", totalProcessed.get(), duration);
    }
}