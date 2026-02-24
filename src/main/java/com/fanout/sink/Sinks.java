package com.fanout.sink;

import com.fanout.transformation.Transformer;
import lombok.extern.slf4j.Slf4j;
import java.util.Random;

@Slf4j
public class Sinks {

    private static final Random random = new Random();

    // Helper to simulate network latency (10-50ms)
    private static void simulateLatency() throws InterruptedException {
        Thread.sleep(10 + random.nextInt(40));
    }

    // 1. REST Sink 
    public static class RestSink extends BaseSink {
        private final String url;

        public RestSink(String name, String url, int rateLimit, Transformer transformer) {
            super(name, rateLimit, transformer);
            this.url = url;
        }

        @Override
        protected void writeToSink(Object payload) throws Exception {
            simulateLatency();
            // Simulate 5% random failure for retry testing
            if (random.nextInt(100) < 5) throw new RuntimeException("503 Service Unavailable");
            log.debug("POST {} Payload: {}", url, payload);
        }
    }

    // 2. gRPC Sink [cite: 11]
    public static class GrpcSink extends BaseSink {
        public GrpcSink(String name, int rateLimit, Transformer transformer) {
            super(name, rateLimit, transformer);
        }

        @Override
        protected void writeToSink(Object payload) throws Exception {
            simulateLatency();
            byte[] data = (byte[]) payload; // Cast safely because Transformer ensures type
            log.debug("gRPC Stream sent {} bytes", data.length);
        }
    }

    // 3. MQ Sink (Kafka/Rabbit) [cite: 12]
    public static class MQSink extends BaseSink {
        private final String topic;

        public MQSink(String name, String topic, int rateLimit, Transformer transformer) {
            super(name, rateLimit, transformer);
            this.topic = topic;
        }

        @Override
        protected void writeToSink(Object payload) throws Exception {
            simulateLatency(); // MQs are usually fast
            log.debug("Publish to Topic [{}]: {}", topic, payload);
        }
    }

    // 4. DB Sink (Cassandra) [cite: 13]
    public static class DbSink extends BaseSink {
        private final String table;

        public DbSink(String name, String table, int rateLimit, Transformer transformer) {
            super(name, rateLimit, transformer);
            this.table = table;
        }

        @Override
        protected void writeToSink(Object payload) throws Exception {
            simulateLatency();
            log.debug("UPSERT INTO {} VALUES ...", table);
        }
    }
}