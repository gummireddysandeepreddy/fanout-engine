package com.fanout.sink;

import com.fanout.model.DataRecord;
import com.fanout.transformation.Transformers;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class SinkResilienceTest {

    // Create a concrete implementation of BaseSink just for testing
    static class TestSink extends BaseSink {
        public TestSink() {
            // High rate limit so tests run fast
            super("TestSink", 1000, new Transformers.JsonTransformer());
        }

        @Override
        protected void writeToSink(Object payload) throws Exception {
            // This will be mocked
        }
    }

    @Test
    void testRetryLogic_SuccessOnThirdTry() throws Exception {
        // 1. Create a Spy to verify calls to the internal write method
        TestSink sink = Mockito.spy(new TestSink());
        DataRecord record = new DataRecord(1, new ObjectMapper().createObjectNode());

        // 2. Configure behavior: Fail twice, then succeed
        doThrow(new RuntimeException("Network Error"))
            .doThrow(new RuntimeException("Network Error"))
            .doNothing()
            .when(sink).writeToSink(any());

        // 3. Execute
        sink.process(record);

        // 4. Verify
        // Should have called writeToSink exactly 3 times
        verify(sink, times(3)).writeToSink(any());
        
        // Success count should be 1, Failure count 0
        Assertions.assertEquals(1, sink.getSuccessCount().get());
        Assertions.assertEquals(0, sink.getFailureCount().get());
    }

    @Test
    void testRetryLogic_FailAfterMaxRetries() throws Exception {
        TestSink sink = Mockito.spy(new TestSink());
        DataRecord record = new DataRecord(2, new ObjectMapper().createObjectNode());

        // 1. Configure behavior: Always fail
        doThrow(new RuntimeException("Fatal Error")).when(sink).writeToSink(any());

        // 2. Execute
        sink.process(record);

        // 3. Verify
        verify(sink, times(3)).writeToSink(any()); // Tried 3 times
        
        // Success count 0, Failure count 1
        Assertions.assertEquals(0, sink.getSuccessCount().get());
        Assertions.assertEquals(1, sink.getFailureCount().get());
    }
}