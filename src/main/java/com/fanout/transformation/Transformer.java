package com.fanout.transformation;

import com.fanout.model.DataRecord;

public interface Transformer {
    /**
     * Transforms a raw DataRecord into the format required by the sink.
     * We return Object because the output could be a String (XML/JSON), 
     * a byte[] (Protobuf), or a Map (Cassandra).
     */
    Object transform(DataRecord record);
}