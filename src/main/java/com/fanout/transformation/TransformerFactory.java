package com.fanout.transformation;

import com.fanout.config.AppConfig;

public class TransformerFactory {

    public static Transformer getTransformer(String sinkType) {
        if (sinkType == null) return new Transformers.JsonTransformer();

        return switch (sinkType.toUpperCase()) {
            case "REST" -> new Transformers.JsonTransformer();
            case "MQ"   -> new Transformers.XmlTransformer(); // Legacy MQs often use XML
            case "GRPC" -> new Transformers.ProtobufTransformer();
            case "DB"   -> new Transformers.AvroMapTransformer();
            default     -> throw new IllegalArgumentException("Unknown sink type: " + sinkType);
        };
    }
}