package com.fanout.transformation;

import com.fanout.model.DataRecord;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

public class Transformers {

    // 1. JSON Transformer (For REST APIs) [cite: 7]
    public static class JsonTransformer implements Transformer {
        @Override
        public Object transform(DataRecord record) {
            // Simply returns the payload as a generic JsonNode or String
            return record.getPayload().toString();
        }
    }

    // 2. XML Transformer (For Legacy MQs) [cite: 8]
    public static class XmlTransformer implements Transformer {
        @Override
        public Object transform(DataRecord record) {
            JsonNode payload = record.getPayload();
            StringBuilder xml = new StringBuilder();
            xml.append("<record id=\"").append(record.getSequenceId()).append("\">");
            
            // A simple flattening of top-level fields to XML tags
            payload.fields().forEachRemaining(entry -> {
                xml.append("<").append(entry.getKey()).append(">")
                   .append(entry.getValue().asText())
                   .append("</").append(entry.getKey()).append(">");
            });
            
            xml.append("</record>");
            return xml.toString();
        }
    }

    // 3. Protobuf Transformer (For gRPC) [cite: 8]
    // SIMULATION: In a real app, you would use a generated Protobuf class (e.g., UserProto.newBuilder()...)
    public static class ProtobufTransformer implements Transformer {
        @Override
        public Object transform(DataRecord record) {
            // We simulate the binary nature of Protobuf by returning bytes
            // Prepended with a "magic byte" to mimic a protocol buffer header
            String json = record.getPayload().toString();
            byte[] rawBytes = json.getBytes(StandardCharsets.UTF_8);
            byte[] protoSim = new byte[rawBytes.length + 1];
            protoSim[0] = 0x0A; // Dummy tag
            System.arraycopy(rawBytes, 0, protoSim, 1, rawBytes.length);
            return protoSim;
        }
    }

    // 4. Avro/Map Transformer (For Wide-Column DBs) [cite: 9]
    public static class AvroMapTransformer implements Transformer {
        private final ObjectMapper mapper = new ObjectMapper();

        @Override
        public Object transform(DataRecord record) {
            // Convert JsonNode to a Java Map<String, Object> for DB insertion
            return mapper.convertValue(record.getPayload(), Map.class);
        }
    }
}