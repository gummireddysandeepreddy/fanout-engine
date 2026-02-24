package com.fanout.model;

import com.fasterxml.jackson.databind.JsonNode;
import lombok.AllArgsConstructor;
import lombok.Data;

/**
 * Represents a single record from the input file.
 * We use JsonNode to keep the payload flexible (schema-agnostic).
 */
@Data
@AllArgsConstructor
public class DataRecord {
    // A simplified generic ID. In a real scenario, you'd extract this from the payload.
    private long sequenceId; 
    private JsonNode payload;
}