package com.fanout.transformation;

import com.fanout.model.DataRecord;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

class TransformerTest {

    private DataRecord testRecord;
    private ObjectMapper mapper;

    @BeforeEach
    void setUp() {
        mapper = new ObjectMapper();
        ObjectNode payload = mapper.createObjectNode();
        payload.put("name", "Alice");
        payload.put("role", "admin");
        testRecord = new DataRecord(101, payload);
    }

    @Test
    void testJsonTransformer() {
        Transformer transformer = new Transformers.JsonTransformer();
        Object result = transformer.transform(testRecord);
        
        Assertions.assertTrue(result instanceof String);
        Assertions.assertEquals("{\"name\":\"Alice\",\"role\":\"admin\"}", result.toString());
    }

    @Test
    void testXmlTransformer() {
        Transformer transformer = new Transformers.XmlTransformer();
        Object result = transformer.transform(testRecord);
        
        String xml = result.toString();
        // Check for root tag and ID
        Assertions.assertTrue(xml.startsWith("<record id=\"101\">"));
        // Check for fields
        Assertions.assertTrue(xml.contains("<name>Alice</name>"));
        Assertions.assertTrue(xml.contains("<role>admin</role>"));
        Assertions.assertTrue(xml.endsWith("</record>"));
    }

    @Test
    void testAvroMapTransformer() {
        Transformer transformer = new Transformers.AvroMapTransformer();
        Object result = transformer.transform(testRecord);
        
        Assertions.assertTrue(result instanceof Map);
        Map<?, ?> map = (Map<?, ?>) result;
        Assertions.assertEquals("Alice", map.get("name"));
        Assertions.assertEquals("admin", map.get("role"));
    }
}