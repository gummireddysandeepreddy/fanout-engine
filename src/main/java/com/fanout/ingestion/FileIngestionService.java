package com.fanout.ingestion;

import com.fanout.model.DataRecord;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.util.Iterator;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

@Slf4j
public class FileIngestionService {

    private final ObjectMapper objectMapper;

    public FileIngestionService() {
        this.objectMapper = new ObjectMapper();
    }

    /**
     * Reads a large JSON file containing an array of objects [{}, {}, ...]
     * Returns a Stream to allow lazy processing.
     */
    public Stream<DataRecord> readJsonStream(String filePath) {
        try {
            File file = new File(filePath);
            JsonFactory jsonFactory = new JsonFactory();
            JsonParser parser = jsonFactory.createParser(file);

            // Check if the file starts with an array '['
            if (parser.nextToken() != JsonToken.START_ARRAY) {
                throw new IllegalStateException("Expected content to be an array");
            }

            // Create an iterator that pulls records one by one
            Iterator<DataRecord> iterator = new Iterator<>() {
                private final AtomicLong counter = new AtomicLong(0);

                @Override
                public boolean hasNext() {
                    try {
                        // Peek at the next token to see if we reached the end of the array ']'
                        // We do not advance the token here, just check status
                        while (parser.nextToken() != JsonToken.END_ARRAY) {
                            // If we hit a start object '{', we are ready to read
                            if (parser.currentToken() == JsonToken.START_OBJECT) {
                                return true;
                            }
                        }
                        // If we hit END_ARRAY, close the parser
                        parser.close();
                        return false;
                    } catch (IOException e) {
                        log.error("Error reading next token", e);
                        return false;
                    }
                }

                @Override
                public DataRecord next() {
                    try {
                        // Read the full object at the current position
                        JsonNode node = objectMapper.readValue(parser, JsonNode.class);
                        return new DataRecord(counter.incrementAndGet(), node);
                    } catch (IOException e) {
                        throw new RuntimeException("Failed to read record", e);
                    }
                }
            };

            // Convert Iterator to Stream
            return StreamSupport.stream(
                    Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED),
                    false // not parallel source, we parallelize later in the sinks
            );

        } catch (IOException e) {
            log.error("Failed to initialize file reader", e);
            return Stream.empty();
        }
    }
}