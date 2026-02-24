package com.fanout.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Data;
import java.io.File;
import java.io.IOException;
import java.util.List;

@Data
public class AppConfig {
    private String inputFilePath;
    private List<SinkConfig> sinks;

    @Data
    public static class SinkConfig {
        private String name;
        private String type; // REST, GRPC, MQ, DB
        private String url;
        private String topic; // For MQ
        private String table; // For DB
        private int rateLimitRequestPerSecond;
    }

    // Static factory method to load config
    public static AppConfig load(String path) throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        return mapper.readValue(new File(path), AppConfig.class);
    }
}