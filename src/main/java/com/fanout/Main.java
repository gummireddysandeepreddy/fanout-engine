package com.fanout;

import java.io.File;

public class Main {
    public static void main(String[] args) {
        // Ensure config exists
        String configPath = "src/main/resources/config.json";
        if (!new File(configPath).exists()) {
            System.err.println("Config file not found at: " + configPath);
            System.exit(1);
        }

        // Run Engine
        new FanOutEngine().run(configPath);
    }
}