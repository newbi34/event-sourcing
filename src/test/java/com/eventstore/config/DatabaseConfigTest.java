package com.eventstore.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DatabaseConfigTest {
    @TempDir
    Path tempDirectory;

    @Test
    void loadsConnectionSettingsFromConfigFile() throws IOException {
        Path configFile = writeConfig();

        DatabaseConfig config = DatabaseConfig.load(configFile, Map.of());

        assertEquals(
                "jdbc:postgresql://localhost:5432/eventstore?reWriteBatchedInserts=true",
                config.jdbcUrl());
        assertEquals("benchmark", config.username());
        assertEquals("benchmark", config.password());
    }

    @Test
    void environmentVariablesOverrideConfigFile() throws IOException {
        Path configFile = writeConfig();
        Map<String, String> environment = Map.of(
                "DB_HOST", "db.example.test",
                "DB_PORT", "6543",
                "DB_NAME", "events",
                "DB_USER", "override-user",
                "DB_PASSWORD", "override-password");

        DatabaseConfig config = DatabaseConfig.load(configFile, environment);

        assertEquals(
                "jdbc:postgresql://db.example.test:6543/events?reWriteBatchedInserts=true",
                config.jdbcUrl());
        assertEquals("override-user", config.username());
        assertEquals("override-password", config.password());
    }

    @Test
    void loadsEnvironmentVariablesWithoutConfigFile() {
        DatabaseConfig config = DatabaseConfig.load(tempDirectory.resolve(".env"), Map.of(
                "DB_HOST", "127.0.0.1",
                "DB_PORT", "5432",
                "DB_NAME", "eventstore",
                "DB_USER", "benchmark",
                "DB_PASSWORD", "vm-password"));

        assertEquals(new DatabaseConfig("127.0.0.1", 5432, "eventstore", "benchmark", "vm-password"), config);
    }

    private Path writeConfig() throws IOException {
        Path configFile = tempDirectory.resolve(".env");
        Files.writeString(configFile, """
                DB_HOST=localhost
                DB_PORT=5432
                DB_NAME=eventstore
                DB_USER=benchmark
                DB_PASSWORD=benchmark
                """);
        return configFile;
    }
}
