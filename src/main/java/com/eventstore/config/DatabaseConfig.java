package com.eventstore.config;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

public record DatabaseConfig(
        String host,
        int port,
        String database,
        String username,
        String password) {

    public DatabaseConfig {
        requireText(host, "host");
        requireText(database, "database");
        requireText(username, "username");
        requireText(password, "password");
        if (port < 1 || port > 65_535) {
            throw new IllegalArgumentException("Database port must be between 1 and 65535");
        }
    }

    public static DatabaseConfig load() {
        return load(Path.of(".env"), System.getenv());
    }

    static DatabaseConfig load(Path configFile, Map<String, String> environment) {
        Objects.requireNonNull(configFile, "configFile");
        Objects.requireNonNull(environment, "environment");
        Properties properties = new Properties();
        try (var reader = Files.newBufferedReader(configFile, StandardCharsets.UTF_8)) {
            properties.load(reader);
        } catch (NoSuchFileException ignored) {
            // All settings can be supplied through environment variables.
        } catch (IOException exception) {
            throw new IllegalStateException(
                    "Cannot read database config " + configFile
                            + "; copy .env.example to .env and configure it",
                    exception);
        }

        int port;
        try {
            port = Integer.parseInt(setting("DB_PORT", properties, environment));
        } catch (NumberFormatException exception) {
            throw new IllegalStateException("DB_PORT must be a valid port number", exception);
        }
        return new DatabaseConfig(
                setting("DB_HOST", properties, environment),
                port,
                setting("DB_NAME", properties, environment),
                setting("DB_USER", properties, environment),
                setting("DB_PASSWORD", properties, environment));
    }

    public String jdbcUrl() {
        return "jdbc:postgresql://" + host + ":" + port + "/" + database
                + "?reWriteBatchedInserts=true";
    }

    private static String setting(
            String name, Properties properties, Map<String, String> environment) {
        String value = environment.get(name);
        if (value == null || value.isBlank()) {
            value = properties.getProperty(name);
        }
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Missing required database setting " + name + " in .env or environment");
        }
        return value.trim();
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be empty");
        }
    }
}
