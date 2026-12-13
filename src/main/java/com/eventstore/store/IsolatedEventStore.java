package com.eventstore.store;

import com.eventstore.config.DatabaseConfig;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;

/** Provides a fresh PostgreSQL schema for demos and measurements. */
public final class IsolatedEventStore {
    private IsolatedEventStore() {
    }

    public static void run(DatabaseConfig config, Work work) throws SQLException, IOException {
        String schema = "eventstore_run_" + UUID.randomUUID().toString().replace("-", "");
        String ddl;
        try (var input = IsolatedEventStore.class.getResourceAsStream("/db/schema.sql")) {
            if (input == null) {
                throw new IOException("Missing /db/schema.sql");
            }
            ddl = new String(input.readAllBytes(), StandardCharsets.UTF_8);
        }

        try (var connection = DriverManager.getConnection(config.jdbcUrl(), config.username(), config.password());
             var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("SET search_path TO " + schema);
                sql.execute(ddl);
                try (var store = new EventStore(config.jdbcUrl() + "&currentSchema=" + schema,
                        config.username(), config.password())) {
                    work.run(store, sql);
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @FunctionalInterface
    public interface Work {
        void run(EventStore store, Statement sql) throws SQLException, IOException;
    }
}
