package com.eventstore.store;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.eventstore.event.NewEvent;
import com.eventstore.event.StoredEvent;
import com.eventstore.generator.GeneratedAggregate;
import com.eventstore.upcasting.EventStreamUpcaster;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;
import javax.sql.DataSource;

public final class EventStore implements AutoCloseable {
    private static final String SELECT_COLUMNS = "event_id, aggregate_id, sequence_number, event_type, version, timestamp, data";
    private static final String INSERT_EVENTS = " (" + SELECT_COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?, ?::jsonb)";
    private static final int INSERT_BATCH_SIZE = 1_000;

    private final DataSource dataSource;
    private final HikariDataSource ownedDataSource;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public EventStore(String jdbcUrl, String username, String password) {
        this(createDataSource(jdbcUrl, username, password), true);
    }

    public EventStore(DataSource dataSource) {
        this(dataSource, false);
    }

    private EventStore(DataSource dataSource, boolean ownsDataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.ownedDataSource = ownsDataSource ? (HikariDataSource) dataSource : null;
    }

    private static HikariDataSource createDataSource(
            String jdbcUrl, String username, String password) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(Objects.requireNonNull(jdbcUrl, "jdbcUrl"));
        config.setUsername(Objects.requireNonNull(username, "username"));
        config.setPassword(Objects.requireNonNull(password, "password"));
        return new HikariDataSource(config);
    }

    public List<StoredEvent> append(UUID aggregateId, long expectedSequenceNumber, List<NewEvent> events) throws SQLException {
        Objects.requireNonNull(aggregateId, "aggregateId");
        List<NewEvent> eventsToAppend = List.copyOf(events);
        if (expectedSequenceNumber < 0) {
            throw new IllegalArgumentException("expectedSequenceNumber cannot be negative");
        }
        if (eventsToAppend.isEmpty()) {
            return List.of();
        }

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                lockAggregate(connection, aggregateId);
                long actualSequenceNumber = readLatestSequenceNumber(connection, aggregateId);
                if (actualSequenceNumber != expectedSequenceNumber) {
                    throw new OptimisticConcurrencyException(expectedSequenceNumber, actualSequenceNumber);
                }

                List<StoredEvent> storedEvents = insertEvents(connection, aggregateId, actualSequenceNumber, eventsToAppend);
                connection.commit();
                return storedEvents;
            } catch (SQLException | RuntimeException exception) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackException) {
                    exception.addSuppressed(rollbackException);
                }
                throw exception;
            }
        }
    }

    public long appendNewStreams(Iterable<GeneratedAggregate> aggregates) throws SQLException {
        Objects.requireNonNull(aggregates, "aggregates");
        String sql = "INSERT INTO events "
                + "(event_id, aggregate_id, sequence_number, event_type, version, timestamp, data)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?::jsonb)";

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                long insertedEvents = 0;
                int pendingEvents = 0;
                for (GeneratedAggregate aggregate : aggregates) {
                    Objects.requireNonNull(aggregate, "aggregate");
                    long sequenceNumber = 0;
                    for (NewEvent event : aggregate.events()) {
                        sequenceNumber++;
                        bindInsert(
                                statement,
                                aggregate.aggregateId(),
                                sequenceNumber,
                                event,
                                UUID.randomUUID(),
                                Instant.now());
                        statement.addBatch();
                        insertedEvents++;
                        pendingEvents++;

                        if (pendingEvents == INSERT_BATCH_SIZE) {
                            statement.executeBatch();
                            statement.clearBatch();
                            pendingEvents = 0;
                        }
                    }
                }
                if (pendingEvents > 0) {
                    statement.executeBatch();
                }
                connection.commit();
                return insertedEvents;
            } catch (SQLException | RuntimeException exception) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackException) {
                    exception.addSuppressed(rollbackException);
                }
                throw exception;
            }
        }
    }

    public List<StoredEvent> readStream(UUID aggregateId, long afterSequenceNumber)
            throws SQLException {
        return readStreamFrom("events", aggregateId, afterSequenceNumber);
    }

    /** Reads an aggregate from a destination populated by copyAndTransform. */
    public List<StoredEvent> readCopiedStream(String table, UUID aggregateId, long afterSequenceNumber)
            throws SQLException {
        return readStreamFrom(quoteTableName(table), aggregateId, afterSequenceNumber);
    }

    private List<StoredEvent> readStreamFrom(String table, UUID aggregateId, long afterSequenceNumber)
            throws SQLException {
        validateRead(aggregateId, afterSequenceNumber);
        try (Connection connection = dataSource.getConnection()) {
            return readStreamFrom(connection, table, aggregateId, afterSequenceNumber);
        }
    }

    private static void validateRead(UUID aggregateId, long afterSequenceNumber) {
        Objects.requireNonNull(aggregateId, "aggregateId");
        if (afterSequenceNumber < 0) {
            throw new IllegalArgumentException("afterSequenceNumber cannot be negative");
        }
    }

    private List<StoredEvent> readStreamFrom(
            Connection connection, String table, UUID aggregateId, long afterSequenceNumber)
            throws SQLException {
        String sql = "SELECT " + SELECT_COLUMNS
                + " FROM " + table + " WHERE aggregate_id = ? AND sequence_number > ?"
                + " ORDER BY sequence_number";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, aggregateId);
            statement.setLong(2, afterSequenceNumber);
            return readEvents(statement);
        }
    }

    private List<StoredEvent> readEvents(PreparedStatement statement) throws SQLException {
        try (ResultSet resultSet = statement.executeQuery()) {
            List<StoredEvent> events = new ArrayList<>();
            while (resultSet.next()) {
                events.add(readEvent(resultSet));
            }
            return List.copyOf(events);
        }
    }

    /**
     * Reads and caches a transformed view of one aggregate. The migration ID and version
     * identify the transform. The offset refers to sequence numbers in the transformed view.
     */
    public List<StoredEvent> readStreamLazily(
            UUID aggregateId, long afterSequenceNumber, String migrationId, int version,
            EventStreamUpcaster upcaster) throws SQLException {
        Objects.requireNonNull(migrationId, "migrationId");
        if (migrationId.isBlank()) {
            throw new IllegalArgumentException("Lazy transformation requires a migration ID and a positive version");
        }
        return readStreamLazilyWithId(aggregateId, afterSequenceNumber, migrationId, version, upcaster);
    }

    /** Uses a numeric migration ID in schemas with INTEGER migration_id columns. */
    public List<StoredEvent> readStreamLazily(
            UUID aggregateId, long afterSequenceNumber, int migrationId, int version,
            EventStreamUpcaster upcaster) throws SQLException {
        if (migrationId < 1) {
            throw new IllegalArgumentException("Migration ID must be positive");
        }
        return readStreamLazilyWithId(aggregateId, afterSequenceNumber, migrationId, version, upcaster);
    }

    private List<StoredEvent> readStreamLazilyWithId(
            UUID aggregateId, long afterSequenceNumber, Object migrationId, int version,
            EventStreamUpcaster upcaster) throws SQLException {
        validateRead(aggregateId, afterSequenceNumber);
        Objects.requireNonNull(upcaster, "upcaster");
        if (version < 1) {
            throw new IllegalArgumentException("Lazy transformation requires a positive version");
        }

        try (Connection connection = dataSource.getConnection()) {
            var cached = readCurrentLazyStream(connection, aggregateId, afterSequenceNumber, migrationId, version);
            if (cached.isPresent()) {
                return cached.get();
            }

            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try {
                lockAggregate(connection, aggregateId);
                long sourceSequence = readLatestSequenceNumber(connection, aggregateId);
                List<StoredEvent> events;
                if (sourceSequence == 0) {
                    events = List.of();
                } else {
                    if (!hasCurrentTransformation(connection, aggregateId, migrationId, version, sourceSequence)) {
                        List<StoredEvent> transformed = transform(aggregateId,
                                readStreamFrom(connection, "events", aggregateId, 0), upcaster);
                        cacheTransformation(connection, aggregateId, migrationId, version, sourceSequence, transformed);
                    }
                    events = readLazyStream(connection, aggregateId, migrationId, afterSequenceNumber);
                }
                connection.commit();
                return events;
            } catch (SQLException | RuntimeException exception) {
                rollback(connection, exception);
                throw exception;
            }
        }
    }

    private Optional<List<StoredEvent>> readCurrentLazyStream(
            Connection connection, UUID aggregateId, long afterSequenceNumber, Object migrationId,
            int version) throws SQLException {
        // A left join keeps a valid cache hit visible even when the requested tail is empty.
        String sql = """
                SELECT e.event_id, e.aggregate_id, e.sequence_number, e.event_type, e.version, e.timestamp, e.data
                FROM lazy_transform_evidence v
                LEFT JOIN lazy_transformed_events e
                    ON e.migration_id = v.migration_id AND e.aggregate_id = v.aggregate_id
                    AND e.sequence_number > ?
                WHERE v.migration_id = ? AND v.aggregate_id = ? AND v.version = ?
                    AND v.source_sequence_number = (
                        SELECT MAX(sequence_number) FROM events WHERE aggregate_id = v.aggregate_id
                    )
                ORDER BY e.sequence_number
                """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, afterSequenceNumber);
            statement.setObject(2, migrationId);
            statement.setObject(3, aggregateId);
            statement.setInt(4, version);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    return Optional.empty();
                }
                if (rows.getObject("event_id") == null) {
                    return Optional.of(List.of());
                }
                List<StoredEvent> events = new ArrayList<>();
                do {
                    events.add(readEvent(rows));
                } while (rows.next());
                return Optional.of(List.copyOf(events));
            }
        }
    }

    private static boolean hasCurrentTransformation(
            Connection connection, UUID aggregateId, Object migrationId, int version,
            long sourceSequence) throws SQLException {
        String sql = "SELECT 1 FROM lazy_transform_evidence "
                + "WHERE migration_id = ? AND aggregate_id = ? AND version = ? AND source_sequence_number = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, migrationId);
            statement.setObject(2, aggregateId);
            statement.setInt(3, version);
            statement.setLong(4, sourceSequence);
            try (ResultSet resultSet = statement.executeQuery()) {
                return resultSet.next();
            }
        }
    }

    private List<StoredEvent> readLazyStream(
            Connection connection, UUID aggregateId, Object migrationId, long afterSequenceNumber)
            throws SQLException {
        String sql = "SELECT " + SELECT_COLUMNS + " FROM lazy_transformed_events "
                + "WHERE migration_id = ? AND aggregate_id = ? AND sequence_number > ? ORDER BY sequence_number";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, migrationId);
            statement.setObject(2, aggregateId);
            statement.setLong(3, afterSequenceNumber);
            return readEvents(statement);
        }
    }

    private void cacheTransformation(
            Connection connection, UUID aggregateId, Object migrationId, int version,
            long sourceSequence, List<StoredEvent> events) throws SQLException {
        String deleteSql = "DELETE FROM lazy_transformed_events WHERE migration_id = ? AND aggregate_id = ?";
        String insertSql = """
                INSERT INTO lazy_transformed_events
                (event_id, aggregate_id, sequence_number, event_type, version, timestamp, data, migration_id)
                VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?)
                """;
        String evidenceSql = """
                INSERT INTO lazy_transform_evidence (migration_id, aggregate_id, version, source_sequence_number)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (migration_id, aggregate_id) DO UPDATE
                SET version = EXCLUDED.version, source_sequence_number = EXCLUDED.source_sequence_number
                """;
        try (PreparedStatement delete = connection.prepareStatement(deleteSql);
             PreparedStatement insert = connection.prepareStatement(insertSql);
             PreparedStatement evidence = connection.prepareStatement(evidenceSql)) {
            delete.setObject(1, migrationId);
            delete.setObject(2, aggregateId);
            delete.executeUpdate();
            insert.setObject(8, migrationId);
            if (batchStoredEvents(insert, events, 0) > 0) {
                insert.executeBatch();
            }
            evidence.setObject(1, migrationId);
            evidence.setObject(2, aggregateId);
            evidence.setInt(3, version);
            evidence.setLong(4, sourceSequence);
            evidence.executeUpdate();
        }
    }

    public long copyAndTransform(String targetTable, EventStreamUpcaster upcaster)
            throws SQLException {
        Objects.requireNonNull(upcaster, "upcaster");
        String quotedTargetTable = quoteTableName(targetTable);
        String selectSql = "SELECT " + SELECT_COLUMNS
                + " FROM events ORDER BY aggregate_id, sequence_number";
        String insertSql = "INSERT INTO " + quotedTargetTable + INSERT_EVENTS;

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (PreparedStatement selectStatement = connection.prepareStatement(
                    selectSql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
                 PreparedStatement insertStatement = connection.prepareStatement(insertSql)) {
                lockEmptyDestination(connection, quotedTargetTable);
                selectStatement.setFetchSize(INSERT_BATCH_SIZE);
                long insertedEvents = 0;
                int pendingEvents = 0;
                List<StoredEvent> stream = new ArrayList<>();
                UUID currentAggregateId = null;
                try (ResultSet resultSet = selectStatement.executeQuery()) {
                    while (resultSet.next()) {
                        StoredEvent event = readEvent(resultSet);
                        if (currentAggregateId != null
                                && !currentAggregateId.equals(event.aggregateId())) {
                            List<StoredEvent> transformed = transform(currentAggregateId, stream, upcaster);
                            pendingEvents = batchStoredEvents(insertStatement, transformed, pendingEvents);
                            insertedEvents += transformed.size();
                            stream.clear();
                        }
                        currentAggregateId = event.aggregateId();
                        stream.add(event);
                    }
                }
                if (!stream.isEmpty()) {
                    List<StoredEvent> transformed = transform(currentAggregateId, stream, upcaster);
                    pendingEvents = batchStoredEvents(insertStatement, transformed, pendingEvents);
                    insertedEvents += transformed.size();
                }
                if (pendingEvents > 0) {
                    insertStatement.executeBatch();
                }
                connection.commit();
                return insertedEvents;
            } catch (SQLException | RuntimeException exception) {
                rollback(connection, exception);
                throw exception;
            }
        }
    }

    private static void lockEmptyDestination(Connection connection, String table) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute("LOCK TABLE " + table + " IN SHARE ROW EXCLUSIVE MODE");
            try (ResultSet rows = statement.executeQuery("SELECT 1 FROM " + table + " LIMIT 1")) {
                if (rows.next()) {
                    throw new IllegalStateException("Copy-and-transform destination must be empty");
                }
            }
        }
    }

    private static List<StoredEvent> transform(
            UUID aggregateId, List<StoredEvent> source, EventStreamUpcaster upcaster) {
        List<StoredEvent> events = List.copyOf(upcaster.upcast(List.copyOf(source)));
        long sequenceNumber = 0;
        for (StoredEvent event : events) {
            if (!aggregateId.equals(event.aggregateId()) || event.sequenceNumber() != ++sequenceNumber
                    || event.version() < 1) {
                throw new IllegalArgumentException(
                        "A transformed stream must keep its aggregate ID, contiguous sequence numbers, and positive versions");
            }
        }
        return events;
    }

    private int batchStoredEvents(
            PreparedStatement statement, List<StoredEvent> events, int pendingEvents) throws SQLException {
        for (StoredEvent event : events) {
            statement.setObject(1, event.eventId());
            statement.setObject(2, event.aggregateId());
            statement.setLong(3, event.sequenceNumber());
            statement.setString(4, event.eventType());
            statement.setInt(5, event.version());
            statement.setObject(6, OffsetDateTime.ofInstant(event.timestamp(), ZoneOffset.UTC));
            statement.setString(7, toJson(event.data()));
            statement.addBatch();
            pendingEvents++;
            if (pendingEvents == INSERT_BATCH_SIZE) {
                statement.executeBatch();
                statement.clearBatch();
                pendingEvents = 0;
            }
        }
        return pendingEvents;
    }

    private static String quoteTableName(String tableName) {
        Objects.requireNonNull(tableName, "targetTable");
        String[] parts = tableName.split("\\.", -1);
        if (parts.length > 2
                || tableName.equalsIgnoreCase("events")
                || tableName.toLowerCase(Locale.ROOT).endsWith(".events")) {
            throw new IllegalArgumentException("targetTable must be a separate table name");
        }
        for (String part : parts) {
            if (part.length() > 63 || !part.matches("[a-z][a-z0-9_]*")) {
                throw new IllegalArgumentException("targetTable contains an invalid identifier");
            }
        }
        return Arrays.stream(parts)
                .map(part -> "\"" + part + "\"")
                .collect(Collectors.joining("."));
    }

    private static void rollback(Connection connection, Exception exception) {
        try {
            connection.rollback();
        } catch (SQLException rollbackException) {
            exception.addSuppressed(rollbackException);
        }
    }

    private void lockAggregate(Connection connection, UUID aggregateId) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
            statement.setString(1, aggregateId.toString());
            statement.execute();
        }
    }

    private long readLatestSequenceNumber(Connection connection, UUID aggregateId)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT COALESCE(MAX(sequence_number), 0) FROM events WHERE aggregate_id = ?")) {
            statement.setObject(1, aggregateId);
            try (ResultSet resultSet = statement.executeQuery()) {
                resultSet.next();
                return resultSet.getLong(1);
            }
        }
    }

    private List<StoredEvent> insertEvents(
            Connection connection,
            UUID aggregateId,
            long currentSequenceNumber,
            List<NewEvent> events) throws SQLException {
        String sql = "INSERT INTO events "
                + "(event_id, aggregate_id, sequence_number, event_type, version, timestamp, data)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?::jsonb)";
        List<StoredEvent> storedEvents = new ArrayList<>(events.size());

        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            long sequenceNumber = currentSequenceNumber;
            int pendingEvents = 0;
            for (NewEvent event : events) {
                sequenceNumber++;
                UUID eventId = UUID.randomUUID();
                Instant timestamp = Instant.now();
                bindInsert(statement, aggregateId, sequenceNumber, event, eventId, timestamp);
                statement.addBatch();
                pendingEvents++;
                storedEvents.add(new StoredEvent(
                        eventId,
                        aggregateId,
                        sequenceNumber,
                        event.eventType(),
                        event.version(),
                        timestamp,
                        event.data()));
                if (pendingEvents == INSERT_BATCH_SIZE) {
                    statement.executeBatch();
                    statement.clearBatch();
                    pendingEvents = 0;
                }
            }
            if (pendingEvents > 0) {
                statement.executeBatch();
            }
        }
        return List.copyOf(storedEvents);
    }

    private void bindInsert(
            PreparedStatement statement,
            UUID aggregateId,
            long sequenceNumber,
            NewEvent event,
            UUID eventId,
            Instant timestamp) throws SQLException {
        statement.setObject(1, eventId);
        statement.setObject(2, aggregateId);
        statement.setLong(3, sequenceNumber);
        statement.setString(4, event.eventType());
        statement.setInt(5, event.version());
        statement.setObject(6, OffsetDateTime.ofInstant(timestamp, ZoneOffset.UTC));
        statement.setString(7, toJson(event.data()));
    }

    private StoredEvent readEvent(ResultSet resultSet) throws SQLException {
        try {
            JsonNode data = objectMapper.readTree(resultSet.getString("data"));
            return new StoredEvent(
                    resultSet.getObject("event_id", UUID.class),
                    resultSet.getObject("aggregate_id", UUID.class),
                    resultSet.getLong("sequence_number"),
                    resultSet.getString("event_type"),
                    resultSet.getInt("version"),
                    resultSet.getTimestamp("timestamp").toInstant(),
                    data);
        } catch (JsonProcessingException exception) {
            throw new SQLException("Could not deserialize event data", exception);
        }
    }

    private String toJson(JsonNode data) throws SQLException {
        try {
            return objectMapper.writeValueAsString(data);
        } catch (JsonProcessingException exception) {
            throw new SQLException("Could not serialize event data", exception);
        }
    }

    @Override
    public void close() {
        if (ownedDataSource != null) {
            ownedDataSource.close();
        }
    }
}
