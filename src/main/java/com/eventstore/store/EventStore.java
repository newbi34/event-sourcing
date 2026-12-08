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
import java.util.UUID;
import java.util.stream.Collectors;
import javax.sql.DataSource;

public final class EventStore implements AutoCloseable {
    private static final String SELECT_COLUMNS = "event_id, aggregate_id, sequence_number, event_type, version, timestamp, data";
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
        Objects.requireNonNull(aggregateId, "aggregateId");
        if (afterSequenceNumber < 0) {
            throw new IllegalArgumentException("afterSequenceNumber cannot be negative");
        }

        String sql = "SELECT " + SELECT_COLUMNS
                + " FROM events WHERE aggregate_id = ? AND sequence_number > ?"
                + " ORDER BY sequence_number";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, aggregateId);
            statement.setLong(2, afterSequenceNumber);
            try (ResultSet resultSet = statement.executeQuery()) {
                List<StoredEvent> events = new ArrayList<>();
                while (resultSet.next()) {
                    events.add(readEvent(resultSet));
                }
                return List.copyOf(events);
            }
        }
    }

    public long copyAndTransform(String targetTable, EventStreamUpcaster upcaster)
            throws SQLException {
        Objects.requireNonNull(upcaster, "upcaster");
        String quotedTargetTable = quoteTableName(targetTable);
        String selectSql = "SELECT " + SELECT_COLUMNS
                + " FROM events ORDER BY aggregate_id, sequence_number";
        String insertSql = "INSERT INTO " + quotedTargetTable
                + " (event_id, aggregate_id, sequence_number, event_type, version, timestamp, data)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?::jsonb)";

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (PreparedStatement selectStatement = connection.prepareStatement(
                    selectSql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
                 PreparedStatement insertStatement = connection.prepareStatement(insertSql)) {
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
                            InsertBatchResult batchResult = insertTransformedStream(
                                    insertStatement, stream, upcaster, pendingEvents);
                            insertedEvents += batchResult.insertedEvents();
                            pendingEvents = batchResult.pendingEvents();
                            stream.clear();
                        }
                        currentAggregateId = event.aggregateId();
                        stream.add(event);
                    }
                }
                if (!stream.isEmpty()) {
                    InsertBatchResult batchResult = insertTransformedStream(
                            insertStatement, stream, upcaster, pendingEvents);
                    insertedEvents += batchResult.insertedEvents();
                    pendingEvents = batchResult.pendingEvents();
                }
                if (pendingEvents > 0) {
                    insertStatement.executeBatch();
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

    private InsertBatchResult insertTransformedStream(
            PreparedStatement statement,
            List<StoredEvent> stream,
            EventStreamUpcaster upcaster,
            int pendingEvents) throws SQLException {
        List<StoredEvent> transformedEvents = upcaster.upcast(List.copyOf(stream));
        for (StoredEvent event : transformedEvents) {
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
        return new InsertBatchResult(transformedEvents.size(), pendingEvents);
    }

    private String quoteTableName(String tableName) {
        Objects.requireNonNull(tableName, "targetTable");
        String[] parts = tableName.split("\\.", -1);
        if (parts.length > 2
                || tableName.equalsIgnoreCase("events")
                || tableName.toLowerCase(Locale.ROOT).endsWith(".events")) {
            throw new IllegalArgumentException("targetTable must be a separate table name");
        }
        for (String part : parts) {
            if (!part.matches("[a-z][a-z0-9_]*")) {
                throw new IllegalArgumentException("targetTable contains an invalid identifier");
            }
        }
        return Arrays.stream(parts)
                .map(part -> "\"" + part + "\"")
                .collect(Collectors.joining("."));
    }

    private record InsertBatchResult(long insertedEvents, int pendingEvents) {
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
