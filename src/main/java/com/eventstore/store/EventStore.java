package com.eventstore.store;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.eventstore.event.NewEvent;
import com.eventstore.event.StoredEvent;
import com.eventstore.generator.GeneratedAggregate;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public final class EventStore {
    private static final String SELECT_COLUMNS = "event_id, aggregate_id, sequence_number, event_type, version, timestamp, data";
    private static final int INSERT_BATCH_SIZE = 1_000;

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public EventStore(String jdbcUrl, String username, String password) {
        this.jdbcUrl = Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        this.username = Objects.requireNonNull(username, "username");
        this.password = Objects.requireNonNull(password, "password");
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

        try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password)) {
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

        try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password)) {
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
        try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password);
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
            for (NewEvent event : events) {
                sequenceNumber++;
                UUID eventId = UUID.randomUUID();
                Instant timestamp = Instant.now();
                bindInsert(statement, aggregateId, sequenceNumber, event, eventId, timestamp);
                statement.executeUpdate();
                storedEvents.add(new StoredEvent(
                        eventId,
                        aggregateId,
                        sequenceNumber,
                        event.eventType(),
                        event.version(),
                        timestamp,
                        event.data()));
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
}
