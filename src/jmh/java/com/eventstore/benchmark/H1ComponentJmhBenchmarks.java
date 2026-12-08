package com.eventstore.benchmark;

import com.eventstore.account.BankAccount;
import com.eventstore.config.DatabaseConfig;
import com.eventstore.event.NewEvent;
import com.eventstore.event.StoredEvent;
import com.eventstore.generator.EventGenerator;
import com.eventstore.generator.GeneratedAggregate;
import com.eventstore.store.EventStore;
import com.eventstore.upcasting.AccountEventUpcaster;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 10, time = 1)
@Fork(3)
public class H1ComponentJmhBenchmarks {
    @Benchmark
    public void readStreamFromPostgres(ReadState state, Blackhole blackhole)
            throws SQLException {
        blackhole.consume(state.eventStore.readStream(state.aggregateId, 0));
    }

    @Benchmark
    public void readAndReplayFromPostgres(ReadState state, Blackhole blackhole)
            throws SQLException {
        blackhole.consume(BankAccount.replay(
                state.aggregateId, state.eventStore.readStream(state.aggregateId, 0)).state());
    }

    @Benchmark
    public void appendStreamWithBatchedAppend(WriteState state, Blackhole blackhole)
            throws SQLException {
        blackhole.consume(state.eventStore.append(
                UUID.randomUUID(), 0, state.events));
    }

    @Benchmark
    public void appendStreamWithJdbcBatch(WriteState state, Blackhole blackhole)
            throws SQLException {
        GeneratedAggregate aggregate = new GeneratedAggregate(UUID.randomUUID(), state.source.events());
        blackhole.consume(state.eventStore.appendNewStreams(List.of(aggregate)));
    }

    @Benchmark
    public void checkLazyEvidenceHit(EvidenceState state, Blackhole blackhole)
            throws SQLException {
        blackhole.consume(state.hasEvidence(state.knownAggregateId));
    }

    @Benchmark
    public void checkLazyEvidenceMiss(EvidenceState state, Blackhole blackhole)
            throws SQLException {
        blackhole.consume(state.hasEvidence(state.unknownAggregateId));
    }

    @Benchmark
    public void checkLazyEvidenceStaleVersion(EvidenceState state, Blackhole blackhole)
            throws SQLException {
        blackhole.consume(state.hasEvidence(state.staleAggregateId));
    }

    @Benchmark
    public void lazyFirstReadTransformAndPersist(
            LazyFirstReadState state, Blackhole blackhole) throws SQLException {
        if (state.fixture.hasLazyEvidence(state.aggregateId, state.targetVersion)) {
            throw new IllegalStateException("Expected an untransformed aggregate");
        }
        List<StoredEvent> source = state.eventStore.readStream(state.aggregateId, 0);
        List<StoredEvent> transformed = state.upcaster.upcast(source);
        state.fixture.writeLazyResult(transformed, state.targetVersion);
        blackhole.consume(transformed);
    }

    @Benchmark
    public void lazyReadAfterEvidenceHit(
            LazyRepeatedReadState state, Blackhole blackhole) throws SQLException {
        if (!state.fixture.hasLazyEvidence(state.aggregateId, state.targetVersion)) {
            throw new IllegalStateException("Expected transformation evidence");
        }
        blackhole.consume(state.fixture.readTransformedEvents(state.aggregateId));
    }

    @Benchmark
    public void upcastT1(StreamUpcastState state, Blackhole blackhole) {
        blackhole.consume(state.upcaster.upcast(state.events));
    }

    @State(Scope.Thread)
    public static class ReadState {
        @Param({"100", "500", "1000", "5000", "10000"})
        public int eventsPerStream;

        private DatabaseFixture fixture;
        private EventStore eventStore;
        private UUID aggregateId;

        @Setup(Level.Trial)
        public void setUp() throws SQLException {
            fixture = DatabaseFixture.create();
            eventStore = fixture.eventStore;
            GeneratedAggregate aggregate = generateAggregate(eventsPerStream);
            aggregateId = aggregate.aggregateId();
            eventStore.appendNewStreams(List.of(aggregate));
        }

        @TearDown(Level.Trial)
        public void tearDown() throws SQLException {
            fixture.close();
        }
    }

    @State(Scope.Thread)
    public static class WriteState {
        @Param({"100", "500", "1000", "5000", "10000"})
        public int eventsPerStream;

        private DatabaseFixture fixture;
        private EventStore eventStore;
        private GeneratedAggregate source;
        private List<NewEvent> events;

        @Setup(Level.Trial)
        public void setUp() throws SQLException {
            fixture = DatabaseFixture.create();
            eventStore = fixture.eventStore;
            source = generateAggregate(eventsPerStream);
            events = source.events();
        }

        @Setup(Level.Iteration)
        public void clearIterationData() throws SQLException {
            fixture.truncateEvents();
        }

        @TearDown(Level.Trial)
        public void tearDown() throws SQLException {
            fixture.close();
        }
    }

    @State(Scope.Thread)
    public static class EvidenceState {
        private DatabaseFixture fixture;
        private UUID knownAggregateId;
        private UUID unknownAggregateId;
        private UUID staleAggregateId;
        private int version;

        @Setup(Level.Trial)
        public void setUp() throws SQLException {
            fixture = DatabaseFixture.create();
            knownAggregateId = UUID.nameUUIDFromBytes(
                    "jmh-known-lazy-evidence".getBytes(StandardCharsets.UTF_8));
            unknownAggregateId = UUID.nameUUIDFromBytes(
                    "jmh-unknown-lazy-evidence".getBytes(StandardCharsets.UTF_8));
            staleAggregateId = UUID.nameUUIDFromBytes(
                    "jmh-stale-lazy-evidence".getBytes(StandardCharsets.UTF_8));
            version = 2;
            fixture.createEvidenceTable(knownAggregateId, version, staleAggregateId, version - 1);
        }

        private boolean hasEvidence(UUID aggregateId) throws SQLException {
            return fixture.hasLazyEvidence(aggregateId, version);
        }

        @TearDown(Level.Trial)
        public void tearDown() throws SQLException {
            fixture.close();
        }
    }

    @State(Scope.Thread)
    public static class LazyFirstReadState {
        @Param({"100", "500", "1000", "5000", "10000"})
        public int eventsPerStream;

        private DatabaseFixture fixture;
        private EventStore eventStore;
        private UUID aggregateId;
        private int targetVersion;
        private AccountEventUpcaster upcaster;

        @Setup(Level.Trial)
        public void setUp() throws SQLException {
            fixture = DatabaseFixture.create();
            fixture.createLazyTables();
            eventStore = fixture.eventStore;
            GeneratedAggregate source = generateAggregate(eventsPerStream);
            aggregateId = source.aggregateId();
            targetVersion = 2;
            upcaster = new AccountEventUpcaster(
                    AccountEventUpcaster.Transformation.T1_ADD_OWNER_EMAIL);
            eventStore.appendNewStreams(List.of(source));
        }

        @Setup(Level.Invocation)
        public void clearPreviousLazyResult() throws SQLException {
            fixture.truncateLazyData();
        }

        @TearDown(Level.Trial)
        public void tearDown() throws SQLException {
            fixture.close();
        }
    }

    @State(Scope.Thread)
    public static class LazyRepeatedReadState {
        @Param({"100", "500", "1000", "5000", "10000"})
        public int eventsPerStream;

        private DatabaseFixture fixture;
        private UUID aggregateId;
        private int targetVersion;

        @Setup(Level.Trial)
        public void setUp() throws SQLException {
            fixture = DatabaseFixture.create();
            fixture.createLazyTables();
            GeneratedAggregate source = generateAggregate(eventsPerStream);
            aggregateId = source.aggregateId();
            targetVersion = 2;
            fixture.eventStore.appendNewStreams(List.of(source));
            List<StoredEvent> transformed = new AccountEventUpcaster(
                    AccountEventUpcaster.Transformation.T1_ADD_OWNER_EMAIL)
                    .upcast(fixture.eventStore.readStream(aggregateId, 0));
            fixture.writeLazyResult(transformed, targetVersion);
        }

        @TearDown(Level.Trial)
        public void tearDown() throws SQLException {
            fixture.close();
        }
    }

    @State(Scope.Thread)
    public static class StreamUpcastState {
        @Param({"100", "500", "1000", "5000", "10000"})
        public int eventsPerStream;

        private AccountEventUpcaster upcaster;
        private List<StoredEvent> events;

        @Setup(Level.Trial)
        public void setUp() {
            events = toStoredEvents(generateAggregate(eventsPerStream));
            upcaster = new AccountEventUpcaster(
                    AccountEventUpcaster.Transformation.T1_ADD_OWNER_EMAIL);
        }
    }

    private static GeneratedAggregate generateAggregate(int eventsPerStream) {
        return EventGenerator.generateEvents(
                EventGenerator.DEFAULT_SEED, 1, eventsPerStream).iterator().next();
    }

    private static List<StoredEvent> toStoredEvents(GeneratedAggregate aggregate) {
        Instant baseTimestamp = Instant.parse("2026-01-01T00:00:00Z");
        return java.util.stream.IntStream.range(0, aggregate.events().size())
                .mapToObj(index -> {
                    NewEvent event = aggregate.events().get(index);
                    long sequence = index + 1L;
                    UUID eventId = UUID.nameUUIDFromBytes(
                            (aggregate.aggregateId() + ":" + sequence)
                                    .getBytes(StandardCharsets.UTF_8));
                    return new StoredEvent(
                            eventId,
                            aggregate.aggregateId(),
                            sequence,
                            event.eventType(),
                            event.version(),
                            baseTimestamp.plusSeconds(sequence),
                            event.data());
                })
                .toList();
    }

    private static final class DatabaseFixture {
        private final String schemaName;
        private final String jdbcUrl;
        private final String username;
        private final String password;
        private final HikariDataSource dataSource;
        private final EventStore eventStore;
        private final ObjectMapper objectMapper = new ObjectMapper();

        private DatabaseFixture(
                String schemaName,
                String jdbcUrl,
                String username,
                String password,
                HikariDataSource dataSource) {
            this.schemaName = schemaName;
            this.jdbcUrl = jdbcUrl;
            this.username = username;
            this.password = password;
            this.dataSource = dataSource;
            this.eventStore = new EventStore(dataSource);
        }

        private static DatabaseFixture create() throws SQLException {
            DatabaseConfig config = DatabaseConfig.load();
            String schemaName = "jmh_" + UUID.randomUUID().toString().replace("-", "");
            String qualifiedEventsTable = schemaName + ".events";
            boolean schemaCreated = false;
            try (Connection connection = DriverManager.getConnection(
                    config.jdbcUrl(), config.username(), config.password());
                 Statement statement = connection.createStatement()) {
                statement.execute("CREATE SCHEMA " + schemaName);
                schemaCreated = true;
                statement.execute("CREATE TABLE " + qualifiedEventsTable + " ("
                        + "event_id UUID PRIMARY KEY, "
                        + "aggregate_id UUID NOT NULL, "
                        + "sequence_number BIGINT NOT NULL, "
                        + "event_type VARCHAR(100) NOT NULL, "
                        + "version INTEGER NOT NULL, "
                        + "timestamp TIMESTAMPTZ NOT NULL, "
                        + "data JSONB NOT NULL, "
                        + "UNIQUE (aggregate_id, sequence_number))");
            } catch (SQLException exception) {
                if (schemaCreated) {
                    dropSchema(config.jdbcUrl(), config.username(), config.password(), schemaName,
                            exception);
                }
                throw exception;
            }
            String jdbcUrl = config.jdbcUrl() + "&currentSchema=" + schemaName;
            HikariConfig poolConfig = new HikariConfig();
            poolConfig.setJdbcUrl(jdbcUrl);
            poolConfig.setUsername(config.username());
            poolConfig.setPassword(config.password());
            poolConfig.setMaximumPoolSize(1);
            HikariDataSource dataSource;
            try {
                dataSource = new HikariDataSource(poolConfig);
            } catch (RuntimeException exception) {
                dropSchema(config.jdbcUrl(), config.username(), config.password(), schemaName,
                        exception);
                throw exception;
            }
            return new DatabaseFixture(
                    schemaName, jdbcUrl, config.username(), config.password(), dataSource);
        }

        private Connection openConnection() throws SQLException {
            return dataSource.getConnection();
        }

        private void truncateEvents() throws SQLException {
            try (Connection connection = openConnection();
                 Statement statement = connection.createStatement()) {
                statement.execute("TRUNCATE TABLE events");
            }
        }

        private void createEvidenceTable(
                UUID aggregateId, int version, UUID staleAggregateId, int staleVersion)
                throws SQLException {
            try (Connection connection = openConnection();
                 Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE lazy_transform_evidence ("
                        + "aggregate_id UUID PRIMARY KEY, "
                        + "version INTEGER NOT NULL)");
            }
            try (Connection connection = openConnection();
                 PreparedStatement statement = connection.prepareStatement(
                         "INSERT INTO lazy_transform_evidence (aggregate_id, version) "
                                 + "VALUES (?, ?)")) {
                statement.setObject(1, aggregateId);
                statement.setInt(2, version);
                statement.executeUpdate();
            }
            try (Connection connection = openConnection();
                 PreparedStatement statement = connection.prepareStatement(
                         "INSERT INTO lazy_transform_evidence (aggregate_id, version) "
                                 + "VALUES (?, ?)")) {
                statement.setObject(1, staleAggregateId);
                statement.setInt(2, staleVersion);
                statement.executeUpdate();
            }
        }

        private void createLazyTables() throws SQLException {
            try (Connection connection = openConnection();
                 Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE lazy_transformed_events ("
                        + "event_id UUID PRIMARY KEY, "
                        + "aggregate_id UUID NOT NULL, "
                        + "sequence_number BIGINT NOT NULL, "
                        + "event_type VARCHAR(100) NOT NULL, "
                        + "version INTEGER NOT NULL, "
                        + "timestamp TIMESTAMPTZ NOT NULL, "
                        + "data JSONB NOT NULL, "
                        + "UNIQUE (aggregate_id, sequence_number))");
                statement.execute("CREATE TABLE lazy_transform_evidence ("
                        + "aggregate_id UUID PRIMARY KEY, "
                        + "version INTEGER NOT NULL)");
            }
        }

        private void truncateLazyData() throws SQLException {
            try (Connection connection = openConnection();
                 Statement statement = connection.createStatement()) {
                statement.execute("TRUNCATE TABLE lazy_transformed_events, "
                        + "lazy_transform_evidence");
            }
        }

        private boolean hasLazyEvidence(UUID aggregateId, int version) throws SQLException {
            String sql = "SELECT 1 FROM lazy_transform_evidence "
                    + "WHERE aggregate_id = ? AND version = ?";
            try (Connection connection = openConnection();
                 PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setObject(1, aggregateId);
                statement.setInt(2, version);
                try (ResultSet resultSet = statement.executeQuery()) {
                    return resultSet.next();
                }
            }
        }

        private void writeLazyResult(List<StoredEvent> events, int version)
                throws SQLException {
            String eventSql = "INSERT INTO lazy_transformed_events "
                    + "(event_id, aggregate_id, sequence_number, event_type, version, timestamp, data)"
                    + " VALUES (?, ?, ?, ?, ?, ?, ?::jsonb)";
            String evidenceSql = "INSERT INTO lazy_transform_evidence (aggregate_id, version) "
                    + "VALUES (?, ?)";
            try (Connection connection = openConnection()) {
                connection.setAutoCommit(false);
                try (PreparedStatement eventStatement = connection.prepareStatement(eventSql);
                     PreparedStatement evidenceStatement = connection.prepareStatement(evidenceSql)) {
                    for (StoredEvent event : events) {
                        eventStatement.setObject(1, event.eventId());
                        eventStatement.setObject(2, event.aggregateId());
                        eventStatement.setLong(3, event.sequenceNumber());
                        eventStatement.setString(4, event.eventType());
                        eventStatement.setInt(5, event.version());
                        eventStatement.setObject(6,
                                OffsetDateTime.ofInstant(event.timestamp(), ZoneOffset.UTC));
                        try {
                            eventStatement.setString(
                                    7, objectMapper.writeValueAsString(event.data()));
                        } catch (JsonProcessingException exception) {
                            throw new SQLException("Could not serialize transformed event", exception);
                        }
                        eventStatement.addBatch();
                    }
                    eventStatement.executeBatch();
                    evidenceStatement.setObject(1, events.get(0).aggregateId());
                    evidenceStatement.setInt(2, version);
                    evidenceStatement.executeUpdate();
                    connection.commit();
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

        private List<StoredEvent> readTransformedEvents(UUID aggregateId) throws SQLException {
            String sql = "SELECT event_id, aggregate_id, sequence_number, event_type, version, "
                    + "timestamp, data FROM lazy_transformed_events "
                    + "WHERE aggregate_id = ? ORDER BY sequence_number";
            try (Connection connection = openConnection();
                 PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setObject(1, aggregateId);
                try (ResultSet resultSet = statement.executeQuery()) {
                    List<StoredEvent> events = new ArrayList<>();
                    while (resultSet.next()) {
                        JsonNode data;
                        try {
                            data = objectMapper.readTree(resultSet.getString("data"));
                        } catch (JsonProcessingException exception) {
                            throw new SQLException("Could not deserialize transformed event", exception);
                        }
                        events.add(new StoredEvent(
                                resultSet.getObject("event_id", UUID.class),
                                resultSet.getObject("aggregate_id", UUID.class),
                                resultSet.getLong("sequence_number"),
                                resultSet.getString("event_type"),
                                resultSet.getInt("version"),
                                resultSet.getTimestamp("timestamp").toInstant(),
                                data));
                    }
                    return List.copyOf(events);
                }
            }
        }

        private void close() throws SQLException {
            dataSource.close();
            try (Connection connection = DriverManager.getConnection(
                    jdbcUrl, username, password);
                 Statement statement = connection.createStatement()) {
                statement.execute("DROP SCHEMA " + schemaName + " CASCADE");
            }
        }

        private static void dropSchema(
                String jdbcUrl,
                String username,
                String password,
                String schemaName,
                Exception originalException) {
            try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password);
                 Statement statement = connection.createStatement()) {
                statement.execute("DROP SCHEMA IF EXISTS " + schemaName + " CASCADE");
            } catch (SQLException cleanupException) {
                originalException.addSuppressed(cleanupException);
            }
        }
    }
}
