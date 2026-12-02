package com.eventstore.benchmark;

import com.eventstore.account.BankAccount;
import com.eventstore.event.NewEvent;
import com.eventstore.event.StoredEvent;
import com.eventstore.generator.EventGenerator;
import com.eventstore.generator.GeneratedAggregate;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 10, time = 1)
@Fork(3)
public class H1JmhBenchmarks {
    @Benchmark
    public void deserializePayloads(DeserializationState state, Blackhole blackhole)
            throws IOException {
        List<JsonNode> payloads = new ArrayList<>(state.serializedPayloads.size());
        for (String serializedPayload : state.serializedPayloads) {
            payloads.add(state.objectMapper.readTree(serializedPayload));
        }
        blackhole.consume(payloads);
    }

    @Benchmark
    public void upcastEvents(MicrobenchmarkState state, Blackhole blackhole) {
        blackhole.consume(applyUpcastingSteps(state.sourceEvents, state.chainDepth));
    }

    @Benchmark
    @OperationsPerInvocation(1_000)
    public void reconstructSample(ReconstructionState state, Blackhole blackhole)
            throws IOException {
        for (SerializedStream source : state.streams) {
            List<StoredEvent> deserialized = state.deserializeSource(source);
            List<StoredEvent> upcasted = applyUpcastingSteps(deserialized, state.chainDepth);
            blackhole.consume(BankAccount.replay(source.aggregateId(), upcasted).state());
        }
    }

    private static List<StoredEvent> applyUpcastingSteps(
            List<StoredEvent> source, int chainDepth) {
        List<StoredEvent> current = source;
        for (int step = 1; step <= chainDepth; step++) {
            List<StoredEvent> transformed = new ArrayList<>(current.size());
            for (StoredEvent event : current) {
                ObjectNode data = (ObjectNode) event.data().deepCopy();
                data.put("_benchmarkStep", step);
                transformed.add(new StoredEvent(
                        event.eventId(),
                        event.aggregateId(),
                        event.sequenceNumber(),
                        event.eventType(),
                        event.version() + 1,
                        event.timestamp(),
                        data));
            }
            current = transformed;
        }
        return current;
    }

    private static List<StoredEvent> toStoredEvents(GeneratedAggregate aggregate) {
        Instant timestamp = Instant.parse("2026-01-01T00:00:00Z");
        List<StoredEvent> events = new ArrayList<>(aggregate.events().size());
        for (int index = 0; index < aggregate.events().size(); index++) {
            NewEvent event = aggregate.events().get(index);
            events.add(new StoredEvent(
                    eventIdFor(aggregate.aggregateId(), index + 1L),
                    aggregate.aggregateId(),
                    index + 1L,
                    event.eventType(),
                    event.version(),
                    timestamp.plusSeconds(index + 1L),
                    event.data()));
        }
        return List.copyOf(events);
    }

    private static List<String> serializePayloads(
            ObjectMapper objectMapper, List<StoredEvent> events) throws IOException {
        List<String> payloads = new ArrayList<>(events.size());
        for (StoredEvent event : events) {
            payloads.add(objectMapper.writeValueAsString(event.data()));
        }
        return List.copyOf(payloads);
    }

    private static SerializedStream serializeAggregate(
            ObjectMapper objectMapper, GeneratedAggregate aggregate) throws IOException {
        String[] eventTypes = new String[aggregate.events().size()];
        String[] payloads = new String[aggregate.events().size()];
        for (int index = 0; index < aggregate.events().size(); index++) {
            NewEvent event = aggregate.events().get(index);
            eventTypes[index] = event.eventType();
            payloads[index] = objectMapper.writeValueAsString(event.data());
        }
        return new SerializedStream(aggregate.aggregateId(), eventTypes, payloads);
    }

    private static GeneratedAggregate generateAggregate(int eventsPerStream) {
        return EventGenerator.generateEvents(
                EventGenerator.DEFAULT_SEED, 1, eventsPerStream).iterator().next();
    }

    private static UUID eventIdFor(UUID aggregateId, long sequence) {
        return UUID.nameUUIDFromBytes(
                (aggregateId + ":" + sequence).getBytes(StandardCharsets.UTF_8));
    }

    @State(Scope.Thread)
    public static class DeserializationState {
        @Param({"100", "500", "1000", "5000", "10000"})
        public int eventsPerStream;

        private final ObjectMapper objectMapper = new ObjectMapper();
        private List<String> serializedPayloads;

        @Setup(Level.Trial)
        public void setUp() throws IOException {
            GeneratedAggregate aggregate = generateAggregate(eventsPerStream);
            serializedPayloads = serializePayloads(
                    objectMapper, toStoredEvents(aggregate));
        }
    }

    @State(Scope.Thread)
    public static class MicrobenchmarkState {
        @Param({"100", "500", "1000", "5000", "10000"})
        public int eventsPerStream;

        @Param({"0", "1", "3", "6", "9"})
        public int chainDepth;

        private final ObjectMapper objectMapper = new ObjectMapper();
        private List<StoredEvent> sourceEvents;
        private List<String> serializedPayloads;

        @Setup(Level.Trial)
        public void setUp() throws IOException {
            GeneratedAggregate aggregate = generateAggregate(eventsPerStream);
            sourceEvents = toStoredEvents(aggregate);
            serializedPayloads = serializePayloads(objectMapper, sourceEvents);
        }
    }

    @State(Scope.Thread)
    public static class ReconstructionState {
        @Param({"100", "500", "1000", "5000", "10000"})
        public int eventsPerStream;

        @Param({"0", "3", "9"})
        public int chainDepth;

        private final ObjectMapper objectMapper = new ObjectMapper();
        private List<SerializedStream> streams;

        @Setup(Level.Trial)
        public void setUp() throws IOException {
            List<SerializedStream> sample = new ArrayList<>(1_000);
            for (GeneratedAggregate aggregate : EventGenerator.generateSampleEvents(
                    EventGenerator.DEFAULT_SEED,
                    EventGenerator.DEFAULT_AGGREGATE_COUNT,
                    1_000,
                    eventsPerStream)) {
                sample.add(serializeAggregate(objectMapper, aggregate));
            }
            streams = List.copyOf(sample);
        }

        private List<StoredEvent> deserializeSource(SerializedStream source)
                throws IOException {
            List<StoredEvent> events = new ArrayList<>(source.payloads().length);
            Instant timestamp = Instant.parse("2026-01-01T00:00:00Z");
            for (int index = 0; index < source.payloads().length; index++) {
                long sequence = index + 1L;
                JsonNode data = objectMapper.readTree(source.payloads()[index]);
                events.add(new StoredEvent(
                        eventIdFor(source.aggregateId(), sequence),
                        source.aggregateId(),
                        sequence,
                        source.eventTypes()[index],
                        1,
                        timestamp,
                        data));
            }
            return events;
        }
    }

    private record SerializedStream(
            UUID aggregateId, String[] eventTypes, String[] payloads) {
    }
}
