package com.eventstore.experiment;

import com.eventstore.account.AccountEventSchema;
import com.eventstore.account.BankAccount;
import com.eventstore.account.BankAccountState;
import com.eventstore.event.NewEvent;
import com.eventstore.event.StoredEvent;
import com.eventstore.generator.EventGenerator;
import com.eventstore.generator.GeneratedAggregate;
import com.eventstore.store.EventStore;
import com.eventstore.upcasting.AccountEventUpcaster;
import com.eventstore.upcasting.EventStreamUpcaster;
import com.eventstore.upcasting.OptionalAttributeUpcasting;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryType;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.UUID;

import static com.eventstore.account.AccountEventSchema.COMPATIBLE;
import static com.eventstore.experiment.ExperimentCase.Strategy.COPY_AND_TRANSFORM;
import static com.eventstore.experiment.ExperimentCase.Strategy.LAZY_TRANSFORMATION;
import static com.eventstore.generator.EventGenerator.DEFAULT_SEED;

final class ExperimentTrial {
    private static final List<String> OPTIONAL_ATTRIBUTES = OptionalAttributeUpcasting.attributes();
    private static final int POSTHOC_MIGRATION_ID = 1;
    private final ExperimentCase test;
    private final ExperimentRunner.Settings settings;
    private final EventStore store;
    private final ExperimentTables tables;
    private final List<UUID> accounts = new ArrayList<>();
    private final Map<UUID, ExperimentTables.Expected> expected = new HashMap<>();
    private final int effectiveLength;
    private final long importNs;
    private final long sourceEvents;
    private final int[] accesses;
    private final AccountEventSchema schema;
    private final boolean integerMigrationId;

    ExperimentTrial(ExperimentCase test, ExperimentRunner.Settings settings, EventStore store, Statement sql)
            throws SQLException {
        this.test = test;
        this.settings = settings;
        this.store = store;
        tables = new ExperimentTables(sql);
        integerMigrationId = settings.posthoc() && (test.suite().equals("h3") || test.suite().equals("rq1"));
        if (integerMigrationId) {
            tables.useIntegerMigrationIds();
        }
        schema = switch (test.strategy()) {
            case WEAK_SCHEMA -> AccountEventSchema.WEAK_SCHEMA;
            case VERSIONED_EVENTS -> AccountEventSchema.ADDITIVE_VERSIONED_EVENTS;
            default -> COMPATIBLE;
        };
        int count = settings.smoke() ? Math.min(4, test.aggregates()) : test.aggregates();
        effectiveLength = settings.smoke() ? Math.min(test.events(), Math.max(100, 2 * test.snapshotInterval()))
                : test.events();
        long start = System.nanoTime();
        sourceEvents = store.appendNewStreams(() -> java.util.stream.StreamSupport
                .stream(fixtures(count).spliterator(), false)
                .map(this::recordFixture).iterator());
        importNs = elapsed(start);
        accesses = accessOrder(count);
        // The reference uses the original fixtures even when the import writes native versions.
        for (GeneratedAggregate aggregate : fixtures(count)) {
            UUID id = aggregate.aggregateId();
            List<StoredEvent> original = new ArrayList<>(aggregate.events().size());
            for (NewEvent event : aggregate.events()) {
                long sequence = original.size() + 1L;
                original.add(new StoredEvent(new UUID(0, sequence), id, sequence,
                        event.eventType(), event.version(), Instant.EPOCH, event.data()));
            }
            expected.put(id, tables.project(id, original, COMPATIBLE));
        }
    }

    private Iterable<GeneratedAggregate> fixtures(int count) {
        return switch (test.suite()) {
            case "h1", "h7" -> EventGenerator.generateSampleEvents(DEFAULT_SEED, test.population(), count, effectiveLength);
            case "h4" -> EventGenerator.generateVariableLengthEvents(DEFAULT_SEED, count, effectiveLength);
            default -> test.window() > 0
                    ? EventGenerator.generateEvents(DEFAULT_SEED, count, effectiveLength, test.window())
                    : EventGenerator.generateEvents(DEFAULT_SEED, count, effectiveLength);
        };
    }

    private GeneratedAggregate recordFixture(GeneratedAggregate aggregate) {
        int firstVersion = 1 + accounts.size() % test.versions();
        accounts.add(aggregate.aggregateId());
        if (test.change() == ExperimentCase.Change.RENAME) {
            List<NewEvent> events = new ArrayList<>(aggregate.events().size());
            for (NewEvent event : aggregate.events()) {
                ObjectNode data = event.data().deepCopy();
                data.putNull(EqualLengthRenaming.field(1));
                events.add(new NewEvent(event.eventType(), event.version(), data));
            }
            return new GeneratedAggregate(aggregate.aggregateId(), events);
        }
        if (!test.writesNativeVersions()) {
            return aggregate;
        }
        List<NewEvent> events = new ArrayList<>(aggregate.events().size());
        for (int i = 0; i < aggregate.events().size(); i++) {
            NewEvent event = aggregate.events().get(i);
            int revision = firstVersion + i * (test.versions() - firstVersion + 1) / aggregate.events().size();
            ObjectNode data = event.data().deepCopy();
            int attributes = revision - 1;
            if (test.change() == ExperimentCase.Change.T1 && revision > 1) {
                if (event.eventType().equals("AccountOpened")) {
                    data.putNull("ownerEmail");
                } else if (event.eventType().equals("AccountContactDetailsChanged")) {
                    data.set("ownerEmail", data.get("email"));
                }
                attributes--;
            }
            for (int index = 0; index < attributes; index++) {
                data.putNull(OPTIONAL_ATTRIBUTES.get(index));
            }
            int envelopeVersion = test.strategy() == ExperimentCase.Strategy.WEAK_SCHEMA ? 1 : revision;
            events.add(new NewEvent(event.eventType(), envelopeVersion, data));
        }
        return new GeneratedAggregate(aggregate.aggregateId(), events);
    }

    private int[] accessOrder(int count) {
        if (test.distribution() == ExperimentCase.Distribution.FULL) {
            return java.util.stream.IntStream.range(0, count).toArray();
        }
        int[] order = new int[Math.max(1, (int) Math.round(test.accessesPerAccount() * count))];
        var random = new SplittableRandom(DEFAULT_SEED);
        if (test.distribution() == ExperimentCase.Distribution.UNIFORM) {
            Arrays.setAll(order, ignored -> random.nextInt(count));
            return order;
        }
        double[] cumulative = new double[count];
        for (int i = 0; i < count; i++) {
            cumulative[i] = (i == 0 ? 0 : cumulative[i - 1]) + 1.0 / (i + 1);
        }
        for (int i = 0; i < order.length; i++) {
            int rank = Arrays.binarySearch(cumulative, random.nextDouble(cumulative[count - 1]));
            order[i] = rank >= 0 ? rank + 1 : -rank - 1;
        }
        return order;
    }

    Map<String, Object> metadata(boolean warmup, int repetition) {
        return Map.ofEntries(
                Map.entry("case", test.id()), Map.entry("suite", test.suite()),
                Map.entry("strategy", test.strategy()), Map.entry("versions", test.versions()),
                Map.entry("analysisPhase", settings.posthoc() ? "posthoc" : "primary"),
                Map.entry("migrationIdType", integerMigrationId ? "integer" : "text"),
                Map.entry("repetition", repetition), Map.entry("warmup", warmup),
                Map.entry("aggregates", accounts.size()), Map.entry("nominalEventsPerStream", test.events()),
                Map.entry("effectiveEventsPerStream", effectiveLength), Map.entry("sourceEvents", sourceEvents),
                Map.entry("accessesPerCycle", accesses.length), Map.entry("importNs", importNs));
    }

    void run(Map<String, Long> metrics) throws SQLException, IOException {
        tables.reset();
        for (UUID account : accounts) {
            store.readStream(account, 0);
        }
        metrics.put("storage_before_bytes", tables.relationBytes());
        var heapPools = ManagementFactory.getMemoryPoolMXBeans().stream()
                .filter(pool -> pool.getType() == MemoryType.HEAP && pool.isValid()).toList();
        heapPools.forEach(java.lang.management.MemoryPoolMXBean::resetPeakUsage);
        var transformation = new Transformation(test);
        ExperimentTables.Reader reader = reader(transformation);

        if (test.snapshotInterval() > 0) {
            long start = System.nanoTime();
            long count = tables.buildSnapshots(accounts, store::readStream, COMPATIBLE, test.snapshotInterval());
            metrics.put("snapshot_original_build_ns", elapsed(start));
            metrics.put("original_snapshots", count);
        }
        long migration = migrate(metrics, transformation);
        if (test.snapshotInterval() > 0) {
            long start = System.nanoTime();
            tables.clearSnapshots();
            metrics.put("snapshot_invalidate_ns", elapsed(start));
            start = System.nanoTime();
            long count = tables.buildSnapshots(accounts, reader, schema, test.snapshotInterval());
            metrics.put("snapshot_rebuild_ns", elapsed(start));
            metrics.put("rebuilt_snapshots", count);
            metrics.put("migration_plus_snapshot_rebuild_ns",
                    migration + metrics.get("snapshot_invalidate_ns") + metrics.get("snapshot_rebuild_ns"));
        }
        if (test.strategy() == COPY_AND_TRANSFORM && test.suite().equals("h7")) {
            long initialRebuild = rebuildProjections(reader);
            metrics.put("initial_projection_ns", initialRebuild);
            migration += initialRebuild;
            tables.checkProjectionTables(expected);
        }
        if (test.strategy() == COPY_AND_TRANSFORM) {
            for (UUID account : accounts) {
                reader.read(account, 0);
            }
        }
        metrics.put("startup_ns", migration);

        Map<UUID, BankAccountState> reconstructed = Map.of();
        int cycles = test.suite().equals("h2") || test.suite().equals("h7") ? settings.cycles() : 1;
        long cumulative = migration;
        for (int cycle = 1; cycle <= cycles; cycle++) {
            String prefix = "cycle_" + cycle + "_";
            reconstructed = reconstruct(reader, prefix, metrics);
            long projectionNs = test.timesProjections() ? rebuildProjections(reader) : 0;
            if (test.timesProjections()) {
                metrics.put(prefix + "projection_ns", projectionNs);
                tables.checkProjectionTables(expected);
            }
            cumulative += metrics.get(prefix + "reconstruct_ns") + projectionNs;
            metrics.put(prefix + "cumulative_ns", cumulative);
        }
        metrics.put("transform_ns", transformation.nanos);
        metrics.put("transform_calls", transformation.calls);
        metrics.put("transformed_events", transformation.events);
        metrics.put("merge_buffer_peak_events", (long) transformation.peak);
        if (test.window() > 0 && transformation.peak > test.window()) {
            throw new IllegalStateException("T4 buffer exceeded its configured window");
        }
        metrics.put("accessed_aggregates", (long) reconstructed.size());
        metrics.put("accessed_aggregates_basis_points", 10_000L * reconstructed.size() / accounts.size());
        metrics.put("storage_after_bytes", tables.relationBytes());
        if (integerMigrationId || test.change() == ExperimentCase.Change.RENAME) {
            tables.recordStorageBreakdown(metrics, test.change() == ExperimentCase.Change.RENAME);
        }
        metrics.put("heap_pool_peak_sum_bytes",
                heapPools.stream().mapToLong(pool -> pool.getPeakUsage().getUsed()).sum());
        if (test.strategy() == LAZY_TRANSFORMATION) {
            long cached = tables.scalar("SELECT count(*) FROM lazy_transform_evidence");
            if (cached != reconstructed.size()) {
                throw new IllegalStateException("Lazy cache must contain exactly the accessed aggregates");
            }
            metrics.put("cached_aggregates", cached);
            long cachedEvents = tables.scalar("SELECT count(*) FROM lazy_transformed_events");
            metrics.put("cached_event_rows", cachedEvents);
            metrics.put("lazy_rows_written", cachedEvents + cached);
        }
        long start = System.nanoTime();
        try {
            validateStreams(reader, transformation.delegate, reconstructed);
        } finally {
            metrics.put("verification_ns", elapsed(start));
        }
    }

    private long migrate(Map<String, Long> metrics, Transformation transformation) throws SQLException {
        long duration = 0;
        if (test.strategy() == COPY_AND_TRANSFORM) {
            long start = System.nanoTime();
            long events = store.copyAndTransform("copied_events", transformation);
            duration = elapsed(start);
            metrics.put("copied_events", events);
            metrics.put("storage_after_migration_bytes", tables.relationBytes());
        }
        metrics.put("migration_ns", duration);
        return duration;
    }

    private ExperimentTables.Reader reader(EventStreamUpcaster transformation) {
        return switch (test.strategy()) {
            case WEAK_SCHEMA, VERSIONED_EVENTS -> store::readStream;
            case UPCASTING -> (id, offset) -> transformation.upcast(store.readStream(id, offset));
            case COPY_AND_TRANSFORM -> (id, offset) -> store.readCopiedStream("copied_events", id, offset);
            case LAZY_TRANSFORMATION -> (id, offset) -> readLazy(id, offset, transformation);
        };
    }

    private List<StoredEvent> readLazy(UUID id, long offset, EventStreamUpcaster transformation) throws SQLException {
        return integerMigrationId
                ? store.readStreamLazily(id, offset, POSTHOC_MIGRATION_ID, test.versions(), transformation)
                : store.readStreamLazily(id, offset, test.id(), test.versions(), transformation);
    }

    private Map<UUID, BankAccountState> reconstruct(
            ExperimentTables.Reader reader, String prefix, Map<String, Long> metrics) throws SQLException, IOException {
        Map<UUID, BankAccountState> states = new HashMap<>();
        long[] samples = new long[accesses.length];
        long[] firstReads = new long[Math.min(accounts.size(), accesses.length)];
        int firstCount = 0;
        long firstNs = 0;
        long repeatNs = 0;
        long readNs = 0;
        long replayed = 0;
        long start = System.nanoTime();
        for (int i = 0; i < accesses.length; i++) {
            UUID id = accounts.get(accesses[i]);
            long request = System.nanoTime();
            BankAccountState snapshot = test.snapshotInterval() > 0 ? tables.readSnapshot(id) : null;
            List<StoredEvent> stream = reader.read(id, snapshot == null ? 0 : snapshot.sequenceNumber());
            readNs += elapsed(request);
            BankAccountState state = snapshot == null ? BankAccount.replay(id, stream, schema).state()
                    : BankAccount.replayFrom(snapshot, stream, schema).state();
            long duration = elapsed(request);
            samples[i] = duration;
            if (states.put(id, state) == null) {
                firstReads[firstCount++] = duration;
                firstNs += duration;
            } else {
                repeatNs += duration;
            }
            replayed += stream.size();
        }
        long duration = elapsed(start);
        metrics.put(prefix + "reconstruct_ns", duration);
        metrics.put(prefix + "read_including_transform_ns", readNs);
        metrics.put(prefix + "p95_request_ns", ExperimentResults.percentile95(samples, samples.length));
        metrics.put(prefix + "p95_first_request_ns", ExperimentResults.percentile95(firstReads, firstCount));
        metrics.put(prefix + "first_requests", (long) firstCount);
        metrics.put(prefix + "first_requests_ns", firstNs);
        metrics.put(prefix + "repeat_requests", (long) accesses.length - firstCount);
        metrics.put(prefix + "repeat_requests_ns", repeatNs);
        metrics.put(prefix + "events_replayed", replayed);
        metrics.put(prefix + "ns_per_event", replayed == 0 ? 0 : duration / replayed);
        for (var entry : states.entrySet()) {
            if (!expected.get(entry.getKey()).matchesAccount(ExperimentTables.businessState(entry.getValue()))) {
                throw new IllegalStateException("Reconstructed aggregate differs for " + entry.getKey());
            }
        }
        return states;
    }

    private long rebuildProjections(ExperimentTables.Reader reader) throws SQLException, IOException {
        long start = System.nanoTime();
        tables.rebuild(accounts, reader, schema);
        return elapsed(start);
    }

    private void validateStreams(
            ExperimentTables.Reader reader, EventStreamUpcaster upcaster,
            Map<UUID, BankAccountState> reconstructed) throws SQLException {
        boolean checkLineage = test.change() == ExperimentCase.Change.T3 || test.change() == ExperimentCase.Change.T4;
        for (UUID id : accounts) {
            boolean cached = test.strategy() == LAZY_TRANSFORMATION && reconstructed.containsKey(id);
            boolean storedResult = test.strategy() == COPY_AND_TRANSFORM || cached;
            boolean checkRenames = test.change() == ExperimentCase.Change.RENAME;
            List<StoredEvent> source = !storedResult || checkLineage || checkRenames
                    ? store.readStream(id, 0) : List.of();
            List<StoredEvent> result = switch (test.strategy()) {
                case WEAK_SCHEMA, VERSIONED_EVENTS -> source;
                case UPCASTING -> upcaster.upcast(source);
                case COPY_AND_TRANSFORM -> reader.read(id, 0);
                // Verify accessed streams from the cache and untouched streams in memory.
                case LAZY_TRANSFORMATION -> cached
                        ? readLazy(id, 0, stream -> {
                            throw new IllegalStateException("Missing current lazy transformation for " + id);
                        })
                        : upcaster.upcast(source);
            };
            ExperimentTables.Expected projection = tables.project(id, result, schema);
            if (!expected.get(id).matchesProjection(projection)) {
                throw new IllegalStateException("Final account state or projection differs for " + id);
            }
            if (checkLineage) {
                verifyLineage(source, result);
            }
            if (checkRenames) {
                verifyRenames(source, result);
            }
        }
    }

    private void verifyRenames(List<StoredEvent> source, List<StoredEvent> result) {
        if (source.size() != result.size()) {
            throw new IllegalStateException("Rename control changed the number of events");
        }
        for (int i = 0; i < source.size(); i++) {
            StoredEvent event = source.get(i);
            ObjectNode data = ((ObjectNode) event.data()).deepCopy();
            data.set(EqualLengthRenaming.field(test.versions()), data.remove(EqualLengthRenaming.field(1)));
            StoredEvent expected = new StoredEvent(event.eventId(), event.aggregateId(), event.sequenceNumber(),
                    event.eventType(), test.versions(), event.timestamp(), data);
            if (!expected.equals(result.get(i))) {
                throw new IllegalStateException("Rename control changed event contents or identity: " + event.eventId());
            }
        }
    }

    private void verifyLineage(List<StoredEvent> source, List<StoredEvent> transformed) {
        Map<String, StoredEvent> lastNames = new HashMap<>();
        if (test.change() == ExperimentCase.Change.T4) {
            for (StoredEvent event : source) {
                if ("AccountHolderLastNameChanged".equals(event.eventType())) {
                    String changeId = changeId(event);
                    requireLineage(lastNames.putIfAbsent(changeId, event) == null, event);
                }
            }
        }
        int next = 0;
        for (StoredEvent event : source) {
            String type = event.eventType();
            if (test.change() == ExperimentCase.Change.T3 && type.equals("AccountContactDetailsChanged")) {
                StoredEvent email = lineageEvent(transformed, next++, event);
                StoredEvent phone = lineageEvent(transformed, next++, event);
                String change = changeId(email);
                requireLineage(email.eventType().equals("AccountEmailChanged")
                        && phone.eventType().equals("AccountPhoneChanged")
                        && event.data().get("email").equals(email.data().get("email"))
                        && event.data().get("phone").equals(phone.data().get("phone"))
                        && (!event.data().hasNonNull("changeId") || change.equals(changeId(event)))
                        && change.equals(changeId(phone))
                        && event.eventId().toString().equals(email.data().path("sourceEventId").asText())
                        && event.eventId().toString().equals(phone.data().path("sourceEventId").asText()), event);
            } else if (test.change() == ExperimentCase.Change.T4 && type.equals("AccountHolderFirstNameChanged")) {
                StoredEvent merged = lineageEvent(transformed, next++, event);
                String change = changeId(event);
                StoredEvent last = lastNames.remove(change);
                var ids = merged.data().path("sourceEventIds");
                requireLineage(last != null
                        && last.sequenceNumber() - event.sequenceNumber() > 0
                        && last.sequenceNumber() - event.sequenceNumber() <= test.window()
                        && merged.eventType().equals("AccountHolderNameChanged")
                        && change.equals(changeId(merged))
                        && event.data().get("firstName").equals(merged.data().get("givenName"))
                        && last.data().get("lastName").equals(merged.data().get("familyName"))
                        && ids.isArray() && ids.size() == 2 && event.eventId().toString().equals(ids.get(0).asText())
                        && last.eventId().toString().equals(ids.get(1).asText()), event);
            } else if (!(test.change() == ExperimentCase.Change.T4 && type.equals("AccountHolderLastNameChanged"))) {
                requireLineage(lineageEvent(transformed, next++, event).eventId().equals(event.eventId()), event);
            }
        }
        if (next != transformed.size() || !lastNames.isEmpty()) {
            throw new IllegalStateException("Unexpected number of transformed events for " + source.getFirst().aggregateId());
        }
    }

    private static StoredEvent lineageEvent(List<StoredEvent> transformed, int index, StoredEvent source) {
        requireLineage(index < transformed.size(), source);
        return transformed.get(index);
    }

    private static String changeId(StoredEvent event) {
        String changeId = event.data().path("changeId").textValue();
        requireLineage(changeId != null && !changeId.isBlank(), event);
        return changeId;
    }

    private static void requireLineage(boolean matches, StoredEvent source) {
        if (!matches) {
            throw new IllegalStateException("Incorrect transformed event lineage for " + source.eventId());
        }
    }

    private static long elapsed(long start) {
        return System.nanoTime() - start;
    }

    private static final class Transformation implements EventStreamUpcaster {
        private final EventStreamUpcaster delegate;
        private long nanos;
        private long calls;
        private long events;
        private int peak;

        private Transformation(ExperimentCase test) {
            delegate = switch (test.change()) {
                case RENAME -> EqualLengthRenaming.toVersion(test.versions());
                case T3 -> new AccountEventUpcaster(AccountEventUpcaster.Transformation.T3_SPLIT_CONTACT_DETAILS);
                case T4 -> new AccountEventUpcaster(AccountEventUpcaster.Transformation.T4_MERGE_HOLDER_NAME,
                        test.window(), count -> peak = Math.max(peak, count));
                default -> OptionalAttributeUpcasting.toVersion(test.versions());
            };
        }

        @Override
        public List<StoredEvent> upcast(List<StoredEvent> stream) {
            long start = System.nanoTime();
            List<StoredEvent> transformed = delegate.upcast(stream);
            nanos += elapsed(start);
            calls++;
            events += transformed.size();
            return transformed;
        }
    }
}
