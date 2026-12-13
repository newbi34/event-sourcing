package com.eventstore.generator;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.eventstore.event.NewEvent;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.IntFunction;

public final class EventGenerator {
    public static final long DEFAULT_SEED = 12345L;
    public static final int DEFAULT_AGGREGATE_COUNT = 10_000;
    public static final int DEFAULT_EVENTS_PER_AGGREGATE = 100;
    public static final int DEFAULT_T4_WINDOW = 2;
    private static final List<Integer> T4_WINDOWS = List.of(2, 4, 8, 16);
    private static final System.Logger LOGGER = System.getLogger(EventGenerator.class.getName());

    private static final String[] SINGLE_EVENT_TYPES = {
            "MoneyDeposited", "MoneyWithdrawn", "AccountBlocked",
            "AccountUnblocked", "AccountContactDetailsChanged"
    };
    private static final int[] SINGLE_EVENT_WEIGHTS = {35, 30, 5, 5, 10};
    private static final String[] FIRST_NAMES = {
            "Ana", "Luka", "Maja", "Marko", "Nina", "Jan", "Eva", "Filip"
    };
    private static final String[] LAST_NAMES = {
            "Novak", "Horvat", "Kovac", "Kranjc", "Zupan", "Potočnik", "Mlakar", "Kos"
    };
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private EventGenerator() {
    }

    public static Iterable<GeneratedAggregate> generateEvents() {
        return generateEvents(
                DEFAULT_SEED, DEFAULT_AGGREGATE_COUNT, DEFAULT_EVENTS_PER_AGGREGATE);
    }

    public static Iterable<GeneratedAggregate> generateEvents(
            long seed, int aggregateCount, int eventsPerAggregate) {
        return generateStreams(seed, aggregateCount, eventsPerAggregate, 1);
    }

    public static Iterable<GeneratedAggregate> generateEvents(
            long seed, int aggregateCount, int eventsPerAggregate, int t4Window) {
        if (!T4_WINDOWS.contains(t4Window)) {
            throw new IllegalArgumentException("T4 window must be one of " + T4_WINDOWS);
        }
        return generateStreams(seed, aggregateCount, eventsPerAggregate, t4Window);
    }

    private static Iterable<GeneratedAggregate> generateStreams(
            long seed, int aggregateCount, int eventsPerAggregate, int nameDistance) {
        if (aggregateCount < 0) {
            throw new IllegalArgumentException("aggregateCount cannot be negative");
        }
        if (eventsPerAggregate < 1) {
            throw new IllegalArgumentException("eventsPerAggregate must be at least 1");
        }
        return generateWithCounts(seed, aggregateCount, eventsPerAggregate, nameDistance,
                index -> generateAggregate(seed, index, eventsPerAggregate, nameDistance));
    }

    public static Iterable<GeneratedAggregate> generateSampleEvents(
            long seed, int populationSize, int sampleSize, int eventsPerAggregate) {
        if (populationSize < 0) {
            throw new IllegalArgumentException("populationSize cannot be negative");
        }
        if (sampleSize < 0 || sampleSize > populationSize) {
            throw new IllegalArgumentException(
                    "sampleSize must be between zero and populationSize");
        }
        if (eventsPerAggregate < 1) {
            throw new IllegalArgumentException("eventsPerAggregate must be at least 1");
        }

        int[] aggregateIndexes = new int[populationSize];
        for (int i = 0; i < populationSize; i++) {
            aggregateIndexes[i] = i;
        }
        SplittableRandom sampleRandom = new SplittableRandom(seed ^ 0xD1B54A32D192ED03L);
        for (int i = 0; i < sampleSize; i++) {
            int selectedIndex = sampleRandom.nextInt(i, populationSize);
            int selectedAggregate = aggregateIndexes[selectedIndex];
            aggregateIndexes[selectedIndex] = aggregateIndexes[i];
            aggregateIndexes[i] = selectedAggregate;
        }
        Arrays.sort(aggregateIndexes, 0, sampleSize);

        return generateWithCounts(seed, sampleSize, eventsPerAggregate, 1,
                index -> generateAggregate(seed, aggregateIndexes[index], eventsPerAggregate, 1));
    }

    private static Iterable<GeneratedAggregate> generateWithCounts(
            long seed, int aggregateCount, int streamLength, int nameDistance,
            IntFunction<GeneratedAggregate> generate) {
        return () -> new Iterator<>() {
            private final TreeMap<String, Long> counts = new TreeMap<>();
            private int index;
            private boolean reported;

            @Override
            public boolean hasNext() {
                if (index < aggregateCount) {
                    return true;
                }
                if (!reported) {
                    reported = true;
                    long total = counts.values().stream().mapToLong(Long::longValue).sum();
                    List<String> shares = counts.entrySet().stream()
                            .map(entry -> String.format(Locale.ROOT, "%s=%d (%.4f%%)",
                                    entry.getKey(), entry.getValue(), 100.0 * entry.getValue() / total))
                            .toList();
                    LOGGER.log(System.Logger.Level.INFO,
                            "Generated event mix: seed={0}, streams={1}, events/stream={2}, "
                                    + "T4 distance={3}, total={4}, {5}",
                            Long.toString(seed), Integer.toString(aggregateCount),
                            streamLength == 0 ? "variable" : Integer.toString(streamLength),
                            Integer.toString(nameDistance),
                            Long.toString(total), String.join(", ", shares));
                }
                return false;
            }

            @Override
            public GeneratedAggregate next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                GeneratedAggregate aggregate = generate.apply(index++);
                for (NewEvent event : aggregate.events()) {
                    counts.merge(event.eventType(), 1L, Long::sum);
                }
                if (index == aggregateCount) {
                    hasNext();
                }
                return aggregate;
            }
        };
    }

    public static Iterable<GeneratedAggregate> generateVariableLengthEvents(
            long seed, int aggregateCount, int meanLength) {
        if (aggregateCount < 1 || meanLength < 2) {
            throw new IllegalArgumentException("Variable streams require a positive count and mean length of at least two");
        }
        return generateWithCounts(seed, aggregateCount, 0, 1, index -> {
            SplittableRandom lengths = new SplittableRandom(mixSeed(seed ^ 0xD1B54A32D192ED03L, index));
            int length = lengths.nextInt((meanLength + 1) / 2, Math.toIntExact(3L * meanLength / 2 + 1));
            return generateAggregate(seed, index, length, 1);
        });
    }

    private static GeneratedAggregate generateAggregate(
            long seed, int aggregateIndex, int eventsPerAggregate, int t4Window) {
        UUID aggregateId = UUID.nameUUIDFromBytes((seed + ":bank-account:" + aggregateIndex).getBytes(StandardCharsets.UTF_8));
        SplittableRandom random = new SplittableRandom(mixSeed(seed, aggregateIndex));
        String customerId = "customer-" + String.format(Locale.ROOT, "%06d", aggregateIndex + 1);
        String firstName = FIRST_NAMES[random.nextInt(FIRST_NAMES.length)];
        String lastName = LAST_NAMES[random.nextInt(LAST_NAMES.length)];

        ObjectNode openedData = OBJECT_MAPPER.createObjectNode()
                .put("ownerId", customerId)
                .put("initialBalance", randomAmount(random))
                .put("currency", "EUR")
                .put("firstName", firstName)
                .put("lastName", lastName);
        List<NewEvent> openingEvent = List.of(new NewEvent("AccountOpened", 1, openedData));

        int remainingEvents = eventsPerAggregate - 1;
        int nameChangePairCount = (int) Math.round(remainingEvents * 7.0 / 99.0);
        // Keep the number of merges fixed across H5 windows, including the widest one.
        int pairWidth = t4Window == 1 ? 2 : T4_WINDOWS.get(T4_WINDOWS.size() - 1) + 1;
        nameChangePairCount = Math.min(nameChangePairCount, remainingEvents / pairWidth);
        int singleEventCount = remainingEvents - nameChangePairCount * 2;
        int[] singleEventCounts = allocateSingleEvents(singleEventCount);

        List<NewEvent> singleEvents = new ArrayList<>(singleEventCount);
        for (int type = 0; type < SINGLE_EVENT_TYPES.length; type++) {
            for (int count = 0; count < singleEventCounts[type]; count++) {
                singleEvents.add(singleEvent(SINGLE_EVENT_TYPES[type], random, customerId, 1_000_000));
            }
        }
        shuffle(singleEvents, random);

        List<List<NewEvent>> nameChangePairs = new ArrayList<>();
        addNameChangePairs(nameChangePairs, nameChangePairCount, random);
        shuffle(nameChangePairs, random);

        List<NewEvent> events = new ArrayList<>(eventsPerAggregate);
        events.addAll(openingEvent);
        int nextSingleEvent = 0;
        for (List<NewEvent> pair : nameChangePairs) {
            events.add(pair.get(0));
            for (int i = 1; i < t4Window; i++) {
                events.add(singleEvents.get(nextSingleEvent++));
            }
            events.add(pair.get(1));
        }
        while (nextSingleEvent < singleEvents.size()) {
            events.add(singleEvents.get(nextSingleEvent++));
        }
        normalizeDomainEvents(events, openedData, random, customerId);
        return new GeneratedAggregate(aggregateId, events);
    }

    private static void normalizeDomainEvents(
            List<NewEvent> events, ObjectNode openedData, SplittableRandom random, String customerId) {
        BigDecimal balance = openedData.get("initialBalance").decimalValue();
        boolean blocked = false;

        for (int i = 1; i < events.size(); i++) {
            NewEvent event = events.get(i);
            boolean allowed = switch (event.eventType()) {
                case "MoneyWithdrawn" -> !blocked
                        && event.data().get("amount").decimalValue().compareTo(balance) <= 0;
                case "AccountBlocked" -> !blocked;
                case "AccountUnblocked" -> blocked;
                default -> true;
            };
            if (!allowed) {
                event = resampleSingleEvent(random, customerId, blocked, balance);
                events.set(i, event);
            }
            switch (event.eventType()) {
                case "MoneyDeposited" -> balance = balance.add(event.data().get("amount").decimalValue());
                case "MoneyWithdrawn" -> balance = balance.subtract(event.data().get("amount").decimalValue());
                case "AccountBlocked" -> blocked = true;
                case "AccountUnblocked" -> blocked = false;
                default -> {
                }
            }
        }
    }

    private static NewEvent resampleSingleEvent(
            SplittableRandom random, String customerId, boolean blocked, BigDecimal balance) {
        long withdrawalLimit = balance.movePointRight(2).min(BigDecimal.valueOf(1_000_000)).longValueExact();
        int[] allowedWeights = SINGLE_EVENT_WEIGHTS.clone();
        if (blocked || withdrawalLimit < 100) {
            allowedWeights[1] = 0;
        }
        allowedWeights[blocked ? 2 : 3] = 0;
        int draw = random.nextInt(Arrays.stream(allowedWeights).sum());
        int type = 0;
        while (draw >= allowedWeights[type]) {
            draw -= allowedWeights[type++];
        }
        long limit = type == 1 ? withdrawalLimit : 1_000_000;
        return singleEvent(SINGLE_EVENT_TYPES[type], random, customerId, limit);
    }

    private static int[] allocateSingleEvents(int eventCount) {
        int totalWeight = 85;
        int[] counts = new int[SINGLE_EVENT_WEIGHTS.length];
        double[] remainders = new double[SINGLE_EVENT_WEIGHTS.length];
        int allocated = 0;

        for (int i = 0; i < SINGLE_EVENT_WEIGHTS.length; i++) {
            double exactCount = (double) eventCount * SINGLE_EVENT_WEIGHTS[i] / totalWeight;
            counts[i] = (int) Math.floor(exactCount);
            remainders[i] = exactCount - counts[i];
            allocated += counts[i];
        }

        while (allocated < eventCount) {
            int bestIndex = 0;
            for (int i = 1; i < remainders.length; i++) {
                if (remainders[i] > remainders[bestIndex]) {
                    bestIndex = i;
                }
            }
            counts[bestIndex]++;
            remainders[bestIndex] = -1;
            allocated++;
        }
        return counts;
    }

    private static NewEvent singleEvent(
            String eventType, SplittableRandom random, String customerId, long maxAmountCents) {
        ObjectNode data = OBJECT_MAPPER.createObjectNode();
        switch (eventType) {
            case "MoneyDeposited", "MoneyWithdrawn" ->
                    data.put("amount", BigDecimal.valueOf(random.nextLong(100, maxAmountCents + 1), 2))
                        .put("currency", "EUR");
            case "AccountContactDetailsChanged" -> data
                    .put("email", customerId + "@eventstore.test")
                    .put("phone", "+38640" + String.format(
                            Locale.ROOT, "%06d", random.nextInt(1_000_000)))
                    .put("changeId", generatedChangeId(random, "contact-change"));
            case "AccountBlocked" -> data.put("reason", "customer-request");
            case "AccountUnblocked" -> data.put("reason", "review-completed");
            default -> throw new IllegalArgumentException("Unsupported event type: " + eventType);
        }
        return new NewEvent(eventType, 1, data);
    }

    private static void addNameChangePairs(
            List<List<NewEvent>> groups, int count, SplittableRandom random) {
        for (int i = 0; i < count; i++) {
            String changeId = generatedChangeId(random, "name-change:" + i);
            String firstName = FIRST_NAMES[random.nextInt(FIRST_NAMES.length)];
            String lastName = LAST_NAMES[random.nextInt(LAST_NAMES.length)];

            ObjectNode firstNameData = OBJECT_MAPPER.createObjectNode()
                    .put("changeId", changeId)
                    .put("firstName", firstName);
            ObjectNode lastNameData = OBJECT_MAPPER.createObjectNode()
                    .put("changeId", changeId)
                    .put("lastName", lastName);
            groups.add(List.of(
                    new NewEvent("AccountHolderFirstNameChanged", 1, firstNameData),
                    new NewEvent("AccountHolderLastNameChanged", 1, lastNameData)));
        }
    }

    private static String generatedChangeId(SplittableRandom random, String purpose) {
        return UUID.nameUUIDFromBytes(
                (purpose + ":" + random.nextLong()).getBytes(StandardCharsets.UTF_8)).toString();
    }

    private static BigDecimal randomAmount(SplittableRandom random) {
        return BigDecimal.valueOf(random.nextLong(100, 1_000_001), 2);
    }

    private static void shuffle(List<?> values, SplittableRandom random) {
        for (int i = values.size() - 1; i > 0; i--) {
            int swapIndex = random.nextInt(i + 1);
            Collections.swap(values, i, swapIndex);
        }
    }

    private static long mixSeed(long seed, int aggregateIndex) {
        long value = seed + 0x9E3779B97F4A7C15L * (aggregateIndex + 1L);
        value = (value ^ (value >>> 30)) * 0xBF58476D1CE4E5B9L;
        value = (value ^ (value >>> 27)) * 0x94D049BB133111EBL;
        return value ^ (value >>> 31);
    }
}
