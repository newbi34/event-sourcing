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
import java.util.UUID;

public final class EventGenerator {
    public static final long DEFAULT_SEED = 12345L;
    public static final int DEFAULT_AGGREGATE_COUNT = 10_000;
    public static final int DEFAULT_EVENTS_PER_AGGREGATE = 100;
    public static final int DEFAULT_T4_WINDOW = 2;
    private static final List<Integer> T4_WINDOWS = List.of(2, 4, 8, 16);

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
        return generateEvents(seed, aggregateCount, eventsPerAggregate, DEFAULT_T4_WINDOW);
    }

    public static Iterable<GeneratedAggregate> generateEvents(
            long seed, int aggregateCount, int eventsPerAggregate, int t4Window) {
        if (aggregateCount < 0) {
            throw new IllegalArgumentException("aggregateCount cannot be negative");
        }
        if (eventsPerAggregate < 1) {
            throw new IllegalArgumentException("eventsPerAggregate must be at least 1");
        }
        if (!T4_WINDOWS.contains(t4Window)) {
            throw new IllegalArgumentException("T4 window must be one of " + T4_WINDOWS);
        }

        return () -> new Iterator<>() {
            private int nextAggregateIndex;

            @Override
            public boolean hasNext() {
                return nextAggregateIndex < aggregateCount;
            }

            @Override
            public GeneratedAggregate next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                int aggregateIndex = nextAggregateIndex++;
                return generateAggregate(seed, aggregateIndex, eventsPerAggregate, t4Window);
            }
        };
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

        return () -> new Iterator<>() {
            private int nextSampleIndex;

            @Override
            public boolean hasNext() {
                return nextSampleIndex < sampleSize;
            }

            @Override
            public GeneratedAggregate next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                return generateAggregate(
                        seed,
                        aggregateIndexes[nextSampleIndex++],
                        eventsPerAggregate,
                        DEFAULT_T4_WINDOW);
            }
        };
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
        nameChangePairCount = Math.min(nameChangePairCount, remainingEvents / 2);
        int singleEventCount = remainingEvents - nameChangePairCount * 2;
        int[] singleEventCounts = allocateSingleEvents(singleEventCount);

        List<List<NewEvent>> singleEvents = new ArrayList<>();
        addEvents(singleEvents, singleEventCounts[0], "MoneyDeposited", random, customerId);
        addEvents(singleEvents, singleEventCounts[1], "MoneyWithdrawn", random, customerId);
        addEvents(singleEvents, singleEventCounts[2], "AccountBlocked", random, customerId);
        addEvents(singleEvents, singleEventCounts[3], "AccountUnblocked", random, customerId);
        addEvents(singleEvents, singleEventCounts[4], "AccountContactDetailsChanged", random, customerId);
        shuffle(singleEvents, random);

        List<List<NewEvent>> nameChangePairs = new ArrayList<>();
        addNameChangePairs(nameChangePairs, nameChangePairCount, random);
        shuffle(nameChangePairs, random);

        List<NewEvent> events = new ArrayList<>(eventsPerAggregate);
        events.addAll(openingEvent);
        int nextSingleEvent = 0;
        for (List<NewEvent> pair : nameChangePairs) {
            events.add(pair.get(0));
            int maxGap = Math.min(
                    t4Window - 1, singleEvents.size() - nextSingleEvent);
            int gap = random.nextInt(maxGap + 1);
            for (int i = 0; i < gap; i++) {
                events.addAll(singleEvents.get(nextSingleEvent++));
            }
            events.add(pair.get(1));
        }
        while (nextSingleEvent < singleEvents.size()) {
            events.addAll(singleEvents.get(nextSingleEvent++));
        }
        normalizeDomainEvents(events, openedData, random);
        return new GeneratedAggregate(aggregateId, events);
    }

    private static void normalizeDomainEvents(
            List<NewEvent> events, ObjectNode openedData, SplittableRandom random) {
        BigDecimal balance = openedData.get("initialBalance").decimalValue();
        boolean blocked = false;

        for (int i = 1; i < events.size(); i++) {
            NewEvent event = events.get(i);
            String eventType = event.eventType();

            switch (eventType) {
                case "MoneyDeposited" -> {
                    balance = balance.add(event.data().get("amount").decimalValue());
                }
                case "MoneyWithdrawn" -> {
                    BigDecimal amount = event.data().get("amount").decimalValue();
                    if (!blocked && amount.compareTo(balance) <= 0) {
                        balance = balance.subtract(amount);
                    } else {
                        events.set(i, depositEvent(random));
                        balance = balance.add(events.get(i).data().get("amount").decimalValue());
                    }
                }
                case "AccountBlocked" -> {
                    if (!blocked) {
                        blocked = true;
                    } else {
                        events.set(i, depositEvent(random));
                        balance = balance.add(events.get(i).data().get("amount").decimalValue());
                    }
                }
                case "AccountUnblocked" -> {
                    if (blocked) {
                        blocked = false;
                    } else {
                        events.set(i, depositEvent(random));
                        balance = balance.add(events.get(i).data().get("amount").decimalValue());
                    }
                }
                default -> {
                }
            }
        }
    }

    private static NewEvent depositEvent(SplittableRandom random) {
        ObjectNode data = OBJECT_MAPPER.createObjectNode()
                .put("amount", randomAmount(random))
                .put("currency", "EUR");
        return new NewEvent("MoneyDeposited", 1, data);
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

    private static void addEvents(
            List<List<NewEvent>> groups,
            int count,
            String eventType,
            SplittableRandom random,
            String customerId) {
        for (int i = 0; i < count; i++) {
            ObjectNode data = OBJECT_MAPPER.createObjectNode();
            switch (eventType) {
                case "MoneyDeposited", "MoneyWithdrawn" ->
                        data.put("amount", randomAmount(random)).put("currency", "EUR");
                case "AccountContactDetailsChanged" -> data
                        .put("email", customerId + "@eventstore.test")
                        .put("phone", "+38640" + String.format(
                                Locale.ROOT, "%06d", random.nextInt(1_000_000)))
                        .put("changeId", generatedChangeId(random, "contact-change"));
                case "AccountBlocked" -> data.put("reason", "customer-request");
                case "AccountUnblocked" -> data.put("reason", "review-completed");
                default -> throw new IllegalArgumentException("Unsupported event type: " + eventType);
            }
            groups.add(List.of(new NewEvent(eventType, 1, data)));
        }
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
