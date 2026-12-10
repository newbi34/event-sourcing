package com.eventstore;

import com.eventstore.event.NewEvent;
import com.eventstore.generator.EventGenerator;
import com.eventstore.generator.GeneratedAggregate;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventGeneratorTest {
    @Test
    void generatedStreamsRespectBankAccountDomainRules() {
        GeneratedAggregate aggregate = EventGenerator.generateEvents(12345L, 1, 100).iterator().next();

        NewEvent opened = aggregate.events().get(0);
        BigDecimal balance = opened.data().get("initialBalance").decimalValue();
        boolean blocked = false;

        for (int i = 1; i < aggregate.events().size(); i++) {
            NewEvent event = aggregate.events().get(i);
            switch (event.eventType()) {
                case "MoneyDeposited" ->
                    balance = balance.add(event.data().get("amount").decimalValue());
                case "MoneyWithdrawn" -> {
                    BigDecimal amount = event.data().get("amount").decimalValue();
                    assertFalse(blocked);
                    assertTrue(amount.compareTo(balance) <= 0);
                    balance = balance.subtract(amount);
                }
                case "AccountBlocked" -> {
                    assertFalse(blocked);
                    blocked = true;
                }
                case "AccountUnblocked" -> {
                    assertTrue(blocked);
                    blocked = false;
                }
                default -> {
                }
            }
        }

        assertTrue(balance.signum() >= 0);
    }

    @Test
    void generatesSeededStreamsWithAValidDistributionAndAdjacentNamePairs() {
        GeneratedAggregate aggregate = EventGenerator.generateEvents(12345L, 1, 100).iterator().next();

        assertEquals(100, aggregate.events().size());
        assertEquals("AccountOpened", aggregate.events().get(0).eventType());

        Map<String, Long> counts = new HashMap<>();
        for (NewEvent event : aggregate.events()) {
            counts.merge(event.eventType(), 1L, Long::sum);
            assertEquals(1, event.version());
        }
        assertEquals(100L, counts.values().stream().mapToLong(Long::longValue).sum());
        assertEquals(1L, counts.get("AccountOpened"));
        assertTrue(counts.get("AccountContactDetailsChanged") > 10L);
        assertEquals(7L, counts.get("AccountHolderFirstNameChanged"));
        assertEquals(7L, counts.get("AccountHolderLastNameChanged"));

        Map<String, Integer> firstNamePositions = new HashMap<>(); 
        Map<String, Integer> lastNamePositions = new HashMap<>();
        for (int i = 1; i < aggregate.events().size(); i++) {
            NewEvent event = aggregate.events().get(i);
            if (event.eventType().equals("AccountHolderFirstNameChanged")) {
                firstNamePositions.put(event.data().get("changeId").asText(), i);
            } else if (event.eventType().equals("AccountHolderLastNameChanged")) {
                lastNamePositions.put(event.data().get("changeId").asText(), i);
            }
        }
        assertEquals(firstNamePositions.keySet(), lastNamePositions.keySet());
        firstNamePositions.forEach((changeId, firstPosition) -> {
            int lastPosition = lastNamePositions.get(changeId);
            assertEquals(1, lastPosition - firstPosition);
        });
    }

    @Test
    void generationIsRepeatableAcrossIterations() {
        Iterable<GeneratedAggregate> generated = EventGenerator.generateEvents(12345L, 10_000, 100);
        Iterator<GeneratedAggregate> firstRun = generated.iterator();
        Iterator<GeneratedAggregate> secondRun = generated.iterator();

        assertEquals(firstRun.next(), secondRun.next());
        assertEquals(firstRun.next(), secondRun.next());
        assertNotEquals(
                EventGenerator.generateEvents(1L, 1, 100).iterator().next().aggregateId(),
                EventGenerator.generateEvents(2L, 1, 100).iterator().next().aggregateId());
    }

    @Test
    void samplesDistinctAggregatesRepeatablyFromTheConfiguredPopulation() {
        List<GeneratedAggregate> firstSample = toList(
                EventGenerator.generateSampleEvents(12345L, 100, 10, 5));
        List<GeneratedAggregate> secondSample = toList(
                EventGenerator.generateSampleEvents(12345L, 100, 10, 5));
        Set<UUID> sampledIds = new HashSet<>();

        assertEquals(firstSample, secondSample);
        assertEquals(10, firstSample.size());
        for (GeneratedAggregate aggregate : firstSample) {
            assertEquals(5, aggregate.events().size());
            assertTrue(sampledIds.add(aggregate.aggregateId()));
        }

        assertThrows(IllegalArgumentException.class,
                () -> EventGenerator.generateSampleEvents(12345L, 5, 6, 5));
    }

    @Test
    void defaultConfigurationGeneratesOneMillionEvents() {
        long aggregateCount = 0;
        long eventCount = 0;
        for (GeneratedAggregate aggregate : EventGenerator.generateEvents()) {
            aggregateCount++;
            eventCount += aggregate.events().size();
        }

        assertEquals(10_000, aggregateCount);
        assertEquals(1_000_000, eventCount);
    }

    @Test
    void alwaysOpensAccountAndRejectsInvalidSizes() {
        GeneratedAggregate singleEvent = EventGenerator.generateEvents(12345L, 1, 1)
                .iterator().next();
        assertEquals(1, singleEvent.events().size());
        assertEquals("AccountOpened", singleEvent.events().get(0).eventType());
        assertFalse(EventGenerator.generateEvents(12345L, 0, 100).iterator().hasNext());

        assertThrows(IllegalArgumentException.class,
                () -> EventGenerator.generateEvents(12345L, -1, 100));
        assertThrows(IllegalArgumentException.class,
                () -> EventGenerator.generateEvents(12345L, 1, 0));
    }

    @Test
    void t4WindowSetsTheExactDistanceBetweenNonOverlappingNamePairs() {
        List<NewEvent> reference = assertT4Distance(2);
        for (int window : List.of(4, 8, 16)) {
            assertEquals(reference, assertT4Distance(window));
        }
    }

    private static List<NewEvent> assertT4Distance(int window) {
        GeneratedAggregate aggregate = EventGenerator.generateEvents(12345L, 1, 100, window)
                .iterator().next();
        Map<String, Integer> firstNamePositions = new HashMap<>();
        Map<String, Integer> lastNamePositions = new HashMap<>();
        for (int i = 0; i < aggregate.events().size(); i++) {
            NewEvent event = aggregate.events().get(i);
            if (event.eventType().equals("AccountHolderFirstNameChanged")) {
                firstNamePositions.put(event.data().get("changeId").asText(), i);
            } else if (event.eventType().equals("AccountHolderLastNameChanged")) {
                lastNamePositions.put(event.data().get("changeId").asText(), i);
            }
        }

        assertEquals(100, aggregate.events().size());
        assertEquals(5, firstNamePositions.size());
        assertEquals(firstNamePositions.keySet(), lastNamePositions.keySet());
        for (String changeId : firstNamePositions.keySet()) {
            int distance = lastNamePositions.get(changeId) - firstNamePositions.get(changeId);
            assertEquals(window, distance);
            int first = firstNamePositions.get(changeId);
            assertFalse(firstNamePositions.values().stream()
                    .anyMatch(other -> other > first && other < first + window));
        }
        return aggregate.events().stream()
                .filter(event -> !event.eventType().startsWith("AccountHolder"))
                .toList();
    }

    private static List<GeneratedAggregate> toList(
            Iterable<GeneratedAggregate> aggregates) {
        List<GeneratedAggregate> result = new java.util.ArrayList<>();
        for (GeneratedAggregate aggregate : aggregates) {
            result.add(aggregate);
        }
        return List.copyOf(result);
    }
}
