package com.example.eventstore;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventGeneratorTest {
    @Test
    void generatesSeededStreamsWithTheSpecifiedDistributionAndAdjacentNamePairs() {
        GeneratedAggregate aggregate = EventGenerator.generateEvents(12345L, 1, 100)
                .iterator().next();

        assertEquals(100, aggregate.events().size());
        assertEquals("AccountOpened", aggregate.events().get(0).eventType());

        Map<String, Long> counts = new HashMap<>();
        for (NewEvent event : aggregate.events()) {
            counts.merge(event.eventType(), 1L, Long::sum);
            assertEquals(1, event.version());
        }
        assertEquals(Map.of(
                "AccountOpened", 1L,
                "MoneyDeposited", 35L,
                "MoneyWithdrawn", 30L,
                "AccountBlocked", 5L,
                "AccountUnblocked", 5L,
                "AccountContactDetailsChanged", 10L,
                "AccountHolderFirstNameChanged", 7L,
                "AccountHolderLastNameChanged", 7L), counts);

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
            assertTrue(lastPosition > firstPosition);
            assertTrue(lastPosition - firstPosition <= EventGenerator.DEFAULT_T4_WINDOW);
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
    void t4WindowControlsTheMaximumDistanceBetweenNameEvents() {
        GeneratedAggregate aggregate = EventGenerator.generateEvents(12345L, 1, 100, 16)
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

        int maxDistance = 0;
        for (String changeId : firstNamePositions.keySet()) {
            int distance = lastNamePositions.get(changeId) - firstNamePositions.get(changeId);
            assertTrue(distance > 0 && distance <= 16);
            maxDistance = Math.max(maxDistance, distance);
        }
        assertTrue(maxDistance > EventGenerator.DEFAULT_T4_WINDOW);
    }
}
