package com.eventstore;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.eventstore.account.BankAccount;
import com.eventstore.account.BankAccountState;
import com.eventstore.event.NewEvent;
import com.eventstore.event.StoredEvent;
import com.eventstore.generator.EventGenerator;
import com.eventstore.generator.GeneratedAggregate;
import com.eventstore.upcasting.AccountEventUpcaster;
import com.eventstore.upcasting.UpcastingChain;
import com.eventstore.upcasting.UpcastingDepth;
import com.eventstore.upcasting.UpcastingException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AccountEventUpcasterTest {
    @Test
    void t1AddsOwnerEmailWithoutChangingReplayedStateOrStoredInput() {
        List<StoredEvent> source = sourceStream(8);
        BankAccountState originalState = replay(source);

        List<StoredEvent> upcasted = upcast(
                source, AccountEventUpcaster.Transformation.T1_ADD_OWNER_EMAIL);

        JsonNode openedData = upcasted.get(0).data();
        assertTrue(openedData.has("ownerEmail"));
        assertTrue(openedData.get("ownerEmail").isNull());
        for (StoredEvent event : upcasted) {
            if (event.eventType().equals("AccountContactDetailsChanged")) {
                assertEquals(event.data().get("email"), event.data().get("ownerEmail"));
                assertEquals(2, event.version());
            }
        }
        assertEquals(source, sourceStream(8));
        assertSameBusinessState(originalState, replay(upcasted));
    }

    @Test
    void t2RenamesOwnerIdToCustomerId() {
        List<StoredEvent> source = sourceStream(8);
        List<StoredEvent> upcasted = upcast(
                source, AccountEventUpcaster.Transformation.T2_RENAME_OWNER_ID);
        JsonNode openedData = upcasted.get(0).data();

        assertFalse(openedData.has("ownerId"));
        assertEquals("customer-000001", openedData.get("customerId").asText());
        assertSameBusinessState(replay(source), replay(upcasted));
    }

    @Test
    void t3SplitsContactEventsAndPreservesTheirReferences() {
        List<StoredEvent> source = sourceStream(8);
        List<StoredEvent> upcasted = upcast(
                source, AccountEventUpcaster.Transformation.T3_SPLIT_CONTACT_DETAILS);
        Map<UUID, StoredEvent> sourceById = source.stream()
                .collect(Collectors.toMap(StoredEvent::eventId, Function.identity()));
        long contactEventCount = source.stream()
                .filter(event -> event.eventType().equals("AccountContactDetailsChanged"))
                .count();

        assertEquals(source.size() + contactEventCount, upcasted.size());
        for (int i = 0; i < upcasted.size(); i++) {
            StoredEvent emailEvent = upcasted.get(i);
            if (!emailEvent.eventType().equals("AccountEmailChanged")) {
                continue;
            }
            StoredEvent phoneEvent = upcasted.get(i + 1);
            assertEquals("AccountPhoneChanged", phoneEvent.eventType());
            assertEquals(emailEvent.data().get("changeId"), phoneEvent.data().get("changeId"));
            assertEquals(
                    emailEvent.data().get("sourceEventId"),
                    phoneEvent.data().get("sourceEventId"));

            UUID sourceId = UUID.fromString(emailEvent.data().get("sourceEventId").asText());
            StoredEvent original = sourceById.get(sourceId);
            assertEquals("AccountContactDetailsChanged", original.eventType());
            assertEquals(original.data().get("email"), emailEvent.data().get("email"));
            assertEquals(original.data().get("phone"), phoneEvent.data().get("phone"));
            assertEquals(original.data().get("changeId"), emailEvent.data().get("changeId"));
        }
        assertSameBusinessState(replay(source), replay(upcasted));
    }

    @Test
    void t4MergesOnlyMatchingNameEventsInsideTheConfiguredWindow() {
        List<StoredEvent> source = sourceStream(8);
        List<StoredEvent> upcasted = upcast(
                source, AccountEventUpcaster.Transformation.T4_MERGE_HOLDER_NAME, 8);
        Map<UUID, StoredEvent> sourceById = source.stream()
                .collect(Collectors.toMap(StoredEvent::eventId, Function.identity()));
        long firstNameCount = source.stream()
                .filter(event -> event.eventType().equals("AccountHolderFirstNameChanged"))
                .count();

        assertEquals(source.size() - firstNameCount, upcasted.size());
        for (StoredEvent event : upcasted) {
            if (!event.eventType().equals("AccountHolderNameChanged")) {
                continue;
            }
            JsonNode sourceIds = event.data().get("sourceEventIds");
            assertEquals(2, sourceIds.size());
            StoredEvent firstName = sourceById.get(UUID.fromString(sourceIds.get(0).asText()));
            StoredEvent lastName = sourceById.get(UUID.fromString(sourceIds.get(1).asText()));
            assertEquals("AccountHolderFirstNameChanged", firstName.eventType());
            assertEquals("AccountHolderLastNameChanged", lastName.eventType());
            assertEquals(firstName.data().get("changeId"), lastName.data().get("changeId"));
            assertEquals(firstName.data().get("changeId"), event.data().get("changeId"));
            assertEquals(firstName.data().get("firstName"), event.data().get("givenName"));
            assertEquals(lastName.data().get("lastName"), event.data().get("familyName"));
        }
        assertSameBusinessState(replay(source), replay(upcasted));
    }

    @Test
    void t4MeasuresThePeakNumberOfBufferedEventsForEveryWindow() {
        for (int window : List.of(2, 4, 8, 16)) {
            var peaks = new java.util.ArrayList<Integer>();
            new AccountEventUpcaster(AccountEventUpcaster.Transformation.T4_MERGE_HOLDER_NAME,
                    window, peaks::add).upcast(sourceStream(window));
            assertEquals(List.of(window), peaks);
        }
    }

    @Test
    void t4FailsWhenMatchingEventsAreOutsideTheWindow() {
        List<StoredEvent> source = sourceStream(16);
        assertThrows(UpcastingException.class, () -> upcast(
                source, AccountEventUpcaster.Transformation.T4_MERGE_HOLDER_NAME, 2));
    }

    @Test
    void t4DoesNotPairEventsWithDifferentChangeIds() {
        List<StoredEvent> source = sourceStream(8);
        List<StoredEvent> mismatched = new ArrayList<>(source);
        for (int i = 0; i < mismatched.size(); i++) {
            StoredEvent event = mismatched.get(i);
            if (event.eventType().equals("AccountHolderLastNameChanged")) {
                ObjectNode data = event.data().deepCopy();
                data.put("changeId", "mismatched-id");
                mismatched.set(i, new StoredEvent(
                        event.eventId(),
                        event.aggregateId(),
                        event.sequenceNumber(),
                        event.eventType(),
                        event.version(),
                        event.timestamp(),
                        data));
                break;
            }
        }

        assertThrows(UpcastingException.class, () -> upcast(
                mismatched, AccountEventUpcaster.Transformation.T4_MERGE_HOLDER_NAME, 16));
    }

    @Test
    void benchmarkChainDefinesTheSpecifiedDepthsWithoutAssigningThemToT1ThroughT4() {
        List<StoredEvent> source = sourceStream(8);
        UpcastingChain noUpcasting = UpcastingChain.forDepth(UpcastingDepth.V1, List.of());

        assertEquals(0, noUpcasting.depth());
        assertEquals(source, noUpcasting.upcast(source));
        assertEquals(3, UpcastingDepth.V2.transformationCount());
        assertEquals(9, UpcastingDepth.V3.transformationCount());
        assertThrows(IllegalArgumentException.class,
                () -> UpcastingChain.forDepth(UpcastingDepth.V3, List.of()));
    }

    private static List<StoredEvent> upcast(
            List<StoredEvent> source, AccountEventUpcaster.Transformation transformation) {
        return upcast(source, transformation, EventGenerator.DEFAULT_T4_WINDOW);
    }

    private static List<StoredEvent> upcast(
            List<StoredEvent> source,
            AccountEventUpcaster.Transformation transformation,
            int window) {
        return new AccountEventUpcaster(transformation, window).upcast(source);
    }

    private static List<StoredEvent> sourceStream(int window) {
        GeneratedAggregate aggregate = EventGenerator.generateEvents(12345L, 1, 100, window)
                .iterator().next();
        return java.util.stream.IntStream.range(0, aggregate.events().size())
                .mapToObj(index -> {
                    long sequence = index + 1L;
                    NewEvent event = aggregate.events().get(index);
                    UUID eventId = UUID.nameUUIDFromBytes(
                            (aggregate.aggregateId() + ":" + sequence)
                                    .getBytes(StandardCharsets.UTF_8));
                    return new StoredEvent(
                            eventId,
                            aggregate.aggregateId(),
                            sequence,
                            event.eventType(),
                            event.version(),
                            Instant.parse("2026-01-01T00:00:00Z").plusSeconds(sequence),
                            event.data());
                })
                .toList();
    }

    private static BankAccountState replay(List<StoredEvent> events) {
        return BankAccount.replay(events.get(0).aggregateId(), events).state();
    }

    private static void assertSameBusinessState(
            BankAccountState expected, BankAccountState actual) {
        assertEquals(expected.accountId(), actual.accountId());
        assertEquals(expected.balance(), actual.balance());
        assertEquals(expected.currency(), actual.currency());
        assertEquals(expected.status(), actual.status());
        assertEquals(expected.customerId(), actual.customerId());
        assertEquals(expected.email(), actual.email());
        assertEquals(expected.phone(), actual.phone());
        assertEquals(expected.firstName(), actual.firstName());
        assertEquals(expected.lastName(), actual.lastName());
    }
}
