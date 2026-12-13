package com.eventstore;

import com.eventstore.account.BankAccount;
import com.eventstore.event.StoredEvent;
import com.eventstore.projection.AccountStateProjection;
import com.eventstore.projection.CustomerAccountsProjection;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static com.eventstore.account.AccountEventSchema.VERSIONED_EVENTS;
import static com.eventstore.account.AccountEventSchema.WEAK_SCHEMA;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SchemaEvolutionStrategiesTest {
    @Test
    void weakSchemaUsesDefaultsAndIgnoresUnknownFieldsWithinTheSameVersion() {
        UUID accountId = UUID.randomUUID();
        StoredEvent opened = event(accountId, 1, "AccountOpened", 1,
                opening().put("ownerId", "customer-1").put("customerId", "ignored"));
        StoredEvent legacyContact = event(accountId, 2, "AccountContactDetailsChanged", 1,
                contact());
        StoredEvent newContact = event(accountId, 3, "AccountContactDetailsChanged", 1,
                contact().put("ownerEmail", "new@example.test").put("sourceSystem", "online"));
        StoredEvent nullEmail = event(accountId, 4, "AccountContactDetailsChanged", 1,
                contact().putNull("ownerEmail"));

        assertNull(BankAccount.replay(accountId, List.of(opened), WEAK_SCHEMA).state().email());
        assertEquals("legacy@example.test", BankAccount.replay(accountId,
                List.of(opened, legacyContact), WEAK_SCHEMA).state().email());
        List<StoredEvent> stream = List.of(opened, legacyContact, newContact);
        assertEquals("new@example.test", BankAccount.replay(accountId, stream, WEAK_SCHEMA)
                .state().email());
        assertEquals("legacy@example.test", BankAccount.replay(accountId,
                List.of(opened, legacyContact, newContact, nullEmail), WEAK_SCHEMA).state().email());
        assertEquals("new@example.test", new AccountStateProjection().rebuild(stream, WEAK_SCHEMA)
                .get(accountId).email());
        assertEquals(accountId, new CustomerAccountsProjection().rebuild(stream, WEAK_SCHEMA)
                .get("customer-1").get(0).accountId());
    }

    @Test
    void versionedEventsUseTheDeclaredOpeningAndContactVersions() {
        UUID legacyId = UUID.randomUUID();
        UUID additiveId = UUID.randomUUID();
        UUID renamedId = UUID.randomUUID();
        StoredEvent legacy = event(legacyId, 1, "AccountOpened", 1,
                opening().put("ownerId", "customer-1").put("ownerEmail", "ignored"));
        StoredEvent additive = event(additiveId, 1, "AccountOpened", 2,
                opening().put("ownerId", "customer-2").put("ownerEmail", "initial@example.test"));
        StoredEvent renamed = event(renamedId, 1, "AccountOpened", 3,
                opening().put("customerId", "customer-3").put("ownerId", "ignored"));
        StoredEvent oldContact = event(legacyId, 2, "AccountContactDetailsChanged", 1,
                contact().put("ownerEmail", "ignored"));
        StoredEvent newContact = event(legacyId, 3, "AccountContactDetailsChanged", 2,
                contact().put("ownerEmail", "new@example.test"));

        assertNull(BankAccount.replay(legacyId, List.of(legacy), VERSIONED_EVENTS).state().email());
        assertEquals("initial@example.test", BankAccount.replay(additiveId, List.of(additive),
                VERSIONED_EVENTS).state().email());
        assertEquals("legacy@example.test", BankAccount.replay(legacyId, List.of(legacy, oldContact),
                VERSIONED_EVENTS).state().email());
        assertEquals("new@example.test", BankAccount.replay(legacyId,
                List.of(legacy, oldContact, newContact), VERSIONED_EVENTS).state().email());
        List<StoredEvent> events = List.of(legacy, additive, renamed, oldContact, newContact);
        assertEquals("customer-3", new AccountStateProjection().rebuild(events, VERSIONED_EVENTS)
                .get(renamedId).customerId());
        assertEquals(renamedId, new CustomerAccountsProjection().rebuild(events, VERSIONED_EVENTS)
                .get("customer-3").get(0).accountId());
    }

    @Test
    void versionedEventsReplayLegacyAndSplitOrMergedEventsInPlace() {
        UUID accountId = UUID.randomUUID();
        List<StoredEvent> history = List.of(
                event(accountId, 1, "AccountOpened", 1, opening().put("ownerId", "customer-1")),
                event(accountId, 2, "AccountContactDetailsChanged", 1, contact()),
                event(accountId, 3, "AccountHolderFirstNameChanged", 1, object().put("firstName", "Maja")),
                event(accountId, 4, "AccountHolderLastNameChanged", 1, object().put("lastName", "Horvat")));
        List<StoredEvent> stream = new ArrayList<>(history);
        stream.add(event(accountId, 5, "AccountEmailChanged", 2,
                object().put("email", "new@example.test")));
        stream.add(event(accountId, 6, "AccountPhoneChanged", 2,
                object().put("phone", "+38640123457")));
        stream.add(event(accountId, 7, "AccountHolderNameChanged", 2,
                object().put("givenName", "Anja").put("familyName", "Kovac")));
        List<JsonNode> originalPayloads = stream.stream().map(StoredEvent::data)
                .<JsonNode>map(JsonNode::deepCopy).toList();

        assertEquals(BankAccount.replay(accountId, history).state(),
                BankAccount.replay(accountId, history, VERSIONED_EVENTS).state());
        var state = BankAccount.replay(accountId, stream, VERSIONED_EVENTS).state();
        assertEquals("new@example.test", state.email());
        assertEquals("+38640123457", state.phone());
        assertEquals("Anja", state.firstName());
        assertEquals("Kovac", state.lastName());
        assertEquals(7, state.sequenceNumber());
        assertEquals(originalPayloads, stream.stream().map(StoredEvent::data).toList());
    }

    @Test
    void strategiesRejectIncompatibleShapesAndVersionedEventsRejectUnknownVersions() {
        UUID accountId = UUID.randomUUID();
        StoredEvent renamed = event(accountId, 1, "AccountOpened", 3,
                opening().put("customerId", "customer-1"));
        StoredEvent mislabeled = event(accountId, 1, "AccountOpened", 1, renamed.data());
        StoredEvent future = event(accountId, 1, "AccountOpened", 4,
                opening().put("ownerId", "customer-1").put("customerId", "customer-1"));
        StoredEvent opened = event(accountId, 1, "AccountOpened", 1,
                opening().put("ownerId", "customer-1"));
        StoredEvent split = event(accountId, 2, "AccountEmailChanged", 2,
                object().put("email", "new@example.test"));
        StoredEvent invalidContact = event(accountId, 2, "AccountContactDetailsChanged", 1,
                object().put("ownerEmail", "new@example.test").put("phone", "+38640123456"));
        StoredEvent futureDeposit = event(accountId, 2, "MoneyDeposited", 2,
                object().put("amount", 10).put("currency", "EUR"));

        assertThrows(IllegalArgumentException.class,
                () -> BankAccount.replay(accountId, List.of(renamed), WEAK_SCHEMA));
        assertThrows(IllegalArgumentException.class,
                () -> BankAccount.replay(accountId, List.of(opened, split), WEAK_SCHEMA));
        assertThrows(IllegalArgumentException.class,
                () -> BankAccount.replay(accountId, List.of(opened, invalidContact), WEAK_SCHEMA));
        assertThrows(IllegalArgumentException.class,
                () -> BankAccount.replay(accountId, List.of(mislabeled), VERSIONED_EVENTS));
        assertThrows(IllegalArgumentException.class,
                () -> BankAccount.replay(accountId, List.of(future), VERSIONED_EVENTS));
        assertThrows(IllegalArgumentException.class,
                () -> BankAccount.replay(accountId, List.of(opened, futureDeposit), VERSIONED_EVENTS));
    }

    private static ObjectNode opening() {
        return object().put("initialBalance", 100).put("currency", "EUR")
                .put("firstName", "Ana").put("lastName", "Novak");
    }

    private static ObjectNode contact() {
        return object().put("email", "legacy@example.test").put("phone", "+38640123456");
    }

    private static ObjectNode object() {
        return JsonNodeFactory.instance.objectNode();
    }

    private static StoredEvent event(UUID accountId, long sequence, String type, int version, JsonNode data) {
        return new StoredEvent(UUID.randomUUID(), accountId, sequence, type, version, Instant.EPOCH, data);
    }
}
