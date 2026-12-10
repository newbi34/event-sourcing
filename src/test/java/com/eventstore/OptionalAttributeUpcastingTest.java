package com.eventstore;

import com.eventstore.account.BankAccount;
import com.eventstore.event.StoredEvent;
import com.eventstore.upcasting.OptionalAttributeUpcasting;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OptionalAttributeUpcastingTest {
    @Test
    void upgradesEveryRevisionWithoutChangingReplayOrMutatingSource() {
        UUID accountId = UUID.randomUUID();
        ObjectNode payload = JsonNodeFactory.instance.objectNode()
                .put("ownerId", "owner")
                .put("currency", "EUR")
                .put("initialBalance", 100)
                .put("firstName", "Ana")
                .put("lastName", "Novak")
                .put("sourceSystem", "ledger");
        StoredEvent original = new StoredEvent(
                UUID.randomUUID(), accountId, 1, "AccountOpened", 1, Instant.EPOCH, payload);
        List<StoredEvent> source = List.of(original);
        List<String> attributes = List.of("sourceSystem", "channel", "correlationId",
                "causationId", "actorId", "requestId", "tenantId", "traceId", "externalReference");

        assertSame(original, OptionalAttributeUpcasting.toVersion(1).upcast(source).get(0));
        for (int version = 2; version <= 10; version++) {
            List<StoredEvent> upgraded = OptionalAttributeUpcasting.toVersion(version).upcast(source);
            StoredEvent event = upgraded.get(0);
            assertEquals(version, event.version());
            assertEquals(original.eventId(), event.eventId());
            assertEquals(original.timestamp(), event.timestamp());
            assertEquals(original.eventType(), event.eventType());
            assertEquals("ledger", event.data().get("sourceSystem").textValue());
            for (int index = 1; index < attributes.size(); index++) {
                String attribute = attributes.get(index);
                assertEquals(index < version - 1, event.data().has(attribute), attribute);
                if (event.data().has(attribute)) {
                    assertTrue(event.data().get(attribute).isNull(), attribute);
                }
                assertFalse(payload.has(attribute), attribute);
            }
            assertEquals(BankAccount.replay(accountId, source).state(),
                    BankAccount.replay(accountId, upgraded).state());
        }

        List<StoredEvent> versionThree = OptionalAttributeUpcasting.toVersion(3).upcast(source);
        List<StoredEvent> versionTen = OptionalAttributeUpcasting.toVersion(10).upcast(source);
        assertEquals(versionTen, OptionalAttributeUpcasting.toVersion(10).upcast(versionThree));
        assertSame(versionTen.get(0),
                OptionalAttributeUpcasting.toVersion(10).upcast(versionTen).get(0));
    }
}
