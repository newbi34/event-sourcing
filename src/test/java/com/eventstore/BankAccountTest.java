package com.eventstore;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.eventstore.account.BankAccount;
import com.eventstore.account.BankAccountState;
import com.eventstore.event.StoredEvent;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BankAccountTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void replaysVersionOneEventsIntoTheExpectedAccountState() {
        UUID accountId = UUID.randomUUID();
        List<StoredEvent> events = List.of(
                event(accountId, 1, "AccountOpened", 1, MAPPER.createObjectNode()
                        .put("ownerId", "customer-123")
                        .put("initialBalance", 100.00)
                        .put("currency", "EUR")
                        .put("firstName", "Ana")
                        .put("lastName", "Novak")),
                event(accountId, 2, "MoneyDeposited", 1, MAPPER.createObjectNode()
                        .put("amount", 50.00)
                        .put("currency", "EUR")),
                event(accountId, 3, "MoneyWithdrawn", 1, MAPPER.createObjectNode()
                        .put("amount", 20.00)
                        .put("currency", "EUR")),
                event(accountId, 4, "AccountContactDetailsChanged", 1, MAPPER.createObjectNode()
                        .put("email", "ana@example.test")
                        .put("phone", "+38640123456")),
                event(accountId, 5, "AccountBlocked", 1, MAPPER.createObjectNode()),
                event(accountId, 6, "AccountUnblocked", 1, MAPPER.createObjectNode()),
                event(accountId, 7, "AccountHolderFirstNameChanged", 1, MAPPER.createObjectNode()
                        .put("firstName", "Anja")),
                event(accountId, 8, "AccountHolderLastNameChanged", 1, MAPPER.createObjectNode()
                        .put("lastName", "Kovac")));

        BankAccountState state = BankAccount.replay(accountId, events).state();

        assertEquals(accountId, state.accountId());
        assertEquals(0, new BigDecimal("130.00").compareTo(state.balance()));
        assertEquals("EUR", state.currency());
        assertEquals(BankAccountState.Status.ACTIVE, state.status());
        assertEquals("customer-123", state.customerId());
        assertEquals("ana@example.test", state.email());
        assertEquals("+38640123456", state.phone());
        assertEquals("Anja", state.firstName());
        assertEquals("Kovac", state.lastName());
        assertEquals(8, state.sequenceNumber());
    }

    @Test
    void rejectsUnsupportedVersionsAndBrokenSequences() {
        UUID accountId = UUID.randomUUID();
        StoredEvent opened = event(accountId, 1, "AccountOpened", 1, MAPPER.createObjectNode()
                .put("ownerId", "customer-123")
                .put("initialBalance", 100.00)
                .put("currency", "EUR")
                .put("firstName", "Ana")
                .put("lastName", "Novak"));

        StoredEvent invalidVersion = event(
                accountId, 2, "MoneyDeposited", 0, MAPPER.createObjectNode()
                        .put("amount", 10.00)
                        .put("currency", "EUR"));
        StoredEvent skippedSequence = event(
                accountId, 3, "MoneyDeposited", 1, MAPPER.createObjectNode()
                        .put("amount", 10.00)
                        .put("currency", "EUR"));

        assertThrows(IllegalArgumentException.class,
                () -> BankAccount.replay(accountId, List.of(opened, invalidVersion)));
        assertThrows(IllegalArgumentException.class,
                () -> BankAccount.replay(accountId, List.of(opened, skippedSequence)));
    }

    private static StoredEvent event(UUID accountId, long sequence, String type, int version, ObjectNode data) {
        return new StoredEvent(
                UUID.randomUUID(),
                accountId,
                sequence,
                type,
                version,
                Instant.parse("2026-01-01T00:00:00Z").plusSeconds(sequence),
                data);
    }
}
