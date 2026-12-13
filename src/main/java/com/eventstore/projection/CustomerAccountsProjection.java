package com.eventstore.projection;

import com.eventstore.account.AccountEventSchema;
import com.eventstore.event.StoredEvent;
import com.fasterxml.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

public final class CustomerAccountsProjection {
    public Map<String, List<AccountSummary>> rebuild(Iterable<StoredEvent> events) {
        return rebuild(events, AccountEventSchema.COMPATIBLE);
    }

    public Map<String, List<AccountSummary>> rebuild(
            Iterable<StoredEvent> events, AccountEventSchema schema) {
        Objects.requireNonNull(events, "events");
        Objects.requireNonNull(schema, "schema");
        Set<UUID> aggregateIds = new HashSet<>();
        Map<UUID, StoredEvent> openedEvents = new HashMap<>();
        for (StoredEvent event : events) {
            Objects.requireNonNull(event, "events must not contain null");
            UUID aggregateId = Objects.requireNonNull(event.aggregateId(), "aggregateId");
            aggregateIds.add(aggregateId);
            if (!event.eventType().equals("AccountOpened")) {
                continue;
            }
            if (event.sequenceNumber() != 1) {
                throw new IllegalArgumentException(
                        "AccountOpened must be the first event in its stream");
            }
            if (openedEvents.putIfAbsent(aggregateId, event) != null) {
                throw new IllegalArgumentException(
                        "Account stream contains multiple AccountOpened events");
            }
        }

        Map<String, List<AccountSummary>> projection = new TreeMap<>();
        for (UUID aggregateId : aggregateIds) {
            StoredEvent opened = openedEvents.get(aggregateId);
            if (opened == null) {
                throw new IllegalArgumentException(
                        "Account stream has no AccountOpened event: " + aggregateId);
            }
            JsonNode data = Objects.requireNonNull(opened.data(), "AccountOpened data");
            String customerId = schema.customerId(opened);
            AccountSummary account = new AccountSummary(
                    aggregateId,
                    requiredText(data, "currency"),
                    requiredAmount(data, "initialBalance"),
                    requiredText(data, "firstName"),
                    requiredText(data, "lastName"));
            projection.computeIfAbsent(customerId, ignored -> new ArrayList<>()).add(account);
        }

        Map<String, List<AccountSummary>> immutableProjection = new TreeMap<>();
        projection.forEach((customerId, accounts) -> {
            accounts.sort(Comparator.comparing(AccountSummary::accountId));
            immutableProjection.put(customerId, List.copyOf(accounts));
        });
        return Map.copyOf(immutableProjection);
    }

    private static BigDecimal requiredAmount(JsonNode data, String field) {
        JsonNode value = data.get(field);
        if (value == null || !value.isNumber()) {
            throw new IllegalArgumentException(
                    "AccountOpened data must contain numeric " + field);
        }
        return value.decimalValue();
    }

    private static String requiredText(JsonNode data, String field) {
        JsonNode value = data.get(field);
        if (value == null || !value.isTextual() || value.textValue().isBlank()) {
            throw new IllegalArgumentException(
                    "AccountOpened data must contain non-empty " + field);
        }
        return value.textValue();
    }

    public record AccountSummary(
            UUID accountId,
            String currency,
            BigDecimal initialBalance,
            String firstName,
            String lastName) {
    }
}
