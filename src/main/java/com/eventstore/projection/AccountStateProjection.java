package com.eventstore.projection;

import com.eventstore.account.AccountEventSchema;
import com.eventstore.account.BankAccount;
import com.eventstore.account.BankAccountState;
import com.eventstore.event.StoredEvent;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public final class AccountStateProjection {
    public Map<UUID, AccountState> rebuild(Iterable<StoredEvent> events) {
        return rebuild(events, AccountEventSchema.COMPATIBLE);
    }

    public Map<UUID, AccountState> rebuild(Iterable<StoredEvent> events, AccountEventSchema schema) {
        Objects.requireNonNull(events, "events");
        Objects.requireNonNull(schema, "schema");
        Map<UUID, List<StoredEvent>> streams = new HashMap<>();
        for (StoredEvent event : events) {
            Objects.requireNonNull(event, "events must not contain null");
            streams.computeIfAbsent(event.aggregateId(), ignored -> new ArrayList<>())
                    .add(event);
        }

        Map<UUID, AccountState> projection = new HashMap<>();
        for (Map.Entry<UUID, List<StoredEvent>> stream : streams.entrySet()) {
            stream.getValue().sort(Comparator.comparingLong(StoredEvent::sequenceNumber));
            BankAccountState state = BankAccount.replay(
                    stream.getKey(), stream.getValue(), schema).state();
            projection.put(stream.getKey(), new AccountState(
                    state.accountId(),
                    state.balance(),
                    state.currency(),
                    state.status(),
                    state.customerId(),
                    state.email(),
                    state.phone(),
                    state.firstName(),
                    state.lastName()));
        }
        return Map.copyOf(projection);
    }

    public record AccountState(
            UUID accountId,
            BigDecimal balance,
            String currency,
            BankAccountState.Status status,
            String customerId,
            String email,
            String phone,
            String firstName,
            String lastName) {
    }
}
