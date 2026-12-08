package com.eventstore.demo;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.eventstore.account.BankAccount;
import com.eventstore.config.DatabaseConfig;
import com.eventstore.event.NewEvent;
import com.eventstore.event.StoredEvent;
import com.eventstore.generator.EventGenerator;
import com.eventstore.store.EventStore;
import com.eventstore.upcasting.AccountEventUpcaster;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

public final class EventStoreDemo {
    private static final long GENERATOR_SEED = 12345L;
    private static final int GENERATOR_AGGREGATE_COUNT = 10_000;
    private static final int GENERATOR_EVENTS_PER_AGGREGATE = 100;

    private EventStoreDemo() {
    }

    public static void main(String[] args) throws SQLException {
        if (args.length > 1 || (args.length == 1 && !"generate".equalsIgnoreCase(args[0]))) {
            throw new IllegalArgumentException("Usage: exec:java [-Dexec.args=generate]");
        }

        DatabaseConfig databaseConfig = DatabaseConfig.load();
        try (EventStore eventStore = new EventStore(
                databaseConfig.jdbcUrl(),
                databaseConfig.username(),
                databaseConfig.password())) {
            if (args.length == 1) {
                long insertedEvents = eventStore.appendNewStreams(EventGenerator.generateEvents(
                        GENERATOR_SEED, GENERATOR_AGGREGATE_COUNT, GENERATOR_EVENTS_PER_AGGREGATE));
                System.out.printf(
                        "Inserted %,d events across %,d aggregates (seed %d).%n",
                        insertedEvents, GENERATOR_AGGREGATE_COUNT, GENERATOR_SEED);
                return;
            }

            UUID accountId = UUID.randomUUID();
            String contactChangeId = UUID.randomUUID().toString();
            String nameChangeId = UUID.randomUUID().toString();
            ObjectMapper mapper = new ObjectMapper();

            List<NewEvent> events = List.of(
                new NewEvent("AccountOpened", 1, mapper.createObjectNode()
                        .put("ownerId", "customer-123")
                        .put("initialBalance", new BigDecimal("100.00"))
                        .put("currency", "EUR")
                        .put("firstName", "Ana")
                        .put("lastName", "Novak")),
                new NewEvent("MoneyDeposited", 1, mapper.createObjectNode()
                        .put("amount", new BigDecimal("50.00"))
                        .put("currency", "EUR")),
                new NewEvent("MoneyWithdrawn", 1, mapper.createObjectNode()
                        .put("amount", new BigDecimal("20.00"))
                        .put("currency", "EUR")),
                new NewEvent("AccountContactDetailsChanged", 1, mapper.createObjectNode()
                        .put("email", "ana@example.test")
                        .put("phone", "+38640123456")
                        .put("changeId", contactChangeId)),
                new NewEvent("AccountBlocked", 1, mapper.createObjectNode()
                        .put("reason", "customer-request")),
                new NewEvent("AccountUnblocked", 1, mapper.createObjectNode()
                        .put("reason", "review-completed")),
                new NewEvent("AccountHolderFirstNameChanged", 1, mapper.createObjectNode()
                        .put("changeId", nameChangeId)
                        .put("firstName", "Anja")),
                new NewEvent("AccountHolderLastNameChanged", 1, mapper.createObjectNode()
                        .put("changeId", nameChangeId)
                        .put("lastName", "Kovac")));

            eventStore.append(accountId, 0, events);
            List<StoredEvent> storedStream = eventStore.readStream(accountId, 0);
            BankAccount account = BankAccount.replay(accountId, storedStream);
            System.out.println("Replayed bank account from version 1 events:");
            System.out.println(account.state());
            for (AccountEventUpcaster.Transformation transformation
                    : AccountEventUpcaster.Transformation.values()) {
                List<StoredEvent> upcasted = new AccountEventUpcaster(
                        transformation, EventGenerator.DEFAULT_T4_WINDOW).upcast(storedStream);
                BankAccount evolvedAccount = BankAccount.replay(accountId, upcasted);
                System.out.printf("%s (in-memory only): %s%n",
                        transformation, evolvedAccount.state());
            }
        }
    }

}
