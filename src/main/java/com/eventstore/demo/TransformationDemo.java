package com.eventstore.demo;

import com.eventstore.account.BankAccount;
import com.eventstore.config.DatabaseConfig;
import com.eventstore.event.NewEvent;
import com.eventstore.event.StoredEvent;
import com.eventstore.store.EventStore;
import com.eventstore.store.IsolatedEventStore;
import com.eventstore.upcasting.AccountEventUpcaster;
import com.eventstore.upcasting.EventStreamUpcaster;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;

import java.io.IOException;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

final class TransformationDemo {
    private static final String MIGRATION = "contacts";
    private static final int VERSION = 2;
    private static final EventStreamUpcaster SPLIT_CONTACTS = new AccountEventUpcaster(
            AccountEventUpcaster.Transformation.T3_SPLIT_CONTACT_DETAILS);

    private TransformationDemo() {
    }

    static void run(DatabaseConfig config, String command) throws SQLException {
        withIsolatedStore(config, (store, sql) -> {
            UUID account = UUID.randomUUID();
            UUID otherAccount = UUID.randomUUID();
            store.append(account, 0, sampleEvents("customer-123", "ana@example.test"));
            store.append(otherAccount, 0, sampleEvents("customer-456", "luka@example.test"));
            if ("copy-and-transform".equals(command)) {
                showCopy(store, sql, account);
            } else {
                showLazyTransformation(store, sql, account);
            }
        });
    }

    private static void showCopy(EventStore store, Statement sql, UUID account) throws SQLException {
        sql.execute("CREATE TABLE copied_events (LIKE events INCLUDING ALL)");
        System.out.println("Copy-and-transform");
        long inserted = store.copyAndTransform("copied_events", SPLIT_CONTACTS);
        System.out.printf("Migrated %,d output events from %,d source events across %,d accounts.%n",
                inserted, count(sql, "events"), countAccounts(sql, "events"));
        printStream("Original events", store.readStream(account, 0));
        List<StoredEvent> copied = store.readCopiedStream("copied_events", account, 0);
        printStream("Read from copied_events", copied);
        printContact(account, copied);
    }

    private static void showLazyTransformation(EventStore store, Statement sql, UUID account)
            throws SQLException {
        AtomicInteger transformations = new AtomicInteger();
        EventStreamUpcaster upcaster = stream -> {
            transformations.incrementAndGet();
            return SPLIT_CONTACTS.upcast(stream);
        };
        System.out.println("Lazy transformation");
        System.out.printf("Before reading: %,d of %,d accounts cached.%n",
                count(sql, "lazy_transform_evidence"), countAccounts(sql, "events"));
        List<StoredEvent> firstRead = store.readStreamLazily(account, 0, MIGRATION, VERSION, upcaster);
        System.out.printf("First read: %,d transformation, %,d events persisted.%n",
                transformations.get(), count(sql, "lazy_transformed_events"));
        printStream("First read result", firstRead);
        List<StoredEvent> secondRead = store.readStreamLazily(account, 0, MIGRATION, VERSION, upcaster);
        System.out.printf("Second read: %,d additional transformations, same stream: %s.%n",
                transformations.get() - 1, firstRead.equals(secondRead));
        store.append(account, 2, List.of(contact("ana.new@example.test")));
        List<StoredEvent> refreshed = store.readStreamLazily(account, 0, MIGRATION, VERSION, upcaster);
        System.out.printf("After append: %,d transformations total, %,d cached events.%n",
                transformations.get(), refreshed.size());
        printContact(account, refreshed);
        System.out.printf("Accounts cached: %,d of %,d.%n",
                count(sql, "lazy_transform_evidence"), countAccounts(sql, "events"));
    }

    static List<NewEvent> sampleEvents(String customerId, String email) {
        return List.of(
                new NewEvent("AccountOpened", 1, JsonNodeFactory.instance.objectNode()
                        .put("ownerId", customerId)
                        .put("initialBalance", 100)
                        .put("currency", "EUR")
                        .put("firstName", "Ana")
                        .put("lastName", "Novak")),
                contact(email));
    }

    static NewEvent contact(String email) {
        return new NewEvent("AccountContactDetailsChanged", 1, JsonNodeFactory.instance.objectNode()
                .put("email", email)
                .put("phone", "+38640123456"));
    }

    private static void printStream(String label, List<StoredEvent> events) {
        System.out.println(label);
        for (StoredEvent event : events) {
            System.out.printf("  %d  %-30s  v%d%n",
                    event.sequenceNumber(), event.eventType(), event.version());
        }
    }

    private static void printContact(UUID account, List<StoredEvent> events) {
        var state = BankAccount.replay(account, events).state();
        System.out.printf("Replayed contact: %s / %s%n", state.email(), state.phone());
    }

    private static long count(Statement sql, String table) throws SQLException {
        try (var rows = sql.executeQuery("SELECT count(*) FROM " + table)) {
            rows.next();
            return rows.getLong(1);
        }
    }

    private static long countAccounts(Statement sql, String table) throws SQLException {
        try (var rows = sql.executeQuery("SELECT count(DISTINCT aggregate_id) FROM " + table)) {
            rows.next();
            return rows.getLong(1);
        }
    }

    static void withIsolatedStore(DatabaseConfig config, StoreAction action) throws SQLException {
        try {
            IsolatedEventStore.run(config, action::run);
        } catch (IOException exception) {
            throw new IllegalStateException("Could not read /db/schema.sql", exception);
        }
    }

    @FunctionalInterface
    interface StoreAction {
        void run(EventStore store, Statement sql) throws SQLException;
    }
}
