package com.eventstore.demo;

import com.eventstore.account.BankAccount;
import com.eventstore.config.DatabaseConfig;
import com.eventstore.event.NewEvent;
import com.eventstore.event.StoredEvent;
import com.eventstore.upcasting.AccountEventUpcaster;
import com.eventstore.upcasting.EventStreamUpcaster;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfEnvironmentVariable(named = "EVENTSTORE_TEST_POSTGRES", matches = "true")
class TransformationIntegrationTest {
    private static final String MIGRATION = "contacts";
    private static final EventStreamUpcaster SPLIT_CONTACTS = new AccountEventUpcaster(
            AccountEventUpcaster.Transformation.T3_SPLIT_CONTACT_DETAILS);

    @Test
    void copiesWholeStreamsIntoAnEmptyDestinationAndReadsThemBack() throws SQLException {
        TransformationDemo.withIsolatedStore(DatabaseConfig.load(), (store, sql) -> {
            UUID account = UUID.randomUUID();
            UUID other = UUID.randomUUID();
            store.append(account, 0, TransformationDemo.sampleEvents("customer-123", "ana@example.test"));
            store.append(other, 0, TransformationDemo.sampleEvents("customer-456", "luka@example.test"));
            List<StoredEvent> original = store.readStream(account, 0);
            sql.execute("CREATE TABLE copied_events (LIKE events INCLUDING ALL)");

            assertEquals(6, store.copyAndTransform("copied_events", SPLIT_CONTACTS));
            List<StoredEvent> copied = store.readCopiedStream("copied_events", account, 0);
            assertEquals(SPLIT_CONTACTS.upcast(original), copied);
            assertEquals(copied.subList(1, 3), store.readCopiedStream("copied_events", account, 1));
            assertEquals(3, store.readCopiedStream("copied_events", other, 0).size());
            assertEquals(original, store.readStream(account, 0));
            assertThrows(IllegalStateException.class, () -> store.copyAndTransform("copied_events", SPLIT_CONTACTS));
        });
    }

    @Test
    void rollsBackAnAlreadyExecutedBatchWhenALaterStreamFails() throws SQLException {
        TransformationDemo.withIsolatedStore(DatabaseConfig.load(), (store, sql) -> {
            UUID firstAccount = new UUID(0, 1);
            UUID secondAccount = new UUID(0, 2);
            List<NewEvent> longStream = new ArrayList<>(
                    TransformationDemo.sampleEvents("customer-123", "ana@example.test"));
            NewEvent deposit = new NewEvent("MoneyDeposited", 1, JsonNodeFactory.instance.objectNode()
                    .put("amount", 10).put("currency", "EUR"));
            longStream.addAll(Collections.nCopies(1_000, deposit));
            store.append(firstAccount, 0, longStream);
            store.append(secondAccount, 0, TransformationDemo.sampleEvents("customer-456", "luka@example.test"));
            sql.execute("CREATE TABLE copied_events (LIKE events INCLUDING ALL)");

            assertThrows(IllegalStateException.class, () -> store.copyAndTransform("copied_events", stream -> {
                if (stream.getFirst().aggregateId().equals(secondAccount)) {
                    throw new IllegalStateException("Second stream failed");
                }
                return stream;
            }));
            assertEquals(List.of(), store.readCopiedStream("copied_events", firstAccount, 0));
            assertEquals(longStream.size(), store.readStream(firstAccount, 0).size());
        });
    }

    @Test
    void cachesOnlyAccessedStreamsAndRebuildsAfterSourceOrMigrationChanges() throws SQLException {
        TransformationDemo.withIsolatedStore(DatabaseConfig.load(), (store, sql) -> {
            UUID account = UUID.randomUUID();
            UUID other = UUID.randomUUID();
            store.append(account, 0, TransformationDemo.sampleEvents("customer-123", "ana@example.test"));
            store.append(other, 0, TransformationDemo.sampleEvents("customer-456", "luka@example.test"));
            AtomicInteger calls = new AtomicInteger();
            EventStreamUpcaster countingTransform = stream -> {
                calls.incrementAndGet();
                return SPLIT_CONTACTS.upcast(stream);
            };

            List<StoredEvent> first = store.readStreamLazily(account, 1, MIGRATION, 2, countingTransform);
            assertEquals(List.of("AccountEmailChanged", "AccountPhoneChanged"),
                    first.stream().map(StoredEvent::eventType).toList());
            assertEquals(first, store.readStreamLazily(account, 1, MIGRATION, 2, countingTransform));
            assertEquals(List.of(), store.readStreamLazily(UUID.randomUUID(), 0, MIGRATION, 2, countingTransform));
            assertEquals(1, calls.get());
            try (var rows = sql.executeQuery("SELECT aggregate_id FROM lazy_transform_evidence")) {
                assertTrue(rows.next());
                assertEquals(account, rows.getObject(1, UUID.class));
                assertFalse(rows.next());
            }

            store.append(account, 2, List.of(TransformationDemo.contact("new@example.test")));
            List<StoredEvent> refreshed = store.readStreamLazily(account, 0, MIGRATION, 2, countingTransform);
            assertEquals(5, refreshed.size());
            assertEquals("new@example.test", BankAccount.replay(account, refreshed).state().email());
            assertEquals(2, calls.get());

            EventStreamUpcaster badTransform = stream -> {
                StoredEvent firstEvent = stream.getFirst();
                return List.of(firstEvent, new StoredEvent(firstEvent.eventId(), account, 2,
                        firstEvent.eventType(), firstEvent.version(), firstEvent.timestamp(), firstEvent.data()));
            };
            assertThrows(SQLException.class,
                    () -> store.readStreamLazily(account, 0, MIGRATION, 3, badTransform));
            assertEquals(refreshed, store.readStreamLazily(account, 0, MIGRATION, 2, countingTransform));
            assertEquals(2, calls.get());
            assertEquals(3, store.readStreamLazily(account, 0, MIGRATION, 3, stream -> stream).size());
            assertEquals(5, store.readStreamLazily(account, 0, "another-migration", 2, countingTransform).size());
            assertEquals(3, store.readStreamLazily(account, 0, MIGRATION, 3, stream -> stream).size());
            assertEquals(3, calls.get());
        });
    }

    @Test
    void currentLazyReadsReturnWhileTheAggregateLockIsHeld() throws SQLException {
        TransformationDemo.withIsolatedStore(DatabaseConfig.load(), (store, sql) -> {
            UUID account = UUID.randomUUID();
            store.append(account, 0, TransformationDemo.sampleEvents("customer-123", "ana@example.test"));
            List<StoredEvent> cached = store.readStreamLazily(account, 0, MIGRATION, 2, SPLIT_CONTACTS);
            assertEquals(3, cached.size());
            assertEquals(List.of(), store.readStreamLazily(account, 0, "filter-all", 2, stream -> List.of()));

            EventStreamUpcaster unexpectedTransform = stream -> {
                throw new AssertionError("A current cache entry must not be transformed again");
            };
            try (var threads = Executors.newSingleThreadExecutor()) {
                var connection = sql.getConnection();
                connection.setAutoCommit(false);
                try {
                    try (var lock = connection.prepareStatement(
                            "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
                        lock.setString(1, account.toString());
                        lock.execute();
                    }
                    var reads = threads.submit(() -> {
                        assertEquals(cached, store.readStreamLazily(account, 0, MIGRATION, 2, unexpectedTransform));
                        assertEquals(List.of(), store.readStreamLazily(account, 3, MIGRATION, 2, unexpectedTransform));
                        assertEquals(List.of(),
                                store.readStreamLazily(account, 0, "filter-all", 2, unexpectedTransform));
                        return null;
                    });
                    reads.get(5, TimeUnit.SECONDS);
                } catch (Exception exception) {
                    throw new AssertionError("Current lazy reads did not finish while the lock was held", exception);
                } finally {
                    connection.rollback();
                    connection.setAutoCommit(true);
                }
            }
        });
    }

    @Test
    void concurrentFirstReadsRunTheTransformationOnce() throws SQLException {
        TransformationDemo.withIsolatedStore(DatabaseConfig.load(), (store, sql) -> {
            UUID account = UUID.randomUUID();
            store.append(account, 0, TransformationDemo.sampleEvents("customer-123", "ana@example.test"));
            AtomicInteger calls = new AtomicInteger();
            CountDownLatch start = new CountDownLatch(1);
            EventStreamUpcaster countingTransform = stream -> {
                calls.incrementAndGet();
                return SPLIT_CONTACTS.upcast(stream);
            };
            try (var threads = Executors.newFixedThreadPool(2)) {
                var first = threads.submit(() -> {
                    start.await();
                    return store.readStreamLazily(account, 0, MIGRATION, 2, countingTransform);
                });
                var second = threads.submit(() -> {
                    start.await();
                    return store.readStreamLazily(account, 0, MIGRATION, 2, countingTransform);
                });
                start.countDown();
                assertEquals(first.get(15, TimeUnit.SECONDS), second.get(15, TimeUnit.SECONDS));
            } catch (Exception exception) {
                throw new AssertionError("Concurrent lazy reads did not finish", exception);
            }
            assertEquals(1, calls.get());
        });
    }
}
