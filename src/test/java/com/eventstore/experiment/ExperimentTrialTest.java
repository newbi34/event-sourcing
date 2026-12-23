package com.eventstore.experiment;

import com.eventstore.config.DatabaseConfig;
import com.eventstore.generator.EventGenerator;
import com.eventstore.store.IsolatedEventStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashMap;
import java.util.Map;

import static com.eventstore.account.AccountEventSchema.COMPATIBLE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfEnvironmentVariable(named = "EVENTSTORE_TEST_POSTGRES", matches = "true")
class ExperimentTrialTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void checksUnaccessedAggregateWithoutCreatingExtraLazyCacheEntries(boolean posthoc) throws Exception {
        ExperimentCase test = new ExperimentCase("h3", ExperimentCase.Strategy.LAZY_TRANSFORMATION,
                100, 4, ExperimentCase.Change.ATTRIBUTES, 0, 0, ExperimentCase.Distribution.UNIFORM, 0.1);
        IsolatedEventStore.run(DatabaseConfig.load(), (store, sql) -> {
            var trial = new ExperimentTrial(test, new ExperimentRunner.Settings(true, 0, 1, 1, posthoc), store, sql);
            var metrics = new HashMap<String, Long>();
            trial.run(metrics);
            assertEquals(1L, metrics.get("cached_aggregates"));
            assertEquals(1L, metrics.get("transform_calls"));
            try (var rows = sql.executeQuery("SELECT count(*) FROM lazy_transform_evidence")) {
                assertTrue(rows.next());
                assertEquals(1L, rows.getLong(1));
            }
            if (posthoc) {
                try (var rows = sql.executeQuery("SELECT migration_id, pg_typeof(migration_id)::text FROM lazy_transform_evidence")) {
                    assertTrue(rows.next());
                    assertEquals(1, rows.getInt(1));
                    assertEquals("integer", rows.getString(2));
                }
            }

            assertEquals(3, sql.executeUpdate("""
                    UPDATE events
                    SET data = jsonb_set(data, '{initialBalance}', to_jsonb((data->>'initialBalance')::numeric + 1))
                    WHERE sequence_number = 1 AND aggregate_id NOT IN
                        (SELECT aggregate_id FROM lazy_transform_evidence)
                    """));
            var rejectedMetrics = new HashMap<String, Long>();
            var failure = assertThrows(IllegalStateException.class, () -> trial.run(rejectedMetrics));
            assertTrue(failure.getMessage().contains("Final account state or projection differs"));
            assertTrue(rejectedMetrics.containsKey("verification_ns"));
        });
    }

    @Test
    void renameControlPreservesStoredJsonbSize() throws Exception {
        for (ExperimentCase test : ExperimentCase.posthocMatrix("h2")) {
            IsolatedEventStore.run(DatabaseConfig.load(), (store, sql) -> {
                var trial = new ExperimentTrial(test, new ExperimentRunner.Settings(true, 0, 1, 2, true), store, sql);
                var metrics = new HashMap<String, Long>();
                trial.run(metrics);
                if (test.strategy() == ExperimentCase.Strategy.COPY_AND_TRANSFORM) {
                    assertEquals(metrics.get("source_payload_bytes"), metrics.get("copied_payload_bytes"));
                }
                assertEquals(400L, metrics.get("cycle_2_events_replayed"));
            });
        }
    }

    @Test
    void detectsExtraCustomerProjectionRows() throws Exception {
        IsolatedEventStore.run(DatabaseConfig.load(), (store, sql) -> {
            var tables = new ExperimentTables(sql);
            var fixture = EventGenerator.generateEvents(EventGenerator.DEFAULT_SEED, 1, 1).iterator().next();
            var id = fixture.aggregateId();
            var source = store.append(id, 0, fixture.events());
            var expected = Map.of(id, tables.project(id, source, COMPATIBLE));
            tables.rebuild(expected.keySet(), store::readStream, COMPATIBLE);
            tables.checkProjectionTables(expected);

            sql.execute("""
                    INSERT INTO customer_projection VALUES
                        ('00000000-0000-0000-0000-000000000000', 'extra-customer', '{}'::jsonb)
                    """);
            assertThrows(IllegalStateException.class, () -> tables.checkProjectionTables(expected));
        });
    }
}
