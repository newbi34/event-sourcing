package com.eventstore.experiment;

import com.eventstore.account.AccountEventSchema;
import com.eventstore.account.BankAccount;
import com.eventstore.account.BankAccountState;
import com.eventstore.event.StoredEvent;
import com.eventstore.projection.AccountStateProjection;
import com.eventstore.projection.CustomerAccountsProjection;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

final class ExperimentTables {
    private static final int BATCH_SIZE = 1_000;
    private final Statement sql;
    private final ObjectMapper json = new ObjectMapper();
    private final AccountStateProjection accounts = new AccountStateProjection();
    private final CustomerAccountsProjection customers = new CustomerAccountsProjection();

    ExperimentTables(Statement sql) throws SQLException {
        this.sql = sql;
        sql.execute("CREATE TABLE copied_events (LIKE events INCLUDING ALL)");
        sql.execute("CREATE TABLE account_projection (account_id UUID PRIMARY KEY, payload JSONB NOT NULL)");
        sql.execute("CREATE TABLE customer_projection (account_id UUID PRIMARY KEY, customer_id TEXT NOT NULL, payload JSONB NOT NULL)");
        sql.execute("CREATE INDEX ON customer_projection (customer_id)");
        sql.execute("""
                CREATE TABLE experiment_snapshots (
                    account_id UUID NOT NULL, sequence_number BIGINT NOT NULL, payload JSONB NOT NULL,
                    PRIMARY KEY (account_id, sequence_number)
                )
                """);
    }

    void reset() throws SQLException {
        sql.execute("TRUNCATE copied_events, lazy_transformed_events, lazy_transform_evidence, "
                + "account_projection, customer_projection, experiment_snapshots");
    }

    void useIntegerMigrationIds() throws SQLException {
        // The runner creates a fresh isolated schema for every case.
        sql.execute("ALTER TABLE lazy_transformed_events ALTER COLUMN migration_id TYPE INTEGER USING migration_id::integer");
        sql.execute("ALTER TABLE lazy_transform_evidence ALTER COLUMN migration_id TYPE INTEGER USING migration_id::integer");
    }

    void recordStorageBreakdown(Map<String, Long> metrics, boolean comparePayloads) throws SQLException {
        for (String table : List.of("events", "copied_events", "lazy_transformed_events", "lazy_transform_evidence")) {
            metrics.put(table + "_bytes", scalar("SELECT pg_total_relation_size('" + table + "')"));
        }
        if (comparePayloads) {
            metrics.put("source_payload_bytes", scalar("SELECT sum(pg_column_size(data)) FROM events"));
            if (metrics.get("copied_events") != null) {
                long bytes = scalar("SELECT sum(pg_column_size(data)) FROM copied_events");
                metrics.put("copied_payload_bytes", bytes);
                if (bytes != metrics.get("source_payload_bytes")) {
                    throw new IllegalStateException("Rename control changed total JSONB payload size");
                }
            }
        }
    }

    long scalar(String query) throws SQLException {
        try (var rows = sql.executeQuery(query)) {
            rows.next();
            return rows.getLong(1);
        }
    }

    long relationBytes() throws SQLException {
        return scalar("SELECT sum(pg_total_relation_size(oid)) FROM pg_class "
                + "WHERE relnamespace = current_schema()::regnamespace AND relkind = 'r'");
    }

    void clearSnapshots() throws SQLException {
        sql.execute("TRUNCATE experiment_snapshots");
    }

    long buildSnapshots(
            List<UUID> ids, Reader reader, AccountEventSchema schema, int interval) throws SQLException, IOException {
        long snapshots = 0;
        var connection = sql.getConnection();
        try (var insert = connection.prepareStatement("INSERT INTO experiment_snapshots VALUES (?, ?, ?::jsonb)")) {
            for (UUID id : ids) {
                List<StoredEvent> stream = reader.read(id, 0);
                BankAccountState state = null;
                for (int end = interval; end <= stream.size(); end += interval) {
                    List<StoredEvent> part = stream.subList(end - interval, end);
                    state = state == null ? BankAccount.replay(id, part, schema).state()
                            : BankAccount.replayFrom(state, part, schema).state();
                    insert.setObject(1, id);
                    insert.setLong(2, state.sequenceNumber());
                    insert.setString(3, json.writeValueAsString(state));
                    insert.addBatch();
                    snapshots++;
                    if (snapshots % BATCH_SIZE == 0) {
                        insert.executeBatch();
                    }
                }
            }
            insert.executeBatch();
        }
        return snapshots;
    }

    BankAccountState readSnapshot(UUID id) throws SQLException, IOException {
        try (var select = sql.getConnection().prepareStatement("""
                SELECT payload FROM experiment_snapshots
                WHERE account_id = ? ORDER BY sequence_number DESC LIMIT 1
                """)) {
            select.setObject(1, id);
            try (var rows = select.executeQuery()) {
                return rows.next() ? json.readValue(rows.getString(1), BankAccountState.class) : null;
            }
        }
    }

    Expected project(UUID id, List<StoredEvent> stream, AccountEventSchema schema) {
        var account = accounts.rebuild(stream, schema).get(id);
        var customer = customers.rebuild(stream, schema).get(account.customerId()).getFirst();
        return new Expected(account, customer);
    }

    void rebuild(Collection<UUID> ids, Reader reader, AccountEventSchema schema) throws SQLException, IOException {
        var connection = sql.getConnection();
        connection.setAutoCommit(false);
        try (var accountsInsert = connection.prepareStatement("INSERT INTO account_projection VALUES (?, ?::jsonb)");
             var customersInsert = connection.prepareStatement("INSERT INTO customer_projection VALUES (?, ?, ?::jsonb)")) {
            sql.execute("TRUNCATE account_projection, customer_projection");
            int pending = 0;
            for (UUID id : ids) {
                Expected projection = project(id, reader.read(id, 0), schema);
                accountsInsert.setObject(1, id);
                accountsInsert.setString(2, json.writeValueAsString(projection.account()));
                accountsInsert.addBatch();
                customersInsert.setObject(1, id);
                customersInsert.setString(2, projection.account().customerId());
                customersInsert.setString(3, json.writeValueAsString(projection.customer()));
                customersInsert.addBatch();
                if (++pending == BATCH_SIZE) {
                    flush(accountsInsert, customersInsert);
                    pending = 0;
                }
            }
            flush(accountsInsert, customersInsert);
            connection.commit();
        } catch (SQLException | IOException | RuntimeException failure) {
            try {
                connection.rollback();
            } catch (SQLException rollbackFailure) {
                failure.addSuppressed(rollbackFailure);
            }
            throw failure;
        } finally {
            connection.setAutoCommit(true);
        }
    }

    private static void flush(PreparedStatement accounts, PreparedStatement customers) throws SQLException {
        accounts.executeBatch();
        customers.executeBatch();
    }

    void checkProjectionTables(Map<UUID, Expected> expected) throws SQLException, IOException {
        try (var rows = sql.executeQuery("""
                SELECT account_id, a.payload, c.customer_id, c.payload
                FROM account_projection a FULL JOIN customer_projection c USING (account_id)
                """)) {
            int count = 0;
            while (rows.next()) {
                UUID id = rows.getObject(1, UUID.class);
                Expected result = expected.get(id);
                String account = rows.getString(2);
                String customer = rows.getString(4);
                if (result == null || account == null || customer == null
                        || !result.account().customerId().equals(rows.getString(3))
                        || !result.matchesProjection(new Expected(
                                json.readValue(account, AccountStateProjection.AccountState.class),
                                json.readValue(customer, CustomerAccountsProjection.AccountSummary.class)))) {
                    throw new IllegalStateException("Persisted projections differ for account " + id);
                }
                count++;
            }
            if (count != expected.size()) {
                throw new IllegalStateException("Persisted projection count differs");
            }
        }
    }

    static AccountStateProjection.AccountState businessState(BankAccountState state) {
        return new AccountStateProjection.AccountState(state.accountId(), state.balance(), state.currency(),
                state.status(), state.customerId(), state.email(), state.phone(), state.firstName(), state.lastName());
    }

    record Expected(AccountStateProjection.AccountState account, CustomerAccountsProjection.AccountSummary customer) {
        boolean matchesAccount(AccountStateProjection.AccountState actual) {
            return account.accountId().equals(actual.accountId())
                    && account.balance().compareTo(actual.balance()) == 0
                    && account.currency().equals(actual.currency())
                    && account.status() == actual.status()
                    && account.customerId().equals(actual.customerId())
                    && Objects.equals(account.email(), actual.email())
                    && Objects.equals(account.phone(), actual.phone())
                    && account.firstName().equals(actual.firstName())
                    && account.lastName().equals(actual.lastName());
        }

        boolean matchesProjection(Expected actual) {
            return matchesAccount(actual.account())
                    && customer.accountId().equals(actual.customer().accountId())
                    && customer.currency().equals(actual.customer().currency())
                    && customer.initialBalance().compareTo(actual.customer().initialBalance()) == 0
                    && customer.firstName().equals(actual.customer().firstName())
                    && customer.lastName().equals(actual.customer().lastName());
        }
    }

    @FunctionalInterface
    interface Reader {
        List<StoredEvent> read(UUID aggregateId, long offset) throws SQLException;
    }
}
