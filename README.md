# PostgreSQL Event Store

A small Java 17 event store backed by PostgreSQL 16. It appends versioned JSON events
to aggregate streams and reads them back in sequence order.

## Start PostgreSQL

Create the local database config file (it is ignored by Git):

```powershell
Copy-Item .env.example .env
```

Edit `.env` to change the database host, port, name, username, or password. Docker
Compose and the Java application both read these settings; environment variables with
the same names override the file. `.env.example` contains development-only credentials;
do not use them in production.

```powershell
docker compose up -d
```

Docker creates the `events` table from `src/main/resources/db/schema.sql` when the
database volume is first initialized. PostgreSQL applies the configured database name
and credentials only when creating a new volume; changing them later does not update
an existing database user.
To remove the former redundant aggregate index from an existing volume, apply
`DROP INDEX IF EXISTS idx_events_aggregate_id;` once; the initialization script is not
re-run automatically for an existing volume.

To run the example (requires Java 17 or newer; the Maven Wrapper downloads Maven
automatically the first time):

```powershell
.\mvnw.cmd compile exec:java
```

The basic example appends version 1 bank-account events, reads the stream, and replays
it into the account's current state (balance, status, owner, contact details, and name).
This baseline does not perform upcasting.

Run the test suite with:

```powershell
.\mvnw.cmd test
```

Surefire reports are written to `target\surefire-reports\`.

## Schema evolution and upcasting

`AccountEventUpcaster` applies one of the specified T1–T4 transformations to an
in-memory stream. It does not update stored events. T1 adds `ownerEmail`, T2 renames
`ownerId` to `customerId`, T3 splits contact changes while retaining their
`sourceEventId` and `changeId`, and T4 merges matching name changes. T4 validates the
pair's `changeId` and maximum event distance; an unmatched pair fails the upcast.
The generator accepts T4 windows 2, 4, 8, and 16.

`UpcastingChain` applies registered upcasters in order and supports the specification's
chain depths V1=0, V2=3, and V3=9. The specification defines the depths but does not
define nine distinct schema transformations, so the nine-step chain must be supplied
explicitly rather than filled with invented no-op migrations.

To generate and store the experiment's default bank-account dataset (10,000 accounts,
100 events per account, seed 12345), run:

```powershell
.\mvnw.cmd exec:java "-Dexec.args=generate"
```

This inserts 1,000,000 version-1 JSON events in one transaction. Account IDs and event
content are reproducible for the same seed. The generated streams use new aggregate
IDs, so run this against an empty database; a repeated import will fail on the existing
sequence numbers rather than append a duplicate dataset. Override the database with
the `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, and `DB_PASSWORD` environment variables
if needed.

## Use the event store

`append` takes the aggregate's expected current sequence number. The first append
uses `0`; the store assigns consecutive sequence numbers starting at `1`. Appends
are transactional and use a PostgreSQL transaction-level advisory lock per aggregate.
If another writer has advanced the stream, `OptimisticConcurrencyException` is thrown.
The store reuses database connections through HikariCP; close it when its lifecycle
ends. Both append methods use JDBC batches of up to 1,000 rows, with PostgreSQL batch
rewriting enabled in the JDBC URL.

The event ID primary key is a random UUID, which scatters inserts across its B-tree.
That is acceptable for these experiments but can reduce write locality; it should be
considered when interpreting write measurements. The aggregate/sequence unique
constraint already provides the index needed for stream reads, so there is no separate
aggregate ID index.

```java
DatabaseConfig config = DatabaseConfig.load();
try (EventStore store = new EventStore(
        config.jdbcUrl(), config.username(), config.password())) {

    ObjectMapper mapper = new ObjectMapper();
    UUID accountId = UUID.randomUUID();
    List<NewEvent> events = List.of(
        new NewEvent("AccountOpened", 1, mapper.createObjectNode()
                .put("ownerId", "customer-123")
                .put("initialBalance", new BigDecimal("100.00"))
                .put("currency", "EUR")
                .put("firstName", "Ana")
                .put("lastName", "Novak")),
        new NewEvent("MoneyDeposited", 1, mapper.createObjectNode()
                .put("amount", new BigDecimal("50.00"))
                .put("currency", "EUR")));

    store.append(accountId, 0, events);
    BankAccount account = BankAccount.replay(accountId, store.readStream(accountId, 0));
    System.out.println(account.state());
}
```

`version` is the event payload schema version. `readStream(aggregateId, afterSequenceNumber)`
returns events strictly after the supplied sequence number.
For a table migration, `copyAndTransform` expects a separate, empty destination table
with the event columns and constraints; the whole migration is committed atomically.

## H1 pilot benchmarks

The optional `benchmarks` Maven profile adds JMH 1.37 without adding benchmark
dependencies to the regular application build. It measures:

- JSON payload deserialization and upcasting of every event at stream lengths
  E1–E5 (100/500/1,000/5,000/10,000) and chain depths 0/1/3/6/9.
- In-memory deserialization, upcasting, and replay of a fixed-seed, uniform
  1,000-aggregate sample at those stream lengths and depths 0/3/9.

The reconstruction benchmark excludes PostgreSQL reads. Each chain step
deep-copies and changes the JSON data of every event, so it models the H1
assumption that 100% of events are transformed; it is not one of the domain
T1–T4 transformations. Each reconstruction invocation processes 1,000
aggregates; JMH reports its time normalized per aggregate.

Run the full pilot in PowerShell:

```powershell
.\scripts\run-h1-pilot.ps1
```

Each run gets its own UTC-named directory under `results\h1-pilot\`. Keep the
raw `jmh-results.json`, `environment.json`, build log, and console log together.
The raw JMH JSON includes each parameter combination, score, and confidence
interval; the environment file records the commit, JVM, OS, CPU count, benchmark
parameters, and JMH settings. Do not combine raw measurements from different
machines or JVM configurations into one result file. Derived tables/plots
should be generated separately so the raw measurements remain unchanged.

## H1 component benchmarks

The component JMH suite adds PostgreSQL stream reads, read-and-replay,
transactional batched `append`, bulk JDBC batch inserts, and hit/miss/stale-version
checks against a benchmark-only lazy-transformation evidence table. It also
measures the first T1 transform-and-persist path, a later evidence-hit read, and
the actual T1 upcaster in memory. Database benchmarks require the configured
PostgreSQL instance to be running.

Each JMH trial creates a uniquely named schema and drops only that schema at
trial teardown. Write benchmarks truncate their isolated events table between
iterations. Lazy benchmarks use the specified parallel event-table and
aggregate-id/version evidence shape, but are benchmark-only prototypes, not an
implemented production lazy strategy. Snapshot and projection-rebuild costs
are not measured because those mechanisms are not implemented yet.

Run the component suite in PowerShell:

```powershell
.\scripts\run-h1-components.ps1
```

Results and environment metadata are stored under
`results\h1-components\` separately from the in-memory H1 pilot.

## Cost-model forecasts

Use the standard-library Python script to fit simple per-event costs to the latest
non-empty H1 pilot and component JMH result files and print forecasts for H2, H3,
H4, and H7. The report is also saved to `results\cost-model.txt` by default:

```powershell
py .\scripts\cost-model.py
```

Choose another output file with `--output`:

```powershell
py .\scripts\cost-model.py --output results\forecasts\cost-model.txt
```

These are component-based estimates, not validation of the hypotheses. H2/H3/H4/H7
end-to-end benchmark suites are not implemented; snapshot, projection-rebuild,
and strategy-specific weak-schema/versioned-event costs are not measured. The
script reports those limitations alongside its forecasts.
`EventStore.copyAndTransform(targetTable, upcaster)` provides the table migration
path. It reads the source table through one ordered cursor, transforms one aggregate
at a time, and batches destination inserts across stream boundaries in chunks of
1,000; the destination table must already exist and be empty. The H2/H3/H7 migration
estimates model one whole-table scan and bulk write rather than one transaction per
stream, but extrapolate component measurements and are not measurements of this
streaming migration.

For an abbreviated launch check, use JMH directly:

```powershell
.\mvnw.cmd clean -Pbenchmarks -DskipTests package
java -jar target\benchmarks.jar "com.eventstore.benchmark.H1JmhBenchmarks.*" -f 1 -wi 0 -i 1 -r 100ms -p eventsPerStream=100 -p chainDepth=0,3
```
