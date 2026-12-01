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

To run the example (requires Java 17 or newer; the Maven Wrapper downloads Maven
automatically the first time):

```powershell
.\mvnw.cmd compile exec:java
```

The basic example appends version 1 bank-account events, reads the stream, and replays
it into the account's current state (balance, status, owner, contact details, and name).
This baseline does not perform upcasting.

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

```java
DatabaseConfig config = DatabaseConfig.load();
EventStore store = new EventStore(config.jdbcUrl(), config.username(), config.password());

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
```

`version` is the event payload schema version. `readStream(aggregateId, afterSequenceNumber)`
returns events strictly after the supplied sequence number.
