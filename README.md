# PostgreSQL Event Store

A small Java 21 LTS event store backed by PostgreSQL 18. It appends versioned JSON events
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

PostgreSQL 18 stores its data in the `postgres18_data` volume. To bring data from a
previous PostgreSQL 16 installation, dump the database from the old server and restore
it into an empty PostgreSQL 18 database. See the [PostgreSQL upgrade guide](https://www.postgresql.org/docs/18/upgrading.html).

Docker creates the `events` table from `src/main/resources/db/schema.sql` when the
database volume is first initialized. PostgreSQL applies the configured database name
and credentials only when creating a new volume; changing them later does not update
an existing database user.
To remove the former redundant aggregate index from an existing volume, apply
`DROP INDEX IF EXISTS idx_events_aggregate_id;` once; the initialization script is not
re-run automatically for an existing volume.

To run the example, use JDK 21 and Maven:

```powershell
mvn compile exec:java
```

The basic example appends version 1 bank-account events, reads the stream, and replays
it into the account's current state (balance, status, owner, contact details, and name).
This baseline does not perform upcasting.

Run the test suite with:

```powershell
mvn test
```

Surefire reports are written to `target\surefire-reports\`.

## Schema evolution

The bank-account readers support two strategies that replay stored events directly.
Use the same strategy for aggregate replay and projection rebuilds.

```java
List<StoredEvent> stream = store.readStream(accountId, 0);
AccountEventSchema schema = AccountEventSchema.VERSIONED_EVENTS;
BankAccountState state = BankAccount.replay(accountId, stream, schema).state();
var accountStates = new AccountStateProjection().rebuild(stream, schema);
var customerAccounts = new CustomerAccountsProjection().rebuild(stream, schema);
```

### Weak schema

Use `AccountEventSchema.WEAK_SCHEMA` to add optional fields to existing event types.
New writes keep the original version and required fields. The reader ignores unknown
fields. A missing or null `ownerEmail` defaults to null on `AccountOpened` and to
the existing `email` on `AccountContactDetailsChanged`. Field renames, event splits,
and event merges require a different strategy.

### Versioned events

Use `AccountEventSchema.VERSIONED_EVENTS` to read old and new event shapes in the
same stream. New writes choose the event type and payload version from the table.
Replay uses those two values to select the handler and rejects unknown versions.

| Event type | Version | Payload change |
|---|---:|---|
| `AccountOpened` | 1 | Original `ownerId` |
| `AccountOpened` | 2 | Adds optional `ownerEmail` |
| `AccountOpened` | 3 | Uses `customerId` in place of `ownerId` |
| `AccountContactDetailsChanged` | 1 | Original `email` and `phone` |
| `AccountContactDetailsChanged` | 2 | Adds optional `ownerEmail` |
| `AccountEmailChanged`, `AccountPhoneChanged` | 2 | Record email and phone changes independently |
| `AccountHolderNameChanged` | 2 | Records both `givenName` and `familyName` |

Unchanged event types keep version 1. Replay still applies historical contact and
first- or last-name changes at their original sequence numbers.

The demos append new events to the configured PostgreSQL database.

```powershell
mvn compile exec:java "-Dexec.args=weak-schema"
mvn compile exec:java "-Dexec.args=versioned-events"
```

### Upcasting

The existing replay and projection overloads accept baseline and upcast payloads.

`AccountEventUpcaster` applies one of the specified T1–T4 transformations to an
in-memory stream. It does not update stored events. T1 adds `ownerEmail`, T2 renames
`ownerId` to `customerId`, T3 splits contact changes while retaining their
`sourceEventId` and `changeId`, and T4 merges matching name changes. T4 validates the
pair's `changeId` and maximum event distance; an unmatched pair fails the upcast.
The generator places T4 pairs next to each other in baseline streams. Pass
an explicit window of 2, 4, 8, or 16 to generate H5 streams with that exact
distance. H5 holds pair count constant across the four windows. Each completed
generation logs the realized counts and shares of event types.

`UpcastingChain` applies registered upcasters in order. Pass a version from 1
through 10 to `OptionalAttributeUpcasting.toVersion` to build the chain shared
by H1, H6, and H7. Nine consecutive migrations add `sourceSystem`, `channel`,
`correlationId`, `causationId`, `actorId`, `requestId`, `tenantId`, `traceId`,
and `externalReference`. Each adds a nullable attribute to events at its source
version, preserves existing values and event identity, and advances the schema
version by one. The same chain can be passed to `EventStore.copyAndTransform`.

### Copy-and-transform

Create a separate empty destination table, pause source writes during migration
and cutover, and copy using an upcaster. The store reads and transforms whole
streams and commits the destination in one transaction. If a stream fails,
PostgreSQL rolls back the destination writes. Switch readers to the copy after
the migration succeeds.

```sql
CREATE TABLE copied_events (LIKE events INCLUDING ALL);
```

```java
store.copyAndTransform("copied_events", OptionalAttributeUpcasting.toVersion(3));
List<StoredEvent> migrated = store.readCopiedStream("copied_events", accountId, 0);
```

![Copy-and-transform demo output showing the bulk migration and replay from the destination table](docs/screenshots/copy-and-transform.png)

### Lazy transformation

`readStreamLazily` transforms the full aggregate on its first read. It commits
the transformed events and the evidence row together. Later reads check the
migration version and source sequence and fetch the stored result in one
statement. A cache miss takes the same aggregate lock as `append` and rechecks
the evidence before rebuilding.

```java
List<StoredEvent> migrated = store.readStreamLazily(
        accountId, 0, "optional-attributes", 3, OptionalAttributeUpcasting.toVersion(3));
```

Reuse a migration ID for the same transformation and increment its version when
you change the rules. Read from offset `0` for aggregate replay. Nonzero offsets
refer to the current transformed sequence, which can differ from the source
sequence after a split or merge.

![Lazy transformation demo output showing a first-read transform, a cache hit, and a rebuild after append](docs/screenshots/lazy-transformation.png)

For an existing Docker volume, apply [schema.sql](src/main/resources/db/schema.sql)
to create the two lazy transformation tables. The demo commands create and remove
their own schemas in the configured PostgreSQL database.

```powershell
mvn compile exec:java "-Dexec.args=copy-and-transform"
mvn compile exec:java "-Dexec.args=lazy-transformation"
```

Run the PostgreSQL integration tests with an account that can create schemas.

```powershell
$env:EVENTSTORE_TEST_POSTGRES = "true"
mvn test
Remove-Item Env:EVENTSTORE_TEST_POSTGRES
```

To generate and store the experiment's default bank-account dataset (10,000 accounts,
100 events per account, seed 12345), run:

```powershell
mvn exec:java "-Dexec.args=generate"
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

The reconstruction benchmark excludes PostgreSQL reads. Its version-1 inputs
exercise every selected migration for every event through the production
`UpcastingChain`. Each reconstruction invocation processes 1,000 aggregates
and JMH reports its time per aggregate. `SchemaEvolutionJmhBenchmarks` measures
the same in-memory reconstruction path for H6 with target versions 1/3/10
and H7 with target versions 3/10 and stream lengths 500/5,000. These cases
cover the upcasting arm. H6 strategy comparisons and H7 database migration
and other strategy measurements require separate benchmarks.

Run a development pilot on Windows in PowerShell:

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

To profile allocations and GC for the 25 H1 upcasting cases and plot the
residuals, run the following from the repository root with Maven and Java on
the PATH:

```powershell
mvn -Pbenchmarks -DskipTests package
New-Item -ItemType Directory -Force results/h1-gc/run | Out-Null
java -jar target/benchmarks.jar '.*H1JmhBenchmarks.upcastEvents$' -prof gc -f 1 -wi 2 -i 3 -w 300ms -r 300ms -jvmArgs '-Xms512m -Xmx512m' -foe true -rf json -rff results/h1-gc/run/jmh-results.json
py scripts/cost-model.py --upcast-only --upcast-results results/h1-gc/run/jmh-results.json --output results/h1-gc/run/analysis.txt --residual-plot results/h1-gc/run/residuals.svg
```

The analysis fits latency against chain depth separately for each stream
length, including depth zero. It reports the fitted intercept, slope, R²,
residuals, and allocation and collection metrics. Keep production-chain
measurements separate from older pilot runs that used a benchmark-local loop.
To run the H6 and H7 upcasting cases, use
`java -jar target/benchmarks.jar '.*SchemaEvolutionJmhBenchmarks.*'`.

## H1 component benchmarks

The component JMH suite adds PostgreSQL stream reads, read-and-replay,
transactional batched `append`, bulk JDBC batch inserts, and hit/miss/stale-version
checks against a benchmark-only lazy-transformation evidence table. It also
measures copied reads, lazy first reads, lazy cached reads (all including replay),
and the T1 upcaster in memory. Database benchmarks require the configured
PostgreSQL instance to be running.

Each JMH trial creates a uniquely named schema and drops only that schema at
trial teardown. Write benchmarks truncate their isolated events table between
iterations. The lazy read-and-replay benchmarks use the production
`EventStore.readStreamLazily` path. The component suite excludes snapshots and projection rebuilds.
The H7 suite measures in-memory projection rebuilds separately.

Run the development component suite on Windows in PowerShell:

```powershell
.\scripts\run-h1-components.ps1
```

Results and environment metadata are stored under
`results\h1-components\` separately from the in-memory H1 pilot.

## Reference VM calibration

Use Ubuntu Server 26.04 LTS x64 on Google Compute Engine with 4 vCPUs, 16 GiB RAM,
and an SSD Persistent Disk of at least 64 GiB. The `n2-standard-4` machine type
matches those CPU and memory settings. Keep the project and PostgreSQL data on
the VM's Linux filesystem. The runner reads the actual machine type, zone,
and region from Compute Engine metadata. Connect over SSH and use loopback for
PostgreSQL. [Compute Engine VM setup](https://docs.cloud.google.com/compute/docs/create-linux-vm-instance) · [N2 machine specifications](https://docs.cloud.google.com/compute/docs/general-purpose-machines#n2_machine_types)

Install OpenJDK 21, native PostgreSQL 18, and Maven 3.9.x from Ubuntu's package
repositories. [Ubuntu Maven package](https://packages.ubuntu.com/resolute/maven)

```bash
sudo apt update
sudo apt install openjdk-21-jdk postgresql-18 maven git python3
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
java -version
mvn -version
psql --version

sudo -u postgres createuser --pwprompt benchmark
sudo -u postgres createdb --owner=benchmark eventstore
sudo -u postgres psql -c "ALTER SYSTEM SET shared_buffers = '4GB'"
sudo systemctl restart postgresql
```

Identify the Compute Engine disk that holds PostgreSQL's WAL and export its
actual type. Use the disk's provisioned IOPS and throughput if those settings
are available. The runner records absent values as unknown.

```bash
export REFERENCE_WAL_DISK_TYPE='<actual GCE disk type>'
# Optional for disks with provisioned performance
# export REFERENCE_WAL_IOPS=...
# export REFERENCE_WAL_THROUGHPUT_MIBPS=...
```

Run the filesystem sync test separately on an idle VM. The script confirms
the scratch directory is on the WAL filesystem. If `/var/tmp` is on another
filesystem, pass a writable scratch directory on the WAL filesystem outside
the PostgreSQL cluster directories. Use `DB_PORT` when PostgreSQL listens on
a port other than 5432. The test records the PostgreSQL sync method and writes
`pg_test_fsync.txt` under `results/reference/fsync/`.
[PostgreSQL pg_test_fsync documentation](https://www.postgresql.org/docs/18/pgtestfsync.html)

```bash
sudo -v
bash scripts/run-reference-fsync.sh /var/tmp
```

Run the calibration suites sequentially on the same idle VM, revision, and
JDK. Each reference JMH fork and end-to-end JVM uses `-Xms4g -Xmx4g`.
The reference scripts prevent overlapping runs under the same VM account.

```bash
export DB_HOST=127.0.0.1 DB_PORT=5432 DB_NAME=eventstore DB_USER=benchmark
read -rsp 'Benchmark database password: ' DB_PASSWORD
echo
export DB_PASSWORD

bash scripts/run-reference-benchmarks.sh pilot
bash scripts/run-reference-benchmarks.sh components
bash scripts/run-reference-benchmarks.sh projections
python3 scripts/cost-model.py --output results/reference/cost-model.txt
unset DB_PASSWORD
```

Run the H1 GC pilot on the reference VM with the GC suite.

```bash
bash scripts/run-reference-benchmarks.sh gc
```

The GC suite uses OpenJDK 21, `-prof gc`, and three forks for each of the 25
upcasting cases. It uses the reference 4 GiB heap, five warmup iterations
and ten measurement iterations of one second each. The archived GC runs used
a 512 MiB heap. Results and the allocation analysis are saved under
`results/reference/gc/`.

The runner saves JMH JSON, build and console logs, system and JVM metadata,
and PostgreSQL server settings under `results/reference/`. Keep the raw
runs and copy them off the VM before releasing it. Stopping the VM pauses
compute charges. Persistent disks and some networking resources can continue
to incur charges. [Compute Engine VM billing](https://docs.cloud.google.com/compute/docs/instances/stop-start-instance)

### Git provenance of measurements

Both the reference JMH and end-to-end runners record `gitCommit` and `gitDirty`
in `environment.json`. The dirty check includes tracked changes and untracked
files throughout the repository, excluding generated artifacts under `results/`.
The runners perform this check automatically. To inspect the state yourself,
you can run the following command. Empty output indicates a clean working tree
under this definition.

```bash
git status --porcelain --untracked-files=normal -- :/ ':(top,exclude)results'
```

The archived v2 measurements used the earlier, unfiltered `git status` check.
Commit `674f412` removed the result directories from `.gitignore`; its GC
runner wrote `system.txt` before checking Git status. At `d598758`, the
components runner likewise wrote `postgres-settings.txt` before the check.
Components, pilot and projections results were then committed in `f64cded`
(`refrence-results-v2`), and the three December 17 experiment runs in `fccac7d`.
The first of those experiments reported a clean tree, followed by two dirty
runs at the same commit. The result commits contain only changes under
`results/`, and the benchmark Java sources and `pom.xml` did not change between
`674f412` and `fccac7d`. These facts explain the likely false-positive dirty
flags. The historical metadata did not record the changed paths, so the exact
working-tree state cannot be established retrospectively. The original flags
are retained in the archived `environment.json` files.

## End-to-end experiment runner

The PostgreSQL runner defines the 105 cases in the RQ1 and H1–H7 run matrix
in [eksperimenti.md](eksperimenti.md). It uses the configured database account
to create a separate schema for each case and drops that schema on completion.
The account needs permission to create schemas. Each case uses the fixed seed,
warms its source streams before each repetition, and resets derived storage
between repetitions.

Build the benchmark jar once, then launch the experiment in its own JVM with a
fixed 4 GiB heap, matching the reference JMH forks. The runner verifies the
initial and maximum heap sizes before starting a run. `--list` displays case
IDs without connecting to PostgreSQL. Use a suite or an exact case ID to select
the work.

```powershell
mvn -Pbenchmarks -DskipTests clean package
java -cp target/benchmarks.jar com.eventstore.experiment.ExperimentRunner all --list
java -Xms4g -Xmx4g -cp target/benchmarks.jar com.eventstore.experiment.ExperimentRunner all --smoke
java -Xms4g -Xmx4g -cp target/benchmarks.jar com.eventstore.experiment.ExperimentRunner h2 --cycles 20
```

Normal runs use three warmups and ten measured repetitions. Smoke runs use up
to four aggregates, shorter streams, and one measured repetition. H2 and H7
record cumulative cost for ten cycles by default. Choose a longer horizon with
`--cycles` if a crossing may occur later. H4 uses a nine-step additive chain.
H6 uses the 1/3/10 levels in §12 and the additive schema history, while T2–T4
versioned replay remains covered by the domain tests.

Each run writes `environment.json`, `trials.jsonl`, and `summary.csv` under
`results/experiments/`. Use `--output path` to choose a new directory. The raw
rows include warmups, failed repetitions, durations in nanoseconds, and
correctness status. The summary includes only valid measured repetitions,
with medians and 95% bootstrap intervals when at least two samples exist.
Any invalid measured repetition makes the command exit with an error.

The runner checks reconstructed state and both projections outside the timed
sections. It checks T3 and T4 lineage and records T4's peak number of buffered
events. H4 stages the original snapshots before migration, then measures
invalidation, rebuilding, and replay from the latest snapshot. H7 measures
PostgreSQL projection reads and writes for the whole sample, including the
initial rebuild for copy-and-transform.

Use the reference launcher for end-to-end timings and a separate launch for JFR
profiling. Export the same database settings used for the component benchmarks.

```bash
bash scripts/run-reference-benchmarks.sh experiment h1
bash scripts/run-reference-benchmarks.sh experiment h5
bash scripts/run-reference-benchmarks.sh experiment h2 --cycles 50
bash scripts/run-reference-benchmarks.sh profile h5
```

Timing results go under `results/reference/experiment/`. The `profile` command
adds `--jfr` and saves the recording under `results/reference/profile/`.
Storage metrics report relation sizes at phase boundaries, and heap metrics
report the sum of individual JVM heap-pool peaks. Use dedicated profiling for
transient disk peaks, PostgreSQL process memory, and allocation attribution.
The runner reports timings and counts for analysis. Handler counts, LOC, and
hypothesis decisions remain part of the analysis.

### Reference experiment results

The following directories under `results/reference/experiment/` contain the
reference runs for RQ1 and hypotheses H1–H7. Every full run has three warmups
and ten valid measured repetitions per configuration.

| Experiment | Results directory | Measured trials | Status |
|---|---|---:|---|
| RQ1 – baseline strategy comparison | [20261219T162616Z](results/reference/experiment/20261219T162616Z/) | 50 | Reference |
| H1 – upcasting cost | [20261219T175229Z](results/reference/experiment/20261219T175229Z/) | 150 | Reference |
| H2 – copy-and-transform break-even | [20261219T202536Z](results/reference/experiment/20261219T202536Z/) | 40 | Reference (50 replay cycles) |
| H3 – access distribution and lazy transformation | [20261219T234127Z](results/reference/experiment/20261219T234127Z/) | 330 | Reference |
| H4 – snapshots | [20261220T085146Z](results/reference/experiment/20261220T085146Z/) | 160 | Reference |
| H5 – event splitting and merging | [20261220T150230Z](results/reference/experiment/20261220T150230Z/) | 100 | Reference |
| H6 – weak schema and versioned events | [20261220T160837Z](results/reference/experiment/20261220T160837Z/) | 60 | Reference |
| H7 – early and late system stages | [20261220T194124Z](results/reference/experiment/20261220T194124Z/) | 160 | Reference (10 replay cycles) |
| RQ1 and H1–H7 – smoke run | [20261219T124405Z](results/reference/experiment/20261219T124405Z/) | 105 | Pilot (one repetition per configuration) |

Use the full reference runs' `trials.jsonl` files for the hypothesis analysis.
The smoke run and earlier development runs under `results/experiments/` are
pilot measurements.

The [H6.4 complexity analysis](results/reference/h6-complexity.md) reports
version-specific handler counts, lines of code and fitted slopes at 1, 3
and 10 versions. It also explains how handler reuse affects H7.

### Post-hoc experiments

The original hypothesis decisions use the forecasts in
[cost-model-v2.txt](results/reference/cost-model-v2.txt). The additional experiments
test explanations suggested by the measured results. Run them sequentially on
the same reference VM with the usual PostgreSQL settings.

```bash
bash scripts/run-reference-benchmarks.sh experiment h2 --posthoc --cycles 50
bash scripts/run-reference-benchmarks.sh experiment h3 --posthoc
bash scripts/run-reference-benchmarks.sh experiment rq1 --posthoc
bash scripts/run-reference-benchmarks.sh experiment h4 --posthoc
```

| Follow-up | Results directory | Measured trials | Change |
|---|---|---:|---|
| H2 – copy-and-transform break-even | [20261223T154150Z](results/reference/posthoc/experiment/20261223T154150Z/) | 20 | Nine equal-length renames of one optional field per event. The runner checks event identity, contents and copied JSONB payload size. |
| H3 – access distribution and lazy transformation | [20261223T174646Z](results/reference/posthoc/experiment/20261223T174646Z/) | 330 | Integer migration ID with the original access traces. |
| RQ1 – baseline strategy comparison | [20261224T110642Z](results/reference/posthoc/experiment/20261224T110642Z/) | 50 | Integer migration ID in the five-strategy comparison. |
| H4 – snapshots | [20261224T124255Z](results/reference/posthoc/experiment/20261224T124255Z/) | 160 | All 16 configurations run with copy-and-transform first, followed by upcasting. |

H3 and RQ1 use an `INTEGER` migration ID (value 1) in both lazy cache tables
and their indexes. The [follow-up analysis](results/reference/posthoc/analysis.md)
compares these runs with the original measurements.

These runs are written to `results/reference/posthoc/experiment/`. Their
environment metadata records the analysis phase, migration ID type and case
order. Use `--smoke` with the same commands for a small correctness check.
The `--posthoc` switch selects these follow-up variants explicitly.

The analysis script recomputes the original trials' recurring costs, break-even
estimates and 95% bootstrap intervals, absolute H4 differences, H5 gaps and
H6.4 declaration counts.

```bash
python3 scripts/analyze-reference-results.py
python3 scripts/cost-model.py --posthoc
```

The revised model uses the saved December 19 JMH calibrations, fits a quadratic
transformation premium and uses separate source, copied and lazy read costs.
Its exploratory estimates are saved in
[cost-model-posthoc.txt](results/reference/cost-model-posthoc.txt). Only the
three-step copied read/replay was calibrated, so the model extrapolates other
depths using added payload bytes. The measured recurring differences provide
an additional retrospective check on the model.

## Cost-model forecasts

Use the standard-library Python script to fit costs to completed reference VM
runs and print forecasts for H2, H3, H4, and H7. It checks that inputs share the
same reference host, Git revision, Linux kernel, Java build, and heap settings. Rerun all three
reference suites on Ubuntu 26.04 and PostgreSQL 18 to generate updated forecasts. Use
`--development-results` only for exploratory analysis of older runs.

```powershell
python3 scripts/cost-model.py --output results/reference/cost-model.txt
```

Use `--upcast-results` to select a separate JMH run for the upcasting fits.
The forecasts use the fitted latency difference from depth zero at each
length. They interpolate per-event rates between measured lengths. The diagnostic
deserialization and in-memory reconstruction rates are reported alongside the
database measurements, as described in the component comparison above. The checked-in
`results/cost-model.txt` records the historical pilot that used the earlier loop.

H2, H3, and H7 estimate one bulk migration by scaling the PostgreSQL stream-read
and batch-write fits to the full table. Table-sized migrations exceed the
calibration range. H3 uses `copiedReadAndReplay`, `lazyFirstReadAndReplay`, and
`lazyCachedReadAndReplay` from the component suite. Copied and lazy reads replay
events produced by the same three-step migration. The H3 section in the archived
`results/reference/cost-model.txt` describes the earlier lock-based cached read.
The script leaves H3 pending if those component timings are missing.
H4 averages the fitted cost over the eligible
full stream and snapshot-tail lengths and reports the specification's
`F = 2E/S` alongside the component estimate.

The H7 projection component measures both in-memory projections on one
aggregate per operation, using version-1 events and events already migrated
to versions 3 or 10. Run it at both H7 stream lengths after building the JMH jar:

```powershell
New-Item -ItemType Directory -Force results/h7-projections/run | Out-Null
java -jar target/benchmarks.jar '.*h7RebuildProjections$' -rf json -rff results/h7-projections/run/jmh-results.json
```

The cost model loads the latest reference projection run, or a run supplied with
`--projection-results`. It includes an initial rebuild in copy-and-transform
migration cost and a projection rebuild in each recurring cycle. H7 totals
require measured projection scores. They scale the component timings to
1,000 aggregates, include a fitted history read for each rebuild, and use the
same migrated projection timing for upcasting and copy-and-transform. The
transform estimate uses the mean number of applicable steps in the mixed
history. Projection writes and the cost of scanning events that skip a step
remain for end-to-end measurement.

Choose another output file with `--output`:

```powershell
py .\scripts\cost-model.py --output results\forecasts\cost-model.txt
```

These are component-based estimates. The end-to-end reference results above
provide the hypothesis measurements. Snapshot, projection storage I/O and
strategy-specific weak-schema/versioned-event costs are outside the component
calibration. The script reports those limitations alongside its forecasts.
`EventStore.copyAndTransform(targetTable, upcaster)` provides the table migration
path. It reads the source table through one ordered cursor, transforms one aggregate
at a time, and batches destination inserts across stream boundaries in chunks of
1,000; the destination table must already exist and be empty. The H2/H3/H7 migration
estimates model one whole-table scan and bulk write rather than one transaction per
stream, but extrapolate component measurements and are not measurements of this
streaming migration.

For an abbreviated launch check, use JMH directly:

```powershell
mvn clean -Pbenchmarks -DskipTests package
java -jar target\benchmarks.jar "com.eventstore.benchmark.H1JmhBenchmarks.*" -f 1 -wi 0 -i 1 -r 100ms -p eventsPerStream=100 -p chainDepth=0,3
```
