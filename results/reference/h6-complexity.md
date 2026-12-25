# H6.4 – Code growth with schema versions

The measured implementation **does not support H6.4** under the count of
version-specific declarations. Across the tested levels, the fitted increase
was **0.493 lines per version** for versioned events and **6.000** for
upcasting. H6.4 predicts a larger slope for versioned events.

| Supported versions | Version-specific handlers | Versioned LOC | Upcaster steps | Upcasting LOC |
|---:|---:|---:|---:|---:|
| 1 | 2 | 4 | 0 | 0 |
| 3 | 4 | 10 | 2 | 12 |
| 10 | 4 | 10 | 9 | 54 |

The [H6 run](experiment/20261220T160837Z/) used 1, 3 and 10 versions.
The [H7 run](experiment/20261220T194124Z/) used 3 and 10. Both record
commit `234b197`. The middle level in the original plan was 4.

## What the counts measure

The experiments varied the history and target version within one compiled
implementation. The table counts the distinct declarations needed for
each supported range. It excludes fixed dispatch, validation, replay and
chain infrastructure. The numbers describe the growth of the active
version-specific code. Total physical source size is constant across the runs.

- **Versioned events.** The experiment selects `ADDITIVE_VERSIONED_EVENTS`.
  [AccountEventSchema](../../src/main/java/com/eventstore/account/AccountEventSchema.java#L48)
  dispatches account opening and contact changes to V1 for revision 1 and
  V2 for every revision from 2 through 10. Each opening handler is an enum
  constant occupying one line. The contact handlers occupy three and five
  lines, including braces. This gives 4 lines for V1 and 6 more for V2.
  The six other original event types use shared
  [replay branches](../../src/main/java/com/eventstore/account/BankAccount.java#L103).
  Counting those branches once per type gives 8, 10 and 10 handler paths
  across the three levels.
- **Upcasting.** Each [step class](../../src/main/java/com/eventstore/upcasting/OptionalAttributeUpcaster.java#L50)
  occupies five lines including the constructor and braces. Its
  [registry entry](../../src/main/java/com/eventstore/upcasting/OptionalAttributeUpcasting.java#L7)
  adds one line. The chain selects the first (V - 1) steps for target
  version (V). The shared transformation method is counted as fixed code.

The slopes use ordinary least squares with an intercept over the three
tested version counts. Reproduce the counts and slopes from the repository
root with `python scripts/analyze-reference-results.py`.

## Implications for H7

At three and ten versions the versioned reader uses the same four
version-specific handlers. Upcasting grows from two steps to nine.
Copy-and-transform uses that chain during migration. Upcasting runs it
when reconstructing aggregates and rebuilding projections.

At 5,000 events per aggregate and ten versions, the median recurring
cost was 37.05 s for versioned events, 45.43 s for upcasting and 39.69 s
for copy-and-transform. The reuse of handlers helps explain why the
versioned reader handles more revisions without adding a separate
implementation for each one. The timing comparison also includes the
cost of reading larger payloads and rebuilding projections.

H6 uses T1, where `ownerEmail` can affect the two version-sensitive
readers. H7 adds optional metadata fields that the same readers can
ignore. The result applies to this additive history. Changes requiring
different business logic for each revision could produce different growth.
