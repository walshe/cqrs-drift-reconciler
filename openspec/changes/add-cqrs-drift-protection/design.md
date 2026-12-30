## Context

This is a new project in an empty repository. It is a teaching example, so readers should be able to follow all of it in one sitting, but the consistency reasoning must hold up. See `proposal.md` for motivation and `specs/` for required behavior.

The outbox closes the best-known gap, where a process crashes between saving data and publishing an event. It does not cover everything downstream: a consumer that acknowledges and then loses a message, an event that exhausts its retries, a projection bug, a manual edit, or a read store restored from backup. The reconciler exists for those cases.

## Goals / Non-Goals

**Goals:**
- Make both layers visible: prevention (outbox, version guard) and correction (reconciler).
- Keep every operation safe under duplicates, reordering, and concurrent projection and repair.
- Run with one command and no external services.

**Non-Goals:**
- Event sourcing. The write store holds current state, not an event history.
- A real broker, HTTP API, UI, authentication or multiple service processes.
- Reconciling datasets too large to hold in memory.
- Tombstone or outbox cleanup.

## Decisions

### Architecture

```
 commands                                                   queries
    |                                                          ^
    v                                                          |
 CommandHandler                                          ProductQueries
    | one transaction                                          |
    v                                                          |
 WRITE DB                                                   READ DB
 products + outbox --> OutboxRelay --> EventChannel --> Projector --> product_view
    |                                  (faults here)           ^
    |                                                          |
    +------------------------> Reconciler ---------------------+
              compare current state, repair by compare-and-set
```

### 1. Plain Java 21, Maven, JDBC and H2
The two stores are separate in-memory H2 databases with separate connections, and no transaction ever spans them. Explicit JDBC keeps transaction boundaries and guarded SQL visible.

*Alternatives:* Spring Boot would hide the parts this example is about. Postgres plus Kafka is more realistic but needs Docker and far more setup. In-memory maps would not demonstrate transactions.

### 2. Data model

| Store | Table | Columns |
|---|---|---|
| Write | `products` | `id` PK, `name`, `price_cents`, `quantity`, `version`, `deleted`, `updated_at` |
| Write | `outbox` | `seq` PK, `product_id`, `version`, `name`, `price_cents`, `quantity`, `deleted`, `status`, `attempts` |
| Read | `product_view` | `id` PK, `name`, `price_cents`, `quantity`, `version`, `deleted` |

`outbox.status` is `PENDING`, `PUBLISHED` or `FAILED`. Prices are integer cents. Saves use `WHERE id = ? AND version = ?`, so a concurrent change causes a conflict rather than a lost update.

### 3. Events carry full state
Any newer event fully replaces older state, so a missing intermediate event does not matter once a later one arrives, and strict ordering is unnecessary. The relay can therefore continue past a failing event.

*Alternative:* Delta events are smaller, but require gap detection and ordered replay.

### 4. Tombstones in both stores
On the write side, a tombstone distinguishes "deleted" from "never existed". On the read side, it stops a late, older event from bringing a deleted product back. Queries filter tombstones out.

*Alternative:* With hard deletes, a missed delete could be found as an extra read row, but late events could resurrect it.

### 5. At-least-once delivery with a version guard
The relay delivers and then marks the event published. A crash between the two causes a duplicate, which the projector ignores:

1. `UPDATE ... WHERE id = ? AND version < ?`
2. If no row changed, try `INSERT`.
3. On a duplicate key, repeat step 1 once, because another writer may have just inserted an older version. If still no row changes, the event is stale.

The relay selects by `PENDING` status rather than remembering the last sequence number, which could skip transactions that commit out of order.

### 6. The reconciler compares state, not events
It compares rows directly and does not consult the outbox. This catches drift from any cause, including events wrongly marked published.

*Alternatives:* Replaying the outbox cannot fix `CORRUPTED` rows, because the version guard rejects same-version events. Row counts miss updates. Checksums over ranges of rows scale better and are the natural extension, but add complexity here.

### 7. Read store first, then write store
The two scans cannot share a snapshot. Read data derives from committed writes, so scanning the read store first means a later write scan must contain every legitimate read row at the same or a higher version. `PHANTOM` and `AHEAD` therefore cannot be caused by scan timing. The reverse order would raise false alarms for changes projected between the scans.

A change made between the scans can look like a missed one, which the grace period handles. It uses `updated_at` and an injected `Clock`, so tests need no sleeping.

### 8. Repair by compare-and-set
Repairs write directly to the read store, using current write state fetched just before the repair:

- Existing row: `UPDATE ... WHERE id = ? AND version = <observed version>`
- Missing row: `INSERT`; a duplicate key means another writer got there first
- Phantom row: `DELETE ... WHERE id = ? AND version = <observed version>`

If the condition fails, the repair is `SKIPPED` and the next run looks again. One rule covers every drift type, including `AHEAD`, where the version must go down and a "newer wins" guard would refuse. It also makes a false positive harmless: the repair only writes true state, or does nothing.

### 9. Explicit steps with an optional scheduler
`OutboxRelay.runOnce()` and `Reconciler.run(mode)` do the work. `BackgroundWorkers` calls them from a `ScheduledExecutorService` and catches errors, since an uncaught exception would cancel later runs. Tests and most of the demo call the steps directly for predictable output; the last part of the demo uses the scheduler.

### Code layout

```
src/main/java/example/cqrs/
  Main.java, Demo.java, Application.java, BackgroundWorkers.java, Database.java
  command/     commands, Product, ProductCommandHandler, WriteStore
  messaging/   ProductEvent, OutboxEntry, EventChannel, FaultyChannel, OutboxRelay
  query/       ProductView, ReadStore, Projector, ProductQueries
  reconcile/   Reconciler, DriftType, DriftReport
```

## Risks / Trade-offs

- **[A product updated more often than the grace period can hide drift]** → Any later event that arrives corrects it, and it becomes detectable once writes pause. A production system could track when drift was first seen.
- **[Repair can mask a recurring bug]** → Every discrepancy is reported with its type, and detect-only mode is available. Production systems should alert on these reports.
- **[Full in-memory comparison does not scale]** → Documented as a limit, with range checksums as the next step.
- **[Reconciliation assumes the write store is correct]** → This is deliberate: it is the single source of truth. If it is restored to an older backup, repair will roll the read store back to match.
- **[Tombstones and outbox rows accumulate]** → Acceptable for a demo. Tombstones must outlive the longest possible event delay if cleanup is added.
- **[In-process channel is simpler than a broker]** → `EventChannel` is an interface, and the fault modes reproduce the relevant broker and consumer failures.
