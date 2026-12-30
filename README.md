# CQRS with drift protection

A small Java example of CQRS with an eventually consistent read store, plus a reconciler that detects
and corrects inserts, updates and deletes that never reach it.

## Run it

Requires Java 21+ and Maven. There is nothing else to install or start.

```bash
mvn -q compile exec:java   # run the demo
mvn clean verify           # run the tests
```

The demo deliberately loses one insert, one update and one delete, and shows both stores before and after
each repair. It then loses another update and lets the background workers fix it. It exits with status 0 only
if the stores match at the end.

## How it works

```mermaid
flowchart LR
    C([Commands]) --> H[ProductCommandHandler]
    H -->|one transaction| W[(Write DB<br/>products + outbox)]
    W --> R[OutboxRelay]
    R --> E[EventChannel<br/>faults injected here]
    E --> P[Projector]
    P --> V[(Read DB<br/>product_view)]
    V --> Q[ProductQueries]
    Q --> A([Query results])
    W -.->|current state| X[Reconciler]
    V -.->|current state| X
    X -.->|repair| V
```

The stores are two separate in-memory H2 databases, and no transaction spans both.

### How a lost change is corrected

```mermaid
sequenceDiagram
    participant H as CommandHandler
    participant W as Write DB
    participant O as OutboxRelay
    participant E as EventChannel
    participant V as Read DB
    participant X as Reconciler

    H->>W: commit product v2 + event v2
    O->>W: fetch pending events
    W-->>O: event v2
    O->>E: send event v2
    E-->>O: accepted
    O->>W: mark event published
    Note over E,V: Event is lost: Read DB stays at v1

    Note over X: Next run after the grace period
    X->>V: scan rows
    V-->>X: product at v1
    X->>W: scan products
    W-->>X: product at v2
    Note over X: v1 is behind v2: MISSED_UPDATE
    X->>W: fetch current state
    W-->>X: product at v2
    X->>V: replace with v2, only if still at v1
    V-->>X: REPAIRED
```

### Why both an outbox and a reconciler?

**The outbox prevents** the most common loss: saving a change and then crashing before publishing it. The change
and its event are committed together, and the relay retries delivery.

**The reconciler corrects** what the outbox cannot see: a message lost after it was accepted, an event that ran out
of retries, a projection bug, a manual edit, or a read store restored from backup. It compares the stores' actual
contents, so the cause does not matter.

### What it detects

| Type | Meaning | Repair |
|---|---|---|
| `MISSED_INSERT` | No read row for a product | Insert it |
| `MISSED_UPDATE` | Read row is older than a live product | Replace it |
| `MISSED_DELETE` | Read row is older than a deletion | Mark it deleted |
| `CORRUPTED` | Same version, different contents | Replace it |
| `AHEAD` | Read version is higher than the write version | Replace it |
| `PHANTOM` | Read row for a product that never existed | Remove it |

For each product id found in either store, the reconciler decides as follows:

```mermaid
flowchart TD
    S([Product id]) --> W{Write row exists?}
    W -->|no| PH[PHANTOM]
    W -->|yes| V{Read row exists?}
    V -->|no| MI[MISSED_INSERT]
    V -->|yes| C{Read version vs<br/>write version}
    C -->|lower| D{Deleted in<br/>write store?}
    D -->|no| MU[MISSED_UPDATE]
    D -->|yes| MD[MISSED_DELETE]
    C -->|higher| AH[AHEAD]
    C -->|equal| S2{Same contents?}
    S2 -->|yes| OK([No drift])
    S2 -->|no| CO[CORRUPTED]

    MI & MU & MD --> G{Last write within<br/>grace period?}
    G -->|yes| LATER([Not reported:<br/>may still arrive])
    G -->|no| F{Read row still as observed?}
    PH & AH & CO --> F
    F -->|yes| REP([REPAIRED])
    F -->|no| SK([SKIPPED:<br/>next run checks again])
```

In detect-only mode it stops before the repair step and reports `DETECTED`. A repair that throws an error is
reported as `FAILED`.

### What keeps it correct

- **Versions:** the projector only moves a row forward, so duplicate and out-of-order events are harmless.
- **Full-state events:** any newer event makes a missing older one irrelevant.
- **Tombstones:** deleted products keep a hidden row, so a late event cannot bring one back.
- **Grace period:** recent changes are not reported, because they may still be on their way.
- **Scan order:** the reconciler reads the read store first, then the write store. The reverse could report
  false `PHANTOM` and `AHEAD` drift.
- **Compare-and-set repair:** a repair applies only if the read row is still at the version that was observed.
  Otherwise it is skipped and checked again on the next run.

## Where to start reading

1. `Demo`: the story from start to finish
2. `command/WriteStore`: the change and its event in one transaction
3. `query/Projector`: safe handling of duplicate and out-of-order events
4. `reconcile/Reconciler`: detection and repair

## Known limits

- Both stores are loaded into memory for comparison. For large tables, compare checksums of id ranges first.
- A product updated more often than the grace period can hide drift until a later event arrives or updates pause.
- Repair can mask a recurring bug, so a real system should alert on drift reports.
- The write store is assumed to be right. If it is restored from an old backup, the read store will follow it.
- Tombstones and outbox rows are never cleaned up. Tombstones must outlive the longest possible event delay.
