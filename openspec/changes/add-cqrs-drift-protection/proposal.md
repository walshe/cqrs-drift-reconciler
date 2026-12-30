## Why

CQRS examples usually stop at "publish an event and the read model catches up". In practice, inserts, updates and deletes sometimes never reach the read store, and nothing notices. This project provides a small, runnable Java example that shows both halves: a sound CQRS write/read split, and a safety net that detects and corrects drift between the two stores.

## What Changes

- Add a small Java application managing a product catalog, with separate command and query sides backed by two independent databases.
- Record every change in a transactional outbox alongside the write, and deliver it asynchronously to the read store.
- Make the projection idempotent and version-guarded, so duplicate and out-of-order events are harmless.
- Add a reconciler that periodically compares the stores, classifies each discrepancy (including missed inserts, updates and deletes), and repairs it from the write store.
- Add fault injection and a scripted console demo that loses each kind of change and shows it being detected and corrected.
- Add automated tests for the failure and race scenarios.

## Capabilities

### New Capabilities
- `product-commands`: Creating, updating and deleting products in the write store, with versioning and atomic recording of change events.
- `read-model-projection`: Delivering change events to the read store, applying them safely, and querying the result.
- `drift-reconciliation`: Detecting, classifying, repairing and reporting differences between the write and read stores.
- `demo-runner`: A console demo with injected faults that shows drift occurring and being corrected.

### Modified Capabilities

None.

## Impact

- **Code**: New Maven project at the repository root; no existing code is affected.
- **Dependencies**: Java 21, H2 (embedded database), JUnit 5 (tests only). No Docker, broker or application framework.
- **APIs**: In-process Java API and console output only; no network endpoints.
