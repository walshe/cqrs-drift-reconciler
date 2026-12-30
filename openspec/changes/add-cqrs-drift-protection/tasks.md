## 1. Project setup

- [x] 1.1 Create `pom.xml` for Java 21 with H2, JUnit 5, and the exec plugin configured to run `example.cqrs.Main`; add `.gitignore`
- [x] 1.2 Add schema creation for two separate in-memory H2 databases (`products` and `outbox`; `product_view`), and a test that both initialize

## 2. Command side

- [x] 2.1 Add create, update and delete command records with validation, and the `ProductEvent` record
- [x] 2.2 Implement `WriteStore` with version-checked saves and outbox insertion in one transaction
- [x] 2.3 Implement `ProductCommandHandler`, including not-found, deleted, reused-id and conflict errors
- [x] 2.4 Test every `product-commands` scenario, including concurrent conflict and rollback when the outbox insert fails

## 3. Projection and queries

- [x] 3.1 Implement `ReadStore` and `Projector` with the version-guarded update/insert/retry sequence
- [x] 3.2 Implement `ProductQueries` (by id and list), excluding tombstones
- [x] 3.3 Implement the `EventChannel` interface, the direct channel, and `FaultyChannel` with drop and throw modes
- [x] 3.4 Implement `OutboxRelay.runOnce()` with status updates, attempt limit and isolation of failing events
- [x] 3.5 Test every `read-model-projection` scenario and the dropped-event scenario

## 4. Drift reconciliation

- [x] 4.1 Add `DriftType`, repair outcomes and `DriftReport`
- [x] 4.2 Implement detection: scan the read store then the write store, classify, and apply the grace period using an injected `Clock`
- [x] 4.3 Add compare-and-set update, insert and delete repairs to `ReadStore`
- [x] 4.4 Implement detect-only and repair modes, fetching current write state before each repair and isolating failures
- [x] 4.5 Test classification of all six drift types, matching stores, and both sides of the grace period
- [x] 4.6 Test repair of all six types, a clean second run, the tombstone case, detect-only mode and a partial failure
- [x] 4.7 Test the races: a newer event before repair, and a delayed event after repair

## 5. Background processing and demo

- [x] 5.1 Implement `BackgroundWorkers` with error-safe scheduling and clean shutdown
- [x] 5.2 Test automatic convergence after a lost event, and continued runs after an error
- [x] 5.3 Implement `Demo` and `Main`: normal flow, lost insert, lost update, lost delete, background correction, final check and exit status
- [x] 5.4 Test that a demo with unresolved drift returns a non-zero status

## 6. Documentation and verification

- [x] 6.1 Write `README.md` with the run command, architecture diagram, drift types, why both the outbox and reconciler are needed, and known limits
- [x] 6.2 Run `mvn clean verify` and the documented demo command; confirm all tests pass and the demo exits with status 0
