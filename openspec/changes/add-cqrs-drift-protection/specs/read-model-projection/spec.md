## ADDED Requirements

### Requirement: Asynchronous delivery
The system SHALL deliver pending outbox events to the read-side projection separately from command handling, and mark an event published only after delivery returns successfully. Commands MUST NOT depend on the read store being available.

#### Scenario: Eventual visibility
- **WHEN** a command has succeeded but the relay has not run
- **THEN** queries return the previous state, and return the new state after the relay runs

#### Scenario: Read store unavailable
- **WHEN** the read store is unavailable while a command is handled
- **THEN** the command succeeds and its event remains pending

### Requirement: Bounded delivery retries
The system SHALL retry an event whose delivery throws an error on later relay runs, up to a configured maximum number of attempts, then mark it failed. A failing event MUST NOT prevent delivery of other events.

#### Scenario: Temporary failure
- **WHEN** delivery fails once and succeeds on the next relay run
- **THEN** the event is applied and marked published

#### Scenario: Permanent failure
- **WHEN** delivery of an event fails on every permitted attempt
- **THEN** the event is marked failed and is not retried, while other events are delivered

### Requirement: Version-guarded projection
The system SHALL apply an event only when its version is greater than the version held in the read store, or when the read store has no row for that product. Deletions MUST be retained in the read store as tombstones.

#### Scenario: Duplicate event
- **WHEN** the same event is delivered twice
- **THEN** the read store is the same as after one delivery

#### Scenario: Out-of-order events
- **WHEN** version 3 is delivered before version 2
- **THEN** the read store holds version 3 after both deliveries

#### Scenario: Late event after deletion
- **WHEN** an event older than an applied deletion is delivered
- **THEN** the product remains deleted

### Requirement: Query products
The system SHALL answer queries for one product by id and for all products using only the read store. Queries MUST NOT return deleted products.

#### Scenario: Live product
- **WHEN** a projected product that is not deleted is queried by id
- **THEN** its name, price and quantity are returned

#### Scenario: Deleted product
- **WHEN** a product whose deletion has been projected is queried by id or listed
- **THEN** it is not returned
