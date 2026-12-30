## ADDED Requirements

### Requirement: Fault injection
The system SHALL provide a delivery channel for the demo and tests that can silently drop a chosen event while reporting success, or throw an error for it. Faults MUST be off by default.

#### Scenario: Dropped event
- **WHEN** the channel is set to drop the next event and the relay runs
- **THEN** the event is marked published and the read store is unchanged

### Requirement: Scripted demo
The application SHALL run a console demo from a single documented command, without external services. It MUST show normal propagation, then a lost insert, a lost update and a lost delete, each with the state of both stores before and after reconciliation. It MUST also show drift corrected by background processing.

#### Scenario: Successful run
- **WHEN** the documented command is run
- **THEN** the demo shows each lost change being detected and repaired, confirms that the stores match, and exits with status 0

#### Scenario: Stores do not converge
- **WHEN** the stores still differ at the end of the demo
- **THEN** the application reports the remaining drift and exits with a non-zero status
