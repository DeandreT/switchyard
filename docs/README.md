# Switchyard documentation

## Run and administer a development node

- [Server startup, listener options, and shutdown](../crates/server/README.md)
- [Native command-line administration and offline store upgrade](../crates/switchyardctl/README.md)
- [Native administration API](../crates/admin-api/README.md) and
  [Atom entity administration](atom-entity-administration.md)
- [Opt-in Atom subscription rule Get and List](atom-rule-reads.md)
- [Offline JWT and the bounded OIDC library](offline-jwt.md);
  [workload identity policies and listeners](workload-identity.md)

## Behavior and client verification

- [Compatibility, supported operations, and known limits](compatibility.md)
- [SDK gate selectors, prerequisites, and evidence custody](sdk-gates.md)
- [Atom fixture schemas and source pins](../crates/conformance/atom-fixtures/README.md);
  [pinned .NET harness](../crates/conformance/atom-fixtures/dotnet/README.md)
- [SQL predicates](sql-predicates.md) and [SQL rule actions](sql-actions.md)

## Runtime and on-disk contracts

- [Architecture and production target](../ARCHITECTURE.md)
- [Message lifecycle, owner custody, store upgrades, and offline snapshots](lifecycle.md)
- [Bounded entity retirement and recreation](entity-retirement.md)
- [Standalone finite queue capacity and reservation formats](retained-byte-accounting.md)
  and [isolated topic accounting records and local owner](topic-accounting-format.md)
- Consensus: [persistence](consensus-persistence.md), [peer transport](consensus-transport.md),
  [persisted driver](consensus-driver.md), [committed application](consensus-application.md),
  [fixed placement and primary routing](consensus-primary.md), and
  [command, timer, and consistent-read routing coverage](routing-coverage.md)
- [Threat model](threat-model.md) and [namespace encryption contract](namespace-encryption.md)

## Contribute and qualify changes

- [Development, verification, and durable compatibility policy](../CONTRIBUTING.md)
- [Release requirements](../ARCHITECTURE.md#completion-gates) and
  [release issue and dependencies](roadmap.md)
