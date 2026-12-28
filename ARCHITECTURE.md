# Switchyard Architecture

## Current Runtime

Switchyard is pre-alpha. In the default single-node development runtime, one
namespace reaches the deterministic state machine through the repository-owned
AMQP engine and local proposer. Fjall survives restart; memory does not.
Neither standalone backend survives loss of its only node. The separate
[fixed-group replication contracts](docs/consensus-primary.md) do not qualify
production startup.

```mermaid
flowchart TD
    Client[AMQP client] --> Edge[TCP/TLS or WSS edge]
    Edge --> Auth[SAS or explicitly configured offline JWT]
    Auth --> Broker[Broker command queue]
    Timers[Activation and expiry worker] --> Broker
    Broker --> Proposer[Local proposer: stamp command time]
    Proposer --> Machine[Deterministic state machine]
    Machine --> Batch[One atomic storage batch]
    Batch --> Memory[Memory backend: volatile]
    Batch --> Fjall[Fjall backend: journal and SyncAll]
    Memory --> Outcome[Committed outcome returned to edge]
    Fjall --> Outcome
```

The edge accepts only after apply succeeds; durable acknowledgement requires
Fjall. Commands carry timestamps; rejection writes nothing. See
[server](crates/server/src/lib.rs),
[proposer](crates/server/src/proposer.rs), and
[state machine](crates/domain/src/machine.rs).

### Protocol And Identity

The edge owns framing, links, credit/drain, settlement, SASL, and Service Bus
entity/annotation/`$management` mappings. SASL PLAIN or ANONYMOUS/`MSSBCBS` then
CBS SAS provides Send/Listen/Manage authorization. Explicitly configured offline
RS256 JWT CBS is also available after actual TLS admission, alone or alongside
SAS. Expired grants close links;
initial authorization has a deadline. TLS precedes AMQP; WSS carries binary
AMQP at `/$servicebus/websocket`.

Accepted native connections retain their original driver and reader handles.
Sticky stop bypasses bounded commands and interrupts driver IO/channel waits
before normal link cleanup. `shutdown` joins both and caches results across
canceled waiters; Drop requests stop without joining. Joined shutdown is not a
peer Close acknowledgement. Sender-capacity waits observe Detach and command
closure. An optional per-listener socket limit counts handshakes and open
connections until their original task joins. One monotonic admission deadline
per accepted socket (60 s by default) spans TLS, WebSocket upgrade, SASL and
Open without resetting per stage; the native accept takes the remaining
deadline. Expiry drops the handshake, closing the socket, and the original task
returns `TimedOut` before Open, so no broker work has begun. The listener retains
its original accepted connection family through actual joins, including canceled
serve/finish borrowers and panicked originals.
See [native custody](crates/amqp/src/server/tasks.rs).

Incoming session frame grants are independent of bounded message storage.
Native assembly reserves the effective link ceiling before accepting a start;
completed handoffs retain an encoded-byte/count reservation and their final
frame slot until actual dequeue. Original queue/storage ownership survives
retirement without refunding a replacement session. Receive handoffs never wait
inside frame dispatch. See [receive limits](docs/compatibility.md#native-session-receive-capacity).

### Process Shutdown

SIGTERM and SIGINT start one [shutdown sequence](crates/server/src/shutdown.rs);
later signals join it. Stages run strictly in order: retire all configured AMQP,
native administration and Atom admissions before any drain,
finish protocol cleanup (join original connection, session, link and settlement
tasks and accepted administration work), stop and join the timer, then stop the broker owner after the requests
queued ahead of it, which drops the state machine and closes the store. The
broker outlives every stage that can submit, so begun work commits and answers
its caller. Stopping the broker empties the one request sender all handles
share, so later requests fail with `BrokerStopped` and a request queued behind
the stop is freed with its waiter instead of being held by surviving handles.
One budget (`--shutdown-timeout-secs`, default 30) spans all stages. On expiry
the process logs the unfinished stage and exits with status 3 without waiting;
nothing is settled on the way out, and only committed work was acknowledged. A
startup that fails after the timer and broker start (such as an occupied listen
address) stops them under the same budget and keeps its own error and status 1.

Namespace, queue, topic, and subscription names are ASCII case-insensitive in
typed identifiers, storage, AMQP addresses, and entity-scoped SAS audiences.
Session and placement identifiers remain case-preserving.

### Administration And Identity Libraries

The opt-in native TLS/HTTP/2 EntityService exposes queue, topic and explicit
subscription Create/Get/List through the same bounded broker owner. Each RPC
requires a current offline JWT with namespace-root Manage before backend dispatch;
entity-only Manage is insufficient. The native CLI uses verified HTTPS, supplied
CA/token files and bounded opaque continuation handling. Update/Delete, rule and
capacity mutation, placement and runtime counters remain outside that surface.
See [native administration](crates/server/README.md) and
[CLI](crates/switchyardctl/README.md).

Atom has a separate opt-in TLS/HTTP/1 listener with namespace/entity Manage checks,
bounded admission, messages and deadlines, and one request per connection. Accepted
handler originals survive client disconnect or wire deadlines until actual join.
The [Atom entity profiles](docs/atom-entity-administration.md) specify
ordinary definition Get/Create/Update, the separate local-only Delete handlers,
and refusal of ambiguous collections and unrepresentable results. The
in-memory client controls and narrow loopback SDK cases have different scopes;
neither is broad administration certification.

The [OIDC library](docs/offline-jwt.md#bounded-discovery-library)
supports explicit HTTPS discovery/key refresh with exact issuer/JWKS URL and public
dial-IP pins, no DNS tasks or token-triggered fetch, and shared bounded freshness.
It preserves the narrow local JWT profile; the server still uses offline policy
files. The optional [workload TLS foundation](docs/workload-identity.md) verifies
client certificates and provides endpoint-bound scoped authority with a fixed
lease. The optional AMQP TCP/WSS consumer preserves that lease across token
refresh and checks it at final broker admission. AMQP, native h2, and Atom
HTTPS have independent policy-file opt-ins with restart-only activation.

### Message State

| Implemented area | Contract |
| --- | --- |
| Peek-lock | Lock commits before delivery; completion commits deletion. At-least-once delivery. |
| Receive-delete | Deletion commits before transfer. At-most-once delivery. |
| Atomic batches | Every child validates before one commit; failure consumes no sequence or history. |
| Sessions | Exclusive session lock and durable opaque state; FIFO only within a session. |
| Scheduling | Topic/queue placeholder is browseable but not receivable; activation assigns an active sequence and starts TTL. |
| Deferral and peek | Deferred records require explicit retrieval; peek is read-only and sequence-ordered. |
| Duplicate detection | Ordinary queue/topic-scoped exact non-empty message IDs suppress copies for a deterministic history window. |
| Topics | Publication and matching subscription copies commit atomically; subscriptions use the queue lifecycle. |
| DLQ | A reserved queue drained by ordinary receive/settlement; no cascading dead-lettering. |

Immediate topic publication evaluates subscriptions and rules at command apply.
Scheduled publication stores only a topic-owned placeholder: subscriptions and
rules are evaluated at later activation, not send time. Each subscription starts
with `$Default`; actionless true/false/correlation/SQL rules use OR across rules and
typed AND within a correlation filter. Multiple actionless matches produce one copy.
Each matching action rule adds an isolated copy with a copy-local SET/removal
overlay and an additional parent sequence slot. All filters inspect original
input; complete bounded copy/sequence planning precedes writes. Exact action
source uses rule V3/proposal V10, and deletion-bearing copies use message V4;
see [SQL actions](docs/sql-actions.md) for bounds and failure policy. A
publication with no matches succeeds without retaining an active copy. Payloads
are copied per subscription; shared payload storage is not implemented.

Routing proves the complete listed subscription set, including exact canonical
membership bytes, parent-derived backing configuration, and the real DLQ
profile, before exposing a page or committing copies. A 2,001-entry lookahead
enforces the 2,000-subscription cap. Present configurations and listed profiles
require private live owner heads; DLQs share their owner's head. Bound broker
calls retain an opaque owner/target identity and recheck it before host or stored
Clock, including configuration-free commands. AMQP data senders retain that
binding from authorized attach for ordinary/batch/scheduled transfers; management
request links retain a separate capture for Peek, scheduling/cancellation and rule
operations. Neither recaptures after a refusal. Ordinary receiving links also capture once at attach:
polls, both receive modes, staged deletion and delayed settlements retain it.
Ordinary delivery capabilities preserve this provenance for management settlement
and renewal after selection, independently of registry lifetime. Deferred locks
retain receive-time authority, while session state and renewal consume the selected
original session registration and hold. Session acceptance and release also retain
original entity authority. This fences owner incarnations, not the remaining
held-session-grant semantics. Legacy name APIs, timers, native APIs and raw
catalog/diagnostic reads are outside the declared AMQP fencing surface. No global
orphan scan is added.
See [topic routing](crates/domain/src/machine/topic.rs) and the
[compatibility differences](docs/compatibility.md#known-differences-and-bounds).

### Time And Storage

The timer proposes bounded activation and lock, TTL, session-lock, and duplicate
sweeps. Independent cursors isolate entity failures; saturated scans continue
immediately. The proposer holds time still for small host-clock regressions and
refuses larger ones, logged/retried but not wired to readiness. The state machine
rejects regressing command time.

The [storage façade](crates/storage/src/lib.rs) re-exports the
[storage-core contract](crates/storage-core/src/lib.rs), atomic memory/Fjall
backends and optional journal and consensus codecs. It owns the opt-in
namespace fixtures. [Fjall opening](crates/storage-core/src/durable.rs) accepts format 3. It refuses
formats 1 and 2 or a missing marker with any known-keyspace row; empty known stores
may be stamped. Only the explicit offline
[store upgrade](crates/cluster/src/store_upgrade.rs) (`switchyardctl store upgrade`)
moves format 2 to 3, after the domain's bounded
[legacy-content preflight](crates/domain/src/legacy_content.rs).
A directory has one live owner. Domain keys are big-endian with explicitly
versioned values;
ordinary opening does not validate foreign keyspaces.

The opt-in [journal](crates/cluster/src/journal.rs) reserves `0xF0` for opaque
entries and commitment. The [proposal codec](crates/domain/src/durable_proposal.rs)
retains intent, time and authority, not authentication.
[Indexed apply](crates/domain/src/indexed.rs) checkpoints domain effects under
`0xF1`; [committed replay](crates/cluster/src/replay.rs) validates committed
proposals and uses their original time/authority through a captured frontier.
Callers must serialize all relevant cloned/raw and unindexed writers; `&mut self`
is not CAS.

The [snapshot format](crates/cluster/src/snapshot/format.rs) checks framing,
ordered records, declared frontiers and a digest, not domain/journal health.
Layout 3 frames carry format 3 records; capture checks their retained AMQP content
against the fixed profile, and layout 2 frames refuse. Typed-content admission
validates newly accepted writes as well. Upgrade/capture still validate existing
records; a format marker alone is not content or full-state health proof.
[Fjall provenance](crates/storage-core/src/durable.rs) checks keyspace inventory and
original handle identity, then reads metadata and records through one snapshot.
Callers must exclude all writers and keyspace creation, deletion and configuration
changes; it is not authentication or a read-only directory opener.

The [standalone finite queue capacity contract](docs/retained-byte-accounting.md)
specifies exact encoded message/index charge, automatic-growth reservations,
and explicit test-only lifecycle/replay writers. Historical finite V3/V7
metadata stays metadata-only; normal writers and recovery retain their refusal
fences. The [explicit local finite topic owner](docs/topic-accounting-format.md)
has a separate format, charge model and activation boundary.

Production startup remains refused. Offline replay, snapshot installation and
compaction do not establish live recovery. Protected storage fixtures and
isolated finite entity owners do not qualify production encryption or quotas.

Separate opt-in [consensus persistence](docs/consensus-persistence.md) pins a Raft
core and stores fixed-three identity, term/vote/log/commit under `0xF2` in isolated
storage profile 4. Ordinary storage remains profile 3. This local foundation does
not run the core's election/transport driver or establish quorum; its exclusive
backends cannot be used as unindexed domain writers or legacy snapshot targets.

The separate opt-in [peer transport](docs/consensus-transport.md) carries bounded
core messages over real TCP with fixed identity/version checks and retained
connection/dispatch ownership. It supplies no election driver, authenticated peer
trust, quorum acknowledgement or server activation.

The opt-in [persisted consensus driver](docs/consensus-driver.md) combines that
transport with the pinned raft-rs RawNode and one exclusive profile-4 store.
It persists each Ready before any associated message and separately persists
LightReady commit changes. Elections, voting and replicated commit use the core's
fixed-three rules. The log-only driver exposes local proposal admission and
diagnostic frontiers, with no applied outcomes or consistent reads. The separate
[committed application mode](docs/consensus-application.md) and
[primary adapter](docs/consensus-primary.md) specify when those stronger
contracts apply.

## Production Target: Not Implemented

The intended release is a Rust-native Linux broker with quorum durability,
multi-tenant isolation, and Standard-compatible queues/topics. The design below
is a requirement for future work, not an available deployment configuration.
The server runtime, storage, and TLS must avoid RocksDB, OpenSSL, and system TLS.

```mermaid
flowchart TD
    Client[Client] --> Edge[Authenticated protocol edge]
    Edge --> Router[Placement router]
    Metadata[Metadata Raft group] --> Router
    Router --> Leader[Data-group leader]
    Leader --> Admission{Write admitted?}
    Admission -->|Known pre-admission refusal| Refuse[Retryable unavailability]
    Admission -->|Admitted| Log[Raft proposal]
    Log --> Voters[Three voters: fsync replayable entry]
    Voters --> Quorum{Quorum durable?}
    Quorum -->|Yes| Apply[Deterministic atomic apply]
    Apply --> Result[Leader produces matching result]
    Result --> Receipt{Client receives matching result?}
    Receipt -->|Yes| Known[Known outcome]
    Receipt -->|No| Unknown[Unknown outcome]
    Quorum -->|Not confirmed for this request| Unknown
```

### Placement And Durability

- At least three odd-numbered cluster voters; three replicas per placement group.
- A queue has one group by default. A topic, its subscriptions, and rules share
  one group so fanout is atomic.
- Immutable explicit placement permits same-group transactions. Partitioned
  entities and cross-group transactions are outside the first release.
- Metadata owns membership, namespace policy/quotas, placement, compatibility,
  and backup/audit configuration, never message bodies.
- Edge connections and AMQP link state remain local; messages, locks, sessions,
  and settlements become replicated state.
- Acknowledgement requires a quorum-fsynced replayable entry plus leader apply.
  Quorum loss is a retryable write refusal only when the request is known not
  to have been admitted. If it may have entered the write path and the client
  has no matching result, treat the outcome as unknown and do not automatically
  resubmit. This includes lock-acquiring receives and operations that look like
  reads but run as commands. The original may have committed or applied; the
  leader producing a matching result does not mean the client received it.
  Read-only queries such as native administration Get/List can refuse with
  retryable unavailability when they cannot confirm quorum authority. See
  [primary mutation and read authority](docs/consensus-primary.md#mutation-and-read-authority).
- Moves require learner snapshot/catch-up, joint-consensus promotion, then
  removal. Applied indexes/snapshots fence log compaction.

Transactions stage invisible operations and commit in one same-group batch;
disconnect/lease expiry aborts them. Cross-group forwarding instead needs a
durable source outbox, idempotent destination command, and completion marker:
at-least-once forwarding, not distributed atomicity.

### Isolation, Security, And Recovery

Namespaces will be mutually untrusted. Bounded storage leases, rate allocations,
and weighted scheduling must enforce quotas/fairness; limits refuse sends,
never evict live messages.

OIDC and mTLS/SPIFFE mappings will supplement SAS. Per-namespace AES-256-GCM keys
will protect bodies, properties, session state, credentials, and sensitive IDs;
keyed digests protect equality indexes. Routing/sequencing may remain plaintext.
External KMS must retain wrapped versions for reads, rotation, backup, and restore.
The [namespace encryption contract](docs/namespace-encryption.md) defines the
planned persisted record, index and recovery boundaries.

Audit will exclude sensitive content, form per-group hash chains, and export
signed batches to configured WORM storage/telemetry. Compliance mode will require
TLS, external KMS, complete auditing, encrypted backups, and fail-closed bounded
audit backlog. Every authentication decision, admin change, message operation,
backup, restore, and export must be audited. These are planned controls, not certification. See
[threat model](docs/threat-model.md).

Encrypted snapshots and immutable committed-log archives will support
point-in-time restore into an empty cluster. Signed manifests must pin metadata,
membership, applied indexes, checksums, and key versions, verified before
installation. Quorum, disk, clock, KMS, audit backlog, and backup freshness will
feed readiness/alerts. Exporters remain operator-configured.

## Completion Gates

The release contract remains unfulfilled until all of the following gates pass
on merged `main`. [Release issue #53](https://github.com/DeandreT/switchyard/issues/53)
tracks dependencies and evidence; code presence, reference branches, and skipped
tests do not close gates.

- [ ] Live owner health, retained-authority fencing, bounded lifecycle, and
  format refusal/reopen; stale authority cannot mutate a recreated entity
- [ ] Current/previous pinned .NET and pinned Sift data/administration gates;
  differential checks for supported rules, sessions, TTL, modes, transactions,
  and other declared behavior, with explicit refusal of unsupported requests
- [ ] Physical-byte conservation on every queue/topic lifecycle and copy/error
  route; no public finite profile without a ledger
- [ ] Crash/fsync/snapshot recovery and partition/leader-change replay tests
- [ ] Production proposals, timers, and consistent reads use real quorum
  routing with no local fallback
- [ ] Authorization, hard quotas/fairness, KMS outage/rotation, and committed
  audit integrity
- [ ] Full-state restart/install/compaction, corrupt-backup refusal,
  empty-cluster restore, and rolling-upgrade checks under faults
- [ ] Parser fuzzing, model/property tests, and protocol/configuration golden vectors
- [ ] Signed Linux x86_64/arm64 binaries/images, SBOMs, and deployment guidance
- [ ] Published reference-hardware evidence: 5 TiB retained-data compaction,
  failover, backup, and restore soak; 100,000 aggregate durable 1 KiB messages/s,
  three replicas, encryption/audit,
  NVMe/10 GbE, and send acknowledgement below 20 ms p99

Version 1.0 is reserved for passing compatibility, durability, security, recovery,
and performance gates. Premium features, cross-group atomic transactions,
cross-region replication, regulatory certification, a browser dashboard, a
Kubernetes operator, and non-Linux production servers are not initial release
commitments.
