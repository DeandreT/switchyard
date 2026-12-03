# Fixed Placement and Primary Routing

`cluster::consensus::driver::primary` is an opt-in library. A `PrimaryRouter`
binds one existing `ConsensusIdentity` to exactly its three `PrimaryReplica`
handles and an ingress voter. The identity fixes the cluster, group, namespace,
voter IDs and endpoints. A mismatched handle, missing or duplicate voter,
foreign request namespace, or changed persisted identity is refused. Each
`PrimaryOwner` keeps exclusive custody of its replica's existing profile 4 store.
Fresh bootstrap still requires a physically empty store; reopen consumes a
finished owner and retains its placement and clock. There is no placement update,
membership change, store adoption or cross-group operation.

The request path is process-local. Replication and ReadIndex heartbeats run over
the existing TCP peer transport between the real Raft owners. A router uses
diagnostics only to order candidates. Each call tries each fixed voter at most
once under the caller's one absolute deadline; a role or term mismatch can
redirect before admission. There is no ongoing election wait or automatic
resubmission after a mutation may have started.

## Mutation and read authority

The destination owner checks its actual elected role and term, requires a
durably committed entry in that term, and issues raft-rs `ReadOnlyOption::Safe`
ReadIndex using a fresh owner-generated context. Contexts are never reused in
the term. A delayed response to an earlier context cannot authorize a later
request. The owner consumes the matching ReadState after Ready and LightReady
persistence and waits until real application has reached its Raft index.
Mutation admission additionally waits for application to reach the latest
durable commit. A small typed read surface exposes retained entity binding and
bounded ready-sequence pages from the same owner turn; no general reader, lease,
reusable proof or caller callback is returned.

The primary samples its own clock once per mutation attempt after those checks.
The floor includes timestamps of all applied originals (including deterministic
refusals) and any earlier admission by that primary in its current term. A
regression within the configured tolerance is clamped; one beyond it is refused
before Raft admission. Forwarding preserves the exact retained binding, and
deterministic apply checks it against the live owner. The resulting stamped
proposal is the one copied into the existing F2/F0 log paths; followers and
recovery never restamp it.

`Unavailable` means the request did not enter the mutation path. It includes
missing primary or quorum, capacity refusal and expiry while queued or waiting
for the barrier. Timeout and owner admission race on one gate: a caller that
closes the gate before the owner wins cannot later cause a write. `Unknown`
means the original may have committed or applied; do not automatically submit it
again. A returned mutation outcome came from the existing durable majority and
indexed application pipeline. It may be a deterministic business refusal.
Dropping a borrower does not cancel work that already entered the core.

The existing application and F2-only APIs keep their separate contracts. The
primary path retains the existing bounded original pool and caps pending core
ReadIndex contexts. It does not change persisted formats, provide authenticated
peers, enable production startup, wire broker/AMQP consumers or certify
three-process routed behavior. `LocalProposer` remains the development path.

## Qualification

`cargo test --locked -p cluster --test consensus_primary --features consensus-driver-testkit`
exercises three retained Fjall stores over real peer TCP. It checks immutable
placement and reopen refusal, follower ingress, retained binding, concurrent
stamping with regressing clocks, current-term and applied-index barriers,
mutation catch-up beyond its own ReadIndex, replayed heartbeat refusal, minority
availability, pre-receipt and committed timeout ambiguity, and rerouting to an
elected majority. The baseline placement/binding case also
runs without the testkit. Broker consumer wiring and three-process routed
qualification are separate increments.
