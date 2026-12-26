# Fixed Placement and Primary Routing

`cluster::consensus::driver::primary` is an opt-in library. A `PrimaryRouter`
binds one existing `ConsensusIdentity` to exactly its three `PrimaryReplica`
handles and an ingress voter. The identity fixes the cluster, group, namespace,
voter IDs and endpoints. A mismatched handle, missing or duplicate voter,
foreign request namespace, or changed persisted identity is refused. Each
`PrimaryOwner` keeps exclusive custody of its replica's existing profile 4 store.
Fresh bootstrap still requires a physically empty store; reopen consumes a
finished owner and retains its placement and clock. There is no placement update,
membership change, store adoption or cross-group atomic commit.

`PrimaryRouter::new` is process-local. Replication and ReadIndex heartbeats run
over the existing TCP peer transport between the real Raft owners. A router
uses diagnostics only to order candidates. Each call tries each fixed voter
at most once under the caller's deadline; a role or term mismatch can redirect
before admission. There is no ongoing election wait or automatic resubmission
after a mutation may have started.

## Namespace message leases

`NamespaceLeases::provision` takes the complete trusted set of fixed in-process
routers for a fresh namespace (1–64 groups) and a retained-message slot limit.
As with fixed placement, the host owns membership: there is no discovery,
merge of separately provisioned deployments, or conversion of existing stores.
Provision before serving. Every group commits the same sorted fingerprints
and ceiling as its first application original. The lowest fingerprint owns
the **one** reservation table. Reconnect by repeating the exact manifest;
a different membership or limit conflicts. A partially provisioned namespace
cannot obtain a handle until all members confirm the same manifest.

`acquire` reserves an absolute ceiling at the budget owner, then installs it
at the named borrower. Epochs start at one per borrower and advance only
after close and return. Retry the exact epoch, ceiling and expiry after an
interruption. A lost reply or unavailable borrower can strand slots; neither
is a release. Expiry uses the borrower's primary-stamped time, with equality
expired. `reclaim` verifies the reservation, commits the borrower's close
(even if install was delayed), then returns only the unused slots. A delayed
install cannot reopen a closed epoch. Further settlements can lower the held
balance on a repeated reclaim. Live copies count against the next ceiling.
The root never reissues slots on its own timeout or a local usage estimate.

`IndexedWriter` counts final presence changes to message rows (including
scheduled placeholders, subscription copies and dead letters) and pending
forwarding obligations. This is a count, not an estimate of retained bytes.
Entity byte checks remain independent. A new copy requires a live lease;
duplicate suppression and settlement do not consume another slot. While
forwarding, source custody and destination copies each need room until
acknowledgement. A refused batch advances only the indexed checkpoint.
The broker receives `RetainedCapacityExceeded`; loss of a mutation receipt
still reports uncertainty. Provisioning is opt-in, not a CLI or managed-policy
route. Ordinary unprovisioned stores retain their previous behavior.

The V20 control original is reserved to in-process primary admission. The
checksummed `0x1c` ledger and indexed owner version 3 commit together. On
reopen the application checks genesis against the owner marker and ledger,
placement, reservation bounds and the count of retained rows. Older V1/V2
indexed owner identities and V18/V19 proposal encodings are unchanged.

### Rate and weighted service

`NamespaceLeases::provision_rated` binds a fixed-window policy at fresh
genesis. The namespace limit is `originals` per `window_millis`, with
windows numbered by integer division of primary-stamped Unix milliseconds.
Each placement receives the quotient of the limit by the member count;
the lowest fingerprints take one each from the remainder. Every member
must get at least one. Unused shares cannot move. The bound is per stamped
window, not a rolling wall-clock guarantee across independent clocks.

One committed original adding any charged key costs one unit, including a
transaction, scheduled fanout, source obligation or destination effect.
All retained copies still need slots. A settlement, duplicate with no new
copy, or refusal spends nothing. The rated form of the same ledger stores
the policy, window and spend atomically with effects and checkpoint. Neither
a broker restart, lease renewal nor leader change refills it. Exhaustion
returns `NamespaceRateExceeded`; a later window cannot revive an expired
lease. Reconnect using the same manifest and policy.

`FairBroker::spawn` accepts rated manifests with namespace weights 1–16,
up to 64 total placements. Use `handle(&router)` for the normal broker API.
One owner serves at most the weight in consecutive request turns, skips
empty namespaces without banking credit and rotates placements within each
namespace. A continuously queued namespace waits at most the sum of other
weights between turns. This is a dispatch bound, not a latency guarantee:
an in-flight request consumes its original deadline. Reads and refusals
also take turns. Each placement has a separate FIFO of 1–1024 waiting
requests, plus one in flight across the broker. Full inboxes immediately
return `NamespaceBacklogFull`. Direct primary paths share the committed
rate check but do not traverse the broker scheduler.

Keep the primary runtime running while draining. `broker.shutdown().await`
closes the inboxes and joins the owner without blocking the executor.
Dropping the broker signals the same drain but does not wait for it.

## Mutation and read authority

The destination owner checks its actual elected role and term, requires a
durably committed entry in that term, and issues raft-rs `ReadOnlyOption::Safe`
ReadIndex using a fresh owner-generated context. Contexts are never reused in
the term. A delayed response to an earlier context cannot authorize a later
request. The owner consumes the matching ReadState after Ready and LightReady
persistence and waits until real application has reached its Raft index.
Mutation admission additionally waits for application to reach the latest
durable commit. Typed reads expose retained entity binding, bounded ready-sequence
pages, native administration Get/List, timer catalogs and applied time from the
same owner turn. No general reader, lease, reusable proof or caller callback is
returned.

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
peers or enable production startup. `LocalProposer` remains the development path.

## Explicit broker adapter

`Broker::spawn_replicated` attaches the existing broker owner queue to a
`PrimaryRouter`. Cloned handles keep their existing queue and notification
behavior; they hold neither a state machine nor a separate writer. The caller
retains the original replica/runtime owners and keeps them live through broker
drain. The executable defaults to `LocalProposer`.

| Consumer | Fixed-group owner operation |
| --- | --- |
| AMQP entity binding for senders, receivers and management | Typed quorum read |
| Sends, lock-taking/deferral receives, dispositions and lock renewal | Named or retained-bound original through quorum commit and indexed apply |
| Session claims/releases/state, scheduling/cancel, and rule management | Same original command path; retained bindings are passed unchanged |
| Existing AMQP Peek, GetSessionState and ListRules commands | Existing indexed command semantics, including owner time and authority checks |
| Native administration Create | Indexed original; no direct store write |
| Native administration Get/List, timer catalog scans and applied-clock reads | Typed quorum read; a Get's queue/topic probes run in one owner turn |
| Timer activation, duplicate history and expiry work | Indexed originals; wakeups are delivery hints only |

See [command, timer, and consistent-read routing coverage](routing-coverage.md)
for the complete per-command, read, timer, and owner-profile reconciliation
(including explicit refusals, standalone/test-only boundaries, and current gaps).

Unavailable means pre-admission; an unknown mutation outcome has a distinct
AMQP internal-error and native RPC Internal description. Neither transparently
re-submits the request. A management request link whose binding misses quorum
is refused so the client can reattach. A bounded staged receive-and-delete
stops on an unknown completion and returns an error, with only confirmed
deliveries if they fit the reply. Unsupported durable commands refuse without
a local fallback. The standalone retained-capacity and retirement proposal
profiles are not selected by this adapter.

This is a bounded local profile with no log compaction. Each timer pass adds
five committed originals per queue or dead-letter shadow it visits, even if
nothing is due. With the default 4,096-entry log, a single queue and its shadow
can exhaust the entry limit in roughly 410 one-second passes without any client
traffic. Other operations and the byte limit can stop an owner sooner. Use short
fixture runs with disposable stores; longer-lived operation requires compatible
retention and recovery.

## Durable forwarding source custody

The trusted in-process primary admits V18 source commits within the quorum
plan's original deadline. A later completion uses its own caller deadline.
A source send reserves its ordinary sequence and applies duplicate detection; a source
lock disposition removes the held message and its indexes. The source change,
pending obligation, owner-incarnation quota ledger, clock and indexed checkpoint
commit in one batch. An ordinary refusal leaves only the indexed refusal
checkpoint. Direct AMQP and private loopback ingress do not accept V18.

The outbox charges the bytes it retains for each obligation: the original AMQP
bytes for a send (at least one byte), or the complete versioned message record
for a locked disposition, including copy-local properties and any dead-letter
metadata. Dead-letter settlement uses the inherited shadow's lock and the
parent owner's quota. Cold reopen validates each ledger
against its pending rows. A matching destination commit acknowledgement releases
the exact recorded charge once; missing, ambiguous or refused outcomes leave
custody with the source. The source validates the stored route and operation
identity.

## Private destination delivery worker

`ForwardingDeliveryWorker::run_page` reads up to four pending obligations for
one retained source incarnation from its fixed primary. It submits each to the
destination primary bound in the stored route. The caller schedules worker
turns and supplies the deadline. Each sweep stops at the sequence frontier it
read at the start, so a continuing stream of new obligations cannot postpone
retries indefinitely. A restarted worker begins at the oldest pending
obligation. It re-presents the retained forwarding identity, without replaying
the original source client command.

The destination owner configures a bounded allowlist of source placements and
a byte limit for a destination incarnation. A new delivery revalidates the
live destination, applies the queue send or bounded topic fanout, and commits
its effect, byte charge and receipt in one indexed batch. Forwarding uses the
full source operation identity, independently of ordinary message-ID duplicate
detection. The destination charges the effective payload bytes once (at least
one byte); this is a committed forwarding budget, not a retained-capacity
meter. A retry must match the exact retained route and payload digest. It
returns the original effect and its Raft term/index with no second charge,
even when the destination byte limit is full.

New destination copies keep the original content and stored property overlays.
They get a new local sequence and delivery state; source lock and dead-letter
state remain source metadata. The worker delivers one persisted hop. A
destination copy does not carry a forwarding hop count. Callers that compose
another V18 source operation must supply the previous hop count from their own
retained context; the V18 limit applies to that supplied count. Without that
context, the destination copy alone cannot support a bounded forwarding chain.

The worker trusts the result of the in-process destination apply receipt and
checks it against the source's retained route before completing V18. V19 is
confined to the ordinary in-process primary and its replication and replay
paths. There is no broker, client, timer, or network worker ingress, automatic
terminal disposition, or destination receipt reclamation. An obligation too
large for the existing one-MiB proposal envelope remains pending with the
source. The fixed-group owners reopen from their private stores and retained
logs; portable snapshots fence both the source and destination forwarding rows.

## Private loopback forwarding

`ForwardOwner::bind` is an explicit alternative to the process-local
constructor. Give each process its own replica owner and one of three fixed
IPv4 loopback forwarding addresses, in voter-ID order. Replication uses its
own existing endpoints. A follower can submit a typed command or quorum read
without moving the client, link state, or session custody. Forwarded proposals
carry the existing canonical unstamped bytes, including retained binding and
V13 session grant. The destination never forwards the request again; it must
win current-term admission locally and apply through the existing owner.

Each exchange handles one request, with four in-flight exchanges per direction,
a little over one MiB for the framed request and 16 MiB for the reply. The
receiver anchors its deadline before it gives ingress permission to send;
the remaining duration can only shorten the original deadline, and at most
five seconds are allowed. Loss after handoff is `Unknown` for a mutation;
only known pre-admission redirects can try another voter. Oversized or
unrepresentable post-admission responses do not become success. Retain the
original `ForwardOwner` across cancellation and call `finish` before retiring
its replica. The loopback fingerprint checks shape and placement; it does not
authenticate peers. The exchange is for isolated same-build fixtures: no
mixing versions, production activation, external listener or proxy.

Both ordinary forwarding profiles refuse direct receive-and-delete, both ordinary and
by sequence, before admission. A delivery or batch can exceed the reply
bound, so deleting it before that reply is measured would lose the payload
even on a healthy connection. Use the existing bounded peek-lock, measure,
and complete path where the listener has a peer size limit. A server consumer
that would submit direct delete (for example without a peer size limit) needs
that staged path before this profile can claim its receive-and-delete mode.
Ordinary standalone and process-local routing retain their existing behavior.

### Authenticated ordinary forwarding

For a `PrimaryOwner::bind_tls` voter, use `ForwardPlacement::new_tls` with
the same `VoterPlacement`, three distinct concrete forwarding addresses in
sorted voter order, and separate server and client configurations offering
`switchyard-ordinary-forward/1`. Keep these endpoints separate from Raft.
`bind` checks both local leaves against the selected voter in memory before
listening. `attach` checks the replica's retained placement, including every
DNS name and principal. Rebind and attach a new forwarding owner on reopen.

The caller verifies the target DNS name and principal. The receiver matches
the authenticated source to the `SWVOTER1` hello, its own voter ID and the
fingerprint of the placement, trust map and forwarding addresses before
READY. There is no plaintext fallback. The same ordinary request limits,
canonical proposals, local admission and single-hop rules apply. Connection,
TLS negotiation and frame flushes consume the caller's budget. Finishing the
owner cancels TLS exchanges; a lost mutation reply after handoff remains
`Unknown`. This library profile grants no managed namespace authority and
does not enable production startup.

## Private server profile

For a disposable same-host fixture only, start three `switchyard` processes
with `--mode development --voters 3 --storage fjall`, the same `--namespace`,
distinct fresh `--data-dir` directories, and `--local-replication <placement.json>`.
Each placement file contains the same `cluster`, `group`, and `voters`, and a
different `local` voter ID. Each voter entry has an `id`, a `raft` address and a
`forward` address:

```json
{
  "cluster": "fixture",
  "group": "orders",
  "local": 1,
  "voters": [
    {"id": 1, "raft": "127.0.0.1:18101", "forward": "127.0.0.1:18201"},
    {"id": 2, "raft": "127.0.0.1:18102", "forward": "127.0.0.1:18202"},
    {"id": 3, "raft": "127.0.0.1:18103", "forward": "127.0.0.1:18203"}
  ]
}
```

Use a distinct explicit IPv4 loopback `--listen` on each process. Optional
native administration uses its existing TLS and authentication configuration
and a separate loopback address. Client traffic uses native AMQP TCP
and native administration; peer traffic is confined to the fixed loopback
placement and is unauthenticated. Production refuses this opt-in. Standalone
capacity and retirement are not available in this profile.

Fresh bootstrap is the default. To restart a voter, add
`--local-replication-reopen` and reuse its original data directory, namespace,
and placement. This mode does not create a missing store or adopt a foreign
voter. The owner validates the retained group and recovers committed effects
before serving. Reopening alone grants no authority: mutations and catalog
reads still require a quorum. A missing voter or lost majority cannot be
replaced by reassigning an ID or forcing a new group over the retained files.

Signaling a process retires client admission and fences the timer between
broker calls. An already-started timer call retains its original result.
Protocol work drains before the timer and broker join. The forwarding and
Raft owners stay live through that drain. Forwarding is then retired and joined, followed
by the replica, its peer transport, and the store. All stages draw from the
same `--shutdown-timeout-secs` deadline; an expired stage causes the existing
status-3 exit, without claiming that later stages ran.
The local forwarding socket is reserved before a fresh store is opened. If a
signal arrives during that open, it starts the same deadline and the server
keeps custody of the startup task without admitting protocol traffic.

### Local operator HTTPS

The ordinary development group above can expose its own read-only diagnostics.
There is no default socket or anonymous probe. On the voter to inspect, add
these options together, using an IPv4 loopback address separate from client
listeners and every voter's Raft and forwarding endpoints, even offline.
Use a certificate valid for the hostname your client verifies:

```text
--operator-listen 127.0.0.1:18443
--operator-tls-certificate ops-chain.pem
--operator-tls-private-key ops-key.pem
--operator-jwt-policy-file ops.json
```

Use a separate [offline JWT policy](offline-jwt.md) with only trusted operator
bindings. For `--namespace tenant`, set `audience` to
`urn:switchyard:operator:tenant.servicebus.windows.net` and bind the operator
subject to `amqps://tenant.servicebus.windows.net` with `["manage"]`.
For a dotted namespace use its lower-case host in both places. Reserve that
audience for diagnostics. A grant on another listener does not confer access
here. Send one `Authorization: Bearer <JWT>` over verified TLS with each
HTTP/1.1 GET. Missing or invalid grants, entity-only Manage, Send, Listen and
HTTP SAS receive no detail. There is no certificate-only operator fallback.
Native administration keeps its own authentication rules.

* `/live` reports a supervisor heartbeat less than one second old. It can
  pass while isolated, overloaded or unable to apply.
* `/ready` requires all three surfaces below. Both probes return `200` and
  `1` on success or `503` and `0` otherwise.
* `/metrics` returns Prometheus text. A 200 means the scrape worked, **not**
  that the route is ready. Check `switchyard_check{check="aggregate",state="Ready"}`
  in the current response. Missing data never implies success.

Each response uses one age-checked view, without refreshing the owner,
enumerating entities or consulting a remote provider. Allow up to eight active
connections per listener, five seconds each including TLS, one request each,
32 headers, a 16 KiB HTTP read buffer and at most 8 KiB of response body.
Excess connections wait in the socket backlog or fail. There are at most
59 samples per scrape, no histograms and no namespace, entity or principal
labels. `switchyard_live` is independent. Check and timer-check samples
have value 1 for the reported state only. `Unknown` (missing, stale or
inconclusive) and `Unready` (known veto) both block. `NotRequired` applies
only to absent requirements: ordinary storage needs no wrapping key, and
plain development TCP without native administration needs no TLS identity.

1. **Reads** need a fresh matched quorum barrier on this route, application
   through its read index, at most one committed entry outstanding and no
   three-second apply stall. Storage requires verified recovery and matched
   persistence; uncertainty vetoes it. Configured client listeners must be
   active with current identity and applicable workload trust intervals.
   Individual denials are not listener failures. Full forwarding ingress
   blocks immediately and becomes Unready after one second of observed
   saturation. The supervisor probes every half second with a one-second
   budget. Evidence expires three seconds from attempt start; known loss,
   retirement, drain or generation change invalidates it sooner.
2. **Writes** also require zero apply gap and an accepted primary clock
   against its admission floor. A clock refusal fences earlier evidence.
3. **Maintenance** also requires confirmed clean coverage and progress for
   topic and queue activation and history, locks, messages and sessions.
   Ages must be below one sweep interval plus three seconds. A due row
   blocks readiness and is overdue at two sweep intervals. A blocked index,
   partial traversal or ambiguous original cannot be cleared by cursor wrap.
   Recovery requires clean traversal and subsequent current owner evidence.
   The owner checks at most 1,024 usable catalog rows per kind plus lookahead.
   The limit of eight applies to scheduling retries per index, not catalog
   size. Overflow or exhausted observation budget leaves affected frontiers
   unknown.

`switchyard_sample_age_seconds` measures time since attempt start;
`switchyard_apply_gap_entries` is committed minus applied at a matched barrier.
`switchyard_timer_*_age_seconds` measures coverage from traversal start,
progress from work or completed traversal (including idle), and oldest due
from the owner's effective time minus its first due deadline at observation.
Absent ages and gaps are omitted. No due age means no due row only with
`switchyard_timer_frontier_known` equal to 1. `switchyard_timer_problem`
identifies an observed problem, not an entity count or mutation receipt.

`switchyard_pre_admission_full_total` counts local non-observer forwarding
slot refusals since router creation, not all overload or caller outcomes.
Back off and retry only a known pre-admission refusal, such as an exhausted
native RPC permit. A generic Unavailable, timeout or disconnect does not
prove non-admission. Never automatically resubmit a possibly admitted
mutation, including an ambiguous native Internal or AMQP internal error.
Later readiness cannot settle it. Every operation still needs its own
authorization, admission and consistency checks.

This view attests neither future disk writes nor authenticated peers,
external KMS, protected serving, standalone or managed placements,
production readiness or release qualification.

## Qualification

`cargo test --locked -p cluster --test consensus_primary --features consensus-driver-testkit`
exercises three retained Fjall stores over real peer TCP. It checks immutable
placement and reopen refusal, follower ingress, retained binding, concurrent
stamping with regressing clocks, current-term and applied-index barriers,
mutation catch-up beyond its own ReadIndex, replayed heartbeat refusal, minority
availability, pre-receipt and committed timeout ambiguity, and rerouting to an
elected majority. The baseline placement/binding case also
runs without the testkit. `cargo test --locked -p server --test replicated_broker`
exercises cloned handles plus actual administration and timer calls with three
real owners and stores in one process.
`cargo test --locked -p cluster --test consensus_forwarding_process --features consensus-driver-testkit`
exercises typed follower requests across three independent processes and
stores, including refusal of direct delete without consuming the message,
typed SQL refusals, a staged V13 completion and consistent read. It compares
the original stamped bytes in all three journals, and counts one forwarding
attempt for a deliberately lost reply after apply.

`cargo test --locked -p server --test local_replicated_server` starts three
actual server processes and stores. The third process stays a follower and
serves native AMQP lock-taking delivery, release and completion, bounded
staged ordinary receive-and-delete, V13 session delivery and cleanup,
scheduled send and follower timer work, and native TLS administration.
It checks quorum Get/List and pre-quorum refusal, ordinary unstaged delete
refusal, and the applied originals and message state from all three closed
stores after ordered shutdown. Deferred receive-and-delete with no bounded
reply link remains unsupported. The test does not qualify V14 topic/session
consumers, a recovery matrix, or production operation.
