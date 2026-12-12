# Compatibility

Switchyard targets Azure Service Bus Standard. This describes merged behavior
and the limits of the core, protocol, and client gates. Those gates establish
tested behavior within their stated scope.

## Client Gates

| Client | Evidence |
| --- | --- |
| Official .NET | Eight opt-in experimental Memory/Fjall × TCP/WSS gates: declared-current ServiceBus 7.21.0 / Core 1.62.0 and previous 7.20.2 / 1.60.0, not latest. Isolated locked graphs/roots; approved ServiceBus/Core, output and nonce-bound loaded-file bytes; completion after async disposal. |
| Rust AMQP | Broader protocol end-to-end suites, not official-SDK substitutes. |
| Pinned Sift | In addition to source-derived Atom fixtures, an [opt-in gate](../crates/conformance/admin-clients/sift/README.md#pinned-sift-management-gate) runs pinned management methods over loopback HTTPS with fixture Bearer credentials and observes HTTP 501 for `/$namespaceinfo`. The source shows a separate blocker for stock SAS `Connect`: it sends `SharedAccessSignature`, which the ordinary Atom listener rejects at authentication because it requires a Bearer JWT. Stock Sift Send/Receive and desktop startup are unqualified. |

.NET gates cover queue/batch send, prefetch/settlement, receive-delete, envelopes,
renew/abandon/defer/peek, DLQ, sessions/state, duplicates, scheduling/cancellation,
filtered subscriptions, rules and case-insensitive addresses. Linux/.NET 10/NuGet
restore are required; missing prerequisites fail. Workspace runs ignore these
workflows. Each Fjall cell joins its original listener task family, timer and broker,
then drops stores before checking logical records across reopen. TCP uses a permissive generated-identity
callback; WSS instead uses platform trust and child-scoped `SSL_CERT_FILE` root,
without machine-wide changes. Neither certifies production trust, administration
or whole-test task-tree shutdown. See [selectors/limits](sdk-gates.md),
[TCP](../crates/server/tests/amqp_dotnet_current.rs),
[WSS](../crates/server/tests/amqp_dotnet_websockets.rs) and
[declared project](../crates/conformance/dotnet-current/Switchyard.Conformance.DotNetCurrent.csproj).

Source-derived [Atom profiles](../crates/conformance/atom-fixtures/README.md)
record indistinguishable definition/runtime collection requests and closed XML
shapes. The original in-memory .NET controls exercise request construction
and synthetic response parsing; a separate subscription Get mode consumes
fresh Rust HTTPS captures without making SDK network calls. The
[Atom entity profile guide](atom-entity-administration.md) covers the actual
opt-in HTTPS listener's ordinary definition operations and local retirement
embeddings. The [pinned .NET administration gate](../crates/conformance/admin-clients/dotnet/README.md)
runs both declared versions against ordinary entity and rule owners and the
explicit finite topic owner, including refused runtime requests and successful
marked finite topic definition List. Ambiguous stock entity collections remain
closed. The gate covers only the operations in its plan.

## Implemented Surface

| Area | Contract |
| --- | --- |
| Transport/auth | AMQP 1.0 TCP/TLS; binary WSS `/$servicebus/websocket` (`AMQPWSB10`/`amqp`); development-only plaintext. TLS precedes AMQP; SASL PLAIN or ANONYMOUS/`MSSBCBS`, then CBS SAS. Explicit `--jwt-policy-file` enables offline JWT CBS only with actual TLS admission, alone or alongside SAS. |
| Rights | Namespace/entity Send, Listen, Manage (includes both). Send for scheduling/cancellation; Listen for receive management; Manage for AMQP rule add/remove/enumerate, checked before body parsing. CBS grants are connection-wide, expire links, and allow 20s initial authorization. Refresh replaces rights/validity only for the same verified principal and scope; checks and expiry waits honor the full validity interval. |
| Delivery | Singular/atomic batch send; peek-lock (unsettled) or receive-delete (pre-settled); independent out-of-order settlement; bounded prefetch/drain. Credit is reserved before mutation, empty results release it, and consumption/release completes drain. |
| Envelope | Durable AMQP body/forms, identifiers, properties, annotations, application properties/footer; copy-local property patches; broker-authoritative delivery overlays. |
| Management | Renew, abandon, defer/retrieve, ordered peek, schedule/cancel, custom dead-letter and DLQ receive/complete. Unsupported requests reject with compatible conditions/retry hints. |
| Sessions | Named/next-available attach echoes identifier/deadline; exclusive locks, opaque state, release on close. Renewal/state use `$management`, not automatic renewal. |
| Duplicates | Exact non-empty message IDs across immediate/batch/scheduled offers on enabled ordinary queues and topics; bounded history expiry. Topic enablement/window are creation-only (default off/10 minutes, inclusive 20 seconds–7 days). |
| Profiles | Domain-only partial ordinary-queue updates atomically validate/change parent and exact DLQ profiles plus Clock. No-op patches write nothing; owner, records/deadlines remain. Session/duplicate modes are immutable; lock/TTL/message-size/history/expiry-policy changes govern future work. |
| Topic profiles | Parent-topic size/TTL and named-subscription lock/delivery-count/TTL/expiry-policy/filter-error-policy patches prove all listed children before changing profiles. Size propagates to backing queues/DLQs; topic TTL does not overwrite child TTL. No-op direct calls preserve Clock. See the [Atom entity profiles](atom-entity-administration.md) for the supported administration fields. |
| Topics/rules | Immediate/scheduled singular/batch fanout; placeholder peek/cancel; independent ordinary and session-required subscription queues. Durable `$Default`, actionless true/false/correlation, typed equality; create/delete/paginated AMQP rules. Bounded [SQL](sql-predicates.md) filters over the stored typed projection: `add-rule` stores any compilable `sql-filter` expression verbatim and refuses others with 400 and the compile error; `enumerate-rules` returns them as `sql-filter` with the exact text and compatibility level 20. The SDK expressions `1=1`/`1=0` stay true/false filters. [SQL actions](sql-actions.md) accept the SDK expression map for bounded REMOVE/literal SET; enumeration preserves original source with the distinct SQL action descriptor and int 20. Rule pages require top 1..100 and explicitly refuse oversized projection rather than truncating. |
| Time/identity | Bounded activation/lock/TTL/session-lock/history expiry. ASCII-folded namespace/entity/subscription addresses and SAS scope; session/placement IDs retain case. |
| Local APIs | [Offline RS256 JWT](offline-jwt.md): pinned keys/local rights, issuer-qualified grants and explicit TLS server CBS configuration; opt-in [native TLS/h2 EntityService](../crates/server/README.md) requires namespace-root Manage at current time for every RPC. SAS/PLAIN retain verified namespace-host qualification. [SQL filter kernel](sql-predicates.md): bounded local grammar/errors, IN/LIKE/scalar arithmetic. [SQL actions](sql-actions.md): bounded REMOVE/literal SET, durable rules and isolated ordinary/batch/scheduled copies, including AMQP rule management. |
| Storage | Paired Memory/Fjall semantics; Fjall journal fsync before applied outcomes; exclusive directory ownership. |

Administration Get/page reads select one namespace and validate
canonical public queue/topic/subscription rows, live owners and required profiles.
Internal queues are excluded; selected corruption, including lookahead, rejects
the whole page. Pages return at most 100 entries and consume at most 256 raw rows
plus one lookahead, in queue/topic/subscription key order. Namespace/kind-bound
opaque cursors can continue an empty page through internal rows. Callers must
exclude all writers during each complete read; there is no cross-page snapshot,
runtime-statistics estimate or global health proof.

The typed `admin-api::EntityService` binds a canonical namespace and the server's
`AdminService` adapter uses the existing bounded broker owner. Create/Get/List
support queues, topics and explicit subscriptions; subscription addresses carry
parent and name separately. Foreign namespaces, reserved/malformed addresses and
wrong-scope cursors refuse before dispatch, even after the owner stops. Each Get
or complete bounded page occupies one owner turn without host or persisted Clock
access, writes or a separate store writer. Raw store users must still exclude
writes while the owner is active. Continuations do not provide cross-page snapshots.

Create uses existing owner-stamped commands, without existence preflights or early
domain configuration validation, preserving clock/duplicate/domain error priority.
Success requires the exact created outcome, including the subscription path.
Supported omitted settings select domain defaults (unlimited TTL, 60 s locks,
10 deliveries, 256 KiB queue/topic message size); explicit zero limits refuse.
Duplicate-history zero retains its 600000 ms default. Returned profiles are
effective domain settings, not usage estimates. Placement, usage and the top-level
entity-size field are absent, and requests for them refuse. A queue profile carries
its domain capacity mode, so a domain-created finite queue returns
`capacity: finite` in its profile while the top-level size stays absent until
[#28](https://github.com/DeandreT/switchyard/issues/28). Message size is not entity capacity;
subscriptions inherit it from their topic. Topic-level session receivers and independent
subscription message limits remain unsupported. Errors preserve typed catalog,
domain, storage, clock, unexpected-outcome and stopped-owner information.

The channel remains bounded to 1024 requests with asynchronous admission
backpressure. For direct adapter calls, cancelling an unadmitted request does not
enqueue it; dropping a reply after admission does not undo Create. Stop remains a
queued request: work ahead completes, work behind may observe a stopped owner.
The TLS listener independently retains accepted RPC work, including broker admission
waits, through client cancellation and joins it before stopping the broker.
There are at most 1024 accepted RPC operations listener-wide, across all h2
connections, including broker-channel admission waits. Excess requests return
ResourceExhausted before any retained backend task is spawned. Client cancellation
does not return capacity; only an actual join of the original task does, including
panic exits. Completed-but-unjoined originals remain charged. Rotating reaping
priority prevents continuously ready stream/connection exits from starving RPC joins.
The additive protobuf profile fields preserve
existing numbers and legacy duplicate-history zero semantics; presence on scalar
profile/availability fields distinguishes omission from explicit values.

Generated protobuf bindings and `admin-api::rpc::EntityRpc` expose reusable
Create/Get/List handlers over this service. Every request validates an offline
JWT against the configured namespace root and requires Manage authority before
backend dispatch, including reads. Missing/invalid credentials refuse as
`UNAUTHENTICATED`; insufficient scope or rights refuse as `PERMISSION_DENIED`.
Wire conversions retain scalar presence and opaque continuation bytes, including
empty continuing pages, and reject deprecated textual page tokens. Backend error
responses use fixed messages rather than internal details. Update and bounded
Delete require explicit selection of the ordinary local lifecycle owner;
unrelated native services are not registered. See the
[handler contract](../crates/admin-api/README.md).

The server exposes these handlers only through its explicitly configured TLS/h2
listener. The [native CLI](../crates/switchyardctl/README.md) exercises Create/Get/List
for queues, topics and explicit subscriptions using verified HTTPS, a supplied
CA and a token file. It preserves optional false/zero values, follows opaque
continuations through empty pages, and fails without partial catalog output on
page/output/deadline exhaustion or cursor cycles. Offline store upgrade requires
no connection options. HTTP/OpenAPI, native rules, placement/capacity mutation
and runtime counters remain outside this surface.

Selected operational queue-profile reads validate after decode/owner proof,
including backing queues/DLQs; invalid limits are corruption. Unread rows/raw
catalogues are not certified; profile-free legacy operations remain unchanged.
Typed content (#16) and actionless SQL filters (#20) are complete. Administration
setters/capacity remain pending. Grant consumers
preserve verified principal identity and both validity bounds for SAS and explicitly
configured TLS JWT CBS.
Native admin RPCs use the configured offline JWT policy.

The optional [workload identity library profile](workload-identity.md) provides
bounded pinned policy and actual-handshake endpoint-bound TLS peer capabilities.
With `protocol-amqp/workload-tls`, a fallible frozen listener consumes these on
actual TCP/WSS, combines locally scoped rights with independent token grants,
and fences all new broker work at the presented certificate's nonrenewable lease.
Expiry retires only that connection and joins its originals without rolling back
begun work. The optional `server/workload-tls` profile adds independent AMQP,
native h2 and Atom HTTPS policy-file opt-ins, prepared before durable open.
Native certificate authority still requires namespace-root Manage; supported
Atom subscription Get uses canonical-resource Manage. Explicit invalid bearers
never fall back to certificates. Rotation/revocation activates only after normal
owner shutdown and restart. Default SAS/JWT/TLS configuration, production guards
and trust behavior are unchanged; private fixtures are not production certification.

### Absolute link addresses

Data and entity-management links accept relative entity paths or absolute
`amqps://<configured-host>/<entity>` addresses. Absolute addresses are normalized
against the listener's configured shared-access audience, not a peer-supplied
Open or SASL hostname. Queue, subscription, dead-letter, and management paths then
use the same canonical entity identities and authorization checks as relative
links. Without a configured audience, only relative addresses are accepted.

Foreign authorities, user information, explicit ports, queries, fragments,
control characters, dot-segment rewriting, and escaped path separators are
refused. Valid URI escapes are decoded once, consistently with SAS scopes. The
low-level `parse_attachment` API accepts relative paths; callers with absolute
input must first use `normalize_link_address` with a trusted authority.

On ordinary non-partitioned queues, a valid AMQP `properties.group-id` on
a single immediate send stays in the delivered envelope but grants no session
affinity. An unfiltered receiver can receive and settle it. Duplicate detection
still uses the message ID. Session queues still require a session ID. This
exception does not cover batches, scheduled sends or transactional sends.

Session receiver filters accept the legacy raw string/null form and recognized
described forms of `com.microsoft:session-filter`. Symbolic descriptors, the
historical Service Bus numeric descriptor, and the vendor/descriptor numeric
encoding are recognized; other descriptors and invalid enclosed values are
refused. The granted session ID preserves a recognized described wrapper in
the attach response.

## Known Differences And Bounds

### Native session receive capacity

Native sessions grant 2,048 incoming Transfer-frame slots, independently of link
credit and delivery IDs. Peer Begin seeds incoming frame IDs; continuations,
aborts and late transfers on retired links each advance that sequence modulo
2^32. Every outgoing Flow reports the current incoming progress and unspent
grant. Exceeding it ends only the affected session with
`amqp:session:window-violation`.

The retired channel remains End-sent until the peer acknowledges End. Crossed
session traffic is discarded during that handshake; the acknowledgement is not
answered with another End. Other sessions remain live, and channel reuse begins
only after the acknowledgement.

Assembly and completed native handoff storage share a per-connection budget of
64 MiB of encoded bytes and 2,048 deliveries, including zero-byte deliveries.
The native accepted encoded-message ceiling is 16 MiB, further limited by the
accepting application's link maximum; Attach advertises that effective ceiling.
The feature test client also advertises and enforces this effective receive
limit: absent or zero requests select the native ceiling, larger requests clamp
to it, and smaller nonzero limits remain binding.
Retiring a test-client session completes its pending Begin, Attach and Detach
replies with `RemoteDetached`, including closes already awaiting a Detach reply.
Other channels' pending operations and connection-wide Close remain independent.
Before accepting a new message, the connection reserves its entire link ceiling.
Thus four 16 MiB partials can coexist, and each retains enough headroom to finish;
smaller link ceilings permit more simultaneous partials within both budgets.
A new start without reservation room detaches that link with
`amqp:resource-limit-exceeded`; an oversized message gets
`amqp:link:message-size-exceeded`. Previously completed deliveries remain owned
by their original handoff. This policy does not promise unlimited message sizes
or that every credited new start can reserve assembly storage.

Copying a continuation into reserved assembly releases its frame slot, so a
message may span more than 2,048 frames. On completion the byte reservation
shrinks to the retained encoded length, while the final frame slot and delivery
count stay charged until actual `Receiver::recv` dequeue or consumer drop.
Replenishment advertises only released slots, batched at 1,024 slots or when the
current grant is exhausted. The owned handoff never awaits a full delivery queue;
Flow, End and stop dispatch remain available while consumers stall. Accepted
deliveries can still be drained after their session retires. Dequeue is transport
buffer consumption, not broker completion or settlement. Original queue/storage
ownership fences frame release across session and link reuse; retired queues
still charge the shared byte/count budget. Returned Delivery clones do not carry
a refund capability.

These are native encoded-retention and count bounds, not a process RSS quota:
decoded values, allocator overhead, the separately bounded reader frame queue,
outgoing queues, link/session metadata and application-owned dequeued messages
are additional storage.
They make no hardware, throughput or latency claim. No persisted formats change; an
older native implementation does not enforce these receive-storage bounds.

### Native sending-link credit

Sending credit is a full-uint integer budget, separate from the wrapping u32
delivery count. One credit crossing MAX to zero permits one delivery, not a
second delivery after wrap. Peer delivery counts must fit the bounded causal
history actually published by successful first-Transfer or drain-Flow writes.
This permits uniquely established progress beyond the RFC-1982 half range
without guessing an epoch from arbitrary serial comparisons. An unresolvable
observation detaches only that link with `amqp:invalid-field`, retaining its
closing handle until the answer under the shared retirement bound below.

An omitted receiver count refers to the initial Sender Attach position, never
the current sender count. After confirmed peer progress leaves that initial
position, omission is refused rather than reinterpreted as another wrap. Repeated
snapshots and count-only Flow cannot replenish spent credit. A smaller grant can
leave nonpositive credit; it never moves actual sender progress backward.

Reservations retain their original admission across a later credit reduction.
Release or drop removes that token once against the current grant, without
advancing a count or fabricating a refund. Each actual delivery consumes one
link slot; continuation frames consume only session-frame capacity. Settlement
and the existing local send-capacity semaphore remain independent of link credit.

Returning positive unused credit requires the application's explicit source-empty
acknowledgement, no held reservation or partial transmission, and no usable queued
delivery. Zero-credit drain also waits for the original final Transfer write.
A full-uint unused drain publishes at most three standard Flow steps, each
advancing at most 2,147,483,647 counts and committed only after its write succeeds.
Intermediate states report remaining credit; the final zero-credit state completes
drain. Control-only progress allocates no Transfer, session delivery ID, delivery
tag, outcome or retention permit.
The feature test client uses the same sending-credit helper; its public API does
not expose an application source-empty drain acknowledgement.

### Native receiving-link credit

Each receiving link initially grants 2,048 deliveries. Its delivery count starts
at the peer sender's Attach count and advances modulo 2^32 once per delivery,
including an aborted delivery, never once per continuation frame. Continuations
may finish at zero link credit. A new start beyond the grant detaches that link
with `amqp:link:transfer-limit-exceeded` (session-window violations still take
precedence).

Actual native dequeue, consumer drop or abort releases the original delivery's
slot, not settlement. Per-incarnation counters and a coalesced connection wakeup
replenish credit at 1,024 released slots or an exhausted grant. Completed queues
and prepaid partials retain the shared byte/count budget above; credit does not
promise that every new start can reserve storage. Cancelled receives and returned
Delivery clones cannot refill credit. Retired queues never refund a replacement
link, and a dropped consumer receives no further link grants. The feature test
client uses the same bounded receive path and peer-count initialization.

Sender Flow observations do not advance the native receiver's delivery count or
return credit. A sender reporting `drain=true` still detaches that receiving link
with `amqp:not-implemented`, even if it also requests an echo.

Locally initiated Detach, including automatic receive refusals, retires the
endpoint but keeps its handle reserved until the peer answers. Crossed Attach,
Flow and Transfer traffic cannot recreate that endpoint; crossed transfers still
consume session-frame capacity. The answer is consumed without a second Detach,
and only then can the handle be reused. Existing application-close replies keep
their original owner and complete on their normal terminal path. At most 64
unanswered local Detach records may coexist per connection; exhausting this
shared retirement budget stops the connection rather than growing a peer-driven
ledger. End, EOF and local stop release those records with their original session.
On normal and error actor returns, the feature client requests cancellation of
its read-only frame task, joins that original reader, then releases the split
transport before publishing its closed signal. The retirement-limit path does
not require peer EOF, End or a cooperative Close to release the connection.

The opt-in declared-current TCP sustained-send gate sends 2,305 individual
deliveries with one SDK sender and retries disabled, checks the selected runtime
assets and original child custody, then verifies ordered native stored bodies and
an empty queue after joining the original listener/timer. Its fixture-only TLS
trust bypass is not production certificate validation.

### Native Flow echo

On an established session, `Flow` with `echo=true` requests the endpoint's
current state. The reply uses the same channel, reports the local session
windows and next transfer IDs, and clears `echo`. A session-only reply omits
all link fields. A link reply includes its handle, delivery count and credit:
the sender applies the peer's credit and drain update first; the receiver reports
its own remaining grant. A Flow with `echo=false` requests no extra reply.

On a sending link, a zero-credit reply means no more Transfers can follow on
that link until new credit arrives. An earlier reservation must first be
released or used, and a fragmented delivery must finish its final Transfer.
This does not require a disposition: unsettled deliveries keep their original
identities and can settle later in either receiver settlement mode. The echo
itself never fetches or settles a message. Sequential requests each get a
reply; overlapping requests on the same link can share one pending reply, and
a zero-credit drain completion can answer the echo in the same frame.

### Other differences

| Behavior | Current contract |
| --- | --- |
| Session ID on ordinary queue | Refused (Azure ignores it); only session queues promise FIFO. |
| Session settlement | AMQP PeekLock deliveries use their original session grant's deadline, including deferred deliveries. Renewing that session keeps its outstanding deliveries settleable without per-message renewal. Releasing, expiring or replacing the grant immediately fences settlement; the timer recovers outstanding messages at their indexed checks. Historical independent delivery locks retain their recorded deadlines. |
| Next session | At most 32 candidates; all held returns unavailable/retry, not a full walk. |
| Lock tokens | Message and session holds share the selected queue's token counter. MAX-1 is the last fresh token; MAX refuses new holds with nonretryable `LockTokenExhausted` (`amqp:resource-limit-exceeded`, management 403). Empty/no-selection and receive-delete operations need no token; named empty session acquisition does. Existing holds and expiry remain usable. |
| TTL | Queues and subscriptions carry `dead_lettering_on_message_expiration`, defaulting on (Azure defaults off). On, expiry dead-letters as `TTLExpiredException`; off, it deletes the message and its indexes with no DLQ copy. Either applies on sweep, receive, abandon, lock expiry, deferred retrieval and activated schedules; delivery-count and application dead-lettering are unaffected. The setting is domain-only: administration and AMQP still create entities with the default. Expiry outcomes count deletions separately from DLQ copies, and the timer treats both as work for its paging and idle checks. Live locks remain settleable until expiry. |
| Duplicate gaps/history | Suppression consumes acknowledgement sequence slots, stores no message. History starts at command time; hits do not extend it, nor settlement/cancellation/expiry/DLQ erase it. Missing raw-AMQP IDs bypass it. |
| Scheduled topics | Children/rules snapshot at activation: later subscriptions may receive older publications. All-scheduled sends do not prove topology early. |
| SQL filter errors | Azure dead-letters a message whose subscription filter throws by default; Switchyard's specific behavior is its own choice, not verified against Azure. When no rule of a subscription matches and a SQL rule fails to evaluate (type mismatch, unsupported or ambiguous property, overflow, budget), the subscription gets one dead-lettered copy with reason `FilterException` and description `rule <name>: <fixed error text>` for the first failing rule in name order. Any matching rule still delivers despite a failing sibling. Ordinary, batch and scheduled fanout behave alike. |
| Filter-error discard | Subscriptions carry `dead_lettering_on_filter_evaluation_exceptions` (Azure `DeadLetteringOnFilterEvaluationExceptions`), defaulting on as in Azure. Off, the copy a filter error would dead-letter is discarded: nothing is written for that subscription and its DLQ is not reported as populated. It is set at creation and changed by subscription profile updates, independently of `dead_lettering_on_message_expiration`; a change governs later fanout and activations only. Domain-only: administration and AMQP still create subscriptions with the default. |
| Filter identifiers | New AMQP sends expose message/correlation IDs to SQL and correlation filters as unchanged strings, invariant decimal ulong, lowercase hyphenated UUID or uppercase hexadecimal binary. Retained V1/V2 projections keep legacy UUID debug text and lowercase binary text; duplicate-detection identities remain legacy regardless of projection version. These forms follow Azure SDK source, not live Azure filter-service verification; see the record-format contract below. |
| SQL rule quota | At most 2,000 SQL-filter or action-bearing rules across all subscriptions of a topic; a rule with both counts once. The next refuses with `SqlRuleLimitExceeded`. Actionless true/false/correlation rules keep only the per-subscription limit. |
| Topic sequences | Each offered publication and selected due placeholder consumes one topic-owned slot, even with no matching subscriptions; fanout copies consume none. MAX-1 is the last fresh slot and MAX refuses with nonretryable `SequenceNumberExhausted`. Crossing batches or bounded activation sets retain every original record, counter and Clock without partial fanout. Idle activation and cancellation need no slot. |
| Browse/deferred | Positive signed peek count, reply cap 250, scan to cap/end; deferred retrieval atomically accepts at most 32 sequences in caller order. |
| Outbound message size | A receiving peer's nonzero link `max-message-size` bounds each rendered transfer; absent, zero or the maximum value is unlimited. An oversized delivery is never sent: the link detaches with `amqp:link:message-size-exceeded` and the message lock is left to expire, not dead-lettered at once. Each refused lock counts a delivery, so a message whose lock expires at the queue's max delivery count dead-letters with `MaxDeliveryCountExceeded`, including staged receive-and-delete and receive-by-sequence locks. Receive-and-delete on a bounded link locks, measures, then deletes, so a refusal loses nothing; it costs an extra command per message. Peek returns the longest prefix that fits the reply link; receive-by-sequence is all or nothing. Either answers 403 `amqp:link:message-size-exceeded` when nothing fits, leaving any locks to expire. A reply link attached after its request was processed gets that error instead of an oversized reply. Receive-and-delete by sequence waits up to the reply-routing timeout for its reply link and otherwise answers 400 without deleting anything; peek-lock and peek need no attached reply link. |
| Entity capacity | Every queue profile carries `capacity`: `non_finite` or `finite { max_size_bytes }`, a whole MiB from 1 MiB to 5,120 MiB (Azure Standard accepts only 1–5 GB). Only ordinary queues without sessions or duplicate detection may be finite; DLQ shadows and subscriptions remain non-finite. Queue mode is fixed at creation; a finite size may change. Historical finite queue profiles record metadata only. The [standalone V11 queue writer](retained-byte-accounting.md) is explicit test support, with its own encoded charge, reservation and refusal rules. Ordinary queue administration refuses capacity requests; Get/List return the recorded queue-profile mode without a top-level `max_size_bytes`. The [explicit finite topic owner](topic-accounting-format.md) has a distinct ledger and profile. |
| Service limits | 2,000 subscriptions/topic; separate topic/subscription name bounds; Standard default 256 KiB wire-message limit. Commercial namespace/operation quotas absent. |
| AMQP value shapes | Received frames and messages refuse as malformed when a map has an odd element count, an array uses a compound or described element constructor, a compound's size does not exactly match its counted contents, or nesting exceeds 64 levels; an empty array's element constructor is accepted only as the last encoded bytes of a performative or message section. Stored messages keep decoding without the exact-size, constructor-position and non-map compound-array rules. |

### Atomicity And Lifecycle

Session-required subscriptions are selected at domain creation with
`SubscriptionConfig::requires_session`. Each owns its own session grants and
ready order; named and next-available AMQP filters use the same retained grant
as session queues. A matched copy with no SessionId goes straight to that
subscription's DLQ with `Session ID is null` and no routing session or lifetime.
Ordinary siblings still receive. Ordinary AMQP copies keep the sender's
group-id in the original envelope without treating it as a routing or ordering
guarantee. Rule/filter error handling retains its own precedence. Malformed
input still refuses the entire batch; scheduled publications select the current
subscription/rule snapshot at activation. The topic itself is send-only.

AMQP data senders capture an opaque entity binding after address validation and
Send authorization, before attach acceptance. Ordinary, batch and annotated
scheduled transfers reuse that binding. A same-kind owner generation change
refuses well-formed transfers with `amqp:not-found`, without clock access,
state/sequence changes or deliverability wakeups; a fresh healthy link can send.
Authorization expiry and malformed-message refusals retain their priority, and
successful sends are confirmed only after commit. DLQ/subscription sender
addresses remain invalid before any owner lookup.

Management request links capture entity authority once after Send-or-Listen
attach authorization and before acceptance. The original capture, including a
refusal, is retained for Peek, schedule/cancel and add/remove/enumerate rules;
request parsing, unsupported-operation and per-operation authorization refusals
keep their priority. Listen-only links remain accepted, and scheduling does not
require an associated data link. A newer request link cannot upgrade an older
delivery or session capability.

Ordinary receiving links capture their own opaque binding after Listen
authorization and session-filter parsing, before acceptance. Both receive modes,
empty-queue rechecks, staged receive-delete completion, and delayed Complete,
Abandon, Defer and DeadLetter (including property patches) reuse that capture.
DLQ bindings retain their distinct target and owner. Ordinary delivery
capabilities carry the same binding through management settlement and lock
renewal, even when an already-selected capability outlives link teardown;
cleanup cannot remove a replacement registration that reuses its key.
Stale authority refuses with `amqp:not-found` before clocks or mutation, including
configuration-free Complete. Parsing and authorization refusals keep their
priority. Session receiving links likewise capture before `AcceptSession` and
retain that authority with their exact granted hold and registry identity.
Named/next-available filter echo, FIFO and session isolation are unchanged.
Receive, message settlement and all session releases (including failed Attach,
late admission, authorization expiry and shutdown) use the original capture;
cleanup never resolves the entity again. Reused link names or equal hold/token
tuples cannot replace a selected registration's authority or let old cleanup
remove a newer registration.

Management deferred receives retain receive-time authority before publishing
their lock capabilities, including the SDK path without an associated data link.
Both stages of a measured receive-delete use that same binding. Management
message renewal and every disposition/property patch use the selected original
ordinary or deferred delivery authority, not the request-link binding. Alias
refresh and removal require the same entity, sequence, binding and grant; conditional
registry updates also retain their registration identity and monotonic deadline.
Session deliveries additionally retain their original session ID and token,
including the two stages of a measured receive-delete. The state machine checks
that grant at the command's stamped time and matches the original delivery's
grant token before writing. Renewing the session keeps its token and extends the
existing deliveries without scanning them. The lock timer moves due checks for
that live grant to its current deadline in bounded pages. A shortened or
released grant fences settlement immediately, even when an existing timer
check is later. A failed grant check leaves the message, indexes and applied
Clock unchanged. Ordinary queue and DLQ delivery locks remain independent.
An ordinary lock-only command cannot settle a session-owned delivery.
Session state get/set, session-lock renewal and optional session Peek/deferred
receive use the selected registration's original binding and exact full hold.
Replacing a link or registry row cannot change an already-selected operation.

This fence covers these retained AMQP adapters, not every broker API. Legacy
name-based commands, native/raw broker consumers and reads without retained
authority, background timer expiry/activation, administration and transactions
are outside this adapter guarantee.

Second-mode delivery confirmations retain their original link incarnation. If
native Detach or End retires that owner before confirmation, the native API returns
`RemoteDetached` without writing a disposition, even after channel/handle reuse.
The receiving owner treats this as clean link retirement rather than faulting the
shared session. Live wrong-role commands and transport write failures remain
errors. Broker settlement still commits before confirmation; retirement does not
undo or fabricate its outcome. Stored formats and live-link wire encodings are
unchanged, with no storage migration required.

Commands commit one batch; domain refusals preserve messages, counters, history
and Clock. Indexed apply, journal and replay have separate checkpoint/retire/reopen
rules, not panic recovery or quorum guarantees. Snapshot format is structural;
opt-in offline capture validates and encodes one exact domain/F0/F1 image without
source writes. Post-read caps precede semantic decoding, but do not bound backend
snapshot allocation. Callers must exclude every writer and raw/keyspace handle; the
API does not enforce exclusion or enable online capture. Fjall provenance stays
typed beside the result, never in the unchanged SWSS frame. Neither capture nor
decoding proves authenticity, historical authority or installability.
Capture and frames use layout 3, which also requires every retained envelope and
filter/rule AMQP value to satisfy the fixed content profile. Ordinary writes do
not enforce it until #16's typed-content admission, so capture, and install's
complete old-target validation, refuse a format 3 store holding later
out-of-profile content. Layout 2 frames and
native format 2 sources refuse decoding, capture and installation, including with
cross-backend opt-in; conversion is an explicit store upgrade and recapture, never
relabeling. Anchors keep their recorded source layout, so layout 2 anchors stay readable.
Offline typed-capture installation bounds and validates one complete old target
image, then atomically deletes old records and puts the exact captured records
without replay or metadata changes. Default provenance classes must match;
cross-backend acceptance is explicit and keeps source/target evidence separate.
Corrupt or populated unindexed targets refuse, and native Fjall inspection has no
logical fallback. Caller exclusion includes all writers, raw/topology handles
and previous domain/journal/replay owners. Apply errors or escaping original
panics retire the non-Clone owner until reopen; receipts do not certify recovery,
authentication or anti-rollback authority. Limits are post-snapshot logical
acceptance bounds, not physical allocation/disk guarantees.

Separate offline `SnapshotAnchorOwner` attachment accepts only the exact installed
capture, including every opaque tail record, and requires a nonzero applied index.
It atomically puts an anchor, journal-container V2 and indexed-owner V2 without
deleting entries or changing domain rows, Clock, frontier or checkpoint bytes.
The anchor retains the original applied proposal envelope, source manifest and
pre-attachment frame identity. A later recapture has its own different frame hash.
Legacy unanchored stores remain V1 on open and write. Entry/frontier/checkpoint V1
bytes and indexed proposal hashes do not change. Old journal and indexed-owner
readers respectively refuse the V2 fences; this is not a global barrier for old
unindexed APIs or Fjall. Rollback requires a coherent compatible image, not marker
stripping. Attachment neither prunes nor reconciles suffixes.
Separate offline `SnapshotCompactionOwner` compaction requires a valid anchor with
B<A and atomically deletes entries B+1..=A while rewriting only the anchor's B to
A; every other record stays byte-exact. Unanchored, already compacted, divergent
or invalid images refuse without writes. Anchor V1 and container/owner V2 are
unchanged, so compacted images open under the same readers. Read-only
`select_recovery` classifies a validated image as legacy, anchored or compacted.
Attachment, compaction and selection validate images as capture does, including
format 3 provenance and the content profile. Until #16's admission work enforces
the profile on writes, out-of-profile content retained after upgrade blocks
capture, installation, attachment, compaction and recovery selection, without
writes, until it is consumed.
Token-exhausted receive, deferred receive and session acceptance discard every
staged effect, including earlier TTL routing in the same command. Indexed refusals
may initialize their private owner and advance only the `0xF1` checkpoint; domain
rows and Clock stay unchanged. These checks do not repair previously reused tokens
or certify naturally reached exhaustion.
See [atomicity and lifecycle](lifecycle.md#atomicity-and-lifecycle) for settlement,
deferral, scheduling, DLQ and replay contracts.

### Standalone Queue Transactions

The domain `QueueTransaction` API runs immediate raw or original AMQP sends
and completion of existing message locks on one retained ordinary,
non-session, non-finite primary queue. A completion must carry the original
delivery's binding as well as its sequence and token. Queue-local token numbers can coincide across
owners and do not authorize moving a completion between them. Operations
cannot choose other targets or provide separate timestamps. Bindings are
retained within the caller's store; they are not cross-store identity proofs.

One transaction accepts 1–32 operations and at most 262,144 aggregate bytes
of raw sends' UTF-8 IDs and bodies plus every original encoded AMQP byte, both
inclusive. AMQP sends retain the original bytes and ordinary Azure-text ID
projection; scheduled, session-bearing and forwarding content is refused.
The ordinary per-message size, ID, TTL, duplicate history and lock validity rules still
apply. A caller with exclusive write ownership of the ordinary unindexed
store supplies one timestamp. The existing bound command planners run in
order against private staged changes, so they see earlier counters, history
and removed locks. A refusal discards every staged change, including Clock.
The full successful batch uses one atomic Memory/Fjall write. A commit error
can mean the whole batch persisted and must be reconciled before retry.

Topic, subscription, DLQ, session, finite-capacity and cross-primary batches
are unsupported. This path has no outbox, durable transaction command or
indexed/consensus admission.

`AmqpListener::with_local_queue_transactions()` opts an authenticated loopback
TCP listener into the coordinator when its broker owns a standalone store.
Each connection holds up to eight active transactions for up to 60 seconds
and remembers up to 32 terminal discharge results. The declaring coordinator
link owns discharge; work can be staged across links and AMQP sessions on
that connection. Use unsettled, format-zero sends and unsettled transactional
`Accepted` dispositions in receiver-settle-mode `second` on ordinary
peek-locked deliveries. Await staging before discharging. A
commit acknowledges the single serialized broker write; abort, expiry and
control-link or connection closure discard undischarged work. Locks whose
transaction did not commit remain subject to ordinary lock expiry.
The server executable leaves this opt-in off. The [pinned .NET TCP gates](sdk-gates.md#standalone-transactions)
exercise same-queue singular sends and peek-lock completion, scope rollback,
and refusal of cross-queue sends and batch envelopes.

### Topic Integrity

Selected routing/page and rule readers validate listed graphs and canonical rows
before returning prefixes or copies; corruption refuses atomically. This is not
global catalogue health, live-incarnation or retained-runtime proof.
See [topic integrity](lifecycle.md#topic-integrity) for exact bounds and exclusions.

Durable proposals preserve legacy-representable commands' private V1 bytes and
checkpoint identities. Topic/subscription profile updates use unchanged private V2
DTOs. Only nonlegacy topic creation uses private V3, including invalid new settings
that must survive for deterministic refusal. Legacy content sends use private V4, carrying
each message's original AMQP bytes once, or raw bytes with explicit normalized fields;
decoding never parses or polices that content. Abandon, defer and dead-letter with a
sparse property patch also use V4; their legacy replacement-envelope forms keep exact
V1 bytes. Queue/subscription creation that disables expiry dead-lettering, and
queue/subscription updates naming that setting, use private V5. SQL rule creation uses
private V6, retaining the expression text uncompiled so an invalid predicate survives for
deterministic refusal; true/false/correlation rule creation keeps V1. Finite queue
creation and queue updates naming `capacity` use private V7; non-finite creation and
updates that omit capacity keep their V1/V5 bytes. Subscription creation that discards
filter-error copies, and subscription updates naming that setting, use private V8;
subscription intent without it keeps its V1/V2/V5 bytes. All other forms keep their V1/V2
bytes. Azure-text-ID content sends use private V9, composing an exact canonical
V4 send envelope with one 0/1 mode byte per child; at least one child must select new
AMQP projection semantics. Nested envelopes must be V4, never recursively V9. Decoding
does not parse AMQP. Domain action-rule creation uses V10, composing an exact
V1/V6 actionless creation envelope with exact UTF-8 action source. Only those
nested versions are accepted, so nesting cannot recurse. Bound action intent
requires the exact subscription target/owner and a nonzero retained generation.
Invalid action source survives capture for deterministic admission refusal.
Session-delivery settlement and renewal use V13: an exact bound V1 or V4
delivery operation plus the original session ID and token. Existing bytes and recorded state stay unchanged;
older readers refuse V13. Rollback requires compatible readers or a coherent
pre-feature journal/checkpoint image. The opt-in retained consensus application
uses the same decoder for admission and for replay of committed originals.
Session subscription creation and session-bearing topic publication use V14,
wrapping exact V1/V5/V8 creation or V4/V9 batch intent. Historical send
proposals still refuse SessionId on topics. Session subscription backing
profiles and session-bearing topic placeholders are fenced by queue profile V5
and topic profile V3 respectively. The topic fence is retained through profile
updates and after the placeholder is consumed. Older readers refuse those
profiles and V14; rollback requires compatible readers or a coherent pre-feature
state/journal/checkpoint image. Capacity-owned queue V4 and standalone proposal
versions have separate fences. A single immediate queue transfer with a group ID
uses V21: one canonical V4 single AMQP send wrapped as bytes, with Azure text-ID
projection and queue-specific group handling at apply. Historical V4/V9 sends
retain their original session checks on replay. Older readers refuse V21; all
readers must support it before use. Other AMQP ingress sends use V9:
a transfer as `SendContent`, and a
Service Bus batch or scheduled-message request as `SendContentBatch` with each child's
original bytes. Nothing new emits V1 sends; historical V1 sends still decode and replay
unchanged. Link and management dispositions that change properties emit the V4 patch
forms; dispositions without property changes keep their legacy V1 forms with no
replacement envelope.

New bound session PeekLock receives use V15, wrapping exact V1 ready or
deferred PeekLock intent. V1 receives and V13 operations on their legacy
independent locks replay as before. V15 stores the original session token in a
new message state; older readers cannot recover that state or replay V15.
Session renewal itself retains its existing original and session row format.

Store format 3 adds no record encoding: journal-entry/frontier/indexed-checkpoint
formats remain unchanged, and snapshot anchors use the separate owner/container
fences described above. Canonical
topic values alone use V2 when duplicate detection is enabled or its window differs
from 600,000ms; disabled/default-window topics retain exact legacy V1 bytes. The
topic codec rejects unknown, truncated, trailing, noncanonical and redundant V2
values. Old readers reject these V2 topic records, but can still open the store and
operate unrelated endpoints: this is not a whole-store downgrade barrier. Rollback
requires readers compatible with every retained topic/proposal, or a coherent
pre-feature state/journal/checkpoint backup. Never strip markers, rewrite profiles
or delete history as a downgrade procedure.
Queue profiles, including subscription backings, likewise use a queue-specific V2 only
when expiry dead-lettering is disabled; enabled profiles and every DLQ shadow keep exact
legacy V1 bytes, and the same refusals and rollback requirements apply. Finite queue
profiles alone use queue V3, whatever their expiry policy; V1 and V2 always mean
non-finite. Readers before V3 refuse those records, and the same rollback rules apply.

Capacity-owned queue profiles, usage and V11 intent use separate
[formats](retained-byte-accounting.md#capacity-framing-and-formats) and
[ordinary writer/recovery refusal fences](retained-byte-accounting.md#ordinary-writer-and-recovery-fences).
The opt-in test facades and their unanchored replay proofs do not enable
production admission, generic recovery, or changes to the shipped node.

Topic membership records hold the filter-error setting: a subscription that discards
filter-error copies stores a membership V2 (child path and setting), while every
dead-lettering subscription keeps the exact legacy V1 envelope of its child path.
Readers before V2 refuse those memberships as topology corruption; noncanonical,
redundant and foreign-child records are refused, and the same rollback rules apply.
Rule records follow the same pattern: SQL
rules alone use a V2 rule value (display name, exact expression text, creation time)
that old readers refuse as an unsupported version, while true/false/correlation rules
keep exact V1 bytes. Every reader recompiles stored SQL text under the current limits;
text that no longer compiles is corruption, refused by rule reads, fanout and snapshot
validation. The SQL grammar, value semantics and limits are therefore frozen for V2 rule
records: a change that could accept, refuse or evaluate stored text differently needs a
new rule-record version. Fanout compiles each distinct expression once per command, in
memory only. Action-bearing rules use rule V3 and recompile both programs before
selection; see [SQL actions](sql-actions.md) for copy/error/quota policy. Legacy
rule serialization refuses action-bearing definitions instead of dropping actions.
Actionless filter-error copies use the existing application dead-letter reason
encoding, so their message records are unchanged.
See [profile lifecycle](lifecycle.md#profile-updates).

Message records use a dedicated frozen codec. Legacy sends write V1, byte for byte
the former generic encoding; legacy content sends write V2: raw bytes, or original AMQP bytes
with a filter projection and a sparse property overlay (unique names in first-insertion
order; each value one encoded AMQP value, where null is a value) and no duplicated body.
`AmqpTextIds` content writes V3, using the frozen V2 content layout with explicitly
different system-ID projection semantics. Old message-record readers refuse V3 at the
version byte instead of silently treating it as V2. Raw content still writes V2.
Rewrites, topic copies, scheduled activation and dead-letter moves keep the version a
record was read with; only a property patch converts V1 to V2. Action copies use
message V4: the frozen V2 content layout, followed by a Boolean ID projection mode
and unique removal names disjoint from SET names. Removal is not AMQP null.
Subsequent rewrites retain V4 and its ID mode. Durable proposals
refuse envelopes carrying overlays or removals. Runtime V1 reads keep tolerating trailing bytes;
V2..V4 framing is exact, and snapshot validation requires canonical rows of all versions.
Store-upgrade preflight, snapshot capture/restore/compaction and committed replay use
the same versioned record/proposal readers. No open, preflight or upgrade rewrites old
record bytes. This is a per-record/per-proposal refusal fence, not a whole-store
downgrade barrier: an older binary may open the outer format-3 store before encountering
an unsupported row. Rollback needs compatible readers or a coherent pre-feature
state/journal/checkpoint backup; stripping version markers is not a downgrade.

For new `AmqpTextIds` sends, SQL `sys.MessageId`/`sys.CorrelationId` and correlation
filters see strings unchanged, ulong as invariant unsigned decimal, UUID as lowercase
hyphenated `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` in AMQP network byte order, and binary
as **uppercase hexadecimal without separators** (two digits per byte; empty binary is
the empty string). These forms follow Azure SDK source:
[MessageId.ToString](https://github.com/Azure/azure-amqp/blob/b690d6d6e15c3ee8844b570d65e7e1af657a0f55/src/Framing/MessageId.cs),
[binary GetString](https://github.com/Azure/azure-amqp/blob/b690d6d6e15c3ee8844b570d65e7e1af657a0f55/src/AmqpExtensions.cs),
[UUID decoding](https://github.com/Azure/azure-amqp/blob/b690d6d6e15c3ee8844b570d65e7e1af657a0f55/src/Encoding/AmqpBitConverter.cs),
[Guid.ToString](https://learn.microsoft.com/en-us/dotnet/api/system.guid.tostring),
and the Service Bus SDK's
[annotated-message converter](https://github.com/Azure/azure-sdk-for-net/blob/6a909a735c23fa8e0f73e6bf3e1adf8cd7478611/sdk/core/Azure.Core.Amqp/src/Shared/AmqpAnnotatedMessageConverter.cs).
This is source-based compatibility, not a claim of live Azure filter-service testing.
The retained canonical AMQP bytes and typed outbound IDs never change.

V1/V2 records and replayed V4 content keep their historical projection: UUID debug
text `Uuid([..])`, lowercase hexadecimal binary, decimal ulong and unchanged strings.
No stored string is reinterpreted as a UUID, including a literal string exactly equal
to that debug text or to a hyphenated UUID. Property patches re-derive system IDs
from the original typed bytes, using legacy semantics for V1/V2 and Azure-text
semantics for V3; historical V4 replay therefore keeps its original behavior. A
legacy whole-envelope replacement on
a V3 copy derives that copy's new projection from the replacement's typed bytes.
Duplicate detection deliberately keeps its existing identity: UUID debug text and
lowercase hexadecimal binary, regardless of filter-projection version. Existing
cross-type aliases therefore remain (a UUID and its literal debug-text string collide;
binary and its lowercase-hex string collide), while an equivalent-looking hyphenated
UUID string is distinct. This does not implement Azure's typed duplicate identity.

A content send parses AMQP content when it applies, under the fixed content-safety
profile (16 MiB, depth 128, 4,194,304 nodes, 268,435,456 work units), and derives the
duplicate identity, session, TTL, scheduled enqueue time and version-selected filter
projection. Ingress still applies the received-message
decode to each message or batch child before sending. Invalid content refuses
deterministically, and one invalid child refuses its whole batch: transfers reject with
`amqp:invalid-field`. Scheduling requests check each message, including its message-id
and session cross-checks, with the same derivation and the batch's shared projection
budget, so one that fails it returns 400 before submission. The entity's message-size limit, the parser profile and the one-MiB
proposal envelope are separate budgets.

The derived projection must satisfy the same bounded-content contract that snapshot
capture, compaction and store upgrade enforce, so a content send refuses at derive time
in several cases. Two bound size: a single filterable property value whose canonical
encoding exceeds the correlation-value ceiling, and a projection larger than its budget.
That budget is per command, not per message: the combined original length of all of a
command's children plus one correlation-value ceiling. A batch therefore shares one
allowance rather than multiplying it by its child count, which bounds how much a single
`SendContentBatch` can expand (for example many small children that are each a
wide-re-encoding zero-width array) into one write batch, copied once per subscription. A
single `SendContent` uses the same formula over its one child.

Some array shapes are refused because they are not sendable. Arrays whose elements are
compound or described values are refused, which legacy AMQP ingress also refuses. Two
further shapes are content-send refusals, which historical V1 sends stored as their old bytes:
an array of empty lists (`list0` elements), which the canonical encoder has no spec
rendering for, and an array of strings or symbols containing non-ASCII text, whose stored
length would disagree with the text and not be decodable AMQP. Because ingress now sends
content intent, every AMQP send path refuses these shapes for new writes; projections that
historical V1 sends already stored are unchanged. Property-modifying dispositions send
patches whose values are checked under the same profile. Each derived value is
additionally re-decoded under the profile as a safety net and refused if it does not
round-trip.

A V4 disposition patch maps property names to one encoded AMQP value each, checked
under the content-safety profile when it applies. It rewrites only the locked copy
it names: original bytes never change, names coalesce into their first position, an
explicit null is a value rather than a deletion, and the filter projection is
re-derived from the effective properties with the send derivation and its budget
formula over the effective length. Patching a V1 record converts it to V2, with its
envelope as the original and its body dropped; a V1 envelope that does not parse, a
copy without AMQP content, or a value that is not bounded AMQP refuses. The original
plus every overlay name and value must fit the entity's message-size limit plus a
fixed 64 KiB headroom, the Service Bus header cap, so a message admitted at the limit
can still be patched and dead-lettered. The allowance never exceeds the 16 MiB
content-safety ceiling, so every patched copy still renders; a patch past either bound
refuses as `MessageTooLarge` with the effective maximum. An empty patch changes no content. A legacy
replacement envelope on a copy that already has an overlay refuses rather than drop
the patch. Refusals leave the copy, its lock and delivery count unchanged.

AMQP builds each patch from the properties a disposition changes: the Modified
outcome's message annotations (abandon, or defer with `undeliverable-here`), the
`com.microsoft:dead-letter` rejection's info map, or management `properties-to-modify`
on `abandoned`, `defered` or `suspended`. Each value is encoded on its own and must
pass the received-message checks, and the reserved `DeadLetterReason` and
`DeadLetterErrorDescription` names are dropped on every path, so a disposition that
changes only those sends the legacy command. Management updates patch locks received
on a link as well as by sequence number. A value the checks refuse is
`amqp:invalid-field`; a patched copy over its size allowance is
`amqp:link:message-size-exceeded`, and a domain content refusal is
`amqp:invalid-field`.

Receive, peek and receive-by-sequence render the stored original, then the overlay in
stored order: a name already present keeps its position and takes the overlay value, a
new name is appended, and an explicit null renders as an AMQP null. Broker-owned fields
follow and always win: header delivery count and TTL, absolute expiry, sequence,
enqueue, scheduling, lock and state annotations, and the dead-letter source. The
dead-letter reason and description are removed wherever the sender or a patch put them
and, on a dead-lettered copy, appended from broker state. A patch never touches an
annotation section, and a sender's `x-opt-lock-token` delivery annotation is replaced by
the broker's on a locked receive and removed otherwise. A copy at the ceiling renders;
one whose original plus overlay names and values exceeds it, which the broker never
writes, or whose stored overlay value does not decode, refuses to render.

### Storage And Runtime Limits

Memory is volatile; neither backend is replicated. Production durable startup
returns static replication-unavailable before storage/listeners; production Memory
refuses too. Fjall restart is not node-loss recovery; development is single-node.

The opt-in [consensus persistence API](consensus-persistence.md) uses separate
non-Clone backends and storage profile 4, not the ordinary domain profile 3 or a
queue value version. It bootstraps only fresh fixed-three stores and preserves
local Raft metadata/log entries, without running elections or proving quorum.
Legacy opening, native image/snapshot inspection and offline upgrade refuse
profile 4; its wrappers do not implement legacy snapshot/install backend traits.
There is no automatic adoption, profile migration or recovered-outcome promise.

Opt-in [consensus peer transport](consensus-transport.md) carries one bounded
raft-rs protobuf message per TCP connection. Fingerprint/voter checks are not
authentication, and local write receipts are not peer durability/quorum acks.
It does not activate server routing, elections or the production runtime.

The separate opt-in [persisted driver](consensus-driver.md) runs the pinned
raft-rs election/replication core over those real TCP connections and exclusive
profile-4 stores. Ready and LightReady persistence precede their messages; an
ambiguous write retires the original rather than retrying or acknowledging it.
Local proposals undergo the existing bounded durable-envelope/version/namespace
checks before core mutation. Admission and persisted-frontier observations are
not client outcomes, application completion, consistent reads or peer trust.
Actual applied progress remains zero; no domain profile-3 projection, server
routing, consumers or production startup is enabled. Existing formats and
snapshot/configuration/V11 refusal fences remain unchanged.

The explicit [replicated broker adapter](consensus-primary.md#explicit-broker-adapter)
uses the separate committed-application and primary APIs for broker operations
and quorum-barrier reads. In that adapter, AMQP and native RPC distinguish
pre-admission unavailability from a possibly committed mutation; the latter is
an internal error with an explicit unknown-outcome description. The ordinary
server still uses its standalone proposer and refuses production activation.

Fjall stores use format 3. Ordinary opening never upgrades format 2; development
startup refuses it before listening and names the offline
`switchyardctl store upgrade --data-dir <path>` command. The upgrade preflights
retained AMQP content with fixed per-content parser bounds (16 MiB, depth 128,
4,194,304 nodes, 268,435,456 work units), which are not queue limits or quotas,
and validates journal/indexed owners only where present. It then changes only the
marker, so older builds refuse the upgraded store; rollback requires a pre-upgrade
copy, never marker stripping. See [store upgrade](lifecycle.md#store-format-upgrade).

Custody is owner-scoped, not whole-task-tree shielding. Borrowed cancellation/retry
requires a surviving owner; retirement requests prove neither joins nor peer answers.
Raw priorities and cleanup notices differ by owner. Begun broker/cleanup drains
remain unbounded; owner-drop and aborted-ancestor survival are excluded. TCP custody
is included; WSS #225 remains separate. SIGTERM/SIGINT shut the process down in
order (listener admission, protocol cleanup, timer, broker) within
`--shutdown-timeout-secs` (default 30); an overrun exits with status 3 and
acknowledges nothing uncommitted.
The optional listener socket limit (`--max-connections`, unbounded by default)
counts TLS/upgrade/AMQP handshakes and open connections until their original task
joins; at the limit the listener stops accepting and new peers wait in the OS
backlog. Each accepted socket has one admission budget
(`--admission-timeout-secs`, default 60) from accept through TLS, WebSocket
upgrade, SASL and AMQP Open, not reset per stage. A peer still handshaking at the
deadline has its socket closed without an AMQP Close, and the listener records a
`TimedOut` connection failure; its slot frees when the original task is reaped.
The budget ends at Open; the CBS authorization deadline is separate. See
[storage limits](lifecycle.md#storage-and-runtime-limits) and the
[eleven owner contracts](lifecycle.md#owner-custody).

Native outgoing sends enforce the peer's session receive window per Transfer
frame, independently of link credit and delivery IDs. Fragmented sends retain
their original payload, completion and capacity permit across zero-window waits;
session-only Flow or Flow on another link can resume them. Repeated Flow cannot
restore consumed capacity, invalid acknowledgements refuse, and frame progress
wraps modulo 2^32. Detach, End, EOF and local stop release queued/partial work;
native shutdown still joins the original connection tasks. Flow/drain reports
actual outgoing frame progress rather than delivery counts. The feature-gated
test client replenishes received session frames; it is not production incoming
buffer accounting.

Sustained bidirectional traffic remains uncertified.
Timer commands drive expiry/activation, not wall-clock mutation. Small clock
regressions hold time; large ones refuse/retry without readiness signal. One
namespace/server; no quotas, fair multi-tenancy or production durability.

## Not Implemented

| Scope | Missing |
| --- | --- |
| Semantics | SQL actions/parameters/functions beyond the kernel, administrable TTL expiry policy, DLQ forwarding/resubmit, same-group transactions. |
| Administration | Atom entity operations beyond the [documented definition and explicit Delete profiles](atom-entity-administration.md); ambiguous entity collections and runtime statistics remain closed. Native lifecycle mutations require the explicitly selected ordinary local owner. Other native services are unavailable. |
| Security | Network OIDC, mTLS, policy/full RBAC, namespace KMS/encryption, tamper-evident audit. |
| Production | Raft/placement, quotas/fairness, encrypted backup/restore, readiness/observability, release/performance evidence. |

Partitioning/cross-placement transactions are later scope; geo-replication/Premium
are not initial commitments. See the [production target and release requirements](../ARCHITECTURE.md#production-target-not-implemented).
