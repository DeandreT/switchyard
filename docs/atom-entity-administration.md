# Atom entity administration

The [opt-in Atom HTTPS listener](../crates/server/README.md#atom-https) serves
ordinary queue, topic, and subscription definitions. Local embeddings can
explicitly install Delete handlers. See the [source-derived Atom fixtures](../crates/conformance/atom-fixtures/README.md)
for the collection ambiguity and closed XML shapes: do not infer runtime intent
from otherwise identical collection requests or synthesize unavailable counters.

## Definition requests

Queue and topic definitions share the singleton path `/{name}`; the selected
catalog entry determines the GET response kind. Subscription definitions use
`/{topic}/Subscriptions/{name}`. Requests use `api-version=2024-05` or `2021-05`.
GET requires explicit `enrich=False`; the reply is a definition, with no
runtime counts. Definition PUT takes only the API version in its query and one
bounded, namespace-checked Atom `entry/content` with a `QueueDescription`,
`TopicDescription`, or `SubscriptionDescription`. No `If-Match` selects
Create; exactly `If-Match: *` selects Update. Update never creates a missing
entity. The PUT description kind cannot fall back to writing another entity kind.

Every request requires Manage covering the canonical resource before profile
selection, trusted callbacks, body polling, or backend dispatch. A namespace
grant covers its entities and a parent-topic grant covers its subscriptions.
The HTTP Host, TLS endpoint identity, AMQPS resource scope, and JWT deployment
audience are distinct; the request cannot override the configured scope host.
Unknown/duplicate query keys, unsupported versions or paths, and unsupported
profile extensions do not fall back. Keyword entity and subscription names
such as `rules` and `subscriptions` keep their domain and structural meanings.

Definition writes run through the local serialized broker owner and existing
domain commands. Validation and reply preparation precede mutation; the
adapter writes nothing directly to storage and refuses an unrepresentable
stored result rather than rounding. Replicated owners do not accept these
ordinary Atom writes. SDK replacement PUT omits unlimited TTL; this clears
any finite TTL. For queues and topics, omission of the optional message size
keeps it. Ambiguous entity collections, runtime requests and Delete on the
definitions-only listener remain refused.

### Ordinary queue definitions

Queue definitions support lock duration, delivery count, TTL, expiry
dead-lettering, per-message size in exact KiB, and duplicate-detection history.
Session and duplicate enablement are fixed at creation; Update can restate them.
Omitted duplicate history is kept on Update. XML with DTDs, duplicate fields,
unsupported nondefault fields, or mismatched addresses is rejected before
dispatch. The queue write profile rejects XML declarations (the pinned clients
omit them). Explicit out-of-range values are bad input; a valid request with an
unrepresentable result is unsupported and leaves the profile unchanged.

The clients emit accepted default-only sentinels such as
`MaxSizeInMegabytes=1024`. These do not configure finite capacity, rules,
partitioning, or forwarding. Replies report the actual representable
definition and omit unavailable capacity and runtime fields.

### Ordinary topic definitions

The ordinary non-finite topic definition reports actual TTL, per-message
limit in exact KiB, and duplicate-detection settings. Duplicate detection and
its history are creation-only; Update may restate but not change them. A size
change updates the backing queues and dead-letter shadows in the same atomic
write as the parent profile. Child TTLs, locks, and delivery settings are
independent of the parent's TTL and size.

The clients' default-only `MaxSizeInMegabytes=1024` is accepted for request
compatibility and does not configure capacity. Replies omit capacity, usage,
and runtime fields. Other requested capacity, forwarding, rules, metadata,
and partitioning settings refuse. See the separate
[isolated topic accounting contract](topic-accounting-format.md) for the
explicit finite topic owner.

### Ordinary subscription definition writes

The subscription profile sets lock duration, delivery count, default TTL, and
both dead-letter settings. Session requirement is creation-only; Update can
restate it. Both approved clients include the same built-in `$Default`
match-all rule on Create without explicit rule options. Omitting
`DefaultRuleDescription` or supplying that exact match-all form keeps the
standard default. An ordinary local Create may instead embed one `$Default`
`SqlFilter` using the [supported SQL grammar](sql-predicates.md) and topic SQL
rule quota. Other initial filters, parameter bindings, actions, forwarding,
metadata, and a rule on Update are refused. The definition adapter does not
expose named rule operations.

The local owner selects the exact parent and child and applies the
subscription profile, backing queue, dead-letter shadow and initial rule in
one write. With a SQL default, a publication never sees a temporary match-all
rule. An invalid filter leaves no child or rule; a duplicate Create does not
replace either. Updates preserve existing rules and messages. The reply
contains only the actual stored definition. The filtered Create uses the
existing SQL rule record and does not extend native or replicated writes.

### Ordinary subscription definition Get

The read-only adapter uses `EntityService<B>::get` privately, separate from the
native namespace-root-only RPC authorization wrapper. The selected subscription
read validates membership, parent, live owner, inherited backing configuration,
and the real DLQ in one owner turn without Clock, writes, a snapshot, or an
independent reader. It does not certify unrelated entities, rules, or messages.

The adapter selects `BodyMode::Empty`. An absent or zero Content-Length means
empty input. Positive length, any Transfer-Encoding (including chunked-empty
or trailers), and Content-Encoding refuse before body polling or the owner
read. Oversized declared lengths retain 413 priority; other nonempty/encoded
requests return 415. Hyper rejects conflicting lengths; its CL+TE normalization
still selects transfer encoding, which empty-body mode refuses. One HTTP/1.1
request per TLS connection prevents pipelined dispatch. An empty request's
Content-Type selects neither a parser nor another profile. Collections and
missing or true `enrich` runtime selectors remain 400.

Success is 200 with `application/atom+xml; charset=utf-8` and one entry, not a
feed. Entry/title/content use `http://www.w3.org/2005/Atom`; title has
`type="text"` and the canonical subscription name; content has
`type="application/xml"`. `SubscriptionDescription` and these six ordered
children are in `http://schemas.microsoft.com/netservices/2010/10/servicebus/connect`:

| Child | Actual value and selected range |
| --- | --- |
| `LockDuration` | Exact XSD duration, 5,000–300,000 ms. |
| `RequiresSession` | Stored creation mode, true or false. |
| `DefaultMessageTimeToLive` | 1,000–922,337,203,685,477 ms finite, or `P10675199DT2H48M5.4775807S` for unlimited (the pinned client's `TimeSpan.MaxValue`). |
| `DeadLetteringOnMessageExpiration` | Stored true/false. |
| `DeadLetteringOnFilterEvaluationExceptions` | Stored membership/profile true/false. |
| `MaxDeliveryCount` | Decimal integer, 1–2,147,483,647. |

Durations use integer day/hour/minute/second/millisecond arithmetic without
rounding; the finite TTL maximum is floor(i64::MAX ticks / 10,000). Valid
profiles outside the range return 501. Invalid domain state is corruption.
The response excludes counts, usage, capacity, placement, private generations,
ETags, timestamps, id/link URLs, forwarding, status, metadata, and rule
descriptions. Unexpected top-level availability fields refuse; a wrong kind,
namespace, or path from the backend is internal failure, not a fallback.

The MIT `quick-xml` 0.42.0 writer has no optional features. It uses static
names, escaped bounded scalars, and a fixed 4 KiB checked sink; the full reply
must also fit the transport's limit. It never interpolates raw XML or truncates
success. The bare `HttpsListener::new` stays closed; only an explicit
installation chooses a definition handler.

Adapter errors use `application/xml; charset=utf-8` with a no-namespace
`Error`, a `Code` matching the status, and one fixed `Detail`: 404 healthy
absence (including data only in another namespace), 500 corruption/storage or
inconsistent result, 503 stopped backend, 403 foreign/misbound namespace, 400
invalid typed input, or 501 unsupported/unrepresentable profile. No internal
text, keys, credentials, bodies, Azure subcodes or tracking IDs are returned.
Transport/auth/deadline and closed-route errors keep their plain-text contract.

The original callback stays owned through join even on panic, disconnect, or
missed wire deadline. The [server shutdown contract](../crates/server/README.md#lifecycle)
requires protocol cleanup before timer/broker stop and durable reopen; neither
timeout nor a failed reply proves a drain.

## Opt-in entity Delete

An explicit embedding must supply a local broker started with
`Broker::spawn_with_admin_retirement` for the same namespace. Ordinary startup
and replicated owners stay closed to Delete. Delete is bodyless and accepts
only the pinned API version in the query. Conditions, runtime queries, and
supplementary authorization headers are unsupported.

- `DELETE /{name}` is shared by queues and topics. A queue-only `QueueDelete`
  wrapper returns 404 for a topic at the path. A combined singleton handler dispatches
  by the kind of the captured live binding after authorizing the canonical
  resource. Derived entity paths are outside the singleton profile.
- `DELETE /{topic}/subscriptions/{name}` requires Manage on the canonical
  subscription; a grant on just that subscription is sufficient.
  `SubscriptionDelete` delegates definition Get/PUT and can
  delegate singleton Delete to the installed handler. It hides the selected
  subscription and its DLQ definition without changing the parent or siblings.

An empty 200 confirms the selected generation is atomically hidden and makes
no purge or cleanup-completion promise. The serialized owner advances
[persisted cleanup](entity-retirement.md) in bounded pages and resumes on
reopen. Missing or stale bindings return 404; no handler retries by name on a
replacement incarnation. A queue or subscription Delete without retirement
custody returns 501 (queue-only refusal occurs before path resolution). A topic
Delete returns 409 if a separately retiring subscription still has cleanup
pending: the topic remains live and the remaining children are untouched.
A later request may retry after owner progress; the server does not promise
automatic retries.

## SDK launch argument format

For the real loopback HTTPS cases below, the named variable is a JSON array of
two arrays, declared-current first and previous second. Each inner array
contains the absolute approved Atom DLL path followed by the five normal
custody arguments from the [pinned harness](../crates/conformance/atom-fixtures/dotnet/README.md#parent-owned-commands).
The fixture passes a fresh endpoint, test credential, and leaf digest to the
child without using machine trust or an external service.

The selectors below are ignored tests in the `server` crate's
`atom_queue_definitions` integration binary. With the matching environment
variable set, invoke one on purpose:

```sh
cargo test --locked -p server --test atom_queue_definitions -j2 -- "$selector" --ignored --exact
```

Set `selector` to the full name in the second column and require one test to run.

| Case | Variable and selector |
| --- | --- |
| Queue Get/Create/Update | `SWITCHYARD_ATOM_QUEUE_SDK_ARGS`; `pinned_clients_create_get_and_update_on_real_loopback_https` |
| Topic Get/Create/Update, child size propagation | `SWITCHYARD_ATOM_TOPIC_SDK_ARGS`; `pinned_topic_clients_propagate_child_size_on_real_loopback_https` |
| Subscription Get/Create/Update | `SWITCHYARD_ATOM_SUBSCRIPTION_SDK_ARGS`; `subscription_definitions::pinned_subscription_clients_create_get_and_update_on_real_loopback_https` |
| Queue Delete and subsequent Get/Delete not found | `SWITCHYARD_ATOM_QUEUE_SDK_ARGS`; `queue_delete::pinned_clients_delete_on_real_loopback_https` |
| Topic Delete, exception and default-retry request count | `SWITCHYARD_ATOM_TOPIC_DELETE_SDK_ARGS`; `topic_delete::pinned_clients_distinguish_topic_hide_and_waiting_on_real_loopback_https` |
| Subscription Delete, exact authorized request sequence | `SWITCHYARD_ATOM_SUBSCRIPTION_SDK_ARGS`; `subscription_delete::pinned_clients_delete_subscription_over_real_loopback_https` |

The ordinary Rust definition cases use the actual HTTPS handler with Memory and
reopened Fjall, including topic refusal without partial changes and propagation
to two children and their shadows. The pinned Delete cases use task-owned
Fjall. Queue Delete checks bodyless DELETE, empty 200, then the SDK's
`MessagingEntityNotFound` from Get and Delete.

### Subscription Get captures

The [six-field subscription Get grammar](../crates/conformance/atom-fixtures/profiles/subscription-get.rng)
is entry-only and does not broaden the original five-field #10 fixture grammar.
The test-only roxmltree 0.21.1 validator uses a 4 KiB input cap, DTD disabled,
64-node and four-element depth bounds, and expanded-name/attribute/order
checks. The structural grammar does not cover transport limits or scalar ranges.

The real Memory/Fjall HTTPS tests compare deterministic bytes to the checked-in
XML and can emit bounded status/media/body JSON with
`SWITCHYARD_ATOM31_CAPTURE_ROOT`. The standalone .NET `subscription-get` mode
requires [fresh captures](../crates/conformance/atom-fixtures/dotnet/README.md#selected-ordinary-subscription-get-controls),
never static fixtures, and hashes what it reads under the existing pin,
loaded-file, nonce, and start/completion custody. These in-memory SDK controls
do not run the SDK over the network and are neither Sift evidence nor broad
administration certification.
