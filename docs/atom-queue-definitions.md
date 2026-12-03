# Ordinary Atom queue definitions

The opt-in Atom HTTPS listener supports definition Get, Create and Update for
ordinary queues. Get uses `enrich=False` and returns an entity definition,
never runtime counts. Create and Update use `PUT` and only the API version
query; no `If-Match` means create, and exactly `If-Match: *` means update.
These are the request forms emitted by the pinned .NET administration clients.
An update never creates a missing queue.

The adapter accepts only a bounded, namespace-checked Atom
`entry/content/QueueDescription`. It supports lock duration, delivery count,
TTL, expiry dead-lettering, per-message size in exact KiB, and duplicate
detection history. Session and duplicate-detection enablement can be set at
creation; update may only restate them. The SDK omits unlimited TTL in its
replacement PUT, which clears any finite TTL. Omitted optional size and
duplicate history are kept on update. XML with DTDs, unsupported fields with
nondefault values, duplicate fields, or a mismatched address is rejected before
owner dispatch. This request profile does not accept an XML declaration; the
pinned clients omit it. Explicitly supplied out-of-range fields are bad input;
an otherwise valid request whose stored result cannot be represented is
unsupported and leaves the current profile untouched.

The pinned client always emits some default-only settings, including
`MaxSizeInMegabytes=1024`. The selected defaults are request compatibility
sentinels; they do not configure finite capacity, rules, partitioning, forwarding,
or other Azure features. Replies report the actual supported profile fields and
omit unavailable capacity and runtime fields. Unrepresentable profiles are
refused rather than rounded. Ambiguous collections, runtime requests, and
Delete on the definitions-only listener remain refused.

Queue writes are available through the installed local broker owner. Update
validates and reads that exact queue, prepares the reply profile and applies
the existing domain patch in one serialized owner turn. No adapter writes
directly to storage. The retained replicated owner has no Atom queue write
capability in this increment.

The ordinary Rust fixture exercises the actual HTTPS handler and broker on
Memory and reopened Fjall. The opt-in
`pinned_clients_create_get_and_update_on_real_loopback_https` fixture takes
`SWITCHYARD_ATOM_QUEUE_SDK_ARGS`: a JSON array with two arrays, current first,
previous second. Each inner array contains the absolute approved Atom DLL
path followed by the five normal custody arguments described in the
[pinned harness](../crates/conformance/atom-fixtures/dotnet/README.md). The
fixture provides a fresh loopback endpoint, test credential, and leaf digest
to the child; it uses neither machine trust nor an external service.

## Queue Delete

A local embedding can install the `QueueDelete` wrapper around the existing
definition handler and supply a broker started with
`Broker::spawn_with_admin_retirement` for the same namespace. The standard
binary's definitions-only listener and replicated owners remain closed to
Delete. The wrapper accepts a bodyless `DELETE /{queue}?api-version=2024-05`
or `2021-05` after management authorization for the exact queue. Conditions,
runtime queries, and derived entity paths are refused.

An empty HTTP 200 confirms the serialized owner has hidden that incarnation.
Its persisted [cleanup job](entity-retirement.md) can still be pending. A
missing queue, topic at the path, or binding made stale by retirement or
recreation returns 404. The adapter does not retry by name. A broker without
retirement custody returns 501 before resolving the path.

The opt-in `queue_delete::pinned_clients_delete_on_real_loopback_https`
test uses the same approved client arguments and a task-owned Fjall store.
Each pin checks the bodyless Delete request, the empty 200, and the SDK's
`MessagingEntityNotFound` result for subsequent Get and Delete.
