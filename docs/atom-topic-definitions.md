# Ordinary Atom topic definitions

The opt-in HTTPS listener serves singleton topic Get, Create, and Update.
The two approved .NET clients use the same singleton GET request for queues
and topics: the selected catalog entry determines the response kind. PUT
selects the kind by the bounded, namespace-checked `TopicDescription` or
`QueueDescription` root; it cannot fall back to writing another entity kind.
The API version and `If-Match` rules are the same as for
[queue definitions](atom-queue-definitions.md).

Topic definitions report the actual TTL, per-message limit in exact KiB, and
duplicate detection settings. Duplicate detection and its history are
creation-only: Update may restate but cannot change them. Omission of TTL in
an SDK replacement PUT clears a finite TTL. Omission of the size keeps it.
A projected profile that cannot be represented exactly is refused before
mutation.

The local serialized broker owner applies the existing topic command. A size
change updates the backing queues and dead-letter shadows in the same write
as the parent profile. Child TTLs, locks, and delivery settings are independent
of parent TTL and size. No Atom write is installed for the replicated owner.

The clients emit additional default fields, including `MaxSizeInMegabytes=1024`.
Those exact defaults are accepted for request compatibility. The topic remains
non-finite; replies omit capacity, usage, and runtime fields. Other requested
capacity, forwarding, rules, metadata and partitioning settings are refused.
Collections, runtime profiles and Delete remain outside this adapter.

The Rust HTTPS fixture checks refusal without partial changes, propagation
to two children and shadows, and the reopened Fjall profiles. The ignored
`pinned_topic_clients_propagate_child_size_on_real_loopback_https` case takes
the same approved executable and custody arguments as the queue case, via
`SWITCHYARD_ATOM_TOPIC_SDK_ARGS`. Both clients use a pinned loopback HTTPS
connection against the real owner.
