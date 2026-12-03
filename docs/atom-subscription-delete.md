# Atom subscription Delete

An explicit local embedding may install `SubscriptionDelete` around its Atom
handler and supply a broker started with `Broker::spawn_with_admin_retirement`
for the same namespace. The wrapper delegates subscription Get, definition
writes, and queue Delete to the existing handler. Ordinary startup and
replicated brokers stay closed to this operation.

The request is a bodyless `DELETE /{topic}/subscriptions/{name}?api-version=…`
using `2024-05` or `2021-05`. The existing HTTPS boundary authorizes Manage
against the exact parent and member before invoking the handler. Runtime
queries, conditions, and supplementary authorization headers are unsupported.

An empty HTTP 200 confirms that the local owner committed the hide of the
bound subscription generation. It removes the live definition and its DLQ
definition; bounded cleanup can still be pending and resumes after reopen.
Other subscriptions, their DLQs, and the parent topic are preserved. Missing
or stale subscriptions return 404; the handler never retries a stale request
against a new incarnation. An owner without retirement custody returns 501.

The exact `subscription_delete::pinned_clients_delete_subscription_over_real_loopback_https`
test runs both approved .NET pins on a task-owned Fjall HTTPS server. It uses
the same custody arguments as the [definition tests](atom-queue-definitions.md)
and records the exact authorized subscription request sequence.
