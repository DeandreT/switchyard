# Ordinary Atom subscription definitions

The authenticated HTTPS listener accepts subscription Create and Update at
`/topic/Subscriptions/name`. PUT uses the API version alone in the query.
Omitting `If-Match` selects Create; exactly `If-Match: *` selects Update.
[Subscription Get](atom-subscription-get.md) keeps its existing route and XML.

PUT accepts one bounded, namespace-checked `SubscriptionDescription`. It sets
lock duration, delivery count, default TTL, and both dead-letter settings.
Session requirement is fixed at creation; Update can restate it. Omitting TTL
in the SDK replacement clears finite TTL. The reply returns only the actual
stored definition. Unrepresentable values are refused before any write.

Both approved clients include the same built-in `$Default` match-all rule in
ordinary Create requests. The adapter accepts only that exact representation
as a request for the domain's standard default rule. A different filter,
parameters, actions, forwarding, or metadata is refused. The adapter does
not expose rule operations or accept custom SQL.

The exact parent and child are selected in the local serialized owner. The
existing domain command applies the subscription profile and its backing and
dead-letter shadow together. It preserves the parent, siblings, rules and
existing messages. Replicated owners do not accept Atom subscription writes.

The ordinary HTTPS fixture tests Memory and reopened Fjall. The ignored
`subscription_definitions::pinned_subscription_clients_create_get_and_update_on_real_loopback_https`
case takes the two approved SDK launch arguments via
`SWITCHYARD_ATOM_SUBSCRIPTION_SDK_ARGS` in the
[queue fixture format](atom-queue-definitions.md).
