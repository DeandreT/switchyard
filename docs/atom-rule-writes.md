# Opt-in Atom subscription rule writes

An explicit ordinary local embedding can install `RuleWrites` over
`RuleReads`. The default executable does not install either rule handler.
Create, Update and Delete require Manage on the canonical parent subscription and
operate on its live generation through the serialized broker owner.

- Create: `PUT /{topic}/Subscriptions/{subscription}/Rules/{name}` with
  `api-version` (`2024-05` or `2021-05`) and a closed Atom
  `RuleDescription`. The name in XML must identify the same rule as the
  path. A successful insert returns 201 and a rule entry; an existing name
  returns 409. Create has no `If-Match` header.
  Named Rule Create also accepts `application/atom+xml;type=entry` with
  optional UTF-8 charset, including the pinned Sift media declaration.
  This only selects media admission: XML declarations and `EmptyRuleAction`
  remain outside the supported Rule Create XML subset.
- Update: `PUT` at the same rule address and API versions with exactly
  `If-Match: *`. Only the existing actionless SQL `$Default` may be replaced
  with another supported SQL predicate without parameter bindings or an
  action. The name in the Atom entry must match the URI. Success returns
  200 and the updated rule entry with its original creation time. Missing
  subscriptions or rules return 404; Update never creates a rule. Invalid or
  unsupported input leaves the old rule unchanged. The rule is replaced in
  one local commit with no delete/create interval; the replacement governs
  subsequent fanout. Other rule updates, conditional values, and replicated
  writes are outside this profile.
- Delete: bodyless `DELETE` at the same address and API versions. An
  empty 200 acknowledges the committed removal. Missing subscriptions and
  rules return 404.

Create accepts true/false, the supported correlation fields and typed
properties, and the domain's SQL filter and action grammars. SQL parameter
bindings and XML extensions are refused. Correlation properties keep their
AMQP types; date/time values need an explicit offset and millisecond
precision. Create and Update check the reply bound before writing.
Deleting `$Default` removes the persisted rule; it is not synthesized by
reads and can be explicitly recreated.

The `rule-writes` SDK fixture uses `SWITCHYARD_ATOM_RULE_WRITE_SDK_ARGS` in
the [SDK launch argument format](atom-rule-reads.md). It exercises Create,
Update and Delete over isolated Fjall HTTPS with both approved pins. The
Update case reads the rule before and after replacement, then verifies AMQP
fanout and settlement on the updated subscription and checks the persisted
rule after reopen.
