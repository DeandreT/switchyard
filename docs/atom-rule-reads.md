# Opt-in Atom subscription rule reads

An explicit local embedding can install `RuleReads` around its Atom
definition handler. The ordinary executable does not install it. Both rule
routes authorize Manage on the canonical parent subscription before
dispatching; all catalog reads go through the broker owner.

- Get: `GET /{topic}/Subscriptions/{subscription}/Rules/{name}`
  with `api-version` (`2024-05` or `2021-05`) and `enrich=False`.
- List: `GET /{topic}/Subscriptions/{subscription}/Rules` with the same
  parameters plus `$skip` and `$top`. Each page returns up to 100 rules
  in canonical-name order. Each request reads current state independently.
  The pinned clients request the next offset when a page has 100 entries.
  The paged `2021-05` rule collection also accepts an omitted `enrich`, as in
  stock Sift. A rule feed has no runtime counts. This exception does not apply
  to named Rule Get, unpaged Rule List, or entity reads.

Responses project the stored name, creation time, true/false, correlation
or SQL filter, and optional SQL action. Correlation values without a
supported, type-preserving XML representation are refused. A page that
exceeds the listener's reply limit fails as a whole. Missing subscriptions
and rules return structured 404 errors; invalid retained catalogs fail
without returning partial results. These routes do not create, update, or
delete rules.

The `rule-reads` mode in `atom_queue_definitions` runs both approved SDKs
against task-owned Fjall over loopback HTTPS. It uses
`SWITCHYARD_ATOM_RULE_READ_SDK_ARGS` in the
[SDK launch argument format](atom-queue-definitions.md). Each client reads
the stored `$Default` and a named rule, receives a 404 for a missing rule,
and enumerates 101 stored rules over two pages.
