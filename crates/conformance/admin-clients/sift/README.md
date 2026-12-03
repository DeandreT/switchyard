# Pinned Sift management gate

The Sift source selection is the `sift-research` entry in the Atom
[manifest](../../atom-fixtures/manifest.json). That revision has a desktop
application, but no headless management CLI. Its `--import-legacy` option
imports configuration and is not a management operation.

`qualify.sh` exports the exact source into a private directory and checks the
declared source and lockfile hashes. It adds a test-only module next to the
upstream management client and builds just `sift-mgmt` offline. The isolated
fixture uses a private CA, a fixed loopback destination and short-lived
fixture bearer credentials. The test calls Sift's existing `ManagementClient`
methods, which still own URL construction, serialization, response parsing
and error mapping. The exported source diff shows the test module
registration and the observation-only response hook. The stock Entra
constructor's loopback refusal is checked before constructing the fixture client.

The real HTTPS check expects the stored named rule to be removed only from
the authorized subscription. It also checks namespace discovery, combined
definition/runtime reads, rule List, Rule Create media type, a sibling Manage
denial and the missing-rule result. The transcript joins Sift's request
method and target with the exact received status, including Delete's 200;
the deletion is also checked against the reopened store.

Use `rule-create` as the fourth `qualify.sh` argument to select only the
stock Sift named Rule Create PUT. Sift declares
`application/atom+xml;type=entry;charset=utf-8`. That media type reaches
the XML decoder, whose closed subset still rejects the stock XML
declaration. The test expects HTTP 400, `MgmtError::BadRequest`, and the
whole reopened catalog unchanged. The same pinned serializer also emits
`EmptyRuleAction` when no action is specified; a SQL action still has the
XML declaration. The separate `rule_create_entry_media_type_stores_only_the_supported_named_rule`
test sends supported XML with the same media type and verifies HTTP 201
and the exact stored rule. It does not exercise Sift.

Use `rule-list` as the fourth argument to run only the stock Sift Rule List
check. Sift asks for 100 rules per page without `enrich`. The fixture
checks a 403 for the sibling subscription, two HTTP 200 pages for the
authorized subscription, 101 ordered rules with typed filters and a SQL
action, and an unchanged reopened Fjall catalog. Combined entity reads
still refuse the stock query because it does not select a definition-only
profile and Sift would interpret missing runtime values as zeros.

The private outputs include the executable path and SHA-256, build artifact
inventory, tool exits, nonce-linked client request targets and results, and
the durable-state witness. A separate Rust TLS control checks the same
listener and fixture credential before the Sift child. Sift emits request
preparation, received peer/status and typed results as they happen. Its
named Delete is attempted before the discovery/refusal checks. The listener
drains and the store is checked after a normal child exit or a watchdog
timeout. A successful run qualifies this management-library test executable
on the selected Switchyard revision. It does not qualify the
desktop startup, a cloud account, ARM, SAS, or AMQP data operations.
