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
