# switchyardctl

Native administration uses the generated `switchyard.admin.v1` clients over
certificate- and hostname-verified HTTPS/h2. It supports Create, Get and List
for queues, topics and explicit subscriptions and provides the native rule
service below. Entity Update and Delete require `--admin-entity-lifecycle`.
The CLI does not sign tokens or activate AMQP CBS or Atom.

Supply an HTTPS **origin**, logical namespace, PEM trust-anchor file and a
regular token file containing one namespace-root Manage JWT. The endpoint host,
logical namespace, token audience and server resource scope are independent;
the CLI does not derive or rewrite claims. Tokens are not accepted in arguments.
At most one surrounding LF or CRLF on either side is accepted; spaces, tabs,
embedded whitespace and multiple credentials are rejected. Token/CA reads are
capped at 16 KiB/1 MiB. There is no insecure TLS override or machine trust change.

```sh
switchyardctl --endpoint https://localhost:9443 --namespace tenant \
  --ca-file /path/to/ca.pem --token-file /path/to/manage.jwt \
  queue create orders --requires-session false --max-delivery-count 10

# The same four connection flags apply to every native command:
switchyardctl --endpoint https://localhost:9443 --namespace tenant \
  --ca-file /path/to/ca.pem --token-file /path/to/manage.jwt topic create news
switchyardctl --endpoint https://localhost:9443 --namespace tenant \
  --ca-file /path/to/ca.pem --token-file /path/to/manage.jwt \
  subscription create news reader --lock-duration-millis 60000
switchyardctl --endpoint https://localhost:9443 --namespace tenant \
  --ca-file /path/to/ca.pem --token-file /path/to/manage.jwt subscription get news reader
switchyardctl --endpoint https://localhost:9443 --namespace tenant \
  --ca-file /path/to/ca.pem --token-file /path/to/manage.jwt \
  queue list --page-size 25 --max-pages 100
```

Create flags preserve optional-field presence, including `false` and `0`.
Defaults and invalid/unsupported combinations are decided by the server, not
duplicated in the client. TTL applies to all kinds; lock duration/delivery count
to queues/subscriptions; message size to queues/topics; sessions and duplicate
detection/history to queues. Explicit zero limits are invalid, except duplicate
history zero retains the native API's default-window meaning. Capacity,
placement, usage and other fields absent from this API are not create flags.
Use `queue get PATH`, `topic get PATH` or `subscription get TOPIC NAME`.
Get refuses a returned entity of a different kind than the command requested.
`subscription list` selects explicit subscriptions across topics.

Use the same addresses with `update`, `generation`, or `delete`. Update only
changes supplied fields; use `--unlimited-default-ttl` to clear the default
lifetime. The successful state `updated` acknowledges the patch. Before a
Delete, read the current generation and listener epoch (for example,
`queue generation orders`) and supply both:
`queue delete orders --expected-generation N --listener-epoch BASE64`.
Reuse both original values on retry; refreshing them can select a different
entity. An epoch stops matching after a listener restart, including with
durable storage.
Delete returns `hidden` when the definition is no longer visible; bounded
cleanup may still be in progress. Neither mutation response is a job handle.

Successful commands emit one JSON object. Unavailable entity fields are `null`,
not invented zero values. On the explicitly selected fixed finite-topic owner,
`topic get` and `topic list` report `max_size_bytes` and `used_logical_bytes` as
exact byte counts, including numeric `0` for an empty topic. Usage counts
retained message and index bytes, not disk usage. Ordinary definitions and
historical finite-queue metadata do not report either field. These commands do
not select a store owner or enable capacity changes; native capacity create and
resize are not supported.

List emits `{"entities":[...],"continuation":null}`
only after the whole traversal succeeds. Page size is 1–100 (default 100), and
the page budget is 1–10,000 (default 100), counting empty continuing pages.
`--continuation BASE64` supplies opaque initial cursor bytes; the CLI only
decodes/echoes and compares cursors, never interprets their internals. Cursor
bytes are capped at 64 KiB; repeated cursors fail. Each decoded RPC response is
capped at 1 MiB. JSON output is capped by `--max-output-bytes` (default 4 MiB,
range 1 KiB–16 MiB), and `--timeout-secs` bounds the entire network operation,
including connection and all pages (default 30, range 1–300). Budget exhaustion,
deadline, cursor cycle or RPC error returns nonzero with no partial catalog on
stdout. A failed or timed-out mutation can still have committed. Check the
current state before retrying, especially if another operator can recreate a name.
Errors preserve the server's status classification without echoing peer
messages, metadata, token contents or transport Debug output.

## Subscription rules

Use the same connection flags with `rule create TOPIC SUBSCRIPTION NAME
--definition-file PATH`, `rule get TOPIC SUBSCRIPTION NAME`,
`rule list TOPIC SUBSCRIPTION`, or `rule delete TOPIC SUBSCRIPTION NAME`.
The rule service requires namespace-root Manage and the ordinary local owner.
It offers no rule Update method.

The definition file contains exactly one filter and an optional `sql_action`.
For example:

```json
{
  "filter": {"sql": "Region = 'west'"},
  "sql_action": "SET user.flag = TRUE"
}
```

Use `{"filter":{"match_all":false}}` for match-none. Correlation definitions
use `filter.correlation` with the desired system fields (for example `subject`)
and `application_properties`, such as `[{"name":"attempt","operand":{"int":7}}]`.
Operand tags `int` and `long` are different types. The other tags are `uint`,
`ulong`, `bool`, `string`, `binary` (an array of bytes), and `amqp_scalar`
(bytes of a single canonical non-null AMQP scalar). The domain rejects
unsupported combinations.

Rule Get and List preserve stored spelling, SQL source, action and creation
timestamp. Create/Delete report the bound subscription generation. Supply
`--expected-generation` to compare against a previously observed generation.
List uses bounded pages in canonical rule name order; cursor bytes bind to the
namespace, subscription and generation, and do not provide a cross-page
snapshot. The command follows them within the same timeout/output limits as the
entity CLI. Use `--single-page` to emit one page and its base64 continuation;
pass it back with `--continuation` to resume. Rule requests are capped at
320 KiB and responses at 4 MiB. Create accepts up to 1,024 correlation
application properties and a JSON definition file up to 2 MiB. Read
operations can also return existing rules with more properties. Get before
retrying an ambiguous rule mutation.

Offline commands require no connection flags:

```sh
switchyardctl compatibility
switchyardctl store upgrade --data-dir /path/to/stopped-store
```

Stop every server/writer before the existing format-2 to format-3 offline
upgrade. Its content preflight and refusal behavior are unchanged.
