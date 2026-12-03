# Isolated topic accounting records

The standalone topic-accounting format tracks the physical encoded
message and index bytes of parent schedules and subscription copies. It does
not count its own ledger rows or promise a limit on Fjall, journal, or disk
usage. The isolated writer supports an exact finite limit.

## Ownership and keys

The topic generation is recorded in each value and verified against the
selected owner. For a subscription copy or its exact dead-letter shadow,
the decoder also verifies the caller's expected subscription generation; a
scheduled placeholder must have no child generation. The record types do
not authorize lookup or mutation of a live topic or child. An owner must
validate those catalog relationships.

- `15 || namespace || 00 || topic || 00` holds aggregate `TopicUsage`.
- `16 || namespace || 00 || topic || 00 || location || sequence:u64be`
  holds one `TopicCharge`. Location `00` is a parent schedule; `01` and `02`
  are a subscription and its shadow, respectively, and are followed by the
  canonical subscription name and `00` before the sequence. All lengths use
  the domain identifier bounds, independent of how many copies are present.

Each value is 62 bytes: four ASCII magic bytes, a big-endian `u16` version
(1), three big-endian `u64`s, then SHA-256. Usage magic `SYTU` precedes the
topic generation, encoded byte sum, and charge count. Charge magic `SYTC`
precedes the topic generation, subscription generation (zero for a
schedule), and current encoded byte count. The digest covers
`switchyard topic ledger v1\0`, the exact key, and the preceding value bytes.
It detects accidental corruption and cross-key substitution. It is not an
authentication mechanism. Arithmetic removes complete prior contributions,
validates the remainder, and adds the final contributions with checked sums.

Finite usage uses `SYTU` version 2 and adds a fourth `u64`, the immutable
nonzero limit in bytes, before the digest. Non-finite usage and all charge
encodings keep their version 1 bytes. Older domain writers refuse version 2
usage before applying any mutations.

## Durable fence

`TopicChargeFjallStore` creates format **5** (`00 00 00 05`) only in an absent
or empty directory. Existing directories require the exact marker and the
sole metadata record in the normal `meta`/`records` inventory. Journal,
indexed, consensus and protected index records are refused. Ordinary
format 3, consensus format 4 and the protected application marker
`53 59 45 05` are independent profiles; none is converted or adopted.
Generic domain snapshot and indexed/replay readers refuse the new tags.
There is no ordinary `StateStore` handle on the format opener.

## Explicit writer

`TopicLedger` starts on an empty Memory or isolated format-5 Fjall store.
It creates and accounts for one topic and its subscriptions,
using the same planner as ordinary commands. The prepared batch identifies
the affected schedule, backing or DLQ rows. The planner checks the index
of each selected message against the primary it loaded. Future timers and
rows after a successful receive do not trigger primary reads. The ledger
then measures exact before and final primary/index rows, verifies the stored
charge and generation, and commits the domain and ledger changes in one batch.
This measures actual copies and indexes, including session-ready keys and SQL action overlays;
unmatched or suppressed siblings produce no charge. Session grants/state
and duplicate history are not charged message indexes.

The finite owner checks the fully prepared, exact net usage before commit.
A batch that would exceed the limit fails without updating Clock, counters,
the schedule, copies, or the ledger. This includes due activation and any
other transition that would grow the retained set. A refused activation
leaves the charged placeholder available for retry or cancellation. This
strict cap does not reserve future space or guarantee that a growth
transition can run while the ledger is full.

## Explicit local broker

`Broker::spawn_finite_topic` selects one finite `TopicLedger` as the local
broker's only writer. Opening and validating a durable ledger precedes
selection. The owner thread stamps commands, handles bound AMQP requests,
runs retirement pages and exposes the existing timer catalog. The ordinary
and replicated owners do not open or route to this ledger. Queue transactions
are unavailable in this mode.

The timer distinguishes capacity-deferred topic activation from a failed
command or saturated backlog. It leaves the due placeholder in place, does
not request an immediate retry merely because it was over capacity, and
reconsiders it on a later sweep. Settlement or cancellation can free
retained bytes. The local broker uses the ordinary bound retirement job;
recreation advances the generation and retains the finite limit.

## Explicit finite topic administration

The selected owner's native gRPC Get and topic-only List return `max_size_bytes`
and `used_logical_bytes` from the same serialized ledger read. Zero usage is
present when the topic is empty. Non-finite, ordinary and replicated reads
keep those fields absent. Native Create still refuses this selected mode.

Install `FiniteTopicDefinitions` explicitly on an authorized Atom HTTPS
listener to support pinned SDK topic Create, Get, and Update. The owner is
already configured for one exact topic and finite limit. Create and Update
require the matching `MaxSizeInMegabytes` (1,024 through 5,120 in 1,024-MiB
increments); this path cannot resize or change the selected mode.

Both pinned SDK topic collection methods send the same wire request. The
unmarked collection stays closed because the listener cannot tell a
definition caller from a runtime caller. To list definitions, explicitly
append `definition-only=true` to the paged, `enrich=False` collection request
at `/$Resources/Topics`. The marked response is a definition feed with the
configured limit and no runtime metrics. The marker selects the response
profile regardless of which method produced the request.

In .NET, give a separate `ServiceBusAdministrationClient` instance the policy
below and use that instance for `GetTopicsAsync` only. Use the configured
Switchyard HTTPS host and the application's normal scoped credential:

```csharp
using Azure.Core;
using Azure.Core.Pipeline;
using Azure.Messaging.ServiceBus.Administration;

var options = new ServiceBusAdministrationClientOptions();
options.AddPolicy(new DefinitionOnlyPolicy(), HttpPipelinePosition.PerCall);
var definitions = new ServiceBusAdministrationClient(namespaceHost, credential, options);
await foreach (var topic in definitions.GetTopicsAsync(cancellationToken))
{
    Console.WriteLine($"{topic.Name}: {topic.MaxSizeInMegabytes} MiB");
}

sealed class DefinitionOnlyPolicy : HttpPipelineSynchronousPolicy
{
    public override void OnSendingRequest(HttpMessage message)
    {
        var request = message.Request;
        if (request.Method == RequestMethod.Get &&
            request.Uri.ToUri().AbsolutePath.Equals("/$Resources/topics", StringComparison.OrdinalIgnoreCase))
        {
            request.Uri.AppendQuery("definition-only", "true");
        }
    }
}
```

Enriched singleton reads, DELETE, and unrelated definition profiles are also
refused on the finite listener. Ordinary and replicated routes do not select
the finite owner.

## Bounded retirement and reopen

The explicitly bound retirement command hides the ordinary catalog before
continuations remove runtime records. A continuation keeps a message and
its exact indexes on the same page, including its charge removal and the
aggregate adjustment. Pages still use the ordinary retirement job, cursor,
owner limit and 64-row cleanup budget. A page can leave unused room when the
next group would not fit. The completion check requires no remaining charge
for the retired subscription or topic; topic completion also proves zero
usage. A recreated topic gets a new generation and a new encoded zero-usage
row in the same creation batch.

Fresh Fjall custody checks emptiness with one key at most. A populated store
can resume through `TopicLedger::reopen_fjall` after validating the catalog,
pending job authority, exact remaining message/index groups, each charge
and stored usage against the locked image. Uncharged session and duplicate
indexes can outlast their primaries during ordinary retirement. Retained
primaries must still have their exact companions, and retained message and
session lock tokens must be below the endpoint's frontier. Reopen never
fills in missing accounting. Only the domain recovery path can resume this
writer. The separate format opener is read-only; generic
snapshot, indexed and replay recovery remain closed.
