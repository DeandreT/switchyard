# Domain entity retirement

The serialized state-machine owner starts retirement with a retained binding
to the exact queue, topic, or subscription. A DLQ binding cannot start the
job. The first atomic commit marks all selected heads retired and removes
their configurations and memberships. No normal broker operation can bind
to or mutate a hidden owner. For a topic, the start includes its live
subscriptions (at most 2,000) and their DLQ profiles. If an independent child
retirement is still running, the topic remains live and names that child so
the caller can finish it and retry.

The owner can read the pending generation by exact path after a store reopen.
Each continuation supplies that generation. It deletes one page and returns
whether cleanup is complete. A page with exactly 64 deletions can require one
more continuation to confirm completion. The final page removes the job.
The completed owner remains absent from live catalog reads. Raw diagnostics
may inspect residual rows during retirement; they convey no live authority.

## Owned records and bounds

Except for the singleton Clock, each key starts with
`tag || namespace || NUL || path || NUL`. Cleanup never matches an arbitrary
entity-name prefix. The owner and its exact DLQ path are separate scopes.

- Start removes exact queue/DLQ profiles (`01`), the topic profile (`0E`), or
  affected subscription memberships (`0F`). Subscription memberships are
  selected by the referenced topic and validated canonical child names.
- Continuation removes exact `03..0D` runtime keys (messages in every state,
  ready/lock/expiry/deferred indexes, sessions and their indexes, scheduled
  placeholders/indexes, and duplicate history/indexes) from the owner and
  each selected backing and DLQ. Subscription rule rows (`10`) belong to
  the exact subscription backing. Topics have no DLQ of their own.
- Allocation counters (`02`) stay in place at the source and each endpoint.
  Owner-head tombstones (`11`) also stay in place. Capacity `12/13`,
  neighboring paths/namespaces, and journal/consensus records are outside
  the cleanup scope.

Start stages at most 8,004 mutations including Clock and the job, with no
runtime backlog walk. Continuation stages up to 64 runtime/rule deletions, each
limited to a 1 KiB key, plus at most the job and Clock. Each page visits at
most eight owners and 184 exact runtime/rule prefixes. A persisted owner
cursor skips completed owners. Within the current owner, a retry starts in
the same prefixes and finds only rows still present. Memory and Fjall enumerate
keys without fetching values. Custom backend adapters that use the trait
fallback return the same ordered keys and limits, but may read their values.

## Recreation and durable compatibility

Creation refuses a pending path, and only a complete exact cleanup lets a
retired path advance its generation. Generation exhaustion keeps the name
reserved. Counters preserve old sequence and lock-token frontiers across
recreation, including local session and DLQ tokens and the topic sequence
used by subscriptions. Routing membership, rules, duplicate history, message
state and saved session state start afresh. As with ordinary allocation, these
fences rely on preserving the recorded counters and owner heads; operators
cannot remove them to reclaim space.

The value formats of existing catalog records and the Fjall layout are
unchanged. Retirement uses the previously reserved `retired` bit on `11` and
adds an independent V1 `14` job containing the original generation, the
owner cursor, and a bounded ordered child list (at most 122,024 encoded
bytes total). Current local writers resume from that job in
the same directory. Completed tombstones are validated by the offline
catalog and complete-state readers; those readers refuse images with `14`
rather than treating partial cleanup as installable state. No migration is
required for stores without retirement. Older writers do not support stores
that have run retirement; rollback requires restoring a pre-retirement
image, even if the previous binary can physically open the same layout.

There is no administrative wire endpoint or active cluster route for these
commands.

## Local administration owner

`Broker::spawn_with_admin_retirement` explicitly grants the local broker owner
cleanup custody in one namespace. The caller supplies the expected entity kind
and an existing exact binding to `BrokerHandle::admin_retire`. The owner checks
the scope, kind, non-DLQ target, and current binding before committing a hide.
A `Hidden` receipt proves the definition is no longer live and identifies its
generation. `WaitingForSubscription` means the topic is still live. The
receipt's status reports `Cleaning` until the exact retired generation has no
remaining cleanup, and `Complete` only after verifying that state. A
recreated name invalidates the old binding and receipt.

The same owner handles at most one cleanup page per scheduled turn. It reads
the persisted job index in its namespace and resumes remaining pages after
reopen. Dropping a request's response does not cancel a committed job.
Stopping the broker joins its current turn and leaves incomplete jobs on disk
for the next explicitly enabled owner. Ordinary broker startup and replicated
adapters do not own retirement or expose this service through a listener.

## Standalone indexed application

The `IndexedRetirementProposal` codec reserves `SWDP` V12 for standalone
retirement. Its bounded canonical payload records the namespace, exact owner
path, applied timestamp, and either a start with the original binding kind
and generation or a continuation with the pending generation. It is distinct
from the ordinary `DurableProposal` type and from the capacity intent at V11.

`IndexedWriter::apply_retirement` applies one V12 proposal at the next index,
committing the original's digest with the same atomic state batch. Restating
the latest index and exact original reports `AlreadyApplied`; a different
original at that index conflicts. Stale generations record deterministic
refusals without cleanup effects. Clock, storage, and metadata preparation
errors do not record a checkpoint; an ambiguous commit error retires the
writer until reopened. A matching retired owner with residual owned rows
but no job is inconsistent. The writer does not reconstruct jobs. If no
owned cleanup rows remain, an absent job is indistinguishable from a
completed cleanup and continuation is stale. An external standalone caller
must keep the original V12
bytes if it needs to replay or verify the latest index after reopen.

Ordinary proposal admission, retained consensus replay and snapshot journal
attachment still refuse V12. A pending `14` row is outside the retained
consensus physical image boundary. A completed `11` tombstone has no live
profile and provides no consensus-history authority on its own. This does
not enable consensus deletion, production routing, snapshot installation
of pending bytes, or rollback to a reader that lacks retirement support.
