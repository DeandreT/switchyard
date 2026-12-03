# Standalone finite queue capacity

`domain::retained_accounting` is a pure calculation library used by the
explicit standalone finite queue writer. The nondefault
`capacity-conservation-test-support` feature exposes test-named domain,
indexed, replay and Broker facades. No runtime flag selects these paths.
Normal writers and generic recovery still refuse this owned state, even with
test support compiled. Historical finite queue profile V3 and proposal V7
keep their metadata-only meaning and bytes; opening, replaying or upgrading
does not adopt them into live accounting. Topic ownership is covered by the
separate [topic accounting contract](topic-accounting-format.md).

## Charge and ownership

Actual retained charge is the checked sum of each stored key length plus its
value length for tags `03` message, `04` ready, `05` lock, `06` expiry, `07`
deferred and `0B` scheduled. One ordinary parent and its exact DLQ shadow share
an owner and generation. Profiles, counters, owner metadata, session and
duplicate state, usage rows, journal, indexed checkpoints, LSM and filesystem
overhead are excluded, as are catalog, Clock, F0 and F1. This is not disk
allocation, engine overhead or process memory. Session/duplicate finite admission is not supported by
this kernel; callers must reject those profiles, not assume excluded rows are
free supported functionality. Topic and subscription ownership are not covered.

`calculate_batch` accepts a caller-owned immutable before image and an atomic
`WriteBatch`. Every original key is unique; each final key is visited once.
Repeated mutations coalesce by last-write-wins, including put/delete/put and
deleting an absent key. Before-image absence must mean truly absent, not an
omitted read. The caller must serialize writes while capturing and using that
image. All charged scopes in the supplied image/batch require explicit owners;
malformed charged keys and unknown tags refuse even if later overwritten.
Known excluded tags are not semantic validation of their key/value bytes.
The calculator checks row ownership and exact lengths, not message/index
health; reservation validates a complete individual message's canonical rows.

The result separates removed/added byte and primary-message totals per owner.
Applying these to a usage refuses arithmetic underflow/overflow and generation
mismatch. `ReservationDelta` is a separate input: raw retained-byte deltas cannot
infer future growth reservations. No signed counters, saturation or overdrafts
are used. A complete-image independent recomputation can use an empty before
image and a batch containing each resulting raw row.

## Reservation model 1

`reserve_message` requires exactly one canonical unframed V1/V2/V3 message and
all its current companion indexes. V1's duplicated body/envelope, V2/V3 raw or
AMQP content, projections and overlays are measured by the real message codec,
not a payload-size approximation. AMQP originals and all copy-local content are
unchanged by calculation. Session-bearing records and malformed/missing/extra
indexes refuse. Ordinary rows must have no DLQ provenance; DLQ rows must have
provenance, no TTL and no scheduled state.

The deterministic ceiling is the maximum key-plus-value size among:

- parent ready (plus expiry if present), deferred, scheduled (if the original
  has a scheduled time), and locked from ready/deferred;
- automatic ordinary/deferred TTL and max-delivery DLQ copies in ready,
  deferred and locked states, using the longer shadow path, stripped TTL and
  the exact currently emitted reason/description strings;
- the same states for an existing DLQ copy, preserving its already-admitted
  application reason/description rather than creating additional metadata.

For these candidates, sequence, enqueue time, optional scheduled/expiry times,
lock token, lock deadline and dead-letter time use `u64::MAX` (ten-byte Postcard
varints); delivery count uses `u32::MAX` (five bytes). Fixed enum discriminants
and Option tags are encoded by the current codec. Immutable variable-length
fields retain their exact contents and length prefixes. Keys use their real
fixed eight-byte numbers; no key-prefix estimate is substituted.

Lock/renew and activation therefore cannot exceed a candidate's numeric bound.
Ready/lock/deferred/scheduled companion sets are each explicitly measured.
Automatic TTL/max-delivery can create only one of the bounded DLQ descriptions;
DLQ lock/renew preserves it and cannot recursively dead-letter. Deletion releases
the whole commitment. Recomputing a reservation through these automatic states
cannot increase its ceiling; a DLQ transition can reduce it. Property patches,
content replacements and application DLQ metadata are external rewrites: they
require recomputing and checking the new reservation **before** writing. The
model does not authorize unbounded partial metadata updates against old headroom.
Changes to automatic metadata or encoding require updating the model/proof.

`reserved_growth_bytes = ceiling_bytes - actual_retained_bytes`. The owner
checks aggregate actual plus reserved bytes, including on shrink, with
equality allowed and no overdraft. Each automatic transition must independently
keep that message's commitment nonincreasing; unrelated free capacity cannot
fund a proof failure. Deletion refunds actual and remaining reserve once; a
DLQ move remains within the same aggregate. The pure calculator does not
activate these state machine checks.

## Capacity framing and formats

Every reservation call explicitly chooses `CurrentUnframedEncoding`,
`IsolatedKeyspaceV1` or `AdditionalMessageValueBytes(maximum)`. The latter adds a caller-specified maximum
capacity-owned message header/trailer length to every candidate, on both parent
and shadow paths. There is one retained primary value per message. It must cover
**all** additional framing bytes, not just a semantic owner identifier. The
current-only choice proves only today's encoding and is not an activation gate.

The domain tags and profiles below are distinct from Raft outer store format
4/F2. Ordinary Fjall store format 3 is unchanged.

- Queue profile V4 wraps **both** the finite parent and its publicly
  non-finite DLQ shadow: `04 || generation:u64be || inner_length:u32be ||
  exact historical profile || SHA256`. The digest covers
  `switchyard capacity profile v4\0`, the exact profile key and all preceding
  value bytes. The 45 added profile bytes are uncharged. The shadow must be
  the exact derived profile. Sessions and duplicate detection are unsupported.
- Isolated keyspace V1 uses `13 || original canonical key` for counters
  (tag `02`) and every message/index row. `IsolatedKeyspaceV1` requires
  already-isolated input and unwraps only keys for semantic validation.
  It counts one extra byte on **each** charged key in both actual and
  automatic parent/shadow candidates, with the same varint and metadata
  bounds. Values are exactly canonical message V1–V3 or empty index values.
  There is no outer message-value frame or allocated message V5. Added
  value or row framing would require its own coverage. Unsupported
  session/duplicate rows are not admitted.
- Capacity-owned proposal V11 is a distinct `CapacityIntent` with an SWDP
  header (version 11, payload length as big-endian u32). Its payload is
  generation u64be, namespace and parent lengths (two u16be), exact UTF-8
  namespace and parent, then one complete canonical historical proposal
  (V1–V10). V11 does not nest. Scope and any retained binding must agree
  with the owner and generation. Ordinary proposal readers refuse V11;
  the explicit typed replay preserves the outer proposal and its owner.
  V7 is never reinterpreted and V10 remains durable SQL action intent.

Reservation model 1 refuses message V4 in either ID mode, even with an empty
removal list, without deleting, downgrading, or refunding the record. The
general codec can read V4 but does not prove its removal-overlay accounting.
Ordinary sparse disposition patches do not introduce V4; legacy topic rule
actions do, and their behavior is unchanged. Finite-owned V4 would require
an explicit model/version dispatch and encoded automatic-state proof
preserving ID/removal semantics.

## Usage key and codec

Domain tag `12` holds
`12 || canonical namespace || 00 || ordinary parent path || 00`. It is separate
from metadata tag `11`, message/index tags and external `F0`/`F1`. Current snapshot
catalog/full-state validation refuses `12` as unsupported; accepting these rows
requires coordinated recovery validation, not silently skipping the new tag.
The key stores the owner, not the shadow or a generation-specific orphan key.

Usage V1 is exactly 72 bytes: `SYBU` (4), format version (big-endian u16, 1),
reservation model (big-endian u16, 1), then generation, actual retained bytes,
reserved automatic growth and primary-message count (four big-endian u64s), and
a 32-byte SHA-256 digest. The digest covers
`switchyard retained usage v1\0 || exact usage key || preceding 40 value bytes`.
It detects accidental corruption and cross-owner substitution, not hostile
forgery or authority. Generation must be nonzero and match the supplied owner.
An empty owner has zero actual/reserved/count; nonempty usage requires positive
actual bytes and cannot claim more messages than actual bytes. Combined
commitment must fit u64. Unsupported versions/models,
wrong size/checksum, stale generation and impossible/overflowing totals refuse.
There is no implicit migration or backwards-writer compatibility claim.

## Owner image and writes

Before each owned preparation, owner-local paged scans validate the finite
parent and exact shadow, live metadata/generation, usage and recomputed totals,
canonical messages, exact forward/reverse companions and allocation frontiers.
Parent/DLQ sequence claims are exclusive under the parent's frontier; lock
tokens are endpoint-local. Mixed legacy and isolated rows, missing usage,
unsupported scopes, orphan/stale companions and destination collisions refuse
without repair. Paging bounds individual reads, not total work or hostile-value
allocation.

The physical image supplies a private logical read view to the ordinary
dispatcher without raw fallback or a second evaluator. Complete affected
before/final images and activation old/new-sequence provenance drive one
finalizer. Counter, usage and Clock publication follows all proofs in one
atomic apply; indexed application includes its F1 checkpoint in that batch.

Unbound `CreateQueue` inside V11 commits live catalog generation, both fenced
profiles and zero usage with Clock. Finite `UpdateQueue` keeps the generation
and checks the new limit before any profile change. Existing non-finite or
historical finite queues cannot change mode or enter this ledger. A retired
ordinary name with legacy allocation counters also refuses finite creation;
the sequence/lock frontiers are never reset or copied.

Single, batch and scheduled sends charge the full encoded candidate and
automatic headroom. Over-limit batches publish no domain rows, counter, Clock,
or broker wakeup; corrected retries get the same next sequence slots. AMQP
quota refusal is `amqp:resource-limit-exceeded`; per-message/link size refusal
is `amqp:link:message-size-exceeded`.

Abandon, defer and application-DLQ replacements and sparse patches first validate
the original held authority, then check the rewritten **still-locked**
candidate against the existing aggregate. This precedes abandon's TTL-delete,
TTL-DLQ, or max-delivery branches; a small final image cannot mask an oversized
rewrite. Application DLQ also proves the final reason/description and shadow
future reserve. The two hypothetical proofs replace the same original
commitment and are not billed together. Refusal preserves lock/message bytes,
delivery count, companions, counters, usage and Clock.

Ready and Deferred lock origins stay distinct. Activation replaces a scheduled
placeholder with a new sequence and rebased TTL under its automatic commitment.
Ready TTL and deferred TTL retrieval keep their existing delete/DLQ policies;
locks suspend expiry until settlement, abandon or lock expiry. Removal APIs
are unchanged.

## Ordinary writer and recovery fences

Every direct or bound command preflights the selected parent and exact shadow
before Clock or handler preparation, including Complete, held locks,
session-state writes and empty timer maintenance. Missing, malformed,
stale or mismatched usage and ownership refuse. A valid new owner also
refuses through normal APIs. Usage or isolated rows without the new profile
pair refuse without rebuilding or relabeling. Such errors do not checkpoint
as successful commands. Unrelated queues do not acquire a global owner-health
gate and remain usable.

Bound scope mismatch still precedes every read. Point-only profile/usage
preflight identifies new ownership before the legacy binding reader. Stale or
corrupt legacy authority keeps its scan-free refusal; a successful legacy
binding runs the full owner-local orphan check. The proposer does this before
host-time or persisted Clock selection, and the state machine rechecks under
the same exclusive writer. Watchers get permits only for successful outcomes.

Old profile-dependent handlers refuse V4 or cannot find the entity. Old raw
prefixes cannot find isolated rows, including counters, held locks, and
session records; Complete cannot locate the primary. ExpireMessages and
ExpireSessionLocks may successfully report empty maintenance, but stage no
owned rows or Clock. Incomplete or corrupt isolated indexes do not authorize
unprefixed repairs. All mutable owned rows must stay isolated; raw/cloned
StateStore writers require external exclusion. Removing ownership fences by
raw corruption is not a supported downgrade.

Ordinary recovery/indexed open refuses new profiles or tags `12`/`13` before
writes. Snapshot catalog/full-state validation, capture and installation
refuse rather than discard reservations. Ordinary replay refuses committed
V11 in complete preflight, before applying any prefix. The explicit offline
V2-to-V3 upgrade checks even incomplete profile-only capacity fixtures before
changing the marker. Old raw storage can open outer format 3; this is an
owner-local fence, not a blanket old-binary open prohibition. Supported
non-finite bytes do not change. Checksums detect accidental corruption and
cross-owner substitution, not forgery or authenticated authority.

## Typed replay and execution custody

Typed replay requires its V11 scope and retained authority to match the live
parent/target/generation. Indexed identity hashes the complete canonical outer
envelope. Exact latest duplicates return read-free `AlreadyApplied`, not a
recovered acknowledgement or outcome. Sealed `TestGenesis` supplies the exact
conservation baseline; the indexed admission opener instead starts empty and
applies creation as a real original without seeds or a fabricated checkpoint.
Reopen validates the owned image and checkpoint. The unindexed harness refuses
F0/F1 ownership.

Typed test replay uses the ordinary total committed-schema preflight and advance
core; all committed originals, including applied history, validate before any
prefix executes. Only a privately minted healthy capacity refusal checkpoints
an over-limit send, rewrite, or resize without domain effects. A deterministic
per-message size refusal also checkpoints, with its own error. Missing/corrupt
usage, incompatible formats, and accounting overflow/underflow do not advance
the checkpoint. Failed or panicking apply attempts retire the owner; reopen
resolves the actual durable image without assuming rollback.

The test Broker requires a concrete validated test proposer and Clock, using the
same owner loop as ordinary spawn with captured request, delivery and session
authority, notifications and original joins. Staged native receive-delete
commits PeekLock first; only actual successful Complete refunds the charge.
Size refusal, detach or registry cleanup retains durable message/lock and charge.
Deferred response sizing likewise retains pending locks, and per-message
Complete is not whole-response atomic deletion.

Unanchored test lifecycle replay does not authorize V11 anchors, snapshots,
compaction, generic recovery or offline upgrade. Production activation requires
a coordinated creation/admission and recovery matrix, validators, retained
original identity, and atomic publication.
