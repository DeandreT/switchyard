# Namespace Encryption Contract

Design for [#45](https://github.com/DeandreT/switchyard/issues/45). Current
stores, recovery tools and startup behavior are unchanged.

## Non-Serving Envelope Fixture

The storage feature `namespace-envelope-fixture` has an isolated Memory/Fjall
owner and ephemeral wrapping keys. Only test code adapts it to local F0/F1/F2
persistence. It cannot be opened by the ordinary stores, registered with a
driver, or exported through the legacy snapshot path. It deliberately refuses
anchors. It leaves physical index keys unchanged and does not qualify a
protected serving profile or existing data. Reserved wrapped-key inventory also
blocks ordinary Fjall open if the fixture's marker is relabeled as format 3
or removed.

Fixture profile `0x53594501`, envelope version `1`: version (one byte),
wrapping-key version (nonzero big-endian u64), data-key ID (32 bytes), nonce
(four zero bytes and a big-endian u64), big-endian u32 plaintext length,
ciphertext of that length, and a 16-byte GCM tag. Record associated data starts
with `switchyard/fixture/record/v1` plus NUL, then the big-endian profile,
length-prefixed namespace, 32-byte logical store ID, family byte, length-prefixed
physical key, and (for entity rows) length-prefixed target and owner, kind byte
and big-endian u64 generation. The exact envelope header follows these fields.
Length prefixes in associated data are big-endian u32.

Each writer epoch generates a new random 256-bit data key and key ID. The
inventory durably wraps the data key before use. HKDF-SHA-256 derives a one-use
AES-GCM wrapping subkey with a distinct label and scope/version/ID binding.
Verify the inventory and records before opening a writer. Per-epoch limits are
2²⁰ seals and 1 GiB of authenticated input including tag overhead. The separate
fixture budgets are 4 KiB per key, 4 MiB per clear value (plus 73 envelope bytes),
4,096 rows or mutations, 32 MiB of framed records or staged mutations, and
64 inventory rows. These are logical fixture budgets, not filesystem or
allocator limits.

Fjall fixture create, read-only recovery and writer-epoch activation can take
local injected wrapping operations. The owner requests the exact authorized
version with the canonical namespace, profile, store ID, and data-key ID as
associated data. The provider authenticates the 48-byte wrapped data key;
the owner receives only the data key, never the wrapping key. Unavailable
versions and integrity failures refuse without creating a writer, changing
inventory or records, or falling back to another version or plaintext. The
local ephemeral-key entry points use the same encoding and can reopen
compatible images in either direction. The rotating fixture extends these
operations with signing and verification of the existing scoped control and
local image tags. The store owns the canonical encoding and pin/version
changes; neither the wrapping key nor the derived MAC key is passed to it. The
store verifies the retained tags and publishes a new active version and its
wrapped writer key in one local batch. These seams use the existing fixture
formats and do not connect to an external provider.

## Non-Serving Protected Index Fixture

The `protected-index-fixture` domain feature uses fixture profile `0x53594502`
for one independently selected fresh queue generation. The normal domain
duplicate and session handlers run over a private view; callers cannot use it
as a serving `StateStore` or a legacy snapshot source. Its indexed apply retains
the original proposal identity. It does not attach to F0/F2 or adopt either
plaintext or envelope-only directories. It verifies the independently supplied
index secret against an authenticated epoch record before a writable reopen.

The HMAC-SHA-256 input is `switchyard/fixture/index/v1` and a NUL, followed by
the big-endian u64 index version, purpose byte, and length-prefixed canonical
namespace, entity and exact ID. Length prefixes are big-endian u32. Purpose
1 is duplicate history and 2 is sessions. The exact ID is inside the
authenticated value (big-endian u16 length, ID bytes, then original value).
Duplicate and session deadline keys sort by big-endian deadline then token;
ready keys group by fixed-width token and sort by sequence within each group.
Next-available acquisition walks groups in token order, preserving the
existing bounded skip over a held group's backlog. It does not expose the
plaintext profile's raw-ID ordering between groups.

Key-only scans only enumerate candidates. The private view authenticates the
chosen row, checks exact ID and token, and checks the matching message, session
or duplicate companion before the existing handler uses it. A stale duplicate
expiry can be removed without removing the authenticated newer lookup. All
normal profile-3 key bytes, lookups and recovery remain unchanged.

## Non-Serving Rotation And Restore Fixture

The Fjall rotation fixture uses separate profiles `0x53594503` (local log and
replay) and `0x53594504` (tokenized indexes). An injected in-process provider
supplies ephemeral wrapping keys by exact version. The authenticated control
record binds the active version and retained-image pins to the trusted scope.
Selecting a higher version commits the new control and wrapped writer key in
one synchronous batch before any new record can use that version.

Recovery authenticates all retained records and loads required versions
before a logical owner can enable a fresh writer epoch. Rewriting visits at
most four ordered records per call; a restart can begin at the first key and
skip authenticated rows already at the active version. The rewrite preserves
physical keys and exact original logical bytes, so index tokens, proposal
identities and replay frontiers do not change.

An opaque local image binds its ordered ciphertext and required inventory.
Capture durably pins the required versions before handing the image out; it
can be released only by consuming its handle. An empty same-scope restore
verifies the image, keys and caller-supplied logical checks before publication.
Old-version inventory can be removed from an owner only after no live row or
retained image pin still references it. This local gate does not revoke keys
globally across independently owned stores. Restored writers allocate fresh
data keys. There is no production provider, portable archive, index-secret
replacement, or serving integration.

## Non-Serving Local Application Composition

The `protected-application-fixture` cluster feature uses profile `0x53594505`.
One exclusive Fjall owner holds the protected queue indexes and the existing
F2 local commitment, F0 original/frontier, and F1 applied checkpoint. It
accepts ordinary queue creation and unscheduled raw-body sends on one fresh
queue generation. Before accepting one outstanding exact original and its
independent F2 context, it conservatively reserves space for all projection
phases. The local commitment receipt is separate from an application outcome.

Recovery authenticates the bounded image, verifies index companions and
domain state, and compares every retained F0 original to its committed F2
bytes. It checks the F1 original digest before starting a fresh writer epoch.
An interrupted projection can resume from F2 or F0; domain effects, Clock and
F1 still commit in one batch. The owner rejects unsupported profiles, scope,
keys, anchors and inconsistent frontiers. No transport or server uses it.

### Offline Rotation Of Retained Application State

`RotatingProtectedApplication` uses the separate rotating form of the
application fixture profile (`0x53594507`). It authenticates the required
wrapping versions and validates retained F2/F0/F1 and indexes before activating
a new writer epoch. Interrupted re-encryption can leave a readable mix of
versions. After reopen, restart the bounded scan from the beginning; rows
already on the active version are skipped. Rewriting preserves F2 originals
and context, F0 payloads, F1 identity, and the index epoch. Missing historical
or active keys refuse recovery without publishing an epoch or applying pending
work. The owner stays exclusive and offline; no existing profile is migrated
or admitted to a new peer mode.

## Non-Serving Protected Peer Admission

The `protected-peer-fixture` cluster feature models authenticated connections
with independent ephemeral pairwise HMAC keys. The three independently opened
application owners must occupy their configured voter positions. Each direction
authenticates the fixed group/voter identities, protected store marker,
group-scoped index epoch commitment, and both fresh challenges. A partial or
incompatible round cannot exchange originals. Index secret bytes never enter a
transcript.

The admitted fixture retains exclusive borrows of all three owners. An original
and its independent F2 context are authenticated for one direction and round;
the destination requires its exact next ordinal before local persistence.
This is in-process evidence for the compatibility gate, not authenticated
production transport, quorum, or automatic reconfiguration. Ordinary TCP
peers do not negotiate this fixture protocol.

## Non-Serving Protected Raft Over Loopback

The same feature exposes `consensus::driver::application::protected::bind_group`.
It opens three exclusive protected Fjall directories at fixed loopback voter
addresses. Before it returns any proposal handles or resumes application
projection, all six directed connections on the bound listeners authenticate
the group, voter identities, opened profile, and confirmed index-secret
epoch. Every subsequent retained TCP connection repeats the challenge
exchange and authenticates its exact Raft frame before dispatch. The complete
set is required at each group open; after admission, connection loss follows
normal Raft quorum behavior.

The existing Ready path persists exact F2 entries and independent contexts.
Committed application originals project to F0; domain effects, Clock and
F1 still commit atomically through the indexed writer. This fixture admits
ordinary queue creation, unscheduled raw-body sends, and named session
acquire and release on one queue generation. Session commands need an
original bound to the live queue; release also checks the original hold.
On an ordinary, non-session queue, the fixture also accepts bound peek-lock
receive and completion of the exact sequence and lock token. Wrong or
missing queue authority and unsupported session delivery operations are
refused before proposal. A wrong token or expired lock on an otherwise
valid completion is an indexed refusal.

The retained group accepts a single bound, immediate AMQP `SendContent`
on that ordinary queue. V9 (`AmqpTextIds`) and V21 (`AmqpQueueGroupId`)
retain the original envelope and derive the V3 filter projection. Only V21
treats a group-id as ordinary queue metadata; V9 with a group-id still
produces an indexed session refusal. Malformed content also produces an
indexed refusal. A derived schedule, a V21 transfer without a group-id,
legacy or raw content and batches fall outside this admission path.
The group checks the live queue at proposal and apply. Ready checks the
original without assuming earlier entries have already created the queue.

The encoded filter projection may occupy up to twice the original AMQP
length plus 128 KiB. The 4 MiB retained log and 48-entry ceiling therefore
allow 20 MiB for F2, F0, original message bytes and proportional projection
space, plus 6 MiB for projection slack. The remaining 6 MiB covers framing,
metadata and bounded indexes. Finite queue capacity remains unsupported.

The retained group also admits bound raw-body scheduled sends, cancellation
by placeholder sequence, and explicit activation on that ordinary queue
when duplicate detection and finite TTL are disabled. Activation uses the
original's timestamp; an early request leaves the schedule pending. Each
due placeholder is removed and assigned a new ready sequence in the same
indexed apply. A stale cancellation is an indexed refusal. There is no
autonomous timer in this group.

It has bounded, uncompacted retention. Reopening the group
recovers the on-disk images and authenticates the voter set again before
starting new writer epochs.

The same retained group also accepts version-bound wrapping operations per
voter. On reopen it validates each existing inventory and retained image
read-only before authenticating the full group. A missing required wrapping
version during that pass leaves all voters without a fresh writer or recovery
projection. Existing concrete-key callers still open the same profile.

The fixture authenticates loopback frames without encrypting them. It uses
injected ephemeral pairwise keys and has no serving adapter or production
startup path.

### Restarting A Rotating Retained Group

The separate rotating application profile (`0x53594507`) can be opened
explicitly by the non-serving retained loopback group. Stop and drop every
driver before using the stopped-voter maintenance opener, which holds all
three voter stores exclusively while working on one voter. A rewrite can
leave authenticated records under both wrapping versions; each voter must
reopen with every required key, validate its logical state, and have room
for a new epoch before the group can activate writers or replay. The
authenticated peer compatibility field binds the index epoch and the
persisted active wrapping version for this profile. Both fixed and rotating
retained peers use compatibility version 2 so older readers cannot join
before or after a content send. Upgrade the whole group together. Storage
profiles and the separate in-process peer fixture stay unchanged. An older
retained reader rejects a log containing these originals on reopen.

The [rotating fixture][rotating-reopen] accepts per-voter rotation operations
for creation, stopped maintenance and reopen without taking custody of a
wrapping key. Creation requires one agreed active version and initializes
each empty directory separately. A later failure can leave earlier stores
initialized. During stopped cutover, supply each voter's current version;
maintenance validates all three stores before activating the selected voter.

Keep the group stopped and supply operations for every retained version on
each voter. After `rotate_to`, follow `rewrite_page` cursors to completion;
after interruption, restart at the empty cursor to skip already rewritten
rows. Rewriting alone leaves old wrapped keys in the inventory. Call
`StoppedRotatingVoter::retire_fixture_version` separately on each voter while
its old operations are still available. Active versions, live references and
image pins block retirement. Success removes only that voter's local inventory
for the version. It neither revokes a provider key nor establishes that other
stores or backups can do without it. Retain the independent index secret and
its version across the cutover.

On group reopen, after validating every
store and authenticating all voters, the group verifies each retained control
tag again and stages every new wrapped writer key. If an operation is refused
during staging, the group publishes no writer epochs and does not replay
committed work. Once staging succeeds for all voters, the group publishes each
epoch atomically in its own directory before replay begins. A disk failure
during publication can leave earlier directories updated.

The [operation-only group test][rotating-test] in [#530] reopens stopped voters
in the same process with the same in-memory `IndexSecret`. A late wrapping
refusal leaves all three stores' `meta` and `records` entries unchanged in that
test. The storage-only mixed-version exchange in [#529] checks reopen in both
directions with local fixture wrapping keys. Neither qualifies a protected-index
reopen after process exit, external key custody, or serving startup.

The [cold-reopen fixture][cold-reopen] independently holds disposable key
material across a writer process's exit. A new process supplies it to the
same rotating profile's operation-only opener and reads the retained session
index without resubmitting the send. This demonstrates the non-serving
caller-held path; external custody and serving startup remain separate.

[rotating-reopen]: ../crates/cluster/src/consensus/driver/application/protected/rotating.rs
[rotating-test]: ../crates/cluster/src/consensus/driver/application/protected/tests/rotating.rs
[cold-reopen]: ../crates/cluster/src/consensus/driver/application/protected/tests/cold_reopen.rs
[#529]: https://github.com/DeandreT/switchyard/issues/529
[#530]: https://github.com/DeandreT/switchyard/issues/530

## Experimental namespace Fjall owner

The physical storage fixture and opt-in `namespace-catalog-fixture` use
`0x5359_4601` for fresh, non-serving directories. This is an experiment,
with no release format, migration or profile detection. The caller supplies
the namespace and nonzero 32-byte group independently. The profile enters
the existing v1 record, wrapping and rotation contexts. The synthetic
addresses used by storage tests are excluded from the domain catalog.

`meta` contains exactly the four-byte big-endian `format_version` and
`switchyard/fixture/key/namespace/v1`. The latter stores 1–256 append-ordered
entries followed by the existing 32-byte rotation tag over all entries.
Each entry holds the v1 40-byte key reference (big-endian nonzero u64 version,
32-byte ID) and 48-byte wrapped key. References are unique and versions
never decrease. The last version selects the scoped tag operation. Even an
empty store requires the complete authenticated inventory. A marker alone
after interrupted creation cannot be reopened or adopted.

Before publishing a writer, recover every exact historical key, authenticate
all `records` in pages of eight, and check logical bindings. Both consumers
look up authenticated owner rows directly because runtime rows can sort
first. The owner checks lengths on Fjall's returned buffers before making
owned copies and processes one row at a time within each page. These limits
do not bound Fjall's internal reads. Ordinary reopen requires the exact
active version. Only an explicit rotation on a stopped store can select
a higher version, and must also name the current version. Both append one
fresh epoch and synchronously replace the signed inventory.
Full inventories refuse writable reopen. There is no pruning or restore.

Each synchronous record batch admits at most 256 mutations and 8 MiB of
physical keys and framed values, counting repeated keys and deletes. The
owner tracks no per-row size map or whole-image total. Existing v1 key,
value and epoch limits apply. Failed staging burns allocated nonces;
ambiguous publication retires the writer. Existing fixtures retain their
own limits. This experiment supplies no domain command or export interface.

### Queue catalog recovery

The domain feature `namespace-catalog-fixture` exposes
[`QueueCatalog`](../crates/storage/src/encryption/namespace/catalog.rs) for
inserting a trusted queue pair and looking up its confirmed scalar facts by
primary path. The caller supplies the namespace, group, exact active wrapping
version and key operations. Reopen also works for an authenticated empty group.
The adapter accepts up to 2,048 primaries, with at most five scalars per pair
and 128 clear bytes per scalar. The physical fixture's budgets still apply.
The `storage` catalog fixture uses the same `domain-scalars` types and codecs as domain. Both
crates expose the same typed catalog. Callers cannot supply a validator,
receive a plaintext row stream or insert encoded records.

Each insert atomically stores the live primary head (`0x11`), both canonical
queue configurations (`0x01`) and optional allocation counters (`0x02`).
The supplied generation can reflect a recreated queue. This adapter cannot
replace a retained owner. Routing paths remain visible. During recovery the
exact primary head authenticates under its catalog address before the adapter
uses its generation to open either target. A DLQ has its own target and shares
its parent's authority. Recovery retains bounded decoded facts across pages
and checks every owner and exact shadow before preparing the writer epoch.

Absent counters default to `(1, 1)`. Completing the last delivery can leave
advanced frontiers. This ordinary-queue subset requires an advanced sequence
frontier if either endpoint has allocated a lock. DLQ messages keep their
parent's sequence, so only the shadow's lock-token counter advances locally.
Scalars cannot establish past delivery history or prove that a complete
image was drained. A populated domain snapshot requires Clock, which this
projection excludes. It also
excludes finite capacity, duplicate detection, sessions, topics, retirement,
messages, logs and every other row family. Identifier indexes and replicated
content require separate index-secret confirmation before admission. The
fixed generation-one index fixture keeps its own profile and limits.

### Namespace Clock and index confirmation

The opt-in `namespace-bootstrap-fixture` exposes `NamespaceCatalog` and
`GroupIndexSecret` under the domain's `index_encoding::namespace` module.
Fresh experimental profile `0x5359_4602` retains the scalar catalog checks
and physical limits above. Both profiles require their own marker and
authenticated scope. Neither adopts, relabels or repairs the other.

After the native marker, a single synchronous Fjall batch publishes the
first signed inventory and two required v1 encrypted records. A directory
with just a marker is unusable. Even a namespace with no queues requires:

- Clock at `[0x00]`, bound as `Record::Clock`. Its value is the canonical
  domain encoding of `Timestamp` (version 1, then postcard milliseconds).
  It starts at `UNIX_EPOCH`. A typed queue seed writes its nondecreasing
  timestamp and the complete new pair in the same batch.
- Index confirmation at `0xf3 || "switchyard/index-epoch" || NUL`, bound as
  `Record::Owner`. Its value is the independently held nonzero index version
  (big-endian u64) and a full HMAC-SHA-256 tag. The existing index v1 input
  uses purpose **4**, the canonical namespace, an empty entity field and the
  32-byte group as the last field. All three fields retain their big-endian
  u32 lengths. No queue is selected. The caller supplies the independent
  32-byte index key on every open; the store cannot recover it.

Before preparing a new writer, authenticate both records, require canonical
Clock bytes, verify the exact index authority and complete catalog checks.
Ordinary reopen requires the current wrapping version. Explicit stopped
rotation checks the same index authority and Clock before appending a writer
under a higher wrapping version. It leaves all records unchanged and still
requires all historical wrapping versions. There is no index rotation,
command admission, token storage, replication or serving integration.

## Threat Model

The protected profile protects retained bytes from a reader or modifier of the
storage media who has no namespace keys. All logical record values in a protected
store are authenticated and encrypted, including message bodies and properties,
copy overlays, scheduled and dead-letter records, session IDs and state, lock
tokens, and retained rule/configuration values. Format and key-selection metadata
and the ordered key fields below remain visible. Credential configuration outside
the store is outside this contract.

Protect every durable copy. The [F0 journal](../crates/cluster/src/journal.rs),
including uncommitted entries and any retained anchor original, can hold command
payloads. In the [profile 4 application store](consensus-application.md), F2
also retains proposal data and independent context. Encrypt these values before
persistence, or refuse that composition. A protected owner must match the
original's decoded namespace to its independently bound scope before append
and again before replay. The opaque standalone F0 append path is unsupported.
F0/F2 byte comparisons and F1 applied identity use the original logical bytes
after authentication. Ciphertext and nonces must not enter deterministic apply
or change proposal identity. The physical ciphertext budget includes key/record
expansion and framing; the existing logical limits and effects/Clock/F1 atomicity
still apply.

Ordinary [peer identity](../crates/cluster/src/consensus/identity.rs) does not
bind the storage profile. Protected live replication outside the loopback
fixture remains closed. It requires every voter to verify a common protected
profile and immutable namespace index-secret epoch before exchanging
originals, including uncommitted ones.

Trusted nodes see plaintext during authorized processing. Hosts with access to
keys, online access patterns, sizes and counts, deletion, and rollback of a valid
row or whole image are outside this protection. Row authentication does not
prove index completeness, freshness, or authorization. Encrypted exports,
immutable log archives and authenticated backup manifests belong to
[#47](https://github.com/DeandreT/switchyard/issues/47); committed audit belongs
to [#46](https://github.com/DeandreT/switchyard/issues/46).

## Envelope And Key Availability

- A new, explicitly marked profile binds one independently selected namespace
  and logical store/group to its versioned key inventory. Do not infer mode or
  tenant from row bytes. Use the planned AES-256-GCM with a 96-bit nonce and a
  full 128-bit tag. A bounded, canonical frame contains the envelope version
  (which selects the algorithm), an immutable namespace wrapping-key version
  and data-key ID, the nonce, and ciphertext/tag. Freeze exact bytes, limits
  and fixtures in the envelope increment. Decrypt and authenticate before
  passing the exact original value to its codec, including empty marker values.
- Associated data is a domain-separated, unambiguous encoding of the format
  profile, trusted namespace/store scope, record family and exact physical key,
  and the key reference and envelope version. Runtime entity rows also bind the
  expected target path and authenticated
  [owner path, kind and generation](../crates/domain/src/entity_binding.rs).
  A dead-letter row has its own target and its parent's authority. Bootstrap
  owner rows use their canonical catalog location without a generation in
  associated data; authenticate them before using their generation. Namespace
  controls and log rows bind their own scoped locations, not today's entity
  generation; authenticated proposals retain the original authority for replay.
- Keep wrapped, independently generated data keys in a versioned namespace
  inventory outside the record values, with wrapping bound to the namespace,
  store scope and key ID/version. No raw key on disk, no cross-namespace key
  reuse. Use a fresh data key for each writable ownership epoch, including every
  writable reopen and each replica. Persist its wrapped reference before any
  row can cite it. Under the exclusive writer, use a monotonic nonce counter
  per data key; burn allocations even if a batch fails, and refuse or start a
  fresh key before its documented GCM invocation/data limits. Persisted keys
  from ended or ambiguous writer epochs are read-only. A restored, cloned or
  rolled-back image never resumes a copied writer key or counter.
- Read only with the exact authorized key reference; write only with the
  namespace's active version and a usable writer key. A known required but
  unavailable key is an availability error. An invalid reference, malformed
  frame, wrong key or failed tag is a format/integrity error. Reject unsupported
  versions explicitly. Neither failure is a missing row, a deterministic command
  refusal, or permission to try another key or plaintext. Withhold serving on
  failed recovery validation; stop affected operations without partial effects,
  Clock/checkpoint advancement or a success reply. Preserve the existing
  retirement/reopen rule for ambiguous writes. Keep plaintext and key material
  out of error details and telemetry.

## Ordered Indexes

[StateStore](../crates/storage-core/src/lib.rs) relies on bounded lexicographic prefix
scans and an inclusive resume key. Key-only enumeration has the same exposure;
it cannot authenticate an index marker. Authenticate and check a candidate
against its primary record when required before using it to return a result,
change state, or make a stop/skip decision.

- Keep family tags, namespace/entity paths (including DLQ routing), catalog
  membership/rule names, sequence numbers and deadline/activation prefixes
  visible where [current keys](../crates/domain/src/keys.rs) order or route on
  them. This exposes topology, FIFO order and timer deadlines. Do not put
  secret material in catalog names.
- Replace raw duplicate message IDs in both the exact lookup and deadline
  index with the same full HMAC-SHA-256 token. Use the exact same token to join
  a deadline entry back to its lookup; an old entry must not delete a newer
  duplicate window. Replace raw session IDs in session, session-ready and
  session-lock keys with a token from a separate HMAC purpose. Keep a session's
  rows contiguous, FIFO within its group and a bounded skip past a held group.
  Keep deadline first in timer keys.
- Use a separate versioned namespace index secret shared by replicas, with
  unambiguous purpose, canonical entity scope and exact ID bytes as inputs.
  Tokens leak equality within their scope, including their joins and group
  sizes. Keep exact IDs in encrypted records where needed for recovery and
  candidate validation; reject conflicting IDs rather than alias them.
  Equal-deadline ID ties and next-available session selection use deterministic
  token order in the protected profile. Today's byte order of raw session IDs
  is observable but is not a cross-session FIFO guarantee. Named lookup,
  per-session FIFO and bounds must hold; record the protected-profile order
  difference in compatibility when implemented.

## Restart, Rotation And Restore

Formats 3 and 4, the existing V2-to-V3 upgrade, and
[layout 3 snapshots/install](../crates/cluster/src/snapshot/mod.rs) do not
recognize a protected profile. Start with an empty protected store. Existing
plaintext stores stay on their own profiles; mixed-mode rows, downgrade and
implicit migration refuse. An owner must validate the profile, namespace,
required key set and retained integrity before exposing a writer. Legacy
snapshot/install and tools that export logical plaintext must refuse protected
owners rather than become an escape path.

Publish the new active namespace wrapping-key version durably before writing
with it. Old references remain readable during bounded, restartable
re-encryption: authenticate old bytes, write equivalent bytes under the active
version, and preserve logical order and replay/frontier identity. Serialize
with other writers; interruption must leave a readable mix or fail closed if a
required key is absent. Ordinary data rotation preserves the index secret and
its epoch, so it does not reorder keys. Changing the index secret requires a
separate coordinated profile/epoch rebuild and replay fence; no mixed index
epochs or unbounded dual scans.

A same-scope restore needs matching profile, namespace, and logical store
identity, plus the exact wrapping capability for all required versions,
including those needed by retained inventory and the active rotation control.
A new process cannot use a retained protected index without the same
independently supplied index secret and its version. The wrapped data-key
inventory and authenticated index-epoch record do not recover that secret.
The non-serving [`IndexSecret::from_key_material`](../crates/domain/src/index_encoding/codec.rs)
constructor accepts 32 key bytes and a nonzero version already held by the
fixture caller. Use the same bytes and version at create and reopen. There is
no export or loader: if the caller did not independently retain the original
material, generating another secret at the same version cannot reopen that
index. Missing keys, wrong scope or failed validation refuse before
publication. No old version may be destroyed while still needed by a live
store, retained image or archive.
Restored writers take a fresh data key as above. Local protected-image tests may
use pretrusted artifacts and fixture keys; that does not qualify external backup,
key custody, or production activation.
