# Isolated topic accounting records

The standalone topic-accounting format identifies the physical encoded
message and index bytes of parent schedules and subscription copies. It does
not count its own ledger rows or promise a limit on Fjall, journal, or disk
usage. It neither reserves future space nor admits public finite topics.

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

## Durable fence

`TopicChargeFjallStore` creates format **5** (`00 00 00 05`) only in an absent
or empty directory. Existing directories require the exact marker and the
sole metadata record in the normal `meta`/`records` inventory. Journal,
indexed, consensus and protected index records are refused. Ordinary
format 3, consensus format 4 and the protected application marker
`53 59 45 05` are independent profiles; none is converted or adopted.
Generic domain snapshot and indexed/replay readers refuse the new tags.
There is no ordinary `StateStore` handle or live mutation path on the
format opener.
