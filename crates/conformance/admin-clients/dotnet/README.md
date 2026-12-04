# Live .NET administration qualification

Run from a clean checkout with the repository's Rust toolchain, Python 3.11+,
.NET 10 and the Cargo dependencies already cached. Supply a directory containing
the archived `.nupkg` files for **both** `net10.0` locked graphs from
[`pins`](../../pins), including the [exact approved archives](archives.json).
The runner uses a new private copy of this feed, with locked restores, fresh
project outputs, two Cargo build jobs, the repository's frontend flags, and one
50-minute wall deadline for the whole serial qualification. A stage can expire
earlier. It needs no
package downloads, provisioned namespace or machine trust changes.

```sh
python3 -B crates/conformance/admin-clients/dotnet/qualify.py \
  --head "$(git rev-parse HEAD)" \
  --feed /absolute/path/to/offline-nupkgs \
  --output /absolute/path/to/new-evidence-directory
```

The [plan](plan.json) runs the existing Atom `Program.cs` modes through exact
ignored Rust test selectors over verified, task-owned loopback HTTPS with
fixture credentials. It selects the two approved pins: Service Bus
7.21.0/Core 1.62.0 (`2024-05`) and Service Bus 7.20.2/Core 1.60.0 (`2021-05`).
The ordinary local Fjall fixtures cover queue/topic/subscription definition
Create, Get, Update and opted-in Delete, and rule Create/Get/List/Delete with
typed values. Rule Update replaces an existing actionless SQL `$Default`
and checks routing on that subscription. Rule List exercises a real
`100 + 1` boundary. The isolated
finite topic fixtures cover Create/Get/Update and the explicit `definition-only`
topic List, with exact native quota/empty usage and durable reopened profiles.
Stock definition and runtime collections are separate SDK calls: queues and
subscriptions on the ordinary owner and topics on the finite owner. These
collections and the tested enriched singleton reads refuse; no runtime metrics
are implied by the marked definition feed. Each fixture checks its selected
durable effects or absence after joining its original owner.

Keep `run`, command exits and logs, `source`, `archives`, `native-artifacts`,
`prelaunch`, and `verified` with the approved output DLLs. These receipt files
contain JSON. The verifier requires each exact test's natural
success, actual HTTPS response statuses and request order, and matching
nonce-bound launch, loaded assembly, completion and child exit records. This
qualification is opt-in, separate from Sift, the AMQP data matrix, and general
native administration qualification.
