# Contributing to Switchyard

Keep design and release requirements in [ARCHITECTURE.md](ARCHITECTURE.md),
supported behavior in [compatibility](docs/compatibility.md), and live ownership
and dependencies in [GitHub issues](https://github.com/DeandreT/switchyard/issues).
Use the [documentation index](docs/README.md) to find the relevant contract.

## Issue And PR Workflow

- Create or choose an issue before implementation. For a bug, describe expected
  versus actual behavior and how to reproduce it. For a behavior, protocol, or
  storage change, define scope, exclusions, dependencies, and observable
  acceptance checks first; maintainers decide whether the change fits
  Switchyard. File newly discovered gaps as separate issues instead of expanding
  active work.
- Assign the issue to yourself before starting. Keep issue comments succinct:
  result, next action, or blocker, not a development transcript. Use first person
  (`I`/`me`) when commenting on someone's behalf.
- Use a descriptive branch (for example, `feat/<description>`,
  `fix/<description>`, or `docs/<description>`) and one cohesive, independently
  reviewable PR per increment. Link the issue with `Fixes #N` when the PR
  resolves the whole issue, or `Part of #N` for one piece of a larger effort.
- Plan larger work as dependent small PRs. Merge verified prerequisites first,
  then start the next increment from current `main`; do not merge catch-all
  reference branches or mix unrelated goals.
- Coordinate shared-path ownership before parallel work. Divide tasks by module
  or contract, and do not change another task's inputs during verification.
- Evaluate any advisory review findings on their merits, fix confirmed issues
  within scope, and explain disagreements plainly; maintainers make the final
  decision.

## Pull Request Expectations

Keep pull request descriptions short and concrete so a reviewer can assess the
intended behavior, affected contracts, risk, and verification without
reconstructing your work. Fill in
[`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md) and
attach any visuals directly to the PR description rather than committing images,
recordings, or raw logs to the branch.

- **What and why:** explain in plain words what was wrong or missing, what
  happens now, why you chose this approach, and what nearby behavior stays out
  of scope. Link `Fixes #N` or `Part of #N`. Skip file lists and commit-by-commit
  narration.
- **Affected surfaces and contracts:** name the touched crates, runtime paths
  (`switchyard` AMQP TCP/TLS/WSS, native gRPC/h2 admin, Atom HTTPS,
  `switchyardctl`, Memory or Fjall storage, opt-in cluster/consensus
  components), persisted formats, wire or protobuf schemas, and compatibility
  docs. State explicitly which paths were untouched or remain unsupported.
- **Verification and limits:** keep evidence aligned with the current PR head;
  refresh it after behavior-changing edits or explain why earlier checks still
  hold. Formatting, Clippy, and compilation alone do not prove runtime, wire, or
  persistence behavior. Report skipped gates—including skipped runtime builds on
  docs-only PRs—and remaining limits plainly instead of implying they passed.
- **Live observation:** when a change affects user- or operator-reachable
  behavior (such as server startup or shutdown, AMQP or admin listeners,
  `switchyardctl`, Fjall reopen or upgrade, or client conformance), exercise the
  affected binary or end-to-end client path and note the environment,
  mode/storage/transport, and what you observed, including relevant refusals or
  restart behavior.
- **Measurements and visuals (when relevant):** back performance, latency,
  memory, or storage claims with comparable before-and-after measurements on the
  same setup and workload. If a change affects visual or interactive output,
  attach current native screenshots or short recordings to the PR description
  rather than mockups.
- **Known problems:** leave `Known problems` as `None` only when you know of no
  unresolved defect in the PR. Fix in-scope gaps before marking a PR ready, or
  record genuine remaining issues plainly and file separate issues for
  out-of-scope gaps.

## Development And Verification

Use the dated nightly and components in [`rust-toolchain.toml`](rust-toolchain.toml)
and install system `protoc` when building `crates/admin-api` or checking
protobuf definitions. Cargo uses up to two rustc frontend jobs per compiler via
`.cargo/config.toml`; `-j2` separately bounds Cargo build jobs. Keep platform
linker flags in target-specific Cargo settings so they compose with the frontend
flags. `RUSTFLAGS` and `CARGO_ENCODED_RUSTFLAGS` override both. Reuse compatible
Cargo artifacts, serialize shared builds, and check free space and
target-directory size before large builds and after substantial runs. Never
remove uncertain user files or active build artifacts to reclaim space.

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -j2 -- -D warnings
cargo test --locked --workspace -j2
cargo build --locked --workspace -j2
```

When touching helper scripts, conformance harnesses, or
`proto/switchyard/admin/v1/admin.proto`, run the matching checks as well:

```sh
python3 -m unittest discover -s tools/tests
python3 -m unittest discover -s crates/conformance/tests
protoc --descriptor_set_out=/tmp/switchyard-admin.pb proto/switchyard/admin/v1/admin.proto
```

Run focused tests first and broaden verification with the change's risk.
Protocol/broker changes need relevant client or end-to-end coverage and a
compatibility update; report skipped gates rather than imply they passed. See
the [quick start](README.md#run-locally), [server guide](crates/server/README.md),
[CLI guide](crates/switchyardctl/README.md), [SDK gates](docs/sdk-gates.md),
and the [live .NET](crates/conformance/admin-clients/dotnet/README.md) and
[Sift](crates/conformance/admin-clients/sift/README.md) administration gates for
local startup and opt-in client verification.

The durable-content integration binary runs under an outer process deadline in
CI using `tools/bounded_test.py`. Compile it first with Cargo's JSON artifact
output, then select the exact test target with `--cargo-artifacts` and
`--test-target`. `--nocapture` preserves named setup, operation, reopen and
cleanup phases in the log. `--stacks` attempts a bounded GDB capture on expiry
when GDB and local tracing permissions are available. Missing stacks are not
evidence of a successful diagnostic capture.

This deadline also contains synchronous destructors that an async timeout cannot
interrupt. Expiry always fails the test; killing its owned process group is not
proof of graceful drain and must never authorize reopening its store. Within
the durable fixture, normal reopen waits for the retained listener family and
broker owner to join before opening the directory again.

### Shared Target Handoffs

Opt-in Linux/Python 3.11+ guard: [cargo_handoff.py](tools/cargo_handoff.py).
Initialize only a new, empty external parent with an absent `target` child,
never an existing target/cache. All writers must use the guard and freeze inputs.

```sh
mkdir /mnt/scratch/owned
python3 tools/cargo_handoff.py init --target /mnt/scratch/owned/target
taskset -c 14,15 nice -n 10 python3 tools/cargo_handoff.py run \
  --target /mnt/scratch/owned/target --receipt /mnt/scratch/check-01 \
  -- cargo test --workspace --locked
python3 -m unittest discover -s tools/tests
```

The helper checks Cargo and rustc against the pinned nightly and records
worktree/content/configuration/toolchain fingerprints,
disk headroom, package-scoped invalidation, exact commands and original output.
Changed local packages and owned dependents are cleaned; third-party caches and
retained receipts are not. Interrupted/failed runs force conservative invalidation.
Cargo clean ignores path qualifiers: each owned name must have exactly one
source-less version-4 lock entry matching its explicit or workspace-inherited
manifest version. Same-name registry/git/other-version entries refuse cleanup.
Unmapped inputs (including docs), configuration or Cargo command-graph changes
conservatively clean all approved local packages, trading build time for refusal
to guess which package consumes a shared input.
Ownership or observed active-lock uncertainty refuses, not silently adopts.
The sentinel/guard live in that parent; Cargo alone creates the target and cache
tag on the first run. Preexisting targets and foreign parent entries refuse.
An interrupted initial run requires Cargo-tagged cleanup or refuses; the helper
never creates a cache tag or adopts an older sentinel layout.
Cargo lock probes are advisory and released before Cargo; they cannot exclude
non-cooperating writers. Exit zero is not corpus/coverage certification.
External include/build-script inputs and unrelated environment variables must
remain frozen; the helper does not fingerprint them.
A `build.rustc-wrapper` or `build.rustc-workspace-wrapper` (such as sccache) in
the Cargo home config is neutralized: guarded Cargo runs with the matching
`RUSTC_*WRAPPER` and `CARGO_BUILD_RUSTC_*WRAPPER` variables set empty, and the
receipt names the config file. That file may also hold `[target.<triple>]`
tables with only `rustflags` and/or `linker` (such as a mold linker flag); they
stay in effect and are recorded in the receipt and configuration fingerprint.
A linker is recorded by name and flags only, so upgrading the linker binary
does not invalidate the target; like other external inputs, keep it frozen.
Any other unsupported key there (runners, `cfg()` tables, `rustdocflags`), a
wrapper in repository or ancestor config, or a non-empty wrapper variable
still refuses. The only repository or ancestor `target` settings allowed are
the frontend flags in the repository's `.cargo/config.toml`.
An empty `CARGO_HOME` means `~/.cargo`, as in
Cargo; a relative one, or one naming the repository's or an ancestor's
`.cargo` directory other than `~/.cargo`, refuses.

Run [the tiny fixture](tools/tests/cargo_handoff_fixture.py) on two CPUs with a new
external directory. Its dependency-free library/consumer probes cover older-mtime
A-to-B-to-A and same-root content reversions, with guarded runs and isolated
references. It retains every phase's original output, exact test ID/value and
linked-library/executable proof; only disposable fixture timestamps change.
Raw probes may be fresh, and arbitrary failures are not stale-cache evidence.
Raw phases model plain Cargo and keep the user's configured rustc wrapper.
An identical Cargo fingerprint is not a content proof. A non-reproduction does
not prove universal cache correctness; review source-bound expected test
identities/statuses separately for real workspace gates. Keep real workspace
targets guarded; only this disposable fixture runs controlled raw probes. Never
adopt a preexisting cache to run it.

## Durable Compatibility

Changes to stored keys/values, replicated commands, snapshots, or wire encoding
need an explicit compatibility fence: versions, supported readers/writers,
migration or intentional refusal, and rollback behavior. Do not silently reuse
a key tag or format version for incompatible bytes, or stamp a populated
unversioned store as fresh. Include old/new/corrupt fixtures, persistence/reopen,
and rejection-without-mutation checks appropriate to the boundary. Formats may
evolve; the currently implemented version is not a permanent schema promise.

## Engineering Policy

- Keep the state machine deterministic and independent of networking.
- Production acknowledgement must require quorum durability; local apply is
  not a substitute for the planned replicated write path.
- Parse structured formats with structured parsers; avoid `unsafe` in owned crates.
- Keep production runtime dependencies permissively licensed; do not copy
  proprietary implementations or undocumented reference code.
- Never include credentials, customer messages, or private fixtures.

Contributions are licensed under the [MIT License](LICENSE).
