<!--
Keep one cohesive, independently reviewable increment per PR. See CONTRIBUTING.md.
Link the tracked issue below:
- `Fixes #N` when this PR completes the whole issue;
- `Part of #N` for one piece of a larger effort.
Attach any screenshots or recordings directly in the PR description; never commit
images, recordings, or raw logs to the branch.
-->

## What and why

<!-- Explain in plain words what was wrong or missing, what happens now, why
     this approach, and what nearby behavior stays out of scope. Link `Fixes #N`
     or `Part of #N`. Skip file lists and commit-by-commit narration. -->

## Affected surfaces and contracts

<!-- Crates, runtime paths (`switchyard` AMQP TCP/TLS/WSS, native gRPC/h2 admin,
     Atom HTTPS, `switchyardctl`, Memory/Fjall storage, opt-in cluster/consensus
     components), persisted formats, wire or protobuf schemas, and compatibility
     docs touched. Note which paths were exercised vs untouched or unsupported. -->

## Verification and limits

<!-- Summarize checks run for the current PR head and their outcomes, plus any
     skipped gates (including skipped runtime builds on docs-only PRs) and
     remaining limits. Formatting, Clippy, and compilation alone do not prove
     runtime, wire, or persistence behavior. -->

**Live run:** <!-- For changes reaching user or operator runtime behavior, name
the environment, mode/storage/transport, and what you observed (including
relevant refusals, restarts, or reopen behavior). State plainly if no runtime
path changed. -->

**Measurements / visuals (if relevant):** <!-- Comparable before-and-after
measurements on the same setup and workload for performance, memory, or storage
claims; current native screenshots or short recordings attached here for visual
or interactive changes (never mockups). Omit if not applicable. -->

## Known problems

<!-- Write `None` explicitly only when you know of no unresolved defect in this
     PR. Record genuine remaining problems or limitations plainly and file
     separate issues for out-of-scope gaps. -->
