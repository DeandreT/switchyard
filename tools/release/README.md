# Switchyard Linux development package

This archive contains `switchyard` and `switchyardctl` for Linux x86-64 with
the GNU loader and glibc. `BUILD-INFO.txt` identifies the source commit and
toolchain and lists each binary’s ELF dependencies and newest required glibc
symbol. This is not a static binary or a claim of compatibility with every
distribution. Rust and `protoc` are build-time tools only.

Keep the downloaded archive and `SHA256SUMS` together. Run
`sha256sum --check SHA256SUMS` before extracting the archive with `tar -xzf` and
entering its directory. Check the executables with `./switchyard --help` and
`./switchyardctl compatibility`.

Start an empty local development AMQP node with:

```sh
./switchyard --mode development --storage memory --voters 1
```

This listens on `127.0.0.1:5672` with administration disabled. Native
administration needs an explicitly configured HTTPS listener; the CLI needs
the endpoint, namespace, a CA file and a Manage JWT file. The [server guide]
and [CLI guide] document those settings. No credentials are included.
Production startup remains refused.

[server guide]: https://github.com/DeandreT/switchyard/tree/main/crates/server#configuration
[CLI guide]: https://github.com/DeandreT/switchyard/tree/main/crates/switchyardctl

## Attaching assets to a GitHub Release

For a separately approved preview, select an existing version tag (for
example `v0.1.0-alpha.1` for workspace version `0.1.0`) and an existing draft
Release for it. The tagged source must contain `LICENSE` and the package
instructions and notices under `tools/release/`; earlier commits without
these files are not supported. On `main`, manually run **Linux release
package** with the tag and the draft's numeric Release ID from GitHub's
Releases API. Leaving the ID blank only builds and verifies. The workflow
resolves the tag to its commit, builds that commit, and verifies the downloaded
archive on a separate Ubuntu 24.04 x86-64 runner. PR archives use a `-ci`
version and are not for release.

The attachment job uses the verified archive and `SHA256SUMS` as data. It
checks that the selected Release is still a draft for the exact tag and that
the tag still resolves to the commit in the archive. It skips existing
byte-identical assets and uploads only missing ones; a name collision or
unverifiable digest stops the job without replacement. After a partial
upload, rerun only the failed attachment job in the same workflow run to reuse
the original verified files. A fresh build may produce different bytes.
Do not retarget or publish the draft while attachment is in progress.

GitHub Release events do not drive this job, so attachment works before
publication, including for a draft prerelease. Verify both attachments
before separately authorized publication, especially with immutable
Releases enabled. The workflow does not create or publish a Release or tag.
