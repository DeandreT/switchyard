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

For a separately approved preview, use an existing version tag containing the
packaging workflow. On `main`, manually run **Linux release package** with that
tag. It resolves the tag to its commit, builds that commit, and verifies the
downloaded archive on a separate Ubuntu 24.04 x86-64 runner. The build job's
output is staging; the PR variant uses a `-ci` version and is not for release.

After both jobs pass, download the staged archive and `SHA256SUMS`, verify the
checksum, and confirm that the Release's tag still resolves to the commit in
`BUILD-INFO.txt`. Attach both files to the existing draft Release for that tag
in GitHub. If either name already exists, stop and reconcile instead of
replacing it. For a prerelease, mark the draft as a prerelease before separately
authorized publication. Draft attachment is independent of the Release event;
attach before publishing so immutable releases can be used. The workflow has
no Release write permission and does not create tags or publish releases.
