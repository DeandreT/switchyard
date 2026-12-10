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

## Building and retrieving CI artifacts

**Linux release package** builds and verifies PR archives and, on `main`,
accepts an existing version tag for manual build-and-verify. The archive
includes `LICENSE` and `tools/release/NOTICES.txt` from the selected source
commit and this guide from the workflow's packaging tools checkout. A
separate Ubuntu 24.04 x86-64 runner verifies the archive. Once the verify job
passes, download the archive and `SHA256SUMS` from the run's **Artifacts**.
PR archives use a `-ci` version.
The workflow does not write to GitHub Releases. A dispatch that supplies the
retired `release_id` input is rejected.

The checksum verifies archive integrity; the verify job also runs smoke checks
on the extracted executables. These checks provide neither signature nor
attestation. The next and all future releases require **both GitHub Artifact
Attestations and Cosign keyless signatures** tied to the exact artifacts being
released, by digest. Full signed x86-64 and arm64 package, image, SBOM, and
deployment qualification remains tracked in
[#510](https://github.com/DeandreT/switchyard/issues/510) and gated on
[#53's prerequisites](https://github.com/DeandreT/switchyard/issues/53).
