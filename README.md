# Switchyard

Switchyard is a Rust message broker targeting the Azure Service Bus Standard
messaging model and official clients, without an Azure subscription.

> [!IMPORTANT]
> Pre-alpha. The default development runtime is single-node with Memory or
> Fjall storage. Production startup is refused.

## Run locally

To try Switchyard on Linux x86-64 (GNU/glibc) without installing Rust, download
the unsigned development archive for `x86_64-unknown-linux-gnu` and its matching
`SHA256SUMS` from the
[v0.1.0-alpha.1 prerelease](https://github.com/DeandreT/switchyard/releases/tag/v0.1.0-alpha.1).
The archive contains `switchyard` and `switchyardctl`. From the directory with
both downloads, verify the archive before extracting:

```sh
sha256sum -c SHA256SUMS
```

Then follow the bundled quick start or the release notes.

To run from source with the pinned Rust toolchain:

```sh
cargo run --locked -p server -j2 -- --mode development --storage memory --voters 1
```

This starts an empty AMQP node at `127.0.0.1:5672` with administration disabled.
The [server guide](crates/server/README.md) covers persistent storage, TLS,
TCP/WSS, administration listeners, and shutdown.

## Documentation

- [Compatibility and known limits](docs/compatibility.md)
- [Documentation index](docs/README.md) for operator guides, format contracts,
  and client gates
- [Architecture and production release requirements](ARCHITECTURE.md)
- [Contributing and verification](CONTRIBUTING.md)

## Workspace

| Crates | Responsibility |
| --- | --- |
| `domain`, `storage`, `storage-core` | Deterministic commands and atomic memory/Fjall state |
| `amqp` | Repository-owned framing, sessions, links, SASL, and AMQP types |
| `protocol-amqp`, `server` | Service Bus adaptation, listeners, broker, and timers |
| `auth` | SAS, offline JWT, and verified grants |
| `cluster` | Configuration, journals, snapshots, and opt-in consensus components |
| `admin-api`, `switchyardctl` | [Native entity bindings and handlers](crates/admin-api/README.md) and [CLI](crates/switchyardctl/README.md) |
| `testkit`, `conformance` | Fixtures and client gates |

## License

[MIT](LICENSE). Azure and Azure Service Bus are Microsoft trademarks. Switchyard
is independent and is not affiliated with or endorsed by Microsoft.
