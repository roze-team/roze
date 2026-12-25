# Usage Documentation

This folder contains user-facing guides for running Roze tools and generated
services.

## Guides

- [Project standards](../project-standards.md): repository layout, API/RPC
  project boundaries, generated file ownership, runtime contracts, metrics, and
  verification rules.
- [Requirements vs current architecture](../requirements-architecture-comparison.md):
  maps the 12 core microservice-framework requirements to Roze's current
  modules, gaps, and P0/P1/P2 execution plan.
- [Roadmap](../roadmap.md): prioritized P0/P1/P2 work across release maturity,
  gateway, config center, MQ, governance, generation, docs, and security.
- [Module maturity matrix](../maturity.md): stable contract and independent evidence status
  for each framework area.
- [Stability commitment](../stability-commitment.md): public claim rules,
  stable-module requirements, experimental surface, and MSRV commitment.
- [Production evidence](../production-evidence.md): required long-run,
  failure-injection, and leak-report evidence before long-run runtime claims.
- [Release policy](../release.md): SemVer, MSRV, crates.io/GitHub Release
  expectations, and breaking-change rules.
- [Production checklist](../production-checklist.md): deployment, config,
  governance, MQ, observability, and security checklist.
- [Middleware contract](../contracts/middleware.md): REST middleware config,
  Roze built-in names, adaptive shedding, and generated file ownership.
- [Native HTTP WebSocket contract](../contracts/websocket.md): stable upgrade,
  frame, limits, shutdown, metrics, and `@websocket` generation behavior.
- [Native gRPC routing](../contracts/grpc-routing.md): Roze-owned multi-service
  dispatch without third-party HTTP router dependencies.
- [Client address and trusted proxies](../contracts/client-address.md):
  connection peer injection and fail-closed proxy-chain resolution.
- [Persistent SQL Outbox](../contracts/persistent-outbox.md): PostgreSQL/MySQL
  migrations, transactional enqueue, lease claims, retry, and dead letters.
- [Configuration secrets](../contracts/configuration-secrets.md): environment,
  file, and custom secret providers plus production idempotency selection.
- [Config Center contract](../contracts/config-center.md): source priority,
  explicit keys, validated reloads, listener isolation, and rollback.
- [Logging contract](../contracts/logging.md): structured events, configurable
  paths and date patterns, rotation, gzip compression, retention, and audit
  sinks.
- [Queue/Kafka contract](../contracts/queue.md): provider capabilities,
  `rdkafka-cmake`, ACK/offset behavior, retry, and dead letters.
- [Upgrade guide](../upgrade.md): current generated layout, ownership migration,
  dependency reconciliation, and rollback expectations.
- [rozectl generator](./rozectl-api.md): `.api` syntax, REST/RPC generation,
  SQL/Mongo model generation and inspection, Elasticsearch/OpenSearch/
  Meilisearch search generation and inspection, client SDKs, OpenAPI output,
  Docker/Kubernetes manifests, type mapping, and validator tag support.
  It also documents generated `@maud` server-rendered HTML routes.
- [AI module generation](./rozectl-ai.md): adds a provider-neutral AI runtime,
  agent composition, tools, prompts, optional resumable DAG workflows,
  multi-agent teams, and Roze Search-backed RAG scaffolds to an existing
  generated REST/RPC project without changing the established generators.

## Install rozectl

`rozectl` is the Roze code generator. It is a Rust binary in `apps/rozectl`.

### Install or upgrade from a GitHub Release

Choose a published tag from [GitHub Releases](https://github.com/roze-team/roze/releases).
The following commands use `v1.0.0` once that release is available.
They verify the downloaded archive against `SHA256SUMS`, check the installed
version, and print the path to the previous executable when upgrading.
Set `ROZECTL_INSTALL_DIR` to the existing executable's directory for a custom install.
To roll back, restore the saved executable under its original name.

On Windows x86-64, the installer uses the Cargo bin directory by default and
also works on systems without Rust or Cargo.

```powershell
$tag = 'v1.0.0'
Invoke-WebRequest -Uri "https://github.com/roze-team/roze/releases/download/$tag/install-rozectl-release.ps1" -OutFile .\install-rozectl-release.ps1
Unblock-File -LiteralPath .\install-rozectl-release.ps1
.\install-rozectl-release.ps1 -Tag $tag
```

On Linux x86-64, the installer uses `~/.local/bin` by default. If the active
`rozectl` is already in Cargo's bin directory, it upgrades that installation.

```bash
tag=v1.0.0
curl -fsSLO "https://github.com/roze-team/roze/releases/download/$tag/install-rozectl-release.sh"
bash install-rozectl-release.sh "$tag"
```

Make sure the installation directory printed by the installer is on `PATH`.

### Force update rozectl from Git

To reinstall the CLI from the repository's default branch even when the
version number is unchanged, run this in PowerShell or Bash:

```bash
cargo install --git https://github.com/roze-team/roze.git rozectl --locked --force
```

`--force` replaces the Cargo-installed executable. We recommend `--locked`
to use the dependency versions in the repository's `Cargo.lock`. The command
without `--locked` is still supported:

```bash
cargo install --git https://github.com/roze-team/roze.git rozectl --force
```

If your installed CLI supports `rozectl upgrade`, you can use it directly.
Run `rozectl upgrade --dry-run` to preview the Cargo command.

Check the version on your `PATH` with `rozectl --version`. If you have multiple
installations, use `Get-Command rozectl -All` in PowerShell or `type -a rozectl`
in Bash to see which executable runs first.

### Build from source

For a source install with rustup, select the repository toolchain explicitly
and reuse a persistent build directory on Windows.

```powershell
$buildDir = Join-Path $env:LOCALAPPDATA 'rozectl\cargo-target'
$env:CARGO_NET_GIT_FETCH_WITH_CLI = 'true'
$env:CARGO_BUILD_BUILD_DIR = $buildDir
cargo +1.98.0 install --git https://github.com/roze-team/roze.git --locked --target-dir $buildDir --force rozectl
```

Clone the repository and run the source installer on Linux.

```bash
git clone https://github.com/roze-team/roze.git
cd roze
bash scripts/install-rozectl.sh
```

The installer uses Git for Cargo dependencies, builds with the checked-in lockfile,
and clears the Rust compiler wrappers for its Cargo process. Temporary files and
build outputs use `${XDG_CACHE_HOME:-$HOME/.cache}/rozectl/install`. For a quota-limited
home directory, set `ROZECTL_BUILD_DIR` to a writable volume with available quota.

```bash
ROZECTL_BUILD_DIR=/path/to/build-volume/rozectl \
  bash scripts/install-rozectl.sh --force
```

For development builds, use the Linux and Windows binaries from the
[rozectl CI run](https://github.com/roze-team/roze/actions/workflows/rozectl.yml)
matching your commit.

Use Cargo from an existing checkout on other platforms.

```bash
cargo install --locked --path apps/rozectl
```

During local framework development, you can run without installing:

```bash
cargo run -p rozectl -- --help
cargo run -p rozectl -- api generate example/user.api --out apps/roze-example --roze-source path
```

Verify the binary:

```bash
rozectl --help
rozectl api --help
rozectl rpc --help
rozectl model --help
rozectl search --help
rozectl ai --help
```

If `rozectl` is not found after installation, make sure Cargo's bin directory is
on `PATH`:

```bash
export PATH="$HOME/.cargo/bin:$PATH"
```

Source installation requires Rust and Cargo. Install them with rustup if needed.

```bash
curl https://sh.rustup.rs -sSf | sh
```

## Generated Service Compatibility

Generated REST/RPC service manifests always use `edition = "2021"` directly.
They do not inherit `edition.workspace`, so generated RPC `build.rs` files keep
working when the parent workspace uses Rust 2024.

Generated Toasty dependencies use MySQL/PostgreSQL features by default and do
not enable Toasty sqlite. Roze's SeaORM/sqlx stack still supports sqlite, and
keeping Toasty sqlite disabled avoids `libsqlite3-sys` link conflicts in
generated services that also depend on `roze-db`.

## Verification

The documentation in this folder should stay aligned with the generator tests:

```bash
cargo test -p rozectl -- --skip postgres --skip mysql --skip mongo
cargo test --workspace
```
