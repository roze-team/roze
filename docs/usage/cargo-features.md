# Cargo features and upgrades

Roze keeps its existing build helpers and Toasty outbox adapter enabled by
default. Applications can opt out independently. Apply the settings to the
existing dependency declarations so all services keep their pinned revision.

| Package | Default feature | When to keep it | What remains with defaults off |
| --- | --- | --- | --- |
| `roze-grpc` | `build` | A build script calls `roze_grpc::build::compile` | Runtime router, server and client APIs |
| `roze-transaction-sql` | `toasty` | Code calls `enqueue_with_toasty` or uses a Toasty transaction | SeaORM outbox with PostgreSQL and MySQL |

## Upgrade an existing workspace

1. Inspect application code and build scripts for the APIs above. Move shared
   Git declarations into `[workspace.dependencies]` without changing their
   URL or revision. Set `default-features = false` for each unneeded adapter.
2. Use `roze-grpc.workspace = true` or `roze-transaction-sql.workspace = true`
   in consuming packages. A service that needs Toasty can declare
   `roze-transaction-sql = { workspace = true, features = ["toasty"] }`.
   A legacy build script can request `features = ["build"]` in its
   `[build-dependencies]` entry for `roze-grpc`.
3. Upgrade all Roze Git pins together to a revision containing the feature
   switches. Older revisions with mandatory dependencies still compile them
   even when default features are disabled. Review the lockfile diff.
4. Run `rozectl` with `--update`, inspect the generated changes, and verify
   the service and workspace separately. A dependency enabled elsewhere in
   a workspace build may also be active in the selected service.

```sh
cargo tree --locked -p SERVICE --edges normal --prefix none
cargo tree --locked -p SERVICE -e features -i roze-transaction-sql
cargo check --locked -p SERVICE --timings --target-dir target/check-cold
cargo test --locked -p SERVICE
cargo check --locked --workspace --all-targets
```

Use a fresh target directory for each cold measurement. Keep the toolchain,
source, lockfile, job count and machine load comparable. Record the total and
fresh units from Cargo's timing report. A check measures type checking and
build scripts. Measure final linking separately with `cargo build`.

## Debugging and rollback

The Roze workspace omits external dependency debug symbols in development.
Workspace members keep their normal debug settings. Cargo tests inherit the
development profile. To inspect a dependency, add a specific package override
to the root manifest, for example `[profile.dev.package.tonic]` with
`debug = 2`. Remove the wildcard profile override to restore Cargo's development
defaults for every dependency. Release settings are independent.

To roll back adapter selection, remove the relevant `default-features = false`
setting and recheck the graph. Restore the previous manifest and lockfile
together if reverting a revision upgrade.
