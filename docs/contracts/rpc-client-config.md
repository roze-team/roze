# RPC Client Configuration

## Service Dependency Manifest

The preferred 1.x workflow declares cross-service dependencies once in
`roze-service.yaml`. Both generated API services and generated RPC services can
consume these dependencies. Internal service-to-service dependencies use the
governed RPC client path; do not hand-edit generated client fields or accessors.

For a payment service that calls the order service:

```bash
rozectl service dependency add order \
  --project services/shop-payment-rpc \
  --crate shop-order-rpc \
  --path ../shop-order-rpc \
  --contract ../shop-order-rpc/order.api \
  --etcd-host http://127.0.0.1:2379 \
  --etcd-key shop-order-rpc \
  --timeout-ms 2000
```

The command validates the upstream path crate and contract, writes the
manifest, and immediately synchronizes:

- the `*-rpc` path dependency in `Cargo.toml`;
- non-secret connection defaults in `config/roze-dependencies.yaml`;
- managed RPC client fields, startup connections, readiness registration, and
  accessors in `src/svc/mod.rs`.

The operation is transactional across the manifest and all generated managed
files. If Cargo rendering, dependency configuration, or service-context
generation fails, the previous manifest and managed files are restored. The
same rollback rule applies to `service dependency remove` and a write-mode
`service sync`.

The manifest records the generated consumer kind explicitly:

```yaml
version: 1
service: shop-payment-rpc
kind: rpc
dependencies:
  order:
    protocol: rpc
    crate: shop-order-rpc
    path: ../shop-order-rpc
    target: http://127.0.0.1:4002
    timeout_ms: 2000
```

Use `kind: api` for a generated API consumer. `dependency add` detects the kind
when it first creates the manifest, and `service sync` rejects a manifest whose
kind no longer matches the generated API or RPC boundaries.

The generated dependency config is loaded before the service's `config.yaml`.
The final precedence is:

1. `config/roze-dependencies.yaml` generated defaults;
2. `config.yaml` deployment configuration;
3. `ROZE__...` environment overrides.

This allows production endpoints and deployment-specific values to override
the manifest defaults without putting tokens, passwords, or certificates in
the dependency manifest.

Use these commands for lifecycle operations:

```bash
rozectl service dependency list --project services/shop-payment-rpc
rozectl service dependency remove order --project services/shop-payment-rpc
rozectl service sync --project services/shop-payment-rpc
rozectl service sync --project services/shop-payment-rpc --check
```

`service sync --check` writes nothing and fails when Cargo dependencies,
dependency defaults, or managed `ServiceContext` sections have drifted. The
release pipeline should run it for every service containing
`roze-service.yaml`.

On first adoption, `dependency add` imports existing local `*-rpc` path
dependencies and their named `rpc_clients` configuration. It refuses migration
when an existing dependency has no usable connection configuration instead of
silently removing that client. Once present, `roze-service.yaml` is the source
of truth for managed cross-service dependencies.

## Runtime Configuration

`roze-config::ServiceConfig` supports both a default RPC client and named RPC
clients.

Use `rpc_client` for services that call one upstream RPC service:

```yaml
rpc_client:
  etcd:
    hosts:
      - http://127.0.0.1:2379
    key: user-rpc
    user: roze
    pass: ${ETCD_PASSWORD}
    ca_cert_file: certs/etcd-ca.pem
    cert_file: certs/etcd-client.pem
    cert_key_file: certs/etcd-client.key
  timeout_ms: 2000
```

The same Etcd TLS, mTLS, authentication, token refresh, and certificate
verification behavior is used by both RPC-client discovery and the service
registry. Certificate and key fields must be configured together. Keep
`insecure_skip_verify` false outside controlled diagnostics.

Use `rpc_clients.<name>` for REST or RPC services that aggregate multiple RPC
services:

```yaml
rpc_clients:
  user:
    etcd:
      hosts:
        - http://127.0.0.1:2379
      key: user-rpc
  order:
    endpoints:
      - 127.0.0.1:4002
```

Each named entry uses the same fields and connection-mode rules as
`rpc_client`: select exactly one of `target`, `endpoints`, or `etcd`.

`ServiceConfig::rpc_client_config(name)` returns a cloned named config when one
exists. If the named entry is absent, it falls back to `rpc_client`, which keeps
single-client services simple while allowing generated multi-RPC service
contexts to use names.

`ServiceConfig::rpc_client_config_ref(name)` provides the same lookup without
cloning.

## Generated service dependencies

`rozectl api generate` and `rozectl rpc generate`/`rpc protoc` discover local
RPC service dependencies declared as `*-rpc` path dependencies in the target
service's `Cargo.toml`. The final name segment before `-rpc` is the named client
key, so `shop-catalog-rpc` maps to `rpc_clients.catalog`. REST `.api` imports of
pure RPC contracts declare the same dependency surface automatically.

Generated `ServiceContext` code connects each declared client once during
startup, stores the cloneable client in a framework-owned field, registers an
`rpc:<name>` readiness dependency after connection succeeds, and exposes a
`<name>()` accessor. Client channels are owned by the service context and are
dropped through the normal service shutdown lifecycle.

## Dynamic client stability

Generated clients with `power_of_two_choices` (the default) use dynamic selection
for two or more static endpoints, Etcd and in-cluster Kubernetes discovery.
Direct targets and other balancers keep their existing connection behavior.
For example, a deployment outside Kubernetes can use the following configuration.

```yaml
rpc_clients:
  orders:
    etcd:
      hosts: ["http://etcd-1:2379", "http://etcd-2:2379", "http://etcd-3:2379"]
      key: orders.rpc
    timeout_ms: 2000
```

Set the key to the registered service name. The generated method name and
protocol service name do not override that key. Each dynamic client is scoped
to one upstream. The registry supplies addresses and the client connects
directly to the selected gRPC server.

* Set `ROZE_RPC_ZONE` on API and RPC processes to prefer a matching zone.
  Roze registrations carry the zone as instance metadata. Kubernetes uses the
  EndpointSlice endpoint zone and excludes terminating or unready endpoints.
  Leave the variable unset to consider all zones equally. A retry avoids the
  previous address when another eligible address exists, even across zones.
* Watch updates and periodic lookup results replace the full list, including
  an empty list. The default cache TTL is five seconds. A failed lookup uses
  the last successful list for at most 60 seconds from observation, with a
  one-second cooldown between failed refreshes. Discovery has a 500 ms ceiling
  within the request timeout. Etcd divides 90% of that budget among configured
  hosts so that a stalled first host leaves time for failover. Expiration
  without refresh fails closed.
* To allow cold starts during an outage, set `ROZE_RPC_SNAPSHOT_DIR` to an
  existing private writable directory on persistent storage. Use a dedicated
  directory per deployment and replica, owned by the service user (mode 0700
  on Linux). Only trusted processes may write there since the files determine
  RPC destinations. Without the variable, caching stays in memory. Replacement
  is atomic and an empty result writes an empty snapshot. Never share this
  directory between clusters. Restore rejects malformed, future-dated, expired,
  mismatched or oversized (over 4 MiB) files. Disk errors emit a warning.
* New endpoints start with four simultaneous requests. The warm-up ceiling
  grows linearly to 512 over 30 seconds. A separate per-client, per-address
  concurrency window starts at 64, halves on transport failure, timeout or
  overload, and increases by one after a window of successes (range 1–512).
  Saturation returns `ResourceExhausted` without a transport retry. Cancellation
  releases the slot. Three consecutive qualifying failures open
  the circuit for five seconds. One bounded gRPC health check then competes
  for the single half-open slot. A peer without health support can recover
  through a successful trial request. Business validation errors do not trip
  the circuit. These limits do not grant extra retries or extend deadlines.
* Regenerate RPC server entrypoints with the updated `rozectl` and use the
  matching runtime. On shutdown the server starts deregistration with a
  two-second timeout, waits 500 ms for propagation, then lets tonic drain
  existing requests. Reserve sufficient termination time for these steps and
  in-flight requests. Final cleanup retries a failed deregistration.

### Isolated registry outage drill

Run `cargo test --locked -p roze-rpc --test registry_outage -- --ignored --nocapture`
on a Docker host with `quay.io/coreos/etcd:v3.5.15` already cached. The test
starts a temporary loopback-only Etcd and a local gRPC health service. It
checks failover from a stalled address and automatic probing, stops its own
Etcd, verifies live and restarted clients, restarts Etcd, drains an in-flight
gRPC request, then verifies that another
outage and client restart cannot resurrect the endpoint. It removes the
container on exit. Check the `roze.test=registry-outage` Docker label after
an interrupted run.

### Docker SIGTERM regression

On Unix, `ServiceGroup::start()` listens for SIGTERM and Ctrl+C. Callers of
`start_with_shutdown` continue to supply their own shutdown future. Rebuild
services with the updated runtime and make sure the RPC process receives
the container stop signal (use an exec-form entrypoint).

Shutdown can interrupt pending readiness hooks. Hooks must tolerate cancellation
and drain partially initialized services. The default drain budget is 30 seconds.
Stop hooks and remaining service tasks then share a single 30-second budget,
including when startup fails. Generated Kubernetes and Helm deployments allow
75 seconds in total (5 seconds for preStop, 60 for the runtime and 10 for margin).
Update existing manifests separately and increase the grace period if you raise
either runtime timeout. The workspace CI job runs the Docker regression below.

Run `python3 scripts/rpc-sigterm-smoke.py` on Linux amd64 with glibc, a local
Docker daemon, cached Cargo dependencies, and the local images
`rust:1.98-bookworm` and `quay.io/coreos/etcd:v3.5.15`. The script generates a
temporary RPC project and runs Etcd, a server and a client in an isolated
network namespace with no published ports. It holds an Echo call open,
requests SIGTERM with an eight-second Docker grace period, checks that Etcd
has withdrawn the address while the server is still running, then releases
the call and verifies the response, ordered lifecycle events and exit code.
Docker must report only signal 15. Containers are removed by a unique run label.

## Retry Backoff And Deadlines

Generated RPC clients pass the inbound `roze_context::Context` into the shared
retry executor. Retryable failures use exponential full-jitter backoff: attempt
`n` samples a delay from zero through
`min(backoff_ms * 2^(n-1), max_backoff_ms)`. The process-level retry budget is
isolated by service and method.

Every logical generated-client call also carries a request-level remaining
retry budget in `x-roze-retry-budget-remaining`. If an inbound context has no
budget, the first governed RPC client initializes it from the effective
`max_attempts - 1`, capped at 64. Clones and forks of the same Context share
one atomic budget. A credit is consumed only immediately before a real retry;
the initial attempt, a retry rejected by deadline/cancellation, and a retry
whose backoff never completes do not consume one.

Generated clients do not copy the full remaining value into concurrent
downstream calls. Each attempt atomically delegates at most half of the
currently available credits into an isolated child Context, retaining credits
for an upstream retry. Generated RPC success responses and Roze error statuses
return the child's unused credits. The caller restores at most the amount it
delegated; a missing response loses the delegation conservatively, and a
malformed or inflated downstream value cannot mint credits. This ownership
transfer keeps the sum of local and concurrent cross-process budgets bounded.
Oversized inbound values are capped at 64.

Before sleeping, the executor rejects a retry when its sampled delay would
consume the remaining deadline. It checks cancellation before and after the
sleep, and `roze_resilience_decisions_total` records `attempt` only immediately
before a real retry call. Budget exhaustion, deadline exhaustion, and
cancellation use the bounded decisions `budget_exhausted`,
`request_budget_exhausted`, `deadline_exhausted`, and `cancelled`.

The following manual flow remains available for projects that have not adopted
`roze-service.yaml`:

```toml
[dependencies]
shop-catalog-rpc = { path = "../shop-catalog-rpc" }
```

```yaml
rpc_clients:
  catalog:
    endpoints:
      - 127.0.0.1:4002
```
