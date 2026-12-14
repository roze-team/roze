# Middleware Contract

Roze HTTP middleware is split into two layers:

- Service-wide middleware configured by `rest.middlewares` in `config.yaml`.
- Route-scoped governance and custom hooks declared in `.api` with `@server`,
  `@middleware`, `jwt`, or `signature`.

Generated REST services call
`roze_middleware::apply_common_with_config(route::router(ctx), config)` from
`src/main.rs`. The generated `config.yaml` exposes the service-wide knobs under
`rest.middlewares`.

The common stack always installs request-context propagation when
`CommonMiddlewareConfig.request_context` is enabled (the default). It restores
or creates a `roze_context::Context` from incoming headers and inserts it before
handler extraction, so generated `Extension<Context>` parameters are available
on public routes as well as authenticated routes.

When service-level `auth` is configured, generated startup passes it to the
common middleware. All routes require a valid Bearer JWT except entries in
`rest.middlewares.auth_public_routes`. Verified claims populate subject, tenant,
roles, permissions, and scopes in `roze_context::Context`. Missing, malformed,
expired, revoked, wrongly issued, or wrongly targeted tokens return `401` with
`WWW-Authenticate: Bearer`.

Generated `@websocket` routes are added as method-qualified, fully prefixed
public upgrade routes. This exemption covers only the HTTP upgrade; it does
not establish an authenticated WebSocket session. Application-owned WebSocket
logic must reject business frames until its protocol authentication succeeds.

Client-supplied identity propagation headers are stripped before context
creation by default, including `x-roze-subject`, `x-roze-tenant`,
`x-roze-roles`, permission/scope metadata, and supported Hula identity aliases.
Set `trust_forwarded_identity_headers: true` only when the service cannot be
reached directly and a trusted proxy has authenticated and replaced those
headers.

## HTTP Request Signing

Enable signing on the desired `.api` route group. A nested `signature: false`
overrides an inherited setting. Regenerate the service with `rozectl api generate --update`.

```text
@server (
    prefix: /partner
    signature: true
)
service order-api {
    @handler createOrder
    post /orders (CreateOrderReq) returns (OrderResp)
}
```

Configure the verifier before starting the generated service.

```yaml
rest:
  middlewares:
    signature:
      audience: order-api
      tolerance_secs: 300
      keys:
        partner-v1: env://ORDER_API_SIGNING_SECRET
      # Share one Redis database across replicas of this audience.
      # redis_url: env://ORDER_API_SIGNATURE_REDIS_URL
```

Use a distinct audience for each service and unpredictable shared secrets of
at least 32 bytes. Keep multiple key IDs configured while rotating clients to
a new key. The in-memory replay store covers a single process and expires
entries automatically. Configure Redis for replay protection across replicas.
The verifier denies requests when replay storage is unavailable.

Roze uses four headers. `X-Roze-Key-Id` selects the secret,
`X-Roze-Timestamp` contains decimal Unix seconds, `X-Roze-Nonce` contains
22–64 URL-safe characters without padding, and `X-Roze-Signature` contains
the unpadded base64url HMAC-SHA256 result. Generate a fresh nonce using at
least 16 random bytes for each attempt, including retries.

Sign the UTF-8 representation of these fields in order, joined by one LF
with no trailing LF.

1. `roze-signature-v1`
2. Configured audience
3. Key ID
4. Timestamp
5. Nonce
6. HTTP method as sent
7. Exact path and raw query, including `?` when present
8. `Content-Type` with surrounding whitespace removed, or an empty string
9. SHA-256 of the body bytes, encoded as unpadded base64url

Sign the bytes the service will receive after any configured gzip decoding.
Keep query order, percent escapes, and body serialization identical when sending
the request. Rust clients can use `roze_middleware::signature::sign_request`.
Use TLS for transport. Routes can require both a signature and JWT.

For browser applications, keep the HMAC key in the backend that calls the
signed Roze route. Authenticate the browser with its usual session or JWT,
then let the backend authorize the operation, serialize the outgoing request,
and sign those exact bytes. A browser-facing route can use session or JWT
authentication without enabling `signature`.

Invalid, expired, and replayed signatures return `401`. Oversized signed bodies
return `413`. The signed body limit defaults to 2 MiB and can be configured
with `rest.middlewares.request_body_limit_bytes`. The generated OpenAPI
document lists all four required headers for signed operations.

## Service-wide Middleware

```yaml
rest:
  addr: 127.0.0.1:3000
  register: false
  middlewares:
    recover: true
    trace: true
    stat: true
    prometheus: true
    cors: true
    # cors_config:
    #   allow_origins: ["*"]
    #   allow_methods: ["GET", "POST", "PUT", "PATCH", "DELETE"]
    #   allow_headers: ["authorization", "content-type", "x-request-id", "x-trace-id"]
    #   expose_headers: ["x-request-id", "x-trace-id"]
    #   allow_credentials: false
    #   max_age_seconds: 3600
    timeout: true
    # max_conns: 1000
    # shedding:
    #   concurrency: 1000
    #   window_ms: 1000
    #   min_samples: 100
    #   max_avg_latency_ms: 500
    #   max_failure_ratio_per_mille: 500
    #   cool_down_ms: 1000
    # gunzip: true
    # request_body_limit_bytes: 2097152
    # Exact paths, "METHOD /path", and "/prefix/*" entries are supported.
    auth_public_routes: ["/healthz", "/readyz", "/startupz", "/metrics"]
    trust_forwarded_identity_headers: false
```

| Field | Default | Behavior |
| --- | --- | --- |
| `recover` | `true` | Converts panics into HTTP responses through Tower HTTP panic recovery. |
| `trace` | `true` | Creates request spans and logs request completion/failure. |
| `stat` | `true` | Enables request metrics recording through the trace middleware. |
| `prometheus` | `true` | Keeps metrics collection enabled for `/metrics` output. |
| `cors` | `true` | Applies CORS. Without `cors_config`, the policy is permissive. |
| `cors_config` | unset | Optional allow origins, methods, headers, exposed headers, credentials, and max age. |
| `timeout` | `true` | Enables framework-level timeout enforcement. Generated routes apply the service-wide `governance.timeout_ms` as a Roze HTTP timeout layer; an expired request cancels the handler future and returns `504 request timeout`. Generated handler adapters still enforce route-specific effective timeouts from `governance.routes`. |
| `max_conns` | unset | Hard concurrent request cap. Exceeded requests return `503`. |
| `shedding` | unset | Adaptive load shedding. Exceeded concurrency or unhealthy recent windows return `503`. |
| `gunzip` | `false` | Decompresses gzip request bodies before size enforcement and extraction. |
| `request_body_limit_bytes` | unset | Reads and enforces the actual, decompressed request-body size before extraction, including requests without `Content-Length`; oversized bodies return `413 request body too large`. The same value replaces the native extractor's 2 MiB default for JSON/Form/raw body extractors, while accepted bodies retain shared `Bytes` storage for custom extractors without a second payload allocation. |
| `auth_public_routes` | fully prefixed health/readiness/startup/metrics and generated WebSocket upgrade routes | Routes that do not require a Bearer token when service-level `auth` is configured. Entries may be exact paths, method-qualified paths such as `GET /healthz`, or prefix patterns ending in `*`. |
| `trust_forwarded_identity_headers` | `false` | Accept identity and W3C trace context from an upstream proxy. Enable only when direct clients cannot reach the service and the proxy enforces trust for the forwarded headers. |

`trace`, `stat`, and `prometheus` share the same request observation path today:
`trace` creates spans/logs, and the same layer records HTTP metrics. `/metrics`
is still served by generated route glue.

## CORS

`cors: true` keeps CORS enabled. If `cors_config` is omitted, Roze uses a
permissive policy for newly generated services. Set `cors_config` to restrict
origins and preflight behavior:

```yaml
rest:
  middlewares:
    cors: true
    cors_config:
      allow_origins: ["https://app.example.com"]
      allow_methods: ["GET", "POST", "PUT", "PATCH", "DELETE"]
      allow_headers: ["authorization", "content-type"]
      expose_headers: ["x-request-id", "x-trace-id"]
      allow_credentials: true
      max_age_seconds: 3600
```

The common middleware handles preflight `OPTIONS` before route method
rejection and applies the configured origin policy to normal responses. An empty
origin list or a list containing `"*"` permits requests from any origin without
credentials. Set `allow_credentials: true` with an explicit list of trusted
origins for requests that need cookies or other browser credentials. With an
explicit origin list and credentials enabled, wildcard methods and allowed
headers mirror the values in the preflight request.

## Circuit Breaker State Machine

REST and RPC use the same explicit `closed`, `open`, and `half-open` state
machine. After `reset_timeout_ms`, exactly one request receives a half-open
probe permit; concurrent requests remain rejected until that probe completes.
A successful probe closes the breaker, while a failed probe reopens it. A
cancelled probe also reopens the breaker for another reset interval without
incrementing the failure count. Completion carries its original permit, so a
stale request that started while closed cannot close a newer open state.

Breaker state is isolated by the normalized service and route/method operation
key. Rejections include the remaining open interval: REST uses an integer
`Retry-After` header and RPC uses `retry-after` response metadata. Applications
serving slowly changing public configuration can combine this with
`roze-cache::CacheConsistencyPolicy { stale_on_error: true, .. }` to return a
bounded last-known-good value while the dependency recovers.

## Adaptive Shedding

`shedding` combines a hard concurrency limit with a 50-bucket rolling health
window. Memory use is bounded by the bucket count instead of request volume:

- `concurrency`: maximum concurrent requests allowed through the shedding guard.
- `window_ms`: statistics window duration.
- `min_samples`: minimum completed requests before latency/failure thresholds
  can trigger shedding.
- `max_avg_latency_ms`: average latency threshold for the active window.
- `max_failure_ratio_per_mille`: failure ratio threshold, in per-mille units.
  For example, `500` means 50%.
- `cool_down_ms`: how long to reject requests after an unhealthy window is
  detected.

Reaching the hard concurrency limit rejects only the excess request. It does
not start a route-wide cool-down; cool-down is reserved for a statistically
unhealthy latency or failure window.

The guard records completed request status and elapsed time. If a window has at
least `min_samples` requests and either average latency or failure ratio exceeds
the configured threshold, the service enters cool-down and returns `503 service
overloaded` until the cool-down expires.

REST `RouteGuard` and RPC `MethodGuard` are non-cloneable and use
completion-safe RAII semantics. A normal finish records latency and
success/failure exactly once. If request work
is cancelled, panics, or returns before the explicit finish call, dropping the
guard releases the in-flight shedding slot, records a bounded `cancelled`
observation, and does not count the cancellation as a circuit-breaker failure.
This prevents cancelled work from leaking concurrency capacity and causing a
healthy operation to remain permanently shed.

HTTP request middleware and generated gRPC adapters own their terminal events.
Error conversion inside these boundaries supplies bounded status and error
fields to the terminal observation. HTTP client rejections use `WARN` and
server failures use `ERROR`. REST request-context middleware scopes response
conversion so correlation IDs remain available while the error body is
rendered. Tracing subscriber installation
failures must fail configured service startup instead of silently disabling the
expected log pipeline.

## Resilience Metrics

REST and RPC governance decisions use one Prometheus label contract:
`roze_resilience_decisions_total{service,boundary,kind,decision}`. `boundary`
is `rest` or `rpc`; `kind` identifies `rate_limit`, `breaker`,
`load_shedding`, `retry`, or `fallback`; and `decision` records the bounded
outcome. Generated alerts, dashboards, SLO queries, failure-injection plans,
and runtime-hardening contracts use this exact schema. Service and operation
identity are passed explicitly, so metrics do not rely on process-global
state and RPC retry budgets are isolated by service and method.

## Route-scoped Middleware

`.api` middleware names are resolved into built-ins and custom hooks.

Built-in names are not generated as `src/middleware/<name>.rs` stubs:

| Built-in | Accepted aliases |
| --- | --- |
| Auth | `auth`, `jwt` |
| Trace | `trace`, `tracing` |
| Recover | `recover`, `recovery`, `panic_recover` |
| Stat | `stat`, `stats` |
| Prometheus | `prometheus`, `metrics`, `metric` |
| CORS | `cors` |
| Timeout | `timeout` |
| Rate limit | `rate_limit`, `ratelimit`, `rate` |
| Breaker | `breaker`, `circuit_breaker` |
| Max connections | `max_conns`, `max_connections`, `max_conn`, `max_connection` |
| Shedding | `shedding`, `load_shed`, `load_shedding` |
| Gunzip | `gunzip`, `gzip`, `request_gunzip` |
| Body limit | `body_limit`, `request_body_limit`, `max_bytes`, `max_body_bytes` |
| Idempotency | `idempotency`, `idempotency_key` |

Unknown names are treated as custom application middleware. The generator
creates `src/middleware/<name>.rs` once and preserves it during `--update`.

Example:

```go
@server (
  prefix: /api/v1
  middleware: auth, trace, audit
)
service user-api {
  @handler getUser
  get /users/:id (GetUserReq) returns (UserResp)
}
```

`auth` and `trace` are built-ins. `audit` is custom, so the generated handler
calls `crate::middleware::audit(&ctx, &request_ctx).await`.

## Governance Interaction

Route governance still lives under `governance`:

```yaml
governance:
  rate_limiter:
    store: redis
    redis_url: env://REDIS_URL
    timeout_ms: 100
    unavailable_policy: fail-closed
  timeout_ms: 5000
  retry:
    max_attempts: 2
    backoff_ms: 50
    max_backoff_ms: 500
  rate_limit:
    burst: 100
    refill_ms: 10
    tokens_per_refill: 1
    key:
      dimensions: [route, client_ip, tenant]
      headers: []
      missing: reject
  breaker:
    failure_threshold: 5
    reset_timeout_ms: 30000
  shedding:
    concurrency: 1000
    max_avg_latency_ms: 500
  fallback:
    enabled: true
    status: 503
    body:
      code: 503
      message: degraded
    headers:
      x-roze-fallback: governance
  routes: {}
```

Generated route glue resolves route/global policy, enforces the configured
`roze_rate_limit::RateLimiter`, and then starts the breaker/shedding guard.
The effective timeout is attached to `roze_context::Context`. `shedding` is enforced before
logic execution, and `fallback` is resolved with route policy taking precedence
over global policy. Disabled fallback entries are ignored, so generated services
default to explicit fail-closed behavior until an operator enables a degradation
path with evidence. Generated REST adapters apply fallback only to non-client
errors and render the configured status, JSON body, and headers through
`RozeError::Fallback`; RPC adapters expose fallback status/body as gRPC
metadata while preserving an unavailable status for typed clients, and
`roze_rpc::rpc::error_from_status` restores that metadata into
`RozeError::Fallback` for application code that wants structured degradation
handling. `retry`, `shedding`, and `fallback` are part of the shared governance
schema so Gateway/RPC/MQ can use the same configuration model where applicable.
`GovernanceConfig::resolve_policy` and `resolve_policy_for` are the authoritative
global-plus-scoped merge operations. REST, RPC, Gateway, MQ, and Job consume the
resulting `GovernancePolicy`; runtime implementations must not independently
reinterpret missing fields or disabled fallback entries. The complete shared
contract is documented in `docs/contracts/governance.md`. Distributed stores,
identity dimensions, trusted client addresses, failure modes, and protocol
responses are documented in
[`distributed-rate-limit.md`](distributed-rate-limit.md).

Timeout is intentionally a framework concern:

- Generated route glue applies the service-wide `governance.timeout_ms` through
  `roze_middleware::apply_timeout`, which uses Tower HTTP timeout middleware.
- Generated handler adapters enforce route-specific effective timeouts when
  `governance.routes` overrides the global value.
- Business logic should not create generic request timeout wrappers. Logic code
  should only handle domain-specific deadlines when the business operation
  itself requires them.

## Ownership

- Service-wide middleware config is owned by `config.yaml`; `--update`
  preserves existing `config.yaml`.
- Built-in route middleware is generator/framework-owned.
- Custom route middleware files are application-owned and preserved on
  `--update`.
