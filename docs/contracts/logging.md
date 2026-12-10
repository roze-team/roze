# Logging contract

Roze uses `tracing` for one structured logging contract across REST, RPC,
Stream, WebSocket, Maud HTML, AI, jobs, and lifecycle boundaries. Local log
output is configured by `ServiceConfig.logging`; distributed span export stays
under `ServiceConfig.telemetry`.

## Configuration

When `logging` is omitted, Roze preserves the development default: enabled
text output to stdout at `info` level. A production-oriented configuration is:

```yaml
logging:
  enabled: true
  level: info
  # Explicit config wins over RUST_LOG; omit to allow RUST_LOG.
  env_filter: "info,hyper=warn,tower_http=warn"
  format: json
  stdout: true
  ansi: false
  target: true
  caller: false
  thread_ids: false
  span_events: none
  utc_time: true
  time_format: "%Y-%m-%dT%H:%M:%S%.3f%:z"
  non_blocking_buffer: 8192
  lossy: true
  file:
    directory: logs
    file_name_pattern: "service.{date}.log"
    rotation: daily
    date_format: "%Y-%m-%d"
    max_file_size_bytes: 104857600
    compression: gzip
    compression_level: 6
    retention_days: 7
    maintenance_interval_secs: 3600
  audit:
    non_blocking_buffer: 4096
    file:
      directory: logs/audit
      file_name_pattern: "audit.{date}.jsonl"
      rotation: daily
      date_format: "%Y-%m-%d"
      max_file_size_bytes: 104857600
      compression: gzip
      compression_level: 6
      retention_days: 90
      maintenance_interval_secs: 3600
```

Filter precedence is `logging.env_filter`, then `RUST_LOG`, then
`logging.level`. Stdout and ordinary file output use separate bounded
asynchronous writers. With `lossy: true`, a full queue drops lines instead of
blocking service work;
`TracingGuard::dropped_lines` exposes the writer count. Roze also publishes
`roze_log_lines_dropped_total` with a bounded `sink` label of `stdout`, `file`,
or `audit`, and emits the bounded
`log.lines.dropped` event when maintenance observes new drops. Keep the returned
guard alive until service shutdown so pending lines and OpenTelemetry spans flush.

`logging.audit` is an optional independent JSON-lines sink. Emit audit records
with `roze_log::audit_info!`, `audit_warn!`, or `audit_error!`; only events with
the reserved `roze.audit` target enter this file. When the dedicated sink is
not configured, audit-target events remain in ordinary stdout/file output so
they are not silently discarded. Its queue is always
non-lossy: producers wait when the audit buffer is full instead of silently
dropping a record. Audit sink preparation is fail-closed at startup and the
guard flushes accepted records during orderly shutdown. Give audit files a
separate directory or filename pattern, a longer retention policy where
required, and restrict filesystem access at the deployment layer.

Audit records must include a stable `event`, bounded actor/subject identity,
resource type and identifier, operation, and outcome. Add `tenant_id`,
`request_id`, and `trace_id` when available. Never place credentials, tokens,
request bodies, before/after object snapshots, or raw dependency errors in an
audit record.

Hourly and daily rotation require exactly one `{date}` token in
`file_name_pattern`; `rotation: never` forbids it. `date_format` uses Chrono
strftime syntax and follows `logging.utc_time`. A non-zero
`max_file_size_bytes` adds numeric segments before the extension, for example
`service.2026-08-28.1.log`. Set it to `0` to disable size rotation.

`compression: gzip` compresses each inactive segment independently using
`compression_level` from `0` through `9`; `compression: none` disables it.
This is per-file gzip compression, not a multi-file tar/zip archive. Rotated
files are compressed and expired only when the date segment matches the
configured pattern. The active file and unrelated files are never maintained.
Startup fails when the configured sink cannot be prepared or the subscriber
cannot be installed.

The former `file_name` and `compress_rotated` fields are removed rather than
aliased. `LogFileConfig` rejects unknown fields in every profile, so deployments
must migrate atomically to `file_name_pattern` and `compression`.

## Event schema

Every operational log uses a stable dotted `event` name. JSON output always
adds timestamp, level and target; boundary events additionally use the relevant
bounded fields:

- `service` and `protocol`
- `operation`, route, method, or topic
- `request_id` and `trace_id` for request/message-scoped work
- `span_id` for HTTP requests and generated unary gRPC methods, with
  `parent_span_id` when the request has an accepted W3C parent
- `elapsed_ms`, outcome, status, numeric code, and `error_kind` where applicable
- `response_kind: html` and `content_type: text/html; charset=utf-8` for Maud

Use constants from `roze_log::events` for shared framework event names. Normal
milestones are `INFO`, client rejection/cancellation is `WARN`, and failures are
`ERROR`. Do not emit a completion event for a failed operation; use the matching
failure event.

## Sensitive data

Never log request/message bodies, rendered HTML, authorization or cookie
values, credentials, tokens, SQL arguments, dependency response bodies, or
fallback payloads. Prefer omitting a sensitive field. If a value must be
represented, wrap it with `roze_log::Sensitive`, which formats only as
`[REDACTED]` for both `Display` and `Debug`.

Configuration redaction protects `Debug` formatting only. It does not make
`%config.secret`, serialization, or arbitrary error strings safe.

## Generated code

Generated binaries bind the returned `TracingGuard` for the complete service
lifetime. The HTTP and gRPC boundaries emit a started event and one terminal
event with matching correlation fields. Terminals use `completed`, `rejected`,
`failed`, or `cancelled` and include `elapsed_ms` and the protocol status when
available. HTTP uses the response's numeric `status`. gRPC uses the numeric
`grpc_code`. Permission, validation, and policy rejections are classified
separately from failures. Maud rendering emits `html.render.completed` with
render time and content type and omits the HTML body.

HTTP accepts W3C parent headers when `trust_forwarded_identity_headers` is
enabled. Generated gRPC methods accept trace metadata on the existing internal
RPC boundary. Duplicate or invalid `traceparent` values start a local root.
Each boundary creates a server span, including when no OTLP endpoint is
configured. Outbound Roze context propagation writes that hop's span ID into
`traceparent` and carries valid `tracestate`. Existing explicit `x-trace-id`
values remain the application correlation ID. When a request supplies only
a trusted W3C parent, its trace ID also fills the application correlation field.
HTTP response headers and gRPC response metadata keep their existing shape.

Regenerate framework-owned adapters with the matching `rozectl --update`
workflow after updating the Roze revision.

Stream consumers retain topic/partition/offset/attempt and trace context but do
not log message payloads.
