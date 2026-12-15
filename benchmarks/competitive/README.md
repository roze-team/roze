# Competitive benchmark

This directory is the machine-readable contract for comparing generated Roze
and go-zero services. It is not evidence by itself.

`baseline.yaml` intentionally uses JSON syntax, which is valid YAML 1.2, so the
repository verifier can parse it without adding a YAML dependency. Dependency
image digests are supplied by the fixed runner through the named environment
variables. A report-capable run rejects missing or non-`sha256:` digests.

Validate the structural contract locally:

```bash
node scripts/competitive-baseline-verify.js
node scripts/competitive-input-verify.js
```

The second command verifies the shared goctl-compatible REST IDL, proto,
deterministic 100,000-row PostgreSQL seed, event schema, generation commands,
transactional inbox/outbox/effect constraints, runtime settings, correctness
gates, and all six scenario mappings. All byte counts mean application payload
bytes; JSON, HTTP, Protobuf, gRPC, NATS, and Kafka framing is measured
separately and is never counted as payload. The verifier also
computes the only accepted `workloadDigest`; raw sample producers cannot choose
or self-report a different digest.

Validate the fixed runner before collecting samples:

```bash
ROZE_COMPETITIVE_REQUIRE_DIGESTS=1 \
  node scripts/competitive-baseline-verify.js
```

The benchmark entrypoint must never emit a passing report when an
implementation runner, digest, sample, SLO result, or environment field is
missing.

Fresh structural generation and compilation is a separate, deliberately
non-performance step:

```bash
export ROZE_COMPETITIVE_ROZE_SOURCE=/src/roze-pinned
export ROZE_COMPETITIVE_GO_ZERO_SOURCE=/src/go-zero
export ROZE_COMPETITIVE_BUILD_DIR=/var/tmp/competitive-build-001
export ROZE_COMPETITIVE_RELEASE=1
node scripts/competitive-source-build.js
```

Use two clean source checkouts at the exact revisions in `baseline.yaml`.
Run the scripts from the harness checkout. The harness owns the IDL, overlays,
probes and runner. The pinned Roze checkout supplies the framework and generator.
The script builds `goctl` from the go-zero checkout, requires the pinned toolchains
including `protoc`, creates a fresh temporary Roze workspace, runs the exact
generation commands from `scenario-contract.json`, compiles both REST/RPC
outputs, builds the shared Go load generator and writes per-file artifact digests.
Omit `ROZE_COMPETITIVE_RELEASE` for a faster debug smoke build. The build
manifest remains `semanticsReady: false` until live probes verify the services.

The fixed runner must also expose the protobuf plugins used by the pinned
go-zero generator. For the current baseline these are installed with the
matching module versions:

```bash
GOBIN=/usr/local/bin go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11
GOBIN=/usr/local/bin go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
```

Missing plugins fail the structural build before generated output is accepted.

The original three echo checks are available separately.

```bash
node scripts/competitive-echo-smoke.js /path/to/fresh-build
```

This starts both generated implementations and applies the same 1024-byte gRPC
probe and HTTP requests. A passing smoke proves only response equivalence and
process wiring; it is not a fixed-runner performance result and never changes
`evidenceEligible`.

## Six-scenario integration check

Use Linux, Docker Compose v2, the six local baseline images and
`confluentinc/cp-zookeeper:7.7.1`. The runner creates a unique project using
`runners/compose.yaml` with loopback ports 42379, 44222, 45432, 46379, 48500
and 49092. Generated services use 18080 and 19090–19092. Use a fresh output
directory and leave these ports free. Each run owns its containers and volumes.

```bash
ROZE_COMPETITIVE_OUTPUT_DIR=/var/tmp/competitive-smoke-001 \
node benchmarks/competitive/runners/executor.js --smoke
```

Smoke runs alternate the first implementation and write only `smoke.json`
with `evidenceEligible: false`. The run uses short windows, two load workers,
12 unique events plus a replay, and accelerated fault timing.

- REST-to-RPC checks request ID, trace ID, deadline, idempotency key and a
  delegated retry budget on a separate 1024-byte probe before measuring.
- PostgreSQL seeds 100,000 items. The probe verifies a cold lookup, Redis fill,
  TTL and hit, primes the seeded Zipf working set and invalidates every tenth
  key. Actual Redis counter deltas must be within 3 percentage points of 90%.
- A shared NATS subscriber forwards events to the two generated transaction
  handlers in separate runs. A single PostgreSQL statement commits the inbox,
  pending outbox and effect. The shared dispatcher reads persisted data, waits
  for Kafka acknowledgement, then marks the row published. The reader checks
  confirmations and the driver reconciles all three tables after replay.
  The measured run offers 100,000 events over 60 seconds with at most 96
  outstanding requests. Confirmed throughput includes time to drain the broker.
  This measures a fixed offered load rather than maximum broker capacity.
- Each registry stores three live RPC endpoints. A shared round-robin client
  resolves them through Etcd and Consul independently and checks a 500 ms
  slowdown on the third process. The sample records the worse recovery time.
  This compares service behavior under the same discovery client. It does
  not rank framework-specific client load balancing implementations.

## Formal paired execution

Run inside the pinned exclusive CPU set and memory cgroup. Set the six
digest variables from `baseline.yaml` to the assigned image digests.
Only set the exclusive flag once the machine is reserved. The runner checks
the affinity, memory limit and CPU governors. It never changes host settings.

```bash
ROZE_COMPETITIVE_EXCLUSIVE=1 \
ROZE_COMPETITIVE_OUTPUT_DIR=/var/lib/roze-competitive/run-123 \
bash scripts/competitive-benchmark.sh --run
```

The default executable is `runners/executor.js`. CPU seconds are the sum of
the generated service processes' user and system ticks. Peak memory is their
combined RSS sampled every 100 ms. Both exclude the shared driver and brokers.
Each pair starts fresh processes after scenario-level warmups. Registry samples
include a full window per backend. The measured window includes correctness
checks and broker drain. No performance report is emitted for a failed probe.

`--run` performs a fail-closed preflight first. The authoritative host must be
Linux/x86_64, every dependency digest environment variable must contain a
lowercase `sha256:` digest, the shared executor must be executable, and the
output directory must be fresh (the preflight never deletes stale files).
Use a new `ROZE_COMPETITIVE_OUTPUT_DIR` for every run; reusing a directory is
rejected so a partial or older sample cannot enter a new report.

The pair runner invokes the shared executor once with `--schedule pair`; the
executor must emit `schedule.json` plus both raw documents.  This is mandatory:
separate full runs for Roze and go-zero cannot establish adjacent,
counterbalanced samples and are rejected as non-evidence.

Each implementation must emit the raw JSON contract checked by
`scripts/competitive-sample-verify.js`: pinned revision, run/environment
identity, dependency digests, fixed-runner metadata, and at least five
non-overlapping 60-second samples for all six scenarios. Throughput-per-core is
recomputed from successful request counts and measured CPU core-seconds;
confirmed message throughput is recomputed from confirmed counts and duration.
The verifier also checks sample timestamps, available CPU time, error ratios,
SLOs, duplicate side effects, recovery objectives, and coefficient of
variation; producer-provided scores or a `pass` field are not trusted.
The pair verifier additionally requires exclusive, adjacent sample pairs and a
counterbalanced Roze/go-zero execution order so persistent first-run bias
cannot satisfy the comparison contract.

`scripts/competitive-report-verify.js` then rejects mismatched run,
environment, workload, runner, or dependency metadata. Its only positive
verdict requires a weighted geometric advantage of at least 1.10, at least four
scenarios at parity or better, and no p99, error-ratio, memory, or recovery-time
regression greater than 10%. The report includes median, MAD, CV, and a 95%
confidence interval for each primary metric. Any missing/invalid evidence or a
`not-surpassed` result exits non-zero.
