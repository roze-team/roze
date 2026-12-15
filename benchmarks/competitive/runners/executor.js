#!/usr/bin/env node
"use strict";
const fs = require("node:fs");
const path = require("node:path");
const os = require("node:os");
const crypto = require("node:crypto");
const { spawn, execFileSync } = require("node:child_process");
const { setTimeout: sleep } = require("node:timers/promises");
const net = require("node:net");
const assert = require("node:assert/strict");
const {
  loadDocuments,
  verifyRepository,
} = require("../../../scripts/competitive-input-verify");
const { baseline, workloads } = loadDocuments();
const root = path.resolve(__dirname, "..");
const digest = (data) => crypto.createHash("sha256").update(data).digest("hex");
const read = (file) => fs.readFileSync(file, "utf8");
const run = (cmd, args, opts = {}) =>
  execFileSync(cmd, args, {
    encoding: "utf8",
    timeout: 150000,
    ...opts,
  }).trim();
const names = ["roze", "go-zero"];

function schedule(scenarios, count) {
  const pairs = [];
  for (const { id } of scenarios)
    for (let i = 0; i < count; i++) {
      pairs.push({
        scenario: id,
        sample_index: i,
        order: pairs.length % 2 ? [...names].reverse() : [...names],
      });
    }
  return pairs;
}

function runnerInfo(smoke) {
  assert.equal(process.platform, "linux");
  assert.equal(process.arch, "x64");
  const cpu = read("/proc/cpuinfo").match(/^model name\s*:\s*(.*)$/m)?.[1];
  if (smoke)
    return {
      os: "linux",
      arch: "x86_64",
      exclusive: false,
      cpuModel: cpu,
      kernel: os.release(),
    };
  assert.equal(
    process.env.ROZE_COMPETITIVE_EXCLUSIVE,
    "1",
    "exclusive runner allocation required",
  );
  const allowed = read("/proc/self/status").match(
    /^Cpus_allowed_list:\s*(.*)$/m,
  )[1];
  assert.equal(allowed, baseline.runner.cpuAffinity);
  const cpus = Array.from({ length: 8 }, (_, i) => i);
  for (const i of cpus)
    assert.equal(
      read(
        "/sys/devices/system/cpu/cpu" + i + "/cpufreq/scaling_governor",
      ).trim(),
      "performance",
    );
  const group = read("/proc/self/cgroup").match(/^0::(.*)$/m)[1];
  const memoryBytes = Number(
    read(path.join("/sys/fs/cgroup", group, "memory.max")),
  );
  assert.equal(memoryBytes, baseline.runner.memoryLimitBytes);
  return {
    os: "linux",
    arch: "x86_64",
    exclusive: true,
    cpuGovernor: "performance",
    logicalCpus: cpus.length,
    cpuModel: cpu,
    kernel: os.release(),
    memoryBytes,
  };
}

function counters(children) {
  let ticks = 0,
    rss = 0;
  for (const child of children) {
    const text = read("/proc/" + child.pid + "/stat");
    const fields = text.slice(text.lastIndexOf(")") + 2).split(" ");
    assert.notEqual(fields[0], "Z", "service terminated during measurement");
    ticks += Number(fields[11]) + Number(fields[12]);
    rss +=
      Number(
        read("/proc/" + child.pid + "/status").match(/^VmRSS:\s*(\d+)/m)[1],
      ) * 1024;
  }
  return { ticks, rss };
}

async function listening(port) {
  return new Promise((resolve) => {
    const s = net.connect(port, "127.0.0.1");
    function done(value) {
      s.destroy();
      resolve(value);
    }
    s.setTimeout(500, () => done(false));
    s.on("error", () => done(false));
    s.on("connect", () => done(true));
  });
}

async function launch(command, args, port, env, cwd, children) {
  assert(!(await listening(port)), "port already occupied: " + port);
  const child = spawn(command, args, {
    cwd,
    env,
    stdio: ["ignore", "ignore", "inherit"],
  });
  children.push(child);
  let error;
  child.on("error", (err) => {
    error = err;
  });
  for (let i = 0; i < 200; i++) {
    if (error) throw error;
    assert.equal(child.exitCode, null, "service failed to start: " + command);
    if (await listening(port)) return;
    await sleep(75);
  }
  throw Error("startup timeout: " + command);
}

async function stop(child) {
  if (!child.pid || child.exitCode !== null || child.signalCode) return;
  await new Promise((resolve) => {
    const timer = setTimeout(() => child.kill("SIGKILL"), 3500);
    child.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
    child.kill("SIGTERM");
  });
}

function sampleFields(
  result,
  started,
  finished,
  cpuCoreSeconds,
  memoryPeakBytes,
) {
  const durationSeconds = (finished - started) / 1000;
  assert(
    durationSeconds > 0 && result.requestCount > 0 && result.errorCount === 0,
  );
  const sample = {
    ...result,
    startedAt: new Date(started).toISOString(),
    finishedAt: new Date(finished).toISOString(),
    durationSeconds,
    cpuCoreSeconds,
    memoryPeakBytes,
  };
  if (cpuCoreSeconds > 0)
    sample.throughputPerCore =
      (result.requestCount - result.errorCount) / cpuCoreSeconds;
  if (result.confirmedCount)
    sample.confirmedThroughput = result.confirmedCount / durationSeconds;
  return sample;
}

async function main() {
  const args = process.argv.slice(2);
  const smoke = args.length === 1 && args[0] === "--smoke";
  const options = Object.fromEntries(
    Array.from({ length: Math.floor(args.length / 2) }, (_, i) => [
      args[i * 2],
      args[i * 2 + 1],
    ]),
  );
  const runner = runnerInfo(smoke);
  const workloadDigest = verifyRepository();
  const build = path.resolve(process.env.ROZE_COMPETITIVE_BUILD_DIR);
  const manifest = JSON.parse(read(path.join(build, "artifact-manifest.json")));
  assert.equal(manifest.workloadDigest, workloadDigest);
  assert.equal(manifest.revisions.roze, baseline.roze.revision);
  assert.equal(manifest.revisions.goZero, baseline.goZero.revision);
  assert.deepEqual(manifest.toolchains, baseline.toolchains);
  const output = path.resolve(process.env.ROZE_COMPETITIVE_OUTPUT_DIR);
  fs.mkdirSync(output, { recursive: true });
  if (!smoke) {
    assert.equal(options["--schedule"], "pair");
    assert.equal(options["--implementations"], names.join(","));
    assert.equal(
      path.resolve(options["--baseline"]),
      path.join(root, "baseline.yaml"),
    );
    assert.equal(
      path.resolve(options["--workloads"]),
      path.join(root, "workloads.json"),
    );
    assert.equal(
      manifest.profile,
      "release",
      "formal runs require optimized artifacts",
    );
    for (const key of [...names, "schedule"])
      assert(!fs.existsSync(options["--" + key + "-output"]));
  }
  const bin = path.join(build, "bin");
  for (const config of [
    "go-zero-rest/etc/competitive-api.yaml",
    "go-zero-rpc/etc/competitive.v1.yaml",
    "roze-workspace/apps/competitive-roze-rest/config.yaml",
    "roze-workspace/apps/competitive-roze-rpc/config.yaml",
  ]) {
    assert.equal(
      "sha256:" + digest(fs.readFileSync(path.join(build, config))),
      manifest.files.find((x) => x.path === config)?.digest,
      "config drift: " + config,
    );
  }
  const files = {};
  for (const name of [
    "load",
    "go-zero-rest",
    "go-zero-rpc",
    "roze-rest",
    "roze-rpc",
  ]) {
    const file = path.join(bin, name);
    files[name] = "sha256:" + digest(fs.readFileSync(file));
    assert.equal(
      files[name],
      manifest.files.find((x) => x.path === "bin/" + name)?.digest,
      "binary drift: " + name,
    );
  }
  const runId = process.env.ROZE_COMPETITIVE_RUN_ID || crypto.randomUUID();
  const project = "rzpair" + crypto.randomBytes(6).toString("hex");
  const password = crypto.randomBytes(24).toString("hex");
  const env = {
    ...process.env,
    PAIR_PASSWORD: password,
    BENCH_REDIS: "redis://127.0.0.1:46379/0",
    BENCH_POSTGRES:
      "postgres://bench:" +
      password +
      "@127.0.0.1:45432/bench?sslmode=disable&connect_timeout=1",
    BENCH_ETCD: "http://127.0.0.1:42379",
    BENCH_CONSUL: "http://127.0.0.1:48500",
    BENCH_NATS: "nats://127.0.0.1:44222",
    BENCH_KAFKA: "127.0.0.1:49092",
  };
  const compose = (args, input) =>
    run(
      "docker",
      [
        "compose",
        "-p",
        project,
        "-f",
        path.join(__dirname, "compose.yaml"),
        ...args,
      ],
      { env, input },
    );
  const sql = (file) =>
    compose(
      [
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "bench",
        "-d",
        "bench",
        "-v",
        "ON_ERROR_STOP=1",
      ],
      read(path.join(root, "contracts", file)),
    );
  const ticks = Number(run("getconf", ["CLK_TCK"]));
  const dependencyDigests = {};
  const tmp = fs.mkdtempSync(path.join(output, "runtime-"));
  const marker = path.join(tmp, "slow");
  const pairs = schedule(
    workloads.scenarios,
    smoke ? 1 : baseline.measurement.samples,
  );
  let aborted = false;
  const abort = () => {
    aborted = true;
  };
  process.on("SIGINT", abort);
  process.on("SIGTERM", abort);
  async function sample(name, scenario, warmup = false) {
    assert(!aborted, "run interrupted");
    const children = [];
    const isGo = name === "go-zero";
    const fault = scenario === "registry-slow-node-fault";
    const rpcDir = isGo
      ? path.join(build, "go-zero-rpc")
      : path.join(build, "roze-workspace/apps/competitive-roze-rpc");
    const restDir = isGo
      ? path.join(build, "go-zero-rest")
      : path.join(build, "roze-workspace/apps/competitive-roze-rest");
    const config = read(
      path.join(rpcDir, isGo ? "etc/competitive.v1.yaml" : "config.yaml"),
    );
    if (scenario === "db-cache-aside")
      compose(["exec", "-T", "redis", "redis-cli", "FLUSHDB"]);
    if (scenario === "mq-outbox-inbox") {
      compose([
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "bench",
        "-d",
        "bench",
        "-v",
        "ON_ERROR_STOP=1",
        "-c",
        "TRUNCATE competitive_inbox,competitive_outbox,competitive_effects",
      ]);
    }
    try {
      for (let i = 0; i < (fault ? 3 : 1); i++) {
        const file = path.join(tmp, "rpc" + i + ".yaml");
        fs.writeFileSync(
          file,
          config.replaceAll("127.0.0.1:19090", "127.0.0.1:" + (19090 + i)),
        );
        const rpcEnv = { ...env, ROZE_CONFIG_PATH: file };
        if (i === 2) rpcEnv.COMPETITIVE_SLOW_MARKER = marker;
        await launch(
          path.join(bin, name + "-rpc"),
          isGo ? ["-f", file] : [],
          19090 + i,
          rpcEnv,
          rpcDir,
          children,
        );
      }
      if (!fault && scenario !== "unary-rpc")
        await launch(
          path.join(bin, name + "-rest"),
          isGo ? ["-f", "etc/competitive-api.yaml"] : [],
          18080,
          { ...env, ROZE_CONFIG_PATH: path.join(restDir, "config.yaml") },
          restDir,
          children,
        );
      if (scenario === "rest-rpc") {
        const token = crypto.randomBytes(16).toString("hex");
        const payload = ("ctx:" + token).padEnd(1024, "x");
        const reply = await fetch("http://127.0.0.1:18080/v1/rpc-echo", {
          method: "POST",
          signal: AbortSignal.timeout(2000),
          headers: {
            "content-type": "application/json",
            "x-request-id": "req-" + token,
            "x-trace-id": token,
            "idempotency-key": "idem-" + token,
            "x-roze-timeout-ms": "1700",
            "x-roze-retry-budget-remaining": "2",
          },
          body: JSON.stringify({ payload }),
        });
        if (!reply.ok)
          throw Error(
            name +
              " context probe: " +
              reply.status +
              " " +
              (await reply.text()).slice(0, 200),
          );
        assert.equal(
          (await reply.json()).payload,
          payload,
          "context round trip",
        );
      }
      const probeEnv = { ...env, COMPETITIVE_SLOW_MARKER: marker };
      if (warmup) {
        run(
          path.join(bin, "load"),
          [scenario, workloads.global.warmupSeconds + "s", "warmup"],
          { env: probeEnv },
        );
        return;
      }
      const seconds = smoke ? 1 : baseline.measurement.sampleSeconds;
      const before = counters(children);
      let peak = before.rss,
        failed;
      const timer = setInterval(() => {
        try {
          peak = Math.max(peak, counters(children).rss);
        } catch (e) {
          failed = e;
        }
      }, 100);
      const start = Date.now();
      let result;
      try {
        result = await new Promise((resolve, reject) => {
          const probe = spawn(
            path.join(bin, "load"),
            [scenario, seconds + "s", smoke ? "smoke" : "sample"],
            {
              env: probeEnv,
              stdio: ["ignore", "pipe", "inherit"],
              timeout: (3 * seconds + 70) * 1000,
            },
          );
          let data = "";
          probe.stdout.on("data", (b) => {
            data += b;
          });
          probe.on("error", reject);
          probe.on("close", (code) =>
            code === 0
              ? resolve(data)
              : reject(Error(name + " " + scenario + " probe failed: " + code)),
          );
        });
      } finally {
        clearInterval(timer);
      }
      if (failed) throw failed;
      const after = counters(children);
      const sample = sampleFields(
        JSON.parse(result),
        start,
        Date.now(),
        (after.ticks - before.ticks) / ticks,
        Math.max(after.rss, peak),
      );
      if (scenario === "rest-rpc") sample.contextVerified = true;
      if (scenario === "mq-outbox-inbox")
        assert.equal(
          sample.confirmedCount,
          smoke
            ? 12
            : workloads.scenarios.find((w) => w.id === scenario).messages,
        );
      assert(!aborted, "run interrupted");
      console.log(name, scenario, "sample", JSON.stringify(sample));
      return sample;
    } finally {
      await Promise.all(children.map(stop));
    }
  }

  try {
    compose(["up", "--pull", "never", "--wait", "--wait-timeout", "110", "-d"]);
    for (const dep of baseline.dependencies) {
      const id = compose(["ps", "-q", dep.name]);
      const image = run("docker", ["inspect", "-f", "{{.Image}}", id]);
      const refs = JSON.parse(
        run("docker", [
          "image",
          "inspect",
          image,
          "--format",
          "{{json .RepoDigests}}",
        ]),
      );
      const ref = refs.find((x) => x.split("@")[0] === dep.image.split(":")[0]);
      assert(ref, "unidentified dependency " + dep.name);
      dependencyDigests[dep.name] = ref.split("@")[1];
      if (!smoke)
        assert.equal(dependencyDigests[dep.name], env[dep.digestEnvironment]);
    }
    compose([
      "exec",
      "-T",
      "kafka",
      "kafka-topics",
      "--bootstrap-server",
      "kafka:29092",
      "--create",
      "--topic",
      "competitive.confirmed.v1",
      "--partitions",
      "1",
      "--replication-factor",
      "1",
    ]);
    sql("items.sql");
    sql("events.sql");
    const environmentFingerprint = digest(
      JSON.stringify({
        runner,
        dependencyDigests,
        toolchains: manifest.toolchains,
      }),
    );
    const documents = {};
    for (const name of names)
      documents[name] = {
        schemaVersion: 1,
        runId,
        implementation: name,
        revision: manifest.revisions[name === "roze" ? "roze" : "goZero"],
        sourceDirty: false,
        artifactDigest:
          "sha256:" +
          digest(files[name + "-rest"] + files[name + "-rpc"] + files.load),
        startedAt: new Date().toISOString(),
        workloadDigest,
        environmentFingerprint,
        runner,
        dependencyDigests,
        toolchains: manifest.toolchains,
        scenarios: workloads.scenarios.map(({ id }) => ({ id, samples: [] })),
      };
    for (const pair of pairs) {
      // Warm both implementations before the first pair, never between its two windows.
      if (!smoke && pair.sample_index === 0) {
        for (const name of pair.order) await sample(name, pair.scenario, true);
      }
      for (const name of pair.order) {
        const value = await sample(name, pair.scenario);
        documents[name].scenarios
          .find((x) => x.id === pair.scenario)
          .samples.push(value);
      }
      if (!smoke) {
        const [first, second] = pair.order.map((name) =>
          documents[name].scenarios
            .find((x) => x.id === pair.scenario)
            .samples.at(-1),
        );
        assert(
          Date.parse(second.startedAt) - Date.parse(first.finishedAt) <= 5000,
          "pair startup exceeded five seconds",
        );
      }
    }
    for (const doc of Object.values(documents))
      doc.finishedAt = new Date().toISOString();
    if (smoke) {
      fs.writeFileSync(
        path.join(output, "smoke.json"),
        JSON.stringify({ evidenceEligible: false, documents }, null, 2),
        { flag: "wx" },
      );
      return;
    }
    const {
      verifySampleDocument,
    } = require("../../../scripts/competitive-sample-verify");
    const plan = {
      schema_version: 1,
      mode: "pair",
      run_id: runId,
      workload_digest: workloadDigest,
      environment_fingerprint: environmentFingerprint,
      pairs,
    };
    for (const name of names) verifySampleDocument(documents[name], name);
    for (const name of names) {
      const data = JSON.stringify(documents[name], null, 2) + "\n";
      plan[name.replace("-", "_") + "_sha256"] = "sha256:" + digest(data);
      fs.writeFileSync(options["--" + name + "-output"], data, { flag: "wx" });
    }
    fs.writeFileSync(
      options["--schedule-output"],
      JSON.stringify(plan, null, 2) + "\n",
      { flag: "wx" },
    );
  } finally {
    compose(["down", "--volumes", "--timeout", "5"]);
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}
module.exports = { schedule, sampleFields, runnerInfo };
if (require.main === module)
  main().catch((e) => {
    console.error(e.message);
    process.exitCode = 1;
  });
