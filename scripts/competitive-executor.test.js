"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const {
  schedule,
  sampleFields,
  runnerInfo,
} = require("../benchmarks/competitive/runners/executor");
const {
  loadDocuments,
  verifyDocuments,
} = require("./competitive-input-verify");

test("six scenarios each get five adjacent, counterbalanced pairs", () => {
  const { workloads, baseline } = loadDocuments();
  const pairs = schedule(workloads.scenarios, baseline.measurement.samples);
  assert.equal(pairs.length, 30);
  for (const { id } of workloads.scenarios) {
    const rows = pairs.filter((p) => p.scenario === id);
    assert.deepEqual(
      rows.map((p) => p.sample_index),
      [0, 1, 2, 3, 4],
    );
    assert.ok(
      [2, 3].includes(rows.filter((p) => p.order[0] === "roze").length),
    );
  }
  assert.equal(pairs.filter((p) => p.order[0] === "go-zero").length, 15);
});
test("derive throughput from the measured process CPU and elapsed interval", () => {
  const result = sampleFields(
    { requestCount: 500, confirmedCount: 480, errorCount: 0 },
    100,
    2100,
    4,
    1024,
  );
  assert.equal(result.throughputPerCore, 125);
  assert.equal(result.confirmedThroughput, 240);
  assert.equal(result.durationSeconds, 2);
  assert.equal(Date.parse(result.startedAt), 100);
  assert.equal(Date.parse(result.finishedAt), 2100);
  assert.throws(() =>
    sampleFields({ requestCount: 1, errorCount: 1 }, 0, 500, 1, 1),
  );
});
test("formal mode cannot run without an explicit exclusive allocation", () => {
  const key = "ROZE_COMPETITIVE_EXCLUSIVE";
  const prev = process.env[key];
  try {
    delete process.env[key];
    assert.throws(() => runnerInfo(false));
  } finally {
    if (prev !== undefined) process.env[key] = prev;
  }
});
test("each new workload requires both implementations", () => {
  for (const name of ["roze", "go-zero"])
    for (const id of [
      "db-cache-aside",
      "mq-outbox-inbox",
      "registry-slow-node-fault",
    ]) {
      const { baseline, workloads, contract, inputs } = loadDocuments();
      const manifest = JSON.parse(inputs["overlay-manifest.json"]);
      manifest.mappings = manifest.mappings.filter(
        (m) => m.implementation !== name || m.scenario !== id,
      );
      inputs["overlay-manifest.json"] = JSON.stringify(manifest);
      assert.throws(
        () => verifyDocuments(baseline, workloads, contract, inputs),
        /overlay coverage/,
      );
    }
});
