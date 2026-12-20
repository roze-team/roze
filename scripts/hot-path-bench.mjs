// Pass the HTTP lib test and RPC ewma_p2c executable for each revision.
// Build both pairs first so compilation does not compete with sampling.
import { execFileSync } from 'node:child_process';
import { resolve } from 'node:path';

const paths = process.argv.slice(2).map(p => resolve(p));
if (paths.length !== 4) {
  throw new Error('Usage: node scripts/hot-path-bench.mjs old-http old-rpc new-http new-rpc');
}
const metrics = ['http_static', 'http_params', 'http_escaped',
  'ewma_p2c_pick_and_finish_64', 'ewma_p2c_churn_64'];
const samples = [[], []];
const run = (file, args) => execFileSync(file, args, {
  encoding: 'utf8', timeout: 120000, stdio: ['ignore', 'pipe', 'inherit'],
});
for (const index of [0, 1, 1, 0, 0, 1, 1, 0]) {
  const http = run(paths[index * 2], ['bench_route_match', '--ignored', '--nocapture']);
  const rpc = run(paths[index * 2 + 1], ['--bench', '--output-format', 'bencher',
    '--noplot', '--discard-baseline', '--warm-up-time', '1', '--measurement-time', '2',
    '--sample-size', '20', '--nresamples', '1000']);
  const row = {};
  for (const [, name, ns] of http.matchAll(/hot_path (\w+) (\d+)/g)) row[name] = Number(ns);
  for (const [, name, ns] of rpc.matchAll(/test (\w+) \.\.\. bench:\s+(\d+) ns\/iter/g)) row[name] = Number(ns);
  if (!metrics.every(key => row[key] > 0)) throw new Error('Incomplete sample: ' + http + rpc);
  samples[index].push(row);
  console.log(index ? 'candidate' : 'baseline', JSON.stringify(row));
}
for (const key of metrics) {
  const [before, after] = samples.map(rows => {
    const values = rows.map(row => row[key]).sort((a, b) => a - b);
    return (values[1] + values[2]) / 2;
  });
  const change = 100 * (after / before - 1);
  console.log(key, before, '->', after, 'ns', change.toFixed(1) + '%');
  if (after > before * 1.05) process.exitCode = 1;
}
