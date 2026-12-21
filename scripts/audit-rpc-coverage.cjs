// Offline audit of one service's bounded JSONL export. Never prints log content.
'use strict';
const readline = require('node:readline');

const valid = value => typeof value === 'string' && value.trim().length > 0;
const reason = value => value !== 'invalid_reason' && typeof value === 'string' && /^[a-z][a-z0-9_]{0,63}$/.test(value);
const percent = (count, total) => total ? count * 100 / total : null;

async function audit(lines) {
  const spans = new Map();
  let malformed = 0, unlinked = 0, terminals = 0, failures = 0, covered = 0, paired = 0;
  for await (const line of lines) {
    if (!line.trim()) continue;
    let entry;
    try { entry = JSON.parse(line); } catch { malformed++; continue; }
    const f = entry?.fields ?? entry;
    if (!f || typeof f !== 'object') { malformed++; continue; }
    const start = f.event === 'rpc.method.started';
    const failed = ['rpc.method.failed', 'rpc.method.rejected'].includes(f.event);
    const end = failed || ['rpc.method.completed', 'rpc.method.cancelled'].includes(f.event);
    const annotation = f.event === 'rpc.business.failure';
    if (!start && !end && !annotation) continue;
    if (end) terminals++;
    if (failed) failures++;
    if (![f.request_id, f.trace_id, f.span_id].every(valid)) { unlinked++; continue; }
    const key = JSON.stringify([f.request_id, f.trace_id, f.span_id]);
    const s = spans.get(key) ?? {starts:0, ends:0, failed:false, reason:false};
    if (start) s.starts++;
    if (end) s.ends++;
    if (failed) s.failed = true;
    if ((annotation && reason(f.reason)) || (failed && reason(f.business_reason))) s.reason = true;
    spans.set(key, s);
  }
  let incomplete = 0;
  for (const s of spans.values()) {
    if (s.starts !== 1 || s.ends !== 1) { incomplete++; continue; }
    paired++;
    if (s.failed && s.reason) covered++;
  }
  return {terminals, paired, failures, covered, malformed, unlinked, incomplete,
    paired_percent: percent(paired, terminals), reason_percent: percent(covered, failures)};
}

module.exports = {audit};
if (require.main === module) {
  audit(readline.createInterface({input:process.stdin, crlfDelay:Infinity})).then(result => {
    console.log(JSON.stringify(result));
    if (result.malformed || result.incomplete || result.unlinked ||
        result.paired_percent !== 100 || result.reason_percent !== 100) process.exitCode = 1;
  });
}
