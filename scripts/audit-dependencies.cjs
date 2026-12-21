// Run from the workspace being measured. Each package gets its own resolution.
const { execFileSync } = require("node:child_process");

const packages = process.argv.slice(2);
if (!packages.length) packages.push("--workspace");
const target = process.env.AUDIT_TARGET || "x86_64-unknown-linux-gnu";
const noDefaults = process.env.AUDIT_NO_DEFAULTS === "1";
const features = process.env.AUDIT_FEATURES || "";
console.log(JSON.stringify({ target, noDefaults, features, edges: "normal,build" }));
for (const name of packages) {
  const output = execFileSync("cargo", [
    "tree", "--locked", "--offline", "--target", target,
    "-e", "normal,build", "--prefix", "none", "-f", "{p}",
    ...(noDefaults ? ["--no-default-features"] : []),
    ...(features ? ["--features", features] : []),
    ...(name === "--workspace" ? [name] : ["-p", name]),
  ], { encoding: "utf8", maxBuffer: 16 * 1024 * 1024 });
  const versions = new Map();
  for (const line of output.split(/\r?\n/)) {
    if (!line.trim()) continue;
    const match = line.match(/^(\S+) v(\S+)/);
    if (!match) throw new Error(`Unexpected cargo tree row: ${line}`);
    const [, id, version] = match;
    if (!versions.has(id)) versions.set(id, new Set());
    versions.get(id).add(version);
  }
  const entries = [...versions].sort(([a], [b]) => a.localeCompare(b))
    .map(([id, values]) => [id, [...values].sort()]);
  const duplicates = entries.filter(([, values]) => values.length > 1);
  const drivers = entries.filter(([id]) =>
    /^(mongodb|redis|sqlx|sqlx-mysql|sqlx-postgres|sqlx-sqlite|image|.*jpeg.*)$/.test(id));
  console.log(JSON.stringify({
    name, packages: entries.reduce((sum, [, values]) => sum + values.length, 0),
    multiVersionNames: duplicates.length, drivers: Object.fromEntries(drivers),
    duplicates: Object.fromEntries(duplicates),
  }));
}
