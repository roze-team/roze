// Compare both parser revisions in one optimized process, without building the CLI.
const { execFileSync } = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");
const root = path.resolve(__dirname, "..");
const dir = path.join(root, "target", "bench-api-parser");
const parser = "apps/rozectl/src/parser.rs";
fs.mkdirSync(dir, { recursive: true });
const base = path.join(dir, "base.rs");
fs.writeFileSync(base, execFileSync("git", ["show", "f80bd27f2:" + parser], { cwd: root }));
fs.copyFileSync(path.join(__dirname, "bench-api-parser.rs"), path.join(dir, "main.rs"));
fs.writeFileSync(path.join(dir, "Cargo.toml"), `[workspace]
[package]
name = "bench-api-parser"
edition = "2021"
version = "0.0.0"
[[bin]]
name = "bench-api-parser"
path = "main.rs"
[dependencies]
logos = "=0.16.2"
thiserror = "=2.0.18"
`);
execFileSync("cargo", ["run", "--release", "--offline", "--quiet", "-j", "1"], {
  cwd: dir,
  stdio: "inherit",
  env: {
    ...process.env,
    PARSER_BASE: base,
    PARSER_NEW: path.join(root, parser),
    PARSER_EXAMPLE: path.join(root, "example/user.api"),
  },
});
