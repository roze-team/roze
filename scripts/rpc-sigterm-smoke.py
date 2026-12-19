"""Linux/amd64 smoke test. Run from a checkout with cached Rust dependencies
and the two Docker images below. No host ports or external registry are used.
Run python3 scripts/rpc-sigterm-smoke.py against a local Docker daemon.
"""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess as sp
import tempfile
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
TARGET = Path(os.getenv("CARGO_TARGET_DIR", ROOT / "target" / "sigterm-smoke")).resolve()
IMAGE = "rust:1.98-bookworm"
ETCD = "quay.io/coreos/etcd:v3.5.15"

# Only test logic is replaced. The server entrypoint and lifecycle are generated.
ECHO = """
use super::*;
pub async fn echo(_: ServiceContext, _: roze_context::Context, req: EchoRequest)
    -> Result<EchoResponse, RozeError> {
    eprintln!("echo-entered");
    for _ in 0..500 {
        if std::path::Path::new("/fixture/release").exists() {
            eprintln!("echo-completed");
            return Ok(EchoResponse { payload: req.payload });
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    Err(RozeError::Internal("release timeout".into()))
}
"""
CLIENT = """
use signal_rpc::pb::competitive_v1::{competitive_client::CompetitiveClient, EchoRequest};
#[tokio::main]
async fn main() {
    let channel = roze_grpc::transport::Endpoint::from_static("http://127.0.0.1:4000")
        .connect().await.unwrap();
    let mut client = CompetitiveClient::new(channel);
    let payload = b"sigterm-drain".to_vec();
    let response = client.echo(EchoRequest { payload: payload.clone() }).await.unwrap();
    assert_eq!(response.into_inner().payload, payload);
    println!("echo-verified");
}
"""


def build(work):
    sp.run(["cargo", "build", "--locked", "--offline", "--target-dir", TARGET, "-p", "rozectl"],
           cwd=ROOT, check=True)
    manifest = (ROOT / "Cargo.toml").read_text()
    manifest = re.sub(r"(?ms)^members = \[.*?^\]", 'members = ["apps/signal-rpc"]', manifest)
    (work / "Cargo.toml").write_text(manifest)
    shutil.copy(ROOT / "Cargo.lock", work)
    shutil.copytree(ROOT / "crates", work / "crates")
    app = work / "apps/signal-rpc"
    sp.run([TARGET / "debug/rozectl", "rpc", "protoc",
            ROOT / "benchmarks/competitive/contracts/competitive.proto",
            "--out", app, "--roze-source", "path", "--force"], cwd=work, check=True)
    (app / "src/logic/echo.rs").write_text(ECHO)
    (app / "src/bin").mkdir(exist_ok=True)
    (app / "src/bin/probe.rs").write_text(CLIENT)
    sp.run(["cargo", "build", "--offline", "--target-dir", TARGET, "-p", "signal-rpc"],
           cwd=work, check=True)


def stage(fixture):
    (fixture / "config.yaml").write_text("""name: signal-rpc
profile: development
logging:
  enabled: true
  level: info
  stdout: true
  ansi: false
rpc:
  addr: 127.0.0.1:4000
registry:
  kind: etcd
  endpoints: ["http://127.0.0.1:2379"]
governance:
  timeout_ms: 15000
""")
    # Use the build machine's loader and matching libraries, including on newer glibc.
    for name in ["signal-rpc", "probe"]:
        binary = TARGET / "debug" / name
        shutil.copy(binary, fixture)
        for path in re.findall(r"(/\S+) \(", sp.check_output(["ldd", binary], text=True)):
            shutil.copy(path, fixture)


def docker(*args):
    result = sp.run(["docker", *args], capture_output=True, text=True, timeout=120)
    if result.returncode:
        raise RuntimeError(result.stderr)
    return (result.stdout + (result.stderr if args[0] == "logs" else "")).strip()


def wait_until(check, message, seconds=8):
    limit = time.monotonic() + seconds
    while time.monotonic() < limit:
        if check():
            return
        time.sleep(.05)
    raise RuntimeError(message)


def exercise(fixture):
    label = "roze.drill=" + uuid.uuid4().hex
    server = probe = since = None

    def launch(*args):
        cid = docker("create", "--pull=never", "--label", "roze.test=rpc-sigterm", "--label", label,
                     "--cpus=0.5", "--memory=256m", "--pids-limit=96", "--cap-drop=ALL",
                     "--security-opt=no-new-privileges", *args)
        if not re.fullmatch("[0-9a-f]{64}", cid):
            raise RuntimeError(cid)
        docker("start", cid)
        return cid

    try:
        etcd = launch("--network=none", ETCD, "/usr/local/bin/etcd", "--data-dir=/tmp/test",
                      "--listen-client-urls=http://127.0.0.1:2379",
                      "--advertise-client-urls=http://127.0.0.1:2379")

        def registered():
            return "signal-rpc" in docker("exec", etcd, "/usr/local/bin/etcdctl",
                                          "get", "/roze/services/", "--prefix", "--keys-only")

        def start(name):
            return launch("--network=container:" + etcd, "--read-only",
                          "--user", f"{os.getuid()}:{os.getgid()}",
                          "-v", f"{fixture}:/fixture:ro", "-e", "TOKIO_WORKER_THREADS=2",
                          "-e", "ROZE_CONFIG_PATH=/fixture/config.yaml", IMAGE,
                          "/fixture/ld-linux-x86-64.so.2", "--library-path", "/fixture",
                          "/fixture/" + name)

        if registered():
            raise RuntimeError("expected a fresh registry")
        server = start("signal-rpc")
        wait_until(lambda: registered() and "RPC server listening" in docker("logs", server),
                   "server not ready")
        probe = start("probe")
        wait_until(lambda: "echo-entered" in docker("logs", server), "request did not start")
        print("registered, in-flight request confirmed", flush=True)
        since = str(int(time.time()) - 1)
        with sp.Popen(["docker", "stop", "--signal=SIGTERM", "--timeout=8", server],
                      stdout=sp.DEVNULL) as stop:
            wait_until(lambda: not registered(), "Etcd key still present", 5)
            wait_until(lambda: "RPC shutdown requested" in docker("logs", server),
                       "missing drain notification", 2)
            if docker("inspect", "-f", "{{.State.Running}}", server) != "true":
                raise RuntimeError("server exited before completing the request")
            print("Etcd key removed and server draining before release", flush=True)
            (fixture / "release").touch()
            if stop.wait(timeout=12):
                raise RuntimeError("docker stop failed")
        if docker("wait", probe) != "0" or "echo-verified" not in docker("logs", probe):
            raise RuntimeError("in-flight response failed")
        if registered():
            raise RuntimeError("registration returned after exit")
        print("response verified, no stale registration")
    finally:
        try:
            if probe:
                print(docker("logs", probe))
            if server:
                logs = docker("logs", server)
                print(logs)
                state = json.loads(docker("inspect", "-f", "{{json .State}}", server))
                print("exit:", state["ExitCode"], "OOM:", state["OOMKilled"])
                if since:
                    events = docker("events", "--since", since, "--until", str(int(time.time())+1),
                                    "--filter", "container="+server, "--format", "{{json .}}")
                    signals = [e["Actor"]["Attributes"]["signal"]
                               for e in map(json.loads, events.splitlines()) if e["Action"] == "kill"]
                    print("Docker signals:", signals)
        finally:
            # A create timeout may leave a container without returning its ID.
            selector = ("ps", "-aq", "--no-trunc", "--filter", "label=" + label)
            owned = docker(*selector).splitlines()
            for cid in owned:
                docker("rm", "-fv", cid)
            if docker(*selector):
                raise RuntimeError("test containers remain for " + label)
    if state["Status"] != "exited" or state["ExitCode"] != 0 or state["OOMKilled"] or signals != ["15"]:
        raise RuntimeError("expected only SIGTERM and a clean exit")
    position = 0
    for marker in ('source="external_signal"', 'event="rpc.server.shutdown_requested"',
                   'event="service.registry.unregistered"', 'event="service.stopped"'):
        position = logs.index(marker, position) + len(marker)
    print("PASS: SIGTERM, registry withdrawal, in-flight response, clean exit and cleanup")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="roze-signal-") as tmp:
        work = Path(tmp)
        fixture = work / "fixture"
        fixture.mkdir()
        build(work)
        stage(fixture)
        exercise(fixture)
