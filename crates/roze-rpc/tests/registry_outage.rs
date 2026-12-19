//! Run with cargo test -p roze-rpc --test registry_outage -- --ignored --nocapture
//! Only the freshly created, randomly published loopback container is stopped.
use futures_util::stream;
use roze_grpc::transport::{Request, Response, Status};
use roze_grpc::{transport::Server, GrpcRouter};
use tokio::sync::{oneshot, Notify};
use tonic_health::pb::{
    health_server::{Health, HealthServer},
    HealthCheckRequest, HealthCheckResponse,
};

#[derive(Default, Clone)]
struct TestHealth {
    checks: Arc<std::sync::atomic::AtomicUsize>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}
#[async_trait::async_trait]
impl Health for TestHealth {
    async fn check(
        &self,
        req: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        self.checks
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if req.get_ref().service == "slow" {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(Response::new(HealthCheckResponse { status: 1 }))
    }
    type WatchStream = stream::Empty<Result<HealthCheckResponse, Status>>;
    async fn watch(
        &self,
        _: Request<HealthCheckRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        Err(Status::unimplemented("unused"))
    }
}
use roze_rpc::{
    balance::AttemptOutcome,
    health::check_channel,
    registry::{registry_config_from_rpc_client_etcd, EtcdRegistry, Registry},
    rpc::{DynamicRpcChannels, ServiceRegistrationGuard},
};
use std::{process::Command, sync::Arc, time::Duration};
use tokio::net::TcpListener;

struct Sandbox(String);
fn docker(args: &[&str]) -> String {
    let out = Command::new("docker").args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-fv", &self.0]).status();
    }
}

impl Sandbox {
    fn start() -> Self {
        let addr = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let publish = format!("{addr}:2379");
        let id = docker(&[
            "run",
            "-d",
            "--pull=never",
            "--label",
            "roze.test=registry-outage",
            "--cpus=0.5",
            "--memory=256m",
            "-p",
            &publish,
            "quay.io/coreos/etcd:v3.5.15",
            "/usr/local/bin/etcd",
            "--listen-client-urls=http://0.0.0.0:2379",
            "--advertise-client-urls=http://127.0.0.1:2379",
            "--data-dir=/tmp/roze-etcd",
        ]);
        assert!(id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()));
        Self(id)
    }
    fn endpoint(&self) -> String {
        format!("http://{}", docker(&["port", &self.0, "2379/tcp"]))
    }
}

fn config(endpoint: &str) -> roze_config::RpcClientConfig {
    serde_json::from_value(serde_json::json!({"etcd":{"key":"orders.rpc","hosts":[endpoint]}}))
        .unwrap()
}
fn client(endpoint: &str) -> DynamicRpcChannels {
    DynamicRpcChannels::from_config(&config(endpoint))
        .unwrap()
        .unwrap()
        .with_cache_ttl(Duration::ZERO)
}
async fn call(c: &DynamicRpcChannels) {
    let (channel, lease) = c.attempt("orders").await.unwrap().into_parts();
    check_channel(channel, "").await.unwrap();
    lease.finish(AttemptOutcome::Success);
}

fn restart(endpoint: &str, expect: &str) {
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "registry_outage", "--nocapture"])
        .env("ROZE_DRILL_CHILD", expect)
        .env("ROZE_DRILL_ENDPOINT", endpoint)
        .status()
        .unwrap();
    assert!(status.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker with cached quay.io/coreos/etcd:v3.5.15"]
async fn registry_outage() {
    if std::env::var_os("ROZE_DRILL_PARENT").is_none() {
        let dir = tempfile::tempdir().unwrap();
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "registry_outage", "--nocapture"])
            .env("ROZE_DRILL_PARENT", "1")
            .env("ROZE_RPC_SNAPSHOT_DIR", dir.path())
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    if let Ok(expect) = std::env::var("ROZE_DRILL_CHILD") {
        let c = client(&std::env::var("ROZE_DRILL_ENDPOINT").unwrap());
        if expect == "live" {
            c.initial_channel("orders").await.unwrap();
            call(&c).await;
        } else {
            let error = c.attempt("orders").await.err().expect("withdrawn");
            assert_eq!(error.message(), "no eligible RPC instances");
        }
        return;
    }
    let sandbox = Sandbox::start();
    let endpoint = sandbox.endpoint();
    let registry = Arc::new(EtcdRegistry::new(&registry_config_from_rpc_client_etcd(
        config(&endpoint).etcd.as_ref().unwrap(),
    )));
    wait_ready(&registry).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = stream::unfold(listener, |listener| async move {
        let conn = listener.accept().await.map(|(conn, _)| conn);
        Some((conn, listener))
    });
    let health = TestHealth::default();
    let service = HealthServer::new(health.clone());
    let mut guard = ServiceRegistrationGuard::start(registry.clone(), "orders.rpc", addr)
        .await
        .unwrap();
    let (stop, stopping) = oneshot::channel();
    let (withdrawn, draining) = oneshot::channel();
    let server = tokio::spawn(async move {
        Server::builder()
            .serve_with_incoming_shutdown(GrpcRouter::new(service), incoming, async move {
                stopping.await.unwrap();
                guard.begin_drain().await;
                withdrawn.send(()).unwrap();
            })
            .await
            .unwrap();
    });
    let c = client(&endpoint);
    // The first host accepts a TCP handshake but never answers a range read.
    let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut multi = config(&endpoint);
    multi
        .etcd
        .as_mut()
        .unwrap()
        .hosts
        .insert(0, format!("http://{}", stalled.local_addr().unwrap()));
    let failover = DynamicRpcChannels::from_config(&multi).unwrap().unwrap();
    call(&failover).await;
    drop(failover);
    drop(stalled);
    println!("discovery reached second Etcd endpoint after stalled first host");
    call(&c).await;
    for _ in 0..3 {
        c.attempt("orders")
            .await
            .unwrap()
            .into_parts()
            .1
            .finish(AttemptOutcome::Timeout);
    }
    assert!(c.attempt("orders").await.is_err());
    tokio::time::timeout(Duration::from_secs(8), async {
        while health.checks.load(std::sync::atomic::Ordering::SeqCst) < 3 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    call(&c).await;
    println!("active health probe reached isolated gRPC server without business traffic");
    docker(&["stop", "-t", "2", &sandbox.0]);
    assert!(registry.discover("orders.rpc").await.is_err());
    call(&c).await;
    restart(&endpoint, "live");
    println!("live client and restarted process served gRPC during total registry outage");
    docker(&["start", &sandbox.0]);
    assert_eq!(sandbox.endpoint(), endpoint);
    wait_ready(&registry).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    call(&c).await;
    let (channel, lease) = c.attempt("orders").await.unwrap().into_parts();
    let request = tokio::spawn(check_channel(channel, "slow"));
    tokio::time::timeout(Duration::from_secs(3), health.entered.notified())
        .await
        .unwrap();
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), draining)
        .await
        .unwrap()
        .unwrap();
    assert!(!request.is_finished() && !server.is_finished());
    assert!(registry.discover("orders.rpc").await.unwrap().is_empty());
    assert!(c.attempt("orders").await.is_err());
    health.release.notify_one();
    request.await.unwrap().unwrap();
    lease.finish(AttemptOutcome::Success);
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    println!("in-flight gRPC completed after withdrawal and graceful drain");
    docker(&["stop", "-t", "2", &sandbox.0]);
    restart(&endpoint, "empty");
    println!("deregistration survived second outage and client restart");
}

async fn wait_ready(reg: &EtcdRegistry) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while reg.discover("orders.rpc").await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
}
