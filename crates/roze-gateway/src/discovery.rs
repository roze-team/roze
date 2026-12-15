//! One bounded, lazy background refresh loop per configured gateway service.
//! Watch messages are invalidation hints. Only authoritative reads renew the lease.
use super::{Registry, ServiceInstance};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{timeout, Instant},
};

#[derive(Clone)]
struct Snapshot {
    read_at: Instant,
    instances: Arc<[ServiceInstance]>,
}

#[derive(Default)]
pub(super) struct Discovery {
    receiver: OnceLock<watch::Receiver<Option<Snapshot>>>,
}

impl Discovery {
    pub(super) async fn read(
        &self,
        registry: &Arc<dyn Registry>,
        name: &str,
        ttl: Duration,
    ) -> anyhow::Result<Arc<[ServiceInstance]>> {
        let rx = self.receiver.get_or_init(|| {
            let (tx, rx) = watch::channel(None);
            let registry = registry.clone();
            let name = name.to_owned();
            tokio::spawn(async move {
                tokio::select! {
                    _=tx.closed()=>{},
                    _=refresh(&tx,registry,&name,ttl)=>{},
                }
            });
            rx
        });
        let mut reader = rx.clone();
        // A cold or expired read waits for a successful refresh under the caller's deadline.
        let snapshot = reader
            .wait_for(|s| s.as_ref().is_some_and(|s| s.read_at.elapsed() < ttl))
            .await?;
        Ok(snapshot
            .as_ref()
            .expect("checked snapshot")
            .instances
            .clone())
    }
}

async fn refresh(
    tx: &watch::Sender<Option<Snapshot>>,
    registry: Arc<dyn Registry>,
    name: &str,
    ttl: Duration,
) {
    let period = (ttl / 3).clamp(Duration::from_millis(25), Duration::from_secs(2));
    let mut changes = None;
    let mut failed = false;
    loop {
        let read_at = Instant::now();
        match timeout(period, registry.discover(name)).await {
            Ok(Ok(instances)) => {
                observe_refresh(
                    name,
                    if instances.is_empty() {
                        "empty"
                    } else {
                        "ready"
                    },
                );
                // Explicit removal (including an empty result) must never revive old instances.
                tx.send_replace(Some(Snapshot {
                    read_at,
                    instances: instances.into(),
                }));
                if failed {
                    tracing::info!(service = name, "registry refresh recovered");
                }
                failed = false;
            }
            _ => {
                observe_refresh(name, "failed");
                if !failed {
                    tracing::warn!(
                        service = name,
                        "registry refresh unavailable; retaining bounded snapshot"
                    );
                }
                failed = true;
            }
        }
        if changes.is_none() && registry.supports_watch() {
            changes = timeout(period / 2, registry.watch(name))
                .await
                .ok()
                .and_then(Result::ok);
        }
        if let Some(rx) = changes.as_mut() {
            match timeout(period, rx.recv()).await {
                Ok(Some(_)) => {
                    // Coalesce a burst of updates and bound rediscovery QPS.
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    for _ in 0..256 {
                        if rx.try_recv().is_err() {
                            break;
                        }
                    }
                }
                Ok(None) => {
                    changes = None;
                    tokio::time::sleep(period).await;
                }
                Err(_) => {}
            }
        } else {
            tokio::time::sleep(period).await;
        }
    }
}

fn observe_refresh(service: &str, outcome: &'static str) {
    roze_metrics::gateway_metrics_registry().inc_counter(
        "roze_gateway_discovery_refresh_total",
        roze_metrics::MetricLabels::new()
            .insert("service", service)
            .insert("outcome", outcome),
        1,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use roze_rpc::registry::MemoryRegistry;
    struct Failing(std::sync::atomic::AtomicUsize);
    #[async_trait::async_trait]
    impl Registry for Failing {
        async fn register(&self, _: ServiceInstance) -> anyhow::Result<()> {
            unreachable!()
        }
        async fn deregister(&self, _: &str, _: &str) -> anyhow::Result<()> {
            unreachable!()
        }
        async fn discover(&self, name: &str) -> anyhow::Result<Vec<ServiceInstance>> {
            if self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                Ok(vec![ServiceInstance::new(name, "healthy")])
            } else {
                anyhow::bail!("offline")
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn outage_serves_last_snapshot_only_within_lease() {
        let registry: Arc<dyn Registry> = Arc::new(Failing(0.into()));
        let cache = Discovery::default();
        let ttl = Duration::from_secs(9);
        assert_eq!(
            cache.read(&registry, "svc", ttl).await.unwrap()[0].addr,
            "healthy"
        );
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(
            cache.read(&registry, "svc", ttl).await.unwrap()[0].addr,
            "healthy"
        );
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert!(
            timeout(Duration::from_millis(50), cache.read(&registry, "svc", ttl))
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn explicit_empty_snapshot_revokes_and_drop_releases_registry() {
        let source = Arc::new(MemoryRegistry::default());
        source
            .register(ServiceInstance::new("svc", "one"))
            .await
            .unwrap();
        let registry: Arc<dyn Registry> = source.clone();
        let cache = Discovery::default();
        let ttl = Duration::from_millis(300);
        assert_eq!(cache.read(&registry, "svc", ttl).await.unwrap().len(), 1);
        source.deregister("svc", "one").await.unwrap();
        timeout(Duration::from_secs(2), async {
            while !cache.read(&registry, "svc", ttl).await.unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        drop(cache);
        drop(registry);
        timeout(Duration::from_secs(1), async {
            while Arc::strong_count(&source) > 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}
