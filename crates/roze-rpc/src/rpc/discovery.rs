use super::{Registry, ServiceInstance, Status};
use sha2::{Digest, Sha256};
use std::{
    path::PathBuf,
    time::{Duration, Instant, SystemTime},
};

pub(super) const MAX_AGE: Duration = Duration::from_secs(60);
pub(super) const LOOKUP_TIMEOUT: Duration = Duration::from_millis(500);
#[derive(serde::Serialize, serde::Deserialize)]
struct Snapshot {
    written: SystemTime,
    scope: String,
    instances: Vec<ServiceInstance>,
}

struct Entry {
    at: Instant,
    instances: Vec<ServiceInstance>,
}

#[derive(Default)]
pub(super) struct Cache {
    current: Option<Entry>,
    disk: Option<(PathBuf, String)>,
    retry_at: Option<Instant>,
}

impl Cache {
    pub(super) fn new(dir: Option<PathBuf>, scope: &str) -> Self {
        let disk = dir.map(|dir| {
            use base64::Engine;
            let key = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(Sha256::digest(scope.as_bytes()));
            (dir.join(format!("rpc-{key}.json")), key)
        });
        Self {
            disk,
            ..Self::default()
        }
    }

    async fn restore(&mut self) {
        let Some((path, scope)) = self.disk.clone() else {
            return;
        };
        let Ok(Some(entry)) = tokio::task::spawn_blocking(move || {
            let file = std::fs::File::open(path).ok()?;
            if file.metadata().ok()?.len() > 4 * 1024 * 1024 {
                return None;
            }
            let snapshot: Snapshot = serde_json::from_reader(std::io::BufReader::new(file)).ok()?;
            let age = snapshot.written.elapsed().ok()?;
            if age >= MAX_AGE || snapshot.scope != scope {
                return None;
            }
            Some(Entry {
                at: Instant::now().checked_sub(age)?,
                instances: snapshot.instances,
            })
        })
        .await
        else {
            return;
        };
        self.current = Some(entry);
    }

    pub(super) async fn update(&mut self, instances: Vec<ServiceInstance>) {
        self.retry_at = None;
        self.current = Some(Entry {
            at: Instant::now(),
            instances: instances.clone(),
        });
        let Some((path, scope)) = self.disk.clone() else {
            return;
        };
        // Store a tombstone for an authoritative empty list. Never persist arbitrary metadata.
        let mut snapshot = Snapshot {
            written: SystemTime::now(),
            scope,
            instances,
        };
        for instance in &mut snapshot.instances {
            instance
                .metadata
                .retain(|k, _| matches!(k.as_str(), "zone" | "healthy" | "draining"));
        }
        let result = tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let dir = path.parent().expect("snapshot parent");
            let write = || -> anyhow::Result<()> {
                let mut file = tempfile::NamedTempFile::new_in(dir)?;
                serde_json::to_writer(file.as_file_mut(), &snapshot)?;
                file.persist(&path)?;
                Ok(())
            };
            let result = write();
            if result.is_err() {
                let _ = std::fs::remove_file(path);
            }
            result
        })
        .await;
        if !matches!(result, Ok(Ok(()))) {
            tracing::warn!("RPC snapshot persistence failed");
        }
    }

    pub(super) async fn resolve(
        &mut self,
        registry: &dyn Registry,
        service: &str,
        ttl: Duration,
        timeout: Duration,
    ) -> Result<Vec<ServiceInstance>, Status> {
        if let Some(entry) = &self.current {
            if entry.at.elapsed() < ttl.min(MAX_AGE) {
                return Ok(entry.instances.clone());
            }
        }
        if self.retry_at.is_none_or(|t| Instant::now() >= t) {
            match tokio::time::timeout(timeout.min(LOOKUP_TIMEOUT), registry.discover(service))
                .await
            {
                Ok(Ok(instances)) => {
                    self.update(instances.clone()).await;
                    return Ok(instances);
                }
                _ => {
                    tracing::warn!(service, "RPC discovery unavailable; checking bounded cache");
                    self.retry_at = Some(Instant::now() + Duration::from_secs(1));
                    if self.current.is_none() {
                        self.restore().await;
                    }
                }
            }
        }
        self.current
            .as_ref()
            .filter(|e| e.at.elapsed() < MAX_AGE)
            .map(|e| e.instances.clone())
            .ok_or_else(|| Status::unavailable("RPC discovery failed without a valid snapshot"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::MemoryRegistry;

    struct Offline;
    #[async_trait::async_trait]
    impl Registry for Offline {
        async fn register(&self, _: ServiceInstance) -> anyhow::Result<()> {
            unreachable!()
        }
        async fn deregister(&self, _: &str, _: &str) -> anyhow::Result<()> {
            unreachable!()
        }
        async fn discover(&self, _: &str) -> anyhow::Result<Vec<ServiceInstance>> {
            anyhow::bail!("offline")
        }
    }

    #[tokio::test]
    async fn snapshots_are_scoped_bounded_and_tombstoned() {
        let dir = tempfile::tempdir().unwrap();
        let cache = |scope| Cache::new(Some(dir.path().into()), scope);
        let ttl = Duration::ZERO;
        let timeout = Duration::from_secs(1);
        let mut first = cache("a");
        let mut instance = ServiceInstance::new("test", "127.0.0.1:1234");
        instance.metadata.insert("secret".into(), "hidden".into());
        first.update(vec![instance]).await;
        let mut restarted = cache("a");
        let restored = restarted
            .resolve(&Offline, "test", ttl, timeout)
            .await
            .unwrap();
        assert!(restored[0].metadata.is_empty());
        assert!(cache("b")
            .resolve(&Offline, "test", ttl, timeout)
            .await
            .is_err());
        restarted.current.as_mut().unwrap().at = Instant::now() - MAX_AGE;
        assert!(restarted
            .resolve(&Offline, "test", ttl, timeout)
            .await
            .is_err());
        let path = &first.disk.as_ref().unwrap().0;
        let mut snapshot: Snapshot = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        for date in [SystemTime::now() - MAX_AGE, SystemTime::now() + MAX_AGE] {
            snapshot.written = date;
            std::fs::write(path, serde_json::to_vec(&snapshot).unwrap()).unwrap();
            assert!(cache("a")
                .resolve(&Offline, "test", ttl, timeout)
                .await
                .is_err());
        }
        std::fs::write(path, b"invalid").unwrap();
        assert!(cache("a")
            .resolve(&Offline, "test", ttl, timeout)
            .await
            .is_err());
        first.update(restored).await;
        assert!(first
            .resolve(&MemoryRegistry::default(), "test", ttl, timeout)
            .await
            .unwrap()
            .is_empty());
        assert!(cache("a")
            .resolve(&Offline, "test", ttl, timeout)
            .await
            .unwrap()
            .is_empty());
    }
}
