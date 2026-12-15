use super::*;
use roze_local_cache::LocalCache;
use std::sync::Arc;
use tokio::sync::RwLock;

/// A bounded read-through L1 for one Redis namespace and value type.
/// Share clones across tasks. Invalidation is local to this group of clones;
/// other processes must receive invalidations or wait for the L1 TTL.
#[derive(Clone)]
pub struct LayeredCache<T> {
    local: LocalCache<String, Option<T>>,
    remote: RedisCache,
    gates: Arc<[RwLock<()>; 64]>,
    local_ttl: Duration,
    remote_ttl: Duration,
}

impl<T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static> LayeredCache<T> {
    pub fn new(
        remote: RedisCache,
        capacity: u64,
        local_ttl: Duration,
        remote_ttl: Duration,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            capacity > 0 && !local_ttl.is_zero() && local_ttl <= remote_ttl,
            "require capacity > 0 and 0 < local TTL <= remote TTL"
        );
        Ok(Self {
            local: LocalCache::with_capacity(capacity),
            remote,
            gates: Arc::new(std::array::from_fn(|_| RwLock::new(()))),
            local_ttl,
            remote_ttl,
        })
    }

    fn gate(&self, key: &str) -> &RwLock<()> {
        let mut hash = DefaultHasher::new();
        key.hash(&mut hash);
        &self.gates[hash.finish() as usize % self.gates.len()]
    }

    /// Do not invalidate from inside a loader. Invalidation waits for current fills.
    pub async fn get_or_load<F, Fut>(&self, key: &str, loader: F) -> anyhow::Result<Option<T>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<Option<T>>>,
    {
        let _read = self.gate(key).read().await;
        let owned = key.to_owned();
        if let Some(hit) = self.local.get(&owned).await {
            return Ok(hit);
        }
        let value = self
            .remote
            .get_or_set_json_option(key, Some(self.remote_ttl), Some(self.local_ttl), loader)
            .await?;
        self.local
            .insert_with_ttl(owned, value.clone(), Some(self.local_ttl))
            .await;
        Ok(value)
    }

    pub async fn invalidate(&self, key: &str) -> anyhow::Result<()> {
        let _write = self.gate(key).write().await;
        self.local.remove(&key.to_owned()).await;
        self.remote.del(key).await
    }

    /// Apply an invalidation received from another process without deleting Redis again.
    pub async fn evict_local(&self, key: &str) {
        let _write = self.gate(key).write().await;
        self.local.remove(&key.to_owned()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    #[ignore = "requires ROZE_TEST_REDIS_URL"]
    async fn layered_redis_round_trip() -> anyhow::Result<()> {
        let redis = RedisCache::connect(&CacheConfig {
            url: std::env::var("ROZE_TEST_REDIS_URL")?,
            cluster_urls: vec![],
            namespace: format!(
                "roze-layered-{}-{}",
                std::process::id(),
                super::current_millis()
            ),
            default_ttl_secs: 30,
        })
        .await?;
        let cache =
            LayeredCache::<u64>::new(redis, 10, Duration::from_secs(2), Duration::from_secs(30))?;
        assert_eq!(
            cache.get_or_load("k", || async { Ok(Some(3)) }).await?,
            Some(3)
        );
        cache.evict_local("k").await;
        assert_eq!(
            cache
                .get_or_load("k", || async { panic!("expected L2 hit") })
                .await?,
            Some(3)
        );
        cache.invalidate("k").await?;
        assert_eq!(cache.get_or_load("k", || async { Ok(None) }).await?, None);
        cache.invalidate("k").await
    }

    #[tokio::test]
    async fn clones_share_positive_and_negative_entries_and_eviction() {
        let redis = RedisCache::connect(&CacheConfig {
            url: "redis://127.0.0.1/".into(),
            cluster_urls: vec![],
            namespace: "test".into(),
            default_ttl_secs: 30,
        })
        .await
        .unwrap();
        let cache =
            LayeredCache::<u64>::new(redis, 10, Duration::from_secs(1), Duration::from_secs(30))
                .unwrap();
        for value in [None, Some(5)] {
            cache.local.insert("k".into(), value).await;
            assert_eq!(
                cache
                    .clone()
                    .get_or_load("k", || async { panic!("unexpected miss") })
                    .await
                    .unwrap(),
                value
            );
            let guard = cache.gate("k").read().await;
            let other = cache.clone();
            let task = tokio::spawn(async move { other.evict_local("k").await });
            tokio::task::yield_now().await;
            assert!(!task.is_finished());
            drop(guard);
            task.await.unwrap();
            assert_eq!(cache.local.get(&"k".into()).await, None);
        }
    }
}
