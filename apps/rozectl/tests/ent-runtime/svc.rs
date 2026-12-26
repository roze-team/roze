use roze_ent::DatabaseConnection;
use std::{collections::BTreeMap, future::Future, sync::Mutex, time::Duration};

use std::sync::atomic::{AtomicUsize, Ordering as CountOrdering};
static REVISIONS: AtomicUsize = AtomicUsize::new(0);
static LOADS: AtomicUsize = AtomicUsize::new(0);

pub fn read_counts() -> (usize, usize) {
    (
        REVISIONS.load(CountOrdering::Relaxed),
        LOADS.load(CountOrdering::Relaxed),
    )
}

pub struct ServiceContext {
    pub db: DatabaseConnection,
    pub cache: Option<TestCache>,
}
impl ServiceContext {
    pub fn read_db(&self) -> anyhow::Result<&DatabaseConnection> {
        Ok(&self.db)
    }
    pub fn write_db(&self) -> anyhow::Result<&DatabaseConnection> {
        Ok(&self.db)
    }
}

#[derive(Default)]
pub struct TestCache {
    pub live: Option<roze_cache::RedisCache>,
    peer: Option<roze_cache::RedisCache>,
    failures: std::sync::atomic::AtomicUsize,
    keys: Mutex<std::collections::BTreeSet<String>>,
    rows: Mutex<BTreeMap<String, serde_json::Value>>,
    pub removed: Mutex<Vec<String>>,
}
impl TestCache {
    pub async fn model_primary<T, F, Fut>(&self, key: &str, read: F) -> anyhow::Result<Option<T>>
    where
        T: Clone + Send + Sync + 'static,
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<Option<T>>>,
    {
        if let Some(c) = &self.live {
            c.model_primary(key, read).await
        } else {
            read().await
        }
    }
    pub async fn cluster_model_read<T, F, Fut>(
        &self,
        key: &str,
        read: F,
    ) -> anyhow::Result<Option<T>>
    where
        T: Clone + Send + Sync + 'static,
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<Option<T>>>,
    {
        self.live
            .as_ref()
            .unwrap()
            .cluster_model_read(key, read)
            .await
    }
    pub fn is_cluster(&self) -> bool {
        self.live.as_ref().is_some_and(|c| c.is_cluster())
    }
    pub async fn leased_model_revision<F, Fut, G, Grant>(
        &self,
        read: F,
        grant: G,
    ) -> anyhow::Result<String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<String>>,
        G: FnOnce(String) -> Grant,
        Grant: Future<Output = anyhow::Result<Option<std::time::Instant>>>,
    {
        self.live
            .as_ref()
            .unwrap()
            .leased_model_revision(
                || {
                    REVISIONS.fetch_add(1, CountOrdering::Relaxed);
                    read()
                },
                |v| {
                    REVISIONS.fetch_add(1, CountOrdering::Relaxed);
                    grant(v)
                },
            )
            .await
    }
    pub async fn prepare_model_queue<F, Fut>(&self, prepare: F) -> anyhow::Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<()>>,
    {
        if let Some(c) = &self.live {
            c.prepare_model_queue(prepare).await
        } else {
            prepare().await
        }
    }
    pub fn peer_cache(&self) -> Self {
        Self {
            live: self.peer.clone(),
            ..Self::default()
        }
    }
    pub async fn model_cache_ready<F, Fut, G>(&self, check: F) -> anyhow::Result<bool>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<Option<G>>>,
    {
        match &self.live {
            Some(redis) => redis.model_cache_ready(check).await,
            None => Ok(check().await?.is_some()),
        }
    }
    pub async fn revoke_model_cache(&self) {
        if let Some(redis) = &self.live {
            redis.revoke_model_cache().await
        }
    }
    pub fn key(&self, key: &str) -> String {
        self.live
            .as_ref()
            .map_or_else(|| format!("memory:{key}"), |c| c.key(key))
    }
    pub async fn connect() -> anyhow::Result<Self> {
        let cluster_urls: Vec<_> = std::env::var("ROZECTL_TEST_REDIS_CLUSTER_URLS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|url| !url.is_empty())
            .map(str::to_owned)
            .collect();
        let Some(url) = cluster_urls
            .first()
            .cloned()
            .or_else(|| std::env::var("ROZECTL_TEST_REDIS_URL").ok())
        else {
            return Ok(Self::default());
        };
        let namespace = format!(
            "roze-ent-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        );
        let config = roze_cache::CacheConfig {
            url,
            cluster_urls,
            namespace: std::env::var("ROZECTL_CHILD_NAMESPACE").unwrap_or(namespace),
            default_ttl_secs: 120,
        };
        let cache = roze_cache::RedisCache::connect(&config).await?;
        let peer = roze_cache::RedisCache::connect(&config).await?;
        println!("Redis cluster seeds: {}", config.cluster_urls.len());
        cache.health_check().await?;
        println!("Redis connected");
        Ok(Self {
            live: Some(cache),
            peer: Some(peer),
            ..Self::default()
        })
    }
    pub async fn snapshot(&self) -> anyhow::Result<BTreeMap<String, serde_json::Value>> {
        let Some(cache) = &self.live else {
            return Ok(self.rows.lock().unwrap().clone());
        };
        let mut entries = BTreeMap::new();
        let keys = self.keys.lock().unwrap().clone();
        for key in keys {
            if let Some(v) = cache.get_json(&key).await? {
                entries.insert(key, v);
            }
        }
        Ok(entries)
    }
    pub async fn verify_inflight_invalidation(&self) -> anyhow::Result<()> {
        let Some(cache) = &self.live else {
            return Ok(());
        };
        for old in [None, Some(1_i64)] {
            let key = "inflight-user";
            self.keys.lock().unwrap().insert(key.into());
            let plan = roze_cache::InvalidationPlan::new().key(key.to_owned());
            cache.invalidate(&plan).await?;
            let first = cache.get_or_set_json_option(key, None, None, || async {
                // A write commits after this reader took its database snapshot.
                cache.invalidate(&plan).await?;
                let fresh = cache
                    .get_or_set_json_option(key, None, None, || async { Ok(Some(2_i64)) })
                    .await?;
                assert_eq!(fresh, Some(2));
                Ok(old)
            });
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), first).await??,
                old
            );
            let cached = cache
                .get_or_set_json_option::<i64, _, _>(key, None, None, || async {
                    anyhow::bail!("new value lost")
                })
                .await?;
            assert_eq!(cached, Some(2));
        }
        Ok(())
    }
    pub async fn verify_compatibility(&self) -> anyhow::Result<()> {
        let (Some(cache), Some(peer)) = (&self.live, &self.peer) else {
            return Ok(());
        };
        let keys = [
            "{one}:row",
            "{two}:row",
            "empty{}tag",
            "unmatched}tag",
            "slow",
            "aborted",
            "legacy",
        ];
        self.keys
            .lock()
            .unwrap()
            .extend(keys.iter().map(|k| k.to_string()));
        let plan = keys
            .iter()
            .fold(roze_cache::InvalidationPlan::new(), |p, k| {
                p.key(k.to_string())
            });
        cache.invalidate(&plan).await?;
        for key in &keys[..4] {
            peer.set_json(key, &serde_json::json!({"Value":7}), None)
                .await?;
            assert_eq!(
                cache
                    .get_or_set_json_option(key, None, None, || async { Ok(Some(99_i64)) })
                    .await?,
                Some(7)
            );
            peer.set_json(key, &"Missing", None).await?;
            assert_eq!(
                cache
                    .get_or_set_json_option(key, None, None, || async { Ok(Some(99_i64)) })
                    .await?,
                None
            );
        }
        cache.invalidate(&plan).await?;
        for key in &keys[..4] {
            let value = cache
                .get_or_set_json_option(key, None, None, || async { Ok(Some(8_i64)) })
                .await?;
            assert_eq!(value, Some(8));
            assert_eq!(
                peer.get_json::<serde_json::Value>(key).await?,
                Some(serde_json::json!({"Value":8}))
            );
        }
        peer.set_json(
            "legacy",
            &serde_json::json!({"Loading":"previous-version"}),
            None,
        )
        .await?;
        assert_eq!(
            cache
                .get_or_set_json_option("legacy", None, None, || async { Ok(None::<i64>) })
                .await?,
            None
        );
        assert_eq!(
            peer.get_json::<String>("legacy").await?.as_deref(),
            Some("Missing")
        );

        let calls = std::sync::atomic::AtomicUsize::new(0);
        let load = || async {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            // Old readers must see a miss, never an in-band Loading marker.
            assert!(peer.get_json::<serde_json::Value>("slow").await?.is_none());
            tokio::time::sleep(Duration::from_millis(75)).await;
            Ok(Some(11_i64))
        };
        let (a, b, c) = tokio::join!(
            cache.get_or_set_json_option("slow", None, None, load),
            peer.get_or_set_json_option("slow", None, None, load),
            cache.get_or_set_json_option("slow", None, None, load)
        );
        assert_eq!((a?, b?, c?), (Some(11), Some(11), Some(11)));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(cache
            .get_or_set_json_option::<i64, _, _>("aborted", None, None, || async {
                anyhow::bail!("load failed")
            })
            .await
            .is_err());
        let recovered =
            peer.get_or_set_json_option("aborted", None, None, || async { Ok(Some(9_i64)) });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), recovered).await??,
            Some(9)
        );
        cache.invalidate(&plan).await?;
        for key in keys {
            assert!(peer.get_json::<serde_json::Value>(key).await?.is_none());
        }
        Ok(())
    }
    pub async fn cleanup(&self) -> anyhow::Result<()> {
        if let Some(cache) = &self.live {
            let plan = self
                .keys
                .lock()
                .unwrap()
                .iter()
                .fold(roze_cache::InvalidationPlan::new(), |p, k| {
                    p.key(k.to_string())
                });
            cache.invalidate(&plan).await?;
            cache.revoke_model_cache().await;
            assert!(self.snapshot().await?.is_empty());
        }
        Ok(())
    }
    pub async fn get_or_set_model_option<T, F, Fut>(
        &self,
        key: &str,
        ttl: Option<Duration>,
        negative: Option<Duration>,
        revision: &str,
        load: F,
    ) -> anyhow::Result<Option<T>>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Clone + Send + Sync + 'static,
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<Option<T>>>,
    {
        assert_eq!(ttl, Some(Duration::from_secs(120)));
        assert_eq!(negative, Some(Duration::from_secs(9)));
        if let Some(cache) = &self.live {
            self.keys.lock().unwrap().insert(key.to_owned());
            return cache
                .get_or_set_model_option(key, ttl, negative, revision, || {
                    LOADS.fetch_add(1, CountOrdering::Relaxed);
                    load()
                })
                .await;
        }
        if let Some(v) = self.rows.lock().unwrap().get(key) {
            return Ok(serde_json::from_value(v.clone())?);
        }
        let v = load().await?;
        self.rows
            .lock()
            .unwrap()
            .insert(key.into(), serde_json::to_value(&v)?);
        Ok(v)
    }
    pub fn fail_next(&self, n: usize) {
        self.failures.store(n, std::sync::atomic::Ordering::SeqCst);
    }
    pub async fn invalidate(&self, plan: &roze_cache::InvalidationPlan) -> anyhow::Result<usize> {
        use std::sync::atomic::Ordering;
        if std::env::var("ROZECTL_CACHE_CHILD").as_deref() == Ok("commit") {
            std::process::exit(86);
        }
        if self
            .failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            anyhow::bail!("injected Redis failure");
        }
        if let Some(cache) = &self.live {
            return cache.invalidate(plan).await;
        }
        for key in plan.keys() {
            self.rows.lock().unwrap().remove(key);
            self.removed.lock().unwrap().push(key.to_owned());
        }
        Ok(plan.keys().count())
    }
}
