use roze_ent::DatabaseConnection;
use std::{collections::BTreeMap, future::Future, sync::Mutex, time::Duration};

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
    live: Option<roze_cache::RedisCache>,
    keys: Mutex<std::collections::BTreeSet<String>>,
    rows: Mutex<BTreeMap<String, serde_json::Value>>,
    pub removed: Mutex<Vec<String>>,
}
impl TestCache {
    pub async fn connect() -> anyhow::Result<Self> {
        let Ok(url) = std::env::var("ROZECTL_TEST_REDIS_URL") else {
            return Ok(Self::default());
        };
        let namespace = format!(
            "roze-ent-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        );
        let cache = roze_cache::RedisCache::connect(&roze_cache::CacheConfig {
            url,
            cluster_urls: vec![],
            namespace,
            default_ttl_secs: 120,
        })
        .await?;
        cache.health_check().await?;
        println!("Redis connected");
        Ok(Self {
            live: Some(cache),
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
            assert!(self.snapshot().await?.is_empty());
        }
        Ok(())
    }
    pub async fn get_or_set_json_option<T, F, Fut>(
        &self,
        key: &str,
        ttl: Option<Duration>,
        negative: Option<Duration>,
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
            return cache.get_or_set_json_option(key, ttl, negative, load).await;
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
    pub async fn invalidate(&self, plan: &roze_cache::InvalidationPlan) -> anyhow::Result<usize> {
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
