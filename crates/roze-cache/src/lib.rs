use std::{
    collections::hash_map::DefaultHasher,
    collections::BTreeSet,
    hash::{Hash, Hasher},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[cfg(feature = "layered")]
mod layered;
#[cfg(feature = "layered")]
pub use layered::LayeredCache;

mod commit;
mod permit;
pub use commit::{deliver_after_commit, invalidate_after_commit, PostCommitInvalidationError};
pub use roze_config::CacheConfig;
use roze_redis::{namespace_key, NamespacedRedisClient, RedisClient};
use roze_singleflight::SingleFlightGroup;
use serde::{de::DeserializeOwned, Deserialize, Serialize};

#[derive(Debug, Clone)]
pub struct RedisCache {
    client: NamespacedRedisClient,
    config: CacheConfig,
    flights: SingleFlightGroup,
    lease: std::sync::Arc<permit::RevisionLease>,
    revisions: std::sync::Arc<permit::ReadBatch<String>>,
    primary_reads: std::sync::Arc<permit::PrimaryReads>,
    prepared: std::sync::Arc<tokio::sync::OnceCell<()>>,
    pending: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, uuid::Uuid>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum CachedEnvelope<T> {
    Value(T),
    Missing,
    Loading(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheFreshness {
    Fresh,
    Loaded,
    Stale,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheRead<T> {
    pub value: Option<T>,
    pub freshness: CacheFreshness,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheConsistencyPolicy {
    pub fresh_ttl: Duration,
    pub stale_ttl: Duration,
    pub negative_ttl: Duration,
    pub stale_on_error: bool,
}

impl Default for CacheConsistencyPolicy {
    fn default() -> Self {
        Self {
            fresh_ttl: Duration::from_secs(300),
            stale_ttl: Duration::from_secs(30),
            negative_ttl: Duration::from_secs(30),
            stale_on_error: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ConsistencyEnvelope<T> {
    value: Option<T>,
    fresh_until_millis: u64,
}

impl<T> ConsistencyEnvelope<T> {
    fn is_fresh(&self, now_millis: u64) -> bool {
        now_millis < self.fresh_until_millis
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InvalidationPlan {
    keys: BTreeSet<String>,
}

/// During a rolling upgrade, legacy writers may only DEL the payload.
/// A reader cannot distinguish that from an ordinary cache miss.
pub fn mixed_deployment() -> bool {
    std::env::var_os("ROZE_ENT_CACHE_MIXED").is_some_and(|v| v != "0" && v != "false")
}

/// Optional fresh key space after retiring payload-only writers. Keep
/// model_cache_key stable so external callers can still address v1.
pub fn model_read_key(legacy: &str) -> String {
    match std::env::var("ROZE_ENT_CACHE_EPOCH") {
        Ok(epoch) if !epoch.is_empty() => {
            format!("model:epoch:{}:{legacy}", escape_cache_segment(&epoch))
        }
        _ => legacy.to_owned(),
    }
}

pub fn model_invalidation_keys(legacy: String) -> impl Iterator<Item = String> {
    let current = model_read_key(&legacy);
    let extra = (current != legacy).then_some(current);
    std::iter::once(legacy).chain(extra)
}

impl FromIterator<String> for InvalidationPlan {
    fn from_iter<T: IntoIterator<Item = String>>(iter: T) -> Self {
        Self {
            keys: iter.into_iter().collect(),
        }
    }
}

impl InvalidationPlan {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.keys.insert(key.into());
        self
    }

    pub fn model(mut self, prefix: &str, field: &str, value: impl std::fmt::Display) -> Self {
        self.keys.extend(model_invalidation_keys(model_cache_key(
            prefix, field, value,
        )));
        self
    }

    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.keys.iter().map(String::as_str)
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
}

pub fn model_cache_key(prefix: &str, field: &str, value: impl std::fmt::Display) -> String {
    format!(
        "model:v1:{}:{}:{}",
        escape_cache_segment(prefix),
        escape_cache_segment(field),
        escape_cache_segment(&value.to_string())
    )
}

fn escape_cache_segment(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.') {
            escaped.push(char::from(byte));
        } else {
            use std::fmt::Write;
            let _ = write!(escaped, "%{byte:02X}");
        }
    }
    escaped
}

impl RedisCache {
    pub async fn connect(config: &CacheConfig) -> anyhow::Result<Self> {
        let client = RedisClient::open_topology(config.url.as_str(), &config.cluster_urls)?
            .with_namespace(config.namespace.clone());
        Ok(Self {
            client,
            config: config.clone(),
            flights: SingleFlightGroup::new(),
            pending: Default::default(),
            lease: Default::default(),
            revisions: Default::default(),
            primary_reads: Default::default(),
            prepared: Default::default(),
        })
    }

    pub fn key(&self, key: &str) -> String {
        self.client.key(key)
    }

    pub async fn health_check(&self) -> anyhow::Result<()> {
        self.client.health_check().await
    }

    pub async fn get_json<T>(&self, key: &str) -> anyhow::Result<Option<T>>
    where
        T: DeserializeOwned,
    {
        self.client.get_json(key).await
    }

    pub async fn set_json<T>(
        &self,
        key: &str,
        value: &T,
        ttl: Option<Duration>,
    ) -> anyhow::Result<()>
    where
        T: Serialize,
    {
        let ttl = ttl.unwrap_or_else(|| Duration::from_secs(self.config.default_ttl_secs));
        self.client.set_json(key, value, ttl).await
    }

    pub async fn set_json_jittered<T>(
        &self,
        key: &str,
        value: &T,
        ttl: Option<Duration>,
        jitter_ratio: f64,
    ) -> anyhow::Result<()>
    where
        T: Serialize,
    {
        let ttl = ttl.unwrap_or_else(|| Duration::from_secs(self.config.default_ttl_secs));
        let ttl = jittered_ttl(self.key(key).as_str(), ttl, jitter_ratio);
        self.client.set_json(key, value, ttl).await
    }

    fn is_dirty(&self, key: &str) -> bool {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(key)
    }

    pub async fn del(&self, key: &str) -> anyhow::Result<()> {
        self.invalidate(&InvalidationPlan::new().key(key.to_owned()))
            .await?;
        Ok(())
    }

    pub async fn invalidate(&self, plan: &InvalidationPlan) -> anyhow::Result<usize> {
        let keys = plan.keys().collect::<Vec<_>>();
        if keys.is_empty() {
            return Ok(0);
        }
        // Keep failed or cancelled invalidations visible to all local clones.
        // A late completion must not clear a newer pending invalidation.
        let generation = uuid::Uuid::now_v7();
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            for key in &keys {
                pending.insert((*key).to_owned(), generation);
            }
        }
        self.client.invalidate_fills(&keys).await?;
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        for key in &keys {
            if pending.get(*key) == Some(&generation) {
                pending.remove(*key);
            }
        }
        Ok(keys.len())
    }

    pub async fn get_or_load_consistent_option<T, F, Fut>(
        &self,
        key: &str,
        policy: CacheConsistencyPolicy,
        loader: F,
    ) -> anyhow::Result<CacheRead<T>>
    where
        T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<Option<T>>>,
    {
        let cached = self.client.get_json::<ConsistencyEnvelope<T>>(key).await?;
        if let Some(envelope) = cached.as_ref() {
            if envelope.is_fresh(current_millis()) {
                return Ok(CacheRead {
                    value: envelope.value.clone(),
                    freshness: CacheFreshness::Fresh,
                });
            }
        }

        let cache_key = namespace_key(&self.config.namespace, key);
        let result = self
            .flights
            .do_call(cache_key, || async {
                match loader().await {
                    Ok(value) => {
                        let fresh_ttl = if value.is_some() {
                            policy.fresh_ttl
                        } else {
                            policy.negative_ttl
                        };
                        let envelope = ConsistencyEnvelope {
                            value: value.clone(),
                            fresh_until_millis: fresh_deadline(fresh_ttl),
                        };
                        let hard_ttl = fresh_ttl.saturating_add(policy.stale_ttl);
                        self.client
                            .set_json(key, &envelope, hard_ttl)
                            .await
                            .map_err(|error| error.to_string())?;
                        Ok(CacheRead {
                            value,
                            freshness: CacheFreshness::Loaded,
                        })
                    }
                    Err(_) if policy.stale_on_error && cached.is_some() => Ok(CacheRead {
                        value: cached.expect("cached value checked").value,
                        freshness: CacheFreshness::Stale,
                    }),
                    Err(error) => Err(error.to_string()),
                }
            })
            .await;
        result.map_err(anyhow::Error::msg)
    }

    pub async fn get_or_set_json<T, F, Fut>(
        &self,
        key: &str,
        ttl: Option<Duration>,
        loader: F,
    ) -> anyhow::Result<T>
    where
        T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<T>>,
    {
        self.get_or_set_json_option(key, ttl, None, || async { loader().await.map(Some) })
            .await?
            .ok_or_else(|| anyhow::anyhow!("loader returned no value for cache key `{key}`"))
    }

    pub async fn get_or_set_json_option<T, F, Fut>(
        &self,
        key: &str,
        ttl: Option<Duration>,
        negative_ttl: Option<Duration>,
        loader: F,
    ) -> anyhow::Result<Option<T>>
    where
        T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<Option<T>>>,
    {
        self.get_or_set_model_option(key, ttl, negative_ttl, "", loader)
            .await
    }

    pub async fn get_or_set_model_option<T, F, Fut>(
        &self,
        key: &str,
        ttl: Option<Duration>,
        negative_ttl: Option<Duration>,
        revision: &str,
        loader: F,
    ) -> anyhow::Result<Option<T>>
    where
        T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<Option<T>>>,
    {
        // Never expose a reservation in a key read by legacy clients.
        // Only a reservation owner can populate the cache. Other processes poll
        // briefly, then load without publishing if the leader stalled.
        let model = key.starts_with("model:");
        if self.is_dirty(key) {
            let plan = InvalidationPlan::new().key(key.to_owned());
            if model {
                if !matches!(
                    tokio::time::timeout(permit::IO, self.invalidate(&plan)).await,
                    Ok(Ok(_))
                ) {
                    return loader().await;
                }
            } else if self.invalidate(&plan).await.is_err() {
                return loader().await;
            }
        }
        let token = uuid::Uuid::now_v7().to_string();
        let mut delay = 5;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if model {
                use roze_redis::ModelLookup;
                match tokio::time::timeout(
                    permit::IO,
                    self.client
                        .lookup_model_at::<CachedEnvelope<T>>(key, &token, revision),
                )
                .await
                {
                    Ok(Ok(ModelLookup::Hit(CachedEnvelope::Value(v)))) => return Ok(Some(v)),
                    Ok(Ok(ModelLookup::Hit(CachedEnvelope::Missing))) => return Ok(None),
                    Ok(Ok(ModelLookup::Owner)) => break,
                    Ok(Ok(ModelLookup::Busy)) if delay <= 10 => {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        delay *= 2;
                        continue;
                    }
                    _ => return loader().await,
                }
            }
            let legacy = match self.client.get_json::<CachedEnvelope<T>>(key).await? {
                Some(CachedEnvelope::Value(value)) => return Ok(Some(value)),
                Some(CachedEnvelope::Missing) => return Ok(None),
                Some(marker @ CachedEnvelope::Loading(_)) => Some(serde_json::to_string(&marker)?),
                None => None,
            };
            if self
                .client
                .reserve_fill(key, &token, legacy.as_deref())
                .await?
            {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                return loader().await;
            }
            tokio::time::sleep(Duration::from_millis(delay)).await;
            delay = (delay * 2).min(100);
        }
        let result: anyhow::Result<Option<T>> = async {
            let loaded = loader().await?;
            let (envelope, expiry) = match &loaded {
                Some(value) => {
                    let ttl =
                        ttl.unwrap_or_else(|| Duration::from_secs(self.config.default_ttl_secs));
                    (
                        CachedEnvelope::Value(value),
                        jittered_ttl(&self.key(key), ttl, 0.05),
                    )
                }
                None => {
                    let ttl = negative_ttl.unwrap_or_else(|| {
                        Duration::from_secs(
                            self.config.default_ttl_secs.saturating_div(6).clamp(5, 60),
                        )
                    });
                    (CachedEnvelope::Missing, default_negative_ttl(ttl))
                }
            };
            if model {
                // A cache failure must not discard or repeat a successful SQL load.
                let _ = tokio::time::timeout(
                    permit::IO,
                    self.client
                        .finish_model_at(key, &token, Some((&envelope, expiry)), revision),
                )
                .await;
            } else {
                self.client
                    .publish_fill(key, &token, &envelope, expiry)
                    .await?;
            }
            Ok(loaded)
        }
        .await;
        if result.is_err() {
            // Ownership is checked in Redis. Expiry also covers cancellation.
            if model {
                let _ = tokio::time::timeout(
                    permit::IO,
                    self.client
                        .finish_model_at::<()>(key, &token, None, revision),
                )
                .await;
            } else {
                let _ = self.client.release_fill(key, &token).await;
            }
        }
        result
    }
}

fn jittered_ttl(seed: &str, ttl: Duration, jitter_ratio: f64) -> Duration {
    if ttl.is_zero() || jitter_ratio <= 0.0 {
        return ttl;
    }

    let micros = ttl.as_micros();
    let spread = ((micros as f64) * jitter_ratio).round() as u128;
    if spread == 0 {
        return ttl;
    }

    let mut hasher = DefaultHasher::new();
    seed.hash(&mut hasher);
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .hash(&mut hasher);
    let hash = hasher.finish() as u128;
    let range = spread.saturating_mul(2).saturating_add(1);
    let delta = (hash % range) as i128 - spread as i128;
    let adjusted = (micros as i128 + delta).max(1) as u128;
    Duration::from_micros(adjusted.min(u64::MAX as u128) as u64)
}

fn default_negative_ttl(ttl: Duration) -> Duration {
    let ttl_secs = ttl.as_secs();
    let fallback = Duration::from_secs(ttl_secs.saturating_div(6).clamp(5, 60));
    if fallback.is_zero() {
        Duration::from_secs(5)
    } else {
        fallback
    }
}

fn fresh_deadline(ttl: Duration) -> u64 {
    current_millis().saturating_add(u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX))
}

fn current_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cache(url: &str) -> RedisCache {
        let config = CacheConfig {
            url: url.to_owned(),
            cluster_urls: Vec::new(),
            namespace: "roze".to_string(),
            default_ttl_secs: 300,
        };
        RedisCache {
            client: RedisClient::open(config.url.as_str())
                .expect("client")
                .with_namespace(config.namespace.clone()),
            config,
            flights: SingleFlightGroup::new(),
            pending: Default::default(),
            lease: Default::default(),
            revisions: Default::default(),
            primary_reads: Default::default(),
            prepared: Default::default(),
        }
    }

    #[tokio::test]
    async fn slow_grant_retries_after_short_backoff_without_extending_old_lease() {
        let cache = test_cache("redis://127.0.0.1:0/");
        for _ in 0..2 {
            let current = cache
                .leased_model_revision(|| async { Ok("v".into()) }, |_| async { Ok(None) })
                .await
                .unwrap();
            assert_eq!(current, "v");
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let renewed = cache
            .leased_model_revision(
                || async { anyhow::bail!("grant was not retried") },
                |_| async {
                    Ok(Some(
                        std::time::Instant::now() + std::time::Duration::from_secs(1),
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(renewed, "v");
    }

    #[tokio::test]
    async fn expired_or_denied_grant_requires_fresh_sql() {
        let cache = test_cache("redis://127.0.0.1:0/");
        for version in ["one", "two", "three"] {
            let actual = cache
                .leased_model_revision(
                    || async { Ok(version.into()) },
                    |_| async { Ok(Some(std::time::Instant::now())) },
                )
                .await
                .unwrap();
            assert_eq!(actual, version);
        }
    }

    #[tokio::test]
    async fn failed_invalidation_bypasses_cache_on_cloned_reader() {
        let cache = test_cache("redis://127.0.0.1:0/");
        let reader = cache.clone();
        let plan = InvalidationPlan::new().key("user:1");
        let failure = invalidate_after_commit(&plan, || cache.invalidate(&plan))
            .await
            .unwrap_err();
        assert_eq!(failure.plan().keys().collect::<Vec<_>>(), vec!["user:1"]);
        assert!(!failure.to_string().contains("user:1"));
        assert!(reader.is_dirty("user:1"));
        assert!(!reader.is_dirty("user:2"));
        let value = reader
            .get_or_set_json_option("user:1", None, None, || async { Ok(Some(42)) })
            .await
            .unwrap();
        assert_eq!(value, Some(42));
        assert!(reader.is_dirty("user:1"));
    }

    #[tokio::test]
    async fn model_payload_outage_preserves_primary_result_and_error() {
        let cache = test_cache("redis://127.0.0.1:0/");
        let read = cache
            .get_or_set_json_option("model:v1:a", None, None, || async { Ok(Some(42)) })
            .await
            .unwrap();
        assert_eq!(read, Some(42));
        let failure = cache
            .get_or_set_json_option::<i32, _, _>("model:v1:a", None, None, || async {
                anyhow::bail!("SQL failed")
            })
            .await
            .unwrap_err();
        assert_eq!(failure.to_string(), "SQL failed");
    }

    #[tokio::test]
    async fn failed_revocation_waits_out_the_read_permit() {
        let cache = test_cache("redis://127.0.0.1:0/");
        let start = tokio::time::Instant::now();
        cache.revoke_model_cache().await;
        assert!(start.elapsed() >= permit::TTL);
        assert!(!cache
            .model_cache_ready(|| async { Ok(Some(())) })
            .await
            .unwrap());
    }

    #[test]
    fn namespaces_keys() {
        let cache = test_cache("redis://127.0.0.1/");
        assert_eq!(cache.key("user:1"), "roze:user:1");
    }

    #[test]
    fn model_keys_are_versioned_and_escape_segments() {
        assert_eq!(
            model_cache_key("account", "email", "a:b@example.com"),
            "model:v1:account:email:a%3Ab%40example.com"
        );
        let plan = InvalidationPlan::new()
            .model("account", "id", 1)
            .model("account", "id", 1)
            .key("custom:v1:all");
        assert_eq!(plan.keys().count(), 2);
    }

    #[test]
    fn freshness_starts_at_publication() {
        let loaded_at = current_millis();
        assert!(fresh_deadline(Duration::from_secs(1)) >= loaded_at + 1000);
        assert_eq!(fresh_deadline(Duration::MAX), u64::MAX);
    }

    #[test]
    fn consistency_envelope_distinguishes_fresh_and_stale() {
        let envelope = ConsistencyEnvelope {
            value: Some(1),
            fresh_until_millis: 100,
        };
        assert!(envelope.is_fresh(99));
        assert!(!envelope.is_fresh(100));
    }
}
