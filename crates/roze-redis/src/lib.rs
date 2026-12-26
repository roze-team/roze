use std::{sync::Arc, time::Duration};

use serde::{de::DeserializeOwned, Serialize};
use tokio::sync::OnceCell;

pub use redis;

#[derive(Clone)]
pub struct RedisClient {
    backend: RedisBackend,
    shared: Arc<OnceCell<Shared>>,
}

#[derive(Clone)]
enum Shared {
    Standalone(redis::aio::ConnectionManager),
    Cluster(redis::cluster_async::ClusterConnection),
}

#[derive(Clone)]
enum RedisBackend {
    Standalone(Arc<redis::Client>),
    Cluster(Arc<redis::cluster::ClusterClient>),
}

impl std::fmt::Debug for RedisClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RedisClient")
            .field(
                "topology",
                &match &self.backend {
                    RedisBackend::Standalone(_) => "standalone",
                    RedisBackend::Cluster(_) => "cluster",
                },
            )
            .finish_non_exhaustive()
    }
}

pub enum RedisConnection {
    Standalone(redis::aio::MultiplexedConnection),
    Cluster(redis::cluster_async::ClusterConnection),
}

impl redis::aio::ConnectionLike for RedisConnection {
    fn req_packed_command<'a>(
        &'a mut self,
        cmd: &'a redis::Cmd,
    ) -> redis::RedisFuture<'a, redis::Value> {
        match self {
            Self::Standalone(connection) => connection.req_packed_command(cmd),
            Self::Cluster(connection) => connection.req_packed_command(cmd),
        }
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        cmd: &'a redis::Pipeline,
        offset: usize,
        count: usize,
    ) -> redis::RedisFuture<'a, Vec<redis::Value>> {
        match self {
            Self::Standalone(connection) => connection.req_packed_commands(cmd, offset, count),
            Self::Cluster(connection) => connection.req_packed_commands(cmd, offset, count),
        }
    }

    fn get_db(&self) -> i64 {
        match self {
            Self::Standalone(connection) => connection.get_db(),
            Self::Cluster(connection) => connection.get_db(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RedisNamespace {
    namespace: String,
}

// Retry only a read-only probe, never a command with an unknown outcome.
async fn retry_ping<F, Fut>(mut probe: F) -> anyhow::Result<String>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = redis::RedisResult<String>>,
{
    for ms in [500, 1000, 2000] {
        match tokio::time::timeout(Duration::from_millis(ms), probe()).await {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(e)) if !e.is_io_error() || ms == 2000 => return Err(e.into()),
            Err(e) if ms == 2000 => return Err(e.into()),
            _ => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    }
    unreachable!()
}

#[tokio::test]
async fn transient_connection_timeout_recovers() {
    let mut n = 0;
    let pong = retry_ping(|| {
        n += 1;
        let first = n == 1;
        async move {
            if first {
                return Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into());
            }
            Ok("PONG".into())
        }
    })
    .await
    .unwrap();
    assert_eq!((n, pong), (2, "PONG".into()));
}

impl RedisClient {
    pub fn open(url: impl AsRef<str>) -> anyhow::Result<Self> {
        Ok(Self {
            backend: RedisBackend::Standalone(Arc::new(redis::Client::open(url.as_ref())?)),
            shared: Arc::default(),
        })
    }

    pub fn open_cluster(
        initial_nodes: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> anyhow::Result<Self> {
        let nodes = initial_nodes
            .into_iter()
            .map(|url| url.as_ref().to_string())
            .collect::<Vec<_>>();
        anyhow::ensure!(
            !nodes.is_empty(),
            "Redis Cluster requires at least one initial node"
        );
        Ok(Self {
            backend: RedisBackend::Cluster(Arc::new(redis::cluster::ClusterClient::new(nodes)?)),
            shared: Arc::default(),
        })
    }

    pub fn open_topology(url: &str, cluster_nodes: &[String]) -> anyhow::Result<Self> {
        if cluster_nodes.is_empty() {
            Self::open(url)
        } else {
            Self::open_cluster(cluster_nodes)
        }
    }

    pub fn with_namespace(self, namespace: impl Into<String>) -> NamespacedRedisClient {
        NamespacedRedisClient {
            client: self,
            namespace: RedisNamespace {
                namespace: namespace.into(),
            },
        }
    }

    async fn shared(&self) -> redis::RedisResult<Shared> {
        self.shared
            .get_or_try_init(|| async {
                Ok(match &self.backend {
                    RedisBackend::Standalone(client) => Shared::Standalone(
                        redis::aio::ConnectionManager::new_with_config(
                            (**client).clone(),
                            redis::aio::ConnectionManagerConfig::new().set_number_of_retries(2),
                        )
                        .await?,
                    ),
                    RedisBackend::Cluster(client) => {
                        Shared::Cluster(client.get_async_connection().await?)
                    }
                })
            })
            .await
            .cloned()
    }

    /// Dedicated connection for transactions, blocking commands and callers
    /// that change session state. Namespaced operations share a connection.
    pub async fn connection(&self) -> anyhow::Result<RedisConnection> {
        Ok(match &self.backend {
            RedisBackend::Standalone(client) => {
                RedisConnection::Standalone(client.get_multiplexed_async_connection().await?)
            }
            RedisBackend::Cluster(client) => {
                RedisConnection::Cluster(client.get_async_connection().await?)
            }
        })
    }

    pub async fn health_check(&self) -> anyhow::Result<()> {
        // Warm the multiplexed connection outside the short cache read budget.
        let response: String = retry_ping(|| async {
            match self.shared().await? {
                Shared::Standalone(mut conn) => redis::cmd("PING").query_async(&mut conn).await,
                Shared::Cluster(mut conn) => redis::cmd("PING").query_async(&mut conn).await,
            }
        })
        .await?;
        anyhow::ensure!(response == "PONG", "unexpected Redis PING response");
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct NamespacedRedisClient {
    client: RedisClient,
    namespace: RedisNamespace,
}

mod bloom;
mod epoch;
mod fill;
pub use bloom::BloomFilter;
pub use epoch::{ModelLookup, Permit};

impl NamespacedRedisClient {
    async fn query<T: redis::FromRedisValue>(&self, cmd: &redis::Cmd) -> redis::RedisResult<T> {
        match self.client.shared().await? {
            Shared::Standalone(mut conn) => cmd.query_async(&mut conn).await,
            Shared::Cluster(mut conn) => cmd.query_async(&mut conn).await,
        }
    }

    pub async fn get_json_with_context<T: DeserializeOwned>(
        &self,
        ctx: &roze_context::Context,
        key: &str,
    ) -> anyhow::Result<Option<T>> {
        ctx.run_until_cancelled(self.get_json(key))
            .await
            .map_err(|e| anyhow::anyhow!("Redis read interrupted: {e:?}"))?
    }

    /// Pipeline individual commands so keys in different cluster slots remain valid.
    /// Like a sequence of DELs, this operation is not atomic across keys.
    pub async fn del_many(&self, keys: &[&str]) -> anyhow::Result<()> {
        for chunk in keys.chunks(128) {
            let mut pipe = redis::pipe();
            for key in chunk {
                pipe.cmd("DEL").arg(self.key(key)).ignore();
            }
            match self.client.shared().await? {
                Shared::Standalone(mut conn) => pipe.query_async::<()>(&mut conn).await?,
                Shared::Cluster(mut conn) => {
                    // The keys may live on different cluster nodes.
                    for key in chunk {
                        redis::cmd("DEL")
                            .arg(self.key(key))
                            .query_async::<()>(&mut conn)
                            .await?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Return results in input order, preserving misses and duplicate keys.
    pub async fn get_many_json<T: DeserializeOwned>(
        &self,
        keys: &[&str],
    ) -> anyhow::Result<Vec<Option<T>>> {
        let mut out = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(128) {
            let mut pipe = redis::pipe();
            for key in chunk {
                pipe.cmd("GET").arg(self.key(key));
            }
            let data: Vec<Option<Vec<u8>>> = match self.client.shared().await? {
                Shared::Standalone(mut conn) => pipe.query_async(&mut conn).await?,
                Shared::Cluster(mut conn) => {
                    let mut rows = Vec::with_capacity(chunk.len());
                    for key in chunk {
                        rows.push(
                            redis::cmd("GET")
                                .arg(self.key(key))
                                .query_async::<Option<Vec<u8>>>(&mut conn)
                                .await?,
                        );
                    }
                    rows
                }
            };
            for row in data {
                out.push(row.as_deref().map(serde_json::from_slice).transpose()?);
            }
        }
        Ok(out)
    }

    /// Returns true only when a new member was inserted. Existing scores never change.
    pub async fn zadd_nx_float(
        &self,
        key: &str,
        score: f64,
        member: &[u8],
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(score.is_finite(), "score must be finite");
        Ok(self
            .query(
                redis::cmd("ZADD")
                    .arg(self.key(key))
                    .arg("NX")
                    .arg(score)
                    .arg(member),
            )
            .await?)
    }

    pub fn key(&self, key: &str) -> String {
        format!("{}:{}", self.namespace.namespace, key)
    }

    pub async fn get_json<T>(&self, key: &str) -> anyhow::Result<Option<T>>
    where
        T: DeserializeOwned,
    {
        let value: Option<Vec<u8>> = self.query(redis::cmd("GET").arg(self.key(key))).await?;
        Ok(value.as_deref().map(serde_json::from_slice).transpose()?)
    }

    pub async fn set_json<T>(&self, key: &str, value: &T, ttl: Duration) -> anyhow::Result<()>
    where
        T: Serialize,
    {
        anyhow::ensure!(!ttl.is_zero(), "Redis expiry must be positive");
        let ms = i64::try_from(ttl.as_millis().max(1))?;
        let _: () = self
            .query(
                redis::cmd("SET")
                    .arg(self.key(key))
                    .arg(serde_json::to_vec(value)?)
                    .arg("PX")
                    .arg(ms),
            )
            .await?;
        Ok(())
    }

    /// Reserve a missing cache key until invalidation or expiry.
    pub async fn set_json_if_absent<T: Serialize>(
        &self,
        key: &str,
        value: &T,
        ttl: Duration,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(!ttl.is_zero(), "Redis expiry must be positive");
        let result: Option<String> = self
            .query(
                redis::cmd("SET")
                    .arg(self.key(key))
                    .arg(serde_json::to_vec(value)?)
                    .arg("PX")
                    .arg(i64::try_from(ttl.as_millis().max(1))?)
                    .arg("NX"),
            )
            .await?;
        Ok(result.is_some())
    }

    /// Replace only the exact serialized value seen by this loader. A single
    /// Redis key keeps the compare and write atomic even in cluster mode.
    pub async fn replace_json_if_equal<T: Serialize, U: Serialize>(
        &self,
        key: &str,
        expected: &T,
        value: &U,
        ttl: Duration,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(!ttl.is_zero(), "Redis expiry must be positive");
        const REPLACE: &str = r#"
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
            redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
            return 1
        "#;
        Ok(self
            .query(
                redis::cmd("EVAL")
                    .arg(REPLACE)
                    .arg(1)
                    .arg(self.key(key))
                    .arg(serde_json::to_vec(expected)?)
                    .arg(serde_json::to_vec(value)?)
                    .arg(i64::try_from(ttl.as_millis().max(1))?),
            )
            .await?)
    }

    /// Promote an expiring reservation without extending its deadline.
    pub async fn promote_json_if_equal(
        &self,
        key: &str,
        expected: &str,
        value: &str,
    ) -> anyhow::Result<bool> {
        const PROMOTE: &str = r#"
            if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end
            local ttl = redis.call('PTTL',KEYS[1])
            if ttl <= 0 then return 0 end
            redis.call('SET',KEYS[1],ARGV[2],'PX',ttl)
            return 1
        "#;
        Ok(self
            .query(
                redis::cmd("EVAL")
                    .arg(PROMOTE)
                    .arg(1)
                    .arg(self.key(key))
                    .arg(serde_json::to_vec(expected)?)
                    .arg(serde_json::to_vec(value)?),
            )
            .await?)
    }

    pub async fn del(&self, key: &str) -> anyhow::Result<()> {
        let _: () = self.query(redis::cmd("DEL").arg(self.key(key))).await?;
        Ok(())
    }

    pub async fn health_check(&self) -> anyhow::Result<()> {
        self.client.health_check().await
    }
}

pub fn namespace_key(namespace: &str, key: &str) -> String {
    format!("{}:{}", namespace, key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn namespaces_keys() {
        assert_eq!(namespace_key("roze", "user:1"), "roze:user:1");
    }

    #[test]
    fn cluster_topology_accepts_multiple_seed_nodes_without_connecting() {
        let client = RedisClient::open_cluster([
            "redis://127.0.0.1:7000",
            "redis://127.0.0.1:7001",
            "redis://127.0.0.1:7002",
        ])
        .expect("create cluster client");
        assert!(format!("{client:?}").contains("cluster"));
        assert!(RedisClient::open_cluster(Vec::<String>::new()).is_err());
    }

    #[tokio::test]
    #[ignore = "requires ROZE_TEST_REDIS_URL, for example redis://127.0.0.1:6379"]
    async fn redis_round_trip_against_real_service() {
        let url = std::env::var("ROZE_TEST_REDIS_URL").expect("ROZE_TEST_REDIS_URL is required");
        let namespace = format!("roze-reference-{}", std::process::id());
        let client = RedisClient::open(url)
            .expect("open Redis client")
            .with_namespace(namespace);
        let value = serde_json::json!({"status": "ready", "attempt": 1});

        client
            .set_json("dependency", &value, Duration::from_secs(30))
            .await
            .expect("write Redis value");
        assert_eq!(
            client
                .get_json::<serde_json::Value>("dependency")
                .await
                .expect("read Redis value"),
            Some(value.clone())
        );
        let rows = client
            .get_many_json::<serde_json::Value>(&["dependency", "absent", "dependency"])
            .await
            .unwrap();
        assert_eq!(rows, vec![Some(value.clone()), None, Some(value)]);
        client.del_many(&["dependency", "absent"]).await.unwrap();
        assert_eq!(
            client
                .get_json::<serde_json::Value>("dependency")
                .await
                .expect("read deleted Redis value"),
            None
        );
    }

    #[tokio::test]
    #[ignore = "requires ROZE_TEST_REDIS_CLUSTER_URLS with comma-separated cluster seed URLs"]
    async fn redis_cluster_round_trip_against_real_service() {
        let urls = std::env::var("ROZE_TEST_REDIS_CLUSTER_URLS")
            .expect("ROZE_TEST_REDIS_CLUSTER_URLS is required")
            .split(',')
            .map(str::trim)
            .filter(|url| !url.is_empty())
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>();
        let namespace = format!("roze-cluster-reference-{}", std::process::id());
        let client = RedisClient::open_cluster(urls)
            .expect("open Redis Cluster client")
            .with_namespace(namespace);
        let value = serde_json::json!({"topology": "cluster"});

        client
            .set_json("dependency", &value, Duration::from_secs(30))
            .await
            .expect("write Redis Cluster value");
        assert_eq!(
            client
                .get_json::<serde_json::Value>("dependency")
                .await
                .expect("read Redis Cluster value"),
            Some(value)
        );
        client
            .del("dependency")
            .await
            .expect("delete Redis Cluster value");
    }
}
