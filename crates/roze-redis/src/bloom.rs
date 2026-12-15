use super::NamespacedRedisClient;
use sha2::{Digest, Sha256};

/// Redis bitmap. A positive answer is probabilistic. Use a new key when changing
/// parameters and populate it completely before relying on negative answers.
#[derive(Clone)]
pub struct BloomFilter {
    client: NamespacedRedisClient,
    key: String,
    bits: u32,
    hashes: u8,
}

impl NamespacedRedisClient {
    pub fn bloom(&self, key: &str, bits: u32, hashes: u8) -> anyhow::Result<BloomFilter> {
        anyhow::ensure!(
            !key.is_empty() && bits >= 8 && (1..=8).contains(&hashes),
            "invalid Bloom key, bitmap size or hash count"
        );
        Ok(BloomFilter {
            client: self.clone(),
            key: self.key(&format!("bloom:v1:{bits}:{hashes}:{key}")),
            bits,
            hashes,
        })
    }
}

impl BloomFilter {
    fn offsets(&self, value: &[u8]) -> Vec<u32> {
        Sha256::digest(value)
            .as_chunks::<4>()
            .0
            .iter()
            .take(self.hashes as usize)
            .map(|chunk| u32::from_be_bytes(*chunk) % self.bits)
            .collect()
    }

    /// One atomic BITFIELD command, including on Redis Cluster.
    pub async fn insert(&self, value: &[u8]) -> anyhow::Result<()> {
        self.access(value, true).await?;
        Ok(())
    }

    pub async fn may_contain(&self, value: &[u8]) -> anyhow::Result<bool> {
        self.access(value, false).await
    }

    async fn access(&self, value: &[u8], write: bool) -> anyhow::Result<bool> {
        let mut cmd = redis::cmd("BITFIELD");
        cmd.arg(&self.key);
        for offset in self.offsets(value) {
            cmd.arg(if write { "SET" } else { "GET" })
                .arg("u1")
                .arg(offset);
            if write {
                cmd.arg(1);
            }
        }
        let values: Vec<i64> = cmd
            .query_async(&mut self.client.client.connection().await?)
            .await?;
        anyhow::ensure!(
            values.len() == self.hashes as usize,
            "invalid BITFIELD result"
        );
        Ok(values.into_iter().all(|bit| bit == 1))
    }
}

#[cfg(test)]
mod tests {
    use crate::RedisClient;
    #[test]
    fn stable_hash_and_validated_dimensions() {
        let c = RedisClient::open("redis://localhost")
            .unwrap()
            .with_namespace("test");
        assert!(c.bloom("a", 0, 3).is_err());
        assert!(c.bloom("a", 100, 9).is_err());
        let filter = c.bloom("a", 256, 2).unwrap();
        assert_eq!(filter.offsets(b"abc"), vec![0xbf, 0xea]);
        assert_eq!(filter.key, "test:bloom:v1:256:2:a");
    }

    #[tokio::test]
    #[ignore = "requires disposable ROZE_TEST_REDIS_URL"]
    async fn redis_bitmap_and_sorted_set() -> anyhow::Result<()> {
        let c = RedisClient::open(std::env::var("ROZE_TEST_REDIS_URL")?)?
            .with_namespace(format!("roze-test-{:?}", std::time::SystemTime::now()));
        let filter = c.bloom("users", 1024, 6)?;
        assert!(!filter.may_contain(b"abc").await?);
        filter.insert(b"abc").await?;
        assert!(filter.may_contain(b"abc").await?);
        assert!(c.zadd_nx_float("rank", 1.25, b"user").await?);
        assert!(!c.zadd_nx_float("rank", 3.5, b"user").await?);
        let mut conn = c.client.connection().await?;
        let score: f64 = redis::cmd("ZSCORE")
            .arg(c.key("rank"))
            .arg("user")
            .query_async(&mut conn)
            .await?;
        assert_eq!(score, 1.25);
        c.del("rank").await?;
        c.del("bloom:v1:1024:6:users").await?;
        Ok(())
    }
}
