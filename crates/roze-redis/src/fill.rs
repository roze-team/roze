//! A reservation must never occupy a payload key. A binary prefix keeps
//! reservations disjoint from the UTF-8 key space of NamespacedRedisClient.
use super::NamespacedRedisClient;
use crc16::{State, XMODEM};
use serde::Serialize;
use std::{sync::OnceLock, time::Duration};

fn hash_input(key: &str) -> &str {
    key.split_once('{')
        .and_then(|(_, tail)| tail.split_once('}'))
        .map(|(tag, _)| tag)
        .filter(|tag| !tag.is_empty())
        .unwrap_or(key)
}

pub(super) fn reservation(key: &str) -> Vec<u8> {
    let input = hash_input(key);
    // Empty hash tags and stray closing braces cause Redis to hash the whole
    // key. For those keys use a precomputed printable tag for the same slot.
    let fallback;
    let tag = if input.contains('}') {
        static TAGS: OnceLock<Vec<String>> = OnceLock::new();
        let tags = TAGS.get_or_init(|| {
            let mut tags = vec![String::new(); 16384];
            let mut remaining = tags.len();
            for n in 0u32.. {
                let candidate = n.to_string();
                let slot = (State::<XMODEM>::calculate(candidate.as_bytes()) % 16384) as usize;
                if tags[slot].is_empty() {
                    tags[slot] = candidate;
                    remaining -= 1;
                    if remaining == 0 {
                        break;
                    }
                }
            }
            tags
        });
        fallback = (State::<XMODEM>::calculate(input.as_bytes()) % 16384) as usize;
        tags[fallback].as_str()
    } else {
        input
    };
    let mut result = b"\xffroze:fill:{".to_vec();
    result.extend_from_slice(tag.as_bytes());
    result.push(b'}');
    result.extend_from_slice(key.as_bytes());
    result
}

impl NamespacedRedisClient {
    /// Reserve a cache miss. Retire an old in-band Loading marker only if
    /// it still matches the one observed by the caller.
    pub async fn reserve_fill(
        &self,
        key: &str,
        owner: &str,
        legacy: Option<&str>,
    ) -> anyhow::Result<bool> {
        const RESERVE: &str = r#"
            local value = redis.call('GET', KEYS[1])
            if value then
                if ARGV[2] == '' or value ~= ARGV[2] then return 0 end
                redis.call('DEL', KEYS[1])
            end
            if redis.call('SET', KEYS[2], ARGV[1], 'NX', 'PX', 30000) then return 1 end
            return 0
        "#;
        let key = self.key(key);
        Ok(self
            .query(
                redis::cmd("EVAL")
                    .arg(RESERVE)
                    .arg(2)
                    .arg(&key)
                    .arg(reservation(&key))
                    .arg(owner)
                    .arg(legacy.unwrap_or("")),
            )
            .await?)
    }

    /// Only the current owner may publish. Never overwrite a newer writer.
    pub async fn publish_fill<T: Serialize>(
        &self,
        key: &str,
        owner: &str,
        value: &T,
        ttl: Duration,
    ) -> anyhow::Result<bool> {
        const PUBLISH: &str = r#"
            if redis.call('GET', KEYS[2]) ~= ARGV[1] then return 0 end
            redis.call('DEL', KEYS[2])
            if redis.call('SET', KEYS[1], ARGV[2], 'NX', 'PX', ARGV[3]) then return 1 end
            return 0
        "#;
        anyhow::ensure!(!ttl.is_zero(), "Redis expiry must be positive");
        let key = self.key(key);
        Ok(self
            .query(
                redis::cmd("EVAL")
                    .arg(PUBLISH)
                    .arg(2)
                    .arg(&key)
                    .arg(reservation(&key))
                    .arg(owner)
                    .arg(serde_json::to_vec(value)?)
                    .arg(i64::try_from(ttl.as_millis().max(1))?),
            )
            .await?)
    }

    pub async fn release_fill(&self, key: &str, owner: &str) -> anyhow::Result<()> {
        let _: i64 = self.query(redis::cmd("EVAL")
            .arg("if redis.call('GET',KEYS[1]) == ARGV[1] then return redis.call('DEL',KEYS[1]) end return 0")
            .arg(1).arg(reservation(&self.key(key))).arg(owner)).await?;
        Ok(())
    }

    /// One atomic DEL per slot-local pair. Different pairs need not share a slot.
    pub async fn invalidate_fills(&self, keys: &[&str]) -> anyhow::Result<()> {
        for chunk in keys.chunks(128) {
            match self.client.shared().await? {
                super::Shared::Standalone(mut conn) => {
                    let mut pipe = redis::pipe();
                    for key in chunk {
                        let key = self.key(key);
                        pipe.cmd("DEL").arg(&key).arg(reservation(&key)).ignore();
                    }
                    pipe.query_async::<()>(&mut conn).await?;
                }
                super::Shared::Cluster(conn) => {
                    // Keep each payload/reservation pair in one slot. Bound
                    // fanout and cancel remaining work on caller timeout.
                    let mut work = tokio::task::JoinSet::new();
                    let mut error = None;
                    for key in chunk {
                        if work.len() >= 8 {
                            if let Some(Err(e)) = work.join_next().await.transpose()? {
                                error = Some(e);
                            }
                        }
                        let mut conn = conn.clone();
                        let key = self.key(key);
                        work.spawn(async move {
                            redis::cmd("DEL")
                                .arg(&key)
                                .arg(reservation(&key))
                                .query_async::<()>(&mut conn)
                                .await
                        });
                    }
                    while let Some(result) = work.join_next().await {
                        if let Err(e) = result? {
                            error = Some(e);
                        }
                    }
                    if let Some(e) = error {
                        return Err(e.into());
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reservations_follow_redis_hash_tags_without_collisions() {
        for key in [
            "ns:user:7",
            "{tenant}:x",
            "ns:{}:x",
            "ns:a}b",
            "ns:{{x}:y",
            "ns:x{",
        ] {
            let bytes = reservation(key);
            let body = std::str::from_utf8(&bytes[1..]).unwrap();
            let slot = |s: &str| State::<XMODEM>::calculate(hash_input(s).as_bytes()) % 16384;
            assert_eq!(slot(body), slot(key), "{key}");
        }
        assert_ne!(reservation("{a}:x"), reservation("{a}:y"));
    }
}
