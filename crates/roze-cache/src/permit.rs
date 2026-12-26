//! A positive permit is valid only on the Redis primary that issued it.
use super::RedisCache;
use roze_redis::Permit;
use std::{future::Future, time::Duration};
use tokio::time::{sleep, timeout};

const KEY: &str = "roze:ent:read-permit:v1";
pub(crate) const TTL: Duration = Duration::from_millis(200);
pub(crate) const IO: Duration = Duration::from_millis(50);

impl RedisCache {
    pub async fn model_cache_ready<F, Fut, G>(&self, check: F) -> anyhow::Result<bool>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<Option<G>>>,
    {
        let nonce = uuid::Uuid::now_v7().to_string();
        for attempt in 0..=2 {
            match timeout(IO, self.client.permit(KEY, &nonce, TTL)).await {
                Ok(Ok(Permit::Ready)) => return Ok(true),
                Ok(Ok(Permit::Refresh)) => break,
                Ok(Ok(Permit::Wait)) if attempt < 2 => {
                    sleep(Duration::from_millis(1 << attempt)).await
                }
                _ => return Ok(false),
            }
        }
        // Hold the SQL gate through promotion. Never extend a delayed nonce.
        let guard = check().await?;
        let result = timeout(IO, self.client.finish_permit(KEY, &nonce, guard.is_some())).await;
        Ok(guard.is_some() && matches!(result, Ok(Ok(true))))
    }

    pub async fn revoke_model_cache(&self) {
        let until = tokio::time::Instant::now() + TTL;
        if !matches!(timeout(IO, self.client.del(KEY)).await, Ok(Ok(()))) {
            tokio::time::sleep_until(until).await;
        }
    }
}
