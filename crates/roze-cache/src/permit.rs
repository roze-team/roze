//! A short-lived, positive authorization to use model cache entries. A
//! reservation is never an authorization. Promotion preserves the original
//! deadline so even a delayed EVAL cannot extend a revoked grant.
use super::RedisCache;
use std::{future::Future, time::Duration};

const KEY: &str = "roze:ent:read-permit:v1";
const TTL: Duration = Duration::from_millis(1000);
const IO: Duration = Duration::from_millis(250);

impl RedisCache {
    pub async fn model_cache_ready<F, Fut, G>(&self, check: F) -> anyhow::Result<bool>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<Option<G>>>,
    {
        let nonce = uuid::Uuid::now_v7().to_string();
        // Wait briefly for the refreshing peer, but always re-read Redis.
        // Sharing a completed local future could outlive a writer's DEL.
        for attempt in 0..=2 {
            match tokio::time::timeout(IO, self.client.get_json::<String>(KEY)).await {
                Ok(Ok(Some(value))) if value == "ready" => return Ok(true),
                Ok(Ok(Some(value))) if value == "blocked" => return Ok(false),
                Ok(Ok(Some(_))) => {}
                Ok(Ok(None)) => {
                    match tokio::time::timeout(IO, self.client.set_json_if_absent(KEY, &nonce, TTL))
                        .await
                    {
                        Ok(Ok(true)) => break,
                        Ok(Ok(false)) => {}
                        _ => return Ok(false),
                    }
                }
                _ => return Ok(false),
            }
            if attempt == 2 {
                return Ok(false);
            }
            tokio::time::sleep(Duration::from_millis(1 << attempt)).await;
        }
        // Hold the SQL gate until promotion. On cancellation, expiry and CAS
        // prevent a late refresh from undoing a writer's revocation.
        let Some(_guard) = check().await? else {
            let _ = tokio::time::timeout(
                IO,
                self.client.replace_json_if_equal(
                    KEY,
                    &nonce,
                    &"blocked",
                    Duration::from_millis(10),
                ),
            )
            .await;
            return Ok(false);
        };
        Ok(matches!(
            tokio::time::timeout(IO, self.client.promote_json_if_equal(KEY, &nonce, "ready")).await,
            Ok(Ok(true))
        ))
    }

    /// A failed DEL need not abort SQL. While holding the gate, wait out
    /// every possible previously issued permit, including an in-flight CAS.
    pub async fn revoke_model_cache(&self) {
        let until = tokio::time::Instant::now() + TTL;
        if !matches!(
            tokio::time::timeout(IO, self.client.del(KEY)).await,
            Ok(Ok(()))
        ) {
            tokio::time::sleep_until(until).await;
        }
    }
}
