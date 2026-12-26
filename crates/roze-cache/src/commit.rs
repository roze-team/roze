use super::InvalidationPlan;
use std::{fmt, future::Future, time::Duration};

/// SQL has committed. Retry only the idempotent invalidation, never the mutation.
pub struct PostCommitInvalidationError {
    plan: InvalidationPlan,
    source: anyhow::Error,
}

impl PostCommitInvalidationError {
    pub fn plan(&self) -> &InvalidationPlan {
        &self.plan
    }
}

impl fmt::Display for PostCommitInvalidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "database committed; cache invalidation failed for {} keys; retry invalidation only",
            self.plan.keys().count()
        )
    }
}
impl fmt::Debug for PostCommitInvalidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for PostCommitInvalidationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// Bound the post-commit wait and retain the exact plan for recovery.
pub async fn invalidate_after_commit<F, Fut>(
    plan: &InvalidationPlan,
    mut run: F,
) -> Result<(), PostCommitInvalidationError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = anyhow::Result<usize>>,
{
    if plan.is_empty() {
        return Ok(());
    }
    let mut backoff = [5, 15].into_iter();
    loop {
        let error = match tokio::time::timeout(Duration::from_millis(100), run()).await {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(err)) => err,
            Err(timeout) => timeout.into(),
        };
        let Some(delay) = backoff.next() else {
            return Err(PostCommitInvalidationError {
                plan: plan.clone(),
                source: error,
            });
        };
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
}

/// Keep a successful Redis delete independent from a slow SQL acknowledgement.
/// No stage retries a business mutation. Both stages are idempotent.
pub async fn deliver_after_commit<D, DF, A, AF>(
    plan: &InvalidationPlan,
    mut delete: D,
    mut ack: A,
) -> Result<(), PostCommitInvalidationError>
where
    D: FnMut() -> DF,
    DF: Future<Output = anyhow::Result<usize>>,
    A: FnMut() -> AF,
    AF: Future<Output = anyhow::Result<()>>,
{
    if plan.is_empty() {
        return Ok(());
    }
    let mut deleted = false;
    let mut delays = [5, 15].into_iter();
    // Give queued operations time to complete before sending duplicates.
    for ms in [600, 600, 900] {
        let result = async {
            if !deleted {
                tokio::time::timeout(Duration::from_millis(ms), delete()).await??;
                deleted = true;
            }
            tokio::time::timeout(Duration::from_millis(ms), ack()).await??;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        match result {
            Ok(()) => return Ok(()),
            Err(source) => match delays.next() {
                Some(delay) => tokio::time::sleep(Duration::from_millis(delay)).await,
                None => {
                    return Err(PostCommitInvalidationError {
                        plan: plan.clone(),
                        source,
                    })
                }
            },
        }
    }
    unreachable!()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn congested_delete_succeeds_before_ack_and_does_not_repeat_mutation() {
        let mut calls = 0;
        let mut acks = 0;
        deliver_after_commit(
            &InvalidationPlan::new().key("test"),
            || {
                calls += 1;
                async {
                    tokio::time::sleep(Duration::from_millis(450)).await;
                    Ok(1)
                }
            },
            || {
                acks += 1;
                async { Ok(()) }
            },
        )
        .await
        .unwrap();
        assert_eq!((calls, acks), (1, 1));
    }

    #[tokio::test]
    async fn slow_ack_never_repeats_redis_delete() {
        let mut deletes = 0;
        let mut acks = 0;
        deliver_after_commit(
            &InvalidationPlan::new().key("test"),
            || {
                deletes += 1;
                async { Ok(1) }
            },
            || {
                acks += 1;
                let n = acks;
                async move {
                    if n == 1 {
                        tokio::time::sleep(Duration::from_millis(750)).await;
                    }
                    Ok(())
                }
            },
        )
        .await
        .unwrap();
        assert_eq!((deletes, acks), (1, 2));
    }
}
