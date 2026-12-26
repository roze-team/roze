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
    // A congested SQL commit may have already applied the DELETE. Cancelling
    // it also discards the pooled connection and queues a new handshake.
    // Keep a single slow acknowledgement alive within its own total budget.
    retry_stage(plan, "Redis delete", [600, 600, 900], &mut delete).await?;
    retry_stage(
        plan,
        "SQL outbox acknowledgement",
        [5000, 1500, 1500],
        &mut ack,
    )
    .await
}

async fn retry_stage<T, F, Fut>(
    plan: &InvalidationPlan,
    stage: &'static str,
    budgets: [u64; 3],
    run: &mut F,
) -> Result<(), PostCommitInvalidationError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = anyhow::Result<T>>,
{
    let mut delays = [5, 15].into_iter();
    for ms in budgets {
        let source = match tokio::time::timeout(Duration::from_millis(ms), run()).await {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(e)) => e,
            Err(e) => e.into(),
        };
        let Some(delay) = delays.next() else {
            return Err(PostCommitInvalidationError {
                plan: plan.clone(),
                source: source.context(stage),
            });
        };
        tokio::time::sleep(Duration::from_millis(delay)).await;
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
        assert_eq!((deletes, acks), (1, 1));
    }

    #[tokio::test]
    async fn acknowledgement_has_its_own_retries_and_diagnostic() {
        let (mut deletes, mut acks) = (0, 0);
        let err = deliver_after_commit(
            &InvalidationPlan::new().key("test"),
            || {
                deletes += 1;
                let n = deletes;
                async move {
                    anyhow::ensure!(n == 3, "busy");
                    Ok(1)
                }
            },
            || {
                acks += 1;
                async { anyhow::bail!("connection lost") }
            },
        )
        .await
        .unwrap_err();
        assert_eq!((deletes, acks), (3, 3));
        assert_eq!(err.source.to_string(), "SQL outbox acknowledgement");
    }
}
