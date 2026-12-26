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
