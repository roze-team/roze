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

use std::{
    any::{Any, TypeId},
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

type Erased = dyn Any + Send + Sync;
type Active = HashMap<(TypeId, String), Weak<Erased>>;
#[derive(Debug, Default)]
pub(crate) struct PrimaryReads(Mutex<Active>);

impl PrimaryReads {
    fn batch<T: Send + Sync + 'static>(&self, key: &str) -> Arc<ReadBatch<T>> {
        let id = (TypeId::of::<T>(), key.to_owned());
        let mut slots = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(batch) = slots
            .get(&id)
            .and_then(Weak::upgrade)
            .and_then(|v| v.downcast::<ReadBatch<T>>().ok())
        {
            return batch;
        }
        if slots.len() >= 256 {
            slots.retain(|_, v| v.strong_count() != 0);
        }
        let batch = Arc::new(ReadBatch::<T>::default());
        if slots.len() < 256 {
            slots.insert(id, Arc::downgrade(&(batch.clone() as Arc<Erased>)));
        }
        batch
    }
}

// One cohort may collect requests while the previous query runs. Waiters
// share the completed result directly instead of taking turns on a mutex.
#[derive(Debug)]
pub(crate) struct ReadBatch<T> {
    collecting: Mutex<Weak<tokio::sync::OnceCell<T>>>,
    running: tokio::sync::Mutex<()>,
}

impl<T> Default for ReadBatch<T> {
    fn default() -> Self {
        Self {
            collecting: Default::default(),
            running: Default::default(),
        }
    }
}

impl<T: Clone> ReadBatch<T> {
    async fn sample<F, Fut>(&self, read: F) -> anyhow::Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        let cohort = {
            let mut slot = self.collecting.lock().unwrap_or_else(|e| e.into_inner());
            slot.upgrade().unwrap_or_else(|| {
                let cell = Arc::new(tokio::sync::OnceCell::new());
                *slot = Arc::downgrade(&cell);
                cell
            })
        };
        let value = cohort
            .get_or_try_init(|| async {
                let _guard = self.running.lock().await;
                {
                    // Close admission BEFORE polling SQL. A cancelled initializer
                    // can be retried, but must never detach a newer cohort.
                    let mut slot = self.collecting.lock().unwrap_or_else(|e| e.into_inner());
                    if slot.ptr_eq(&Arc::downgrade(&cohort)) {
                        *slot = Weak::new();
                    }
                }
                read().await
            })
            .await?;
        Ok(value.clone())
    }
}

use std::time::Instant;

#[derive(Debug, Default)]
pub(crate) struct RevisionLease(Mutex<Option<Observation>>);
#[derive(Debug)]
struct Observation {
    version: String,
    until: Option<Instant>,
    retry: Instant,
}
impl RevisionLease {
    fn current(&self) -> Option<String> {
        let state = self.0.lock().unwrap();
        let obs = state.as_ref()?;
        (Instant::now() < obs.until?).then(|| obs.version.clone())
    }
}

#[derive(Clone)]
struct ClusterResult<T>(Option<T>);

impl RedisCache {
    /// Combine the entire revision check, lookup and possible fill. Keep
    /// primary-only fallbacks in a different type domain, even for one key.
    pub async fn cluster_model_read<T, F, Fut>(
        &self,
        key: &str,
        read: F,
    ) -> anyhow::Result<Option<T>>
    where
        T: Clone + Send + Sync + 'static,
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<Option<T>>>,
    {
        let batch = self.primary_reads.batch::<ClusterResult<T>>(key);
        Ok(batch
            .sample(|| async { read().await.map(ClusterResult) })
            .await?
            .0)
    }

    pub async fn model_primary<T, F, Fut>(&self, key: &str, read: F) -> anyhow::Result<Option<T>>
    where
        T: Clone + Send + Sync + 'static,
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<Option<T>>>,
    {
        self.primary_reads.batch(key).sample(read).await
    }

    pub fn is_cluster(&self) -> bool {
        !self.config.cluster_urls.is_empty()
    }

    /// One physical SQL primary per cache namespace. Never memoize errors.
    pub async fn prepare_model_queue<F, Fut>(&self, prepare: F) -> anyhow::Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<()>>,
    {
        self.prepared.get_or_try_init(prepare).await.map(|_| ())
    }

    /// A successful conditional grant also validates the predicted version.
    /// Never extend its deadline on receipt. Use batched SELECTs during churn.
    pub async fn leased_model_revision<F, Fut, G, Grant>(
        &self,
        read: F,
        grant: G,
    ) -> anyhow::Result<String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<String>>,
        G: FnOnce(String) -> Grant,
        Grant: Future<Output = anyhow::Result<Option<Instant>>>,
    {
        if let Some(hit) = self.lease.current() {
            return Ok(hit);
        }
        self.revisions
            .sample(|| async {
                if let Some(hit) = self.lease.current() {
                    return Ok(hit);
                }
                let candidate = self
                    .lease
                    .0
                    .lock()
                    .unwrap()
                    .as_ref()
                    .filter(|obs| Instant::now() >= obs.retry)
                    .map(|obs| obs.version.clone());
                let attempted = candidate.is_some();
                if let Some(version) = candidate {
                    if let Some(until) = grant(version.clone()).await? {
                        if Instant::now() < until {
                            *self.lease.0.lock().unwrap() = Some(Observation {
                                version: version.clone(),
                                until: Some(until),
                                retry: until,
                            });
                            return Ok(version);
                        }
                    }
                }
                let version = read().await?;
                let mut state = self.lease.0.lock().unwrap();
                let now = Instant::now();
                let retry = match state.as_ref() {
                    // A delayed grant also indicates contention. Avoid a grant UPDATE
                    // on every read when the primary is already saturated.
                    Some(obs) if obs.version != version => now + Duration::from_millis(120),
                    Some(_) if attempted => now + Duration::from_millis(6),
                    Some(obs) => obs.retry,
                    None => now,
                };
                *state = Some(Observation {
                    version: version.clone(),
                    until: None,
                    retry,
                });
                Ok(version)
            })
            .await
    }

    pub async fn model_revision<F, Fut>(&self, read: F) -> anyhow::Result<String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<String>>,
    {
        self.revisions.sample(read).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn primary_batches_are_scoped_by_key_and_type_and_drop_after_use() {
        let active = PrimaryReads::default();
        let a = active.batch::<String>("a");
        let b = active.batch::<String>("b");
        assert!(Arc::ptr_eq(&a, &active.batch::<String>("a")));
        assert!(!Arc::ptr_eq(&a, &b));
        let other = active.batch::<u64>("a");
        assert!(Arc::ptr_eq(&a, &active.batch::<String>("a")));
        let weak = Arc::downgrade(&a);
        drop((a, b, other));
        assert!(weak.upgrade().is_none());
    }

    #[tokio::test]
    async fn cancellation_closes_the_old_cohort_without_losing_the_next_one() {
        let batch = ReadBatch::<u64>::default();
        let mut first = Box::pin(batch.sample(|| std::future::pending()));
        tokio::select! {biased; _=&mut first=>panic!(),_=tokio::task::yield_now()=>{}}
        let mut second = Box::pin(batch.sample(|| async { Ok(2) }));
        tokio::select! {biased; _=&mut second=>panic!(),_=tokio::task::yield_now()=>{}}
        drop(first);
        let third = batch.sample(|| async { anyhow::bail!("duplicate query") });
        let (c, b) = tokio::join!(biased;third,second);
        assert_eq!((b.unwrap(), c.unwrap()), (2, 2));
        assert_eq!(batch.sample(|| async { Ok(3) }).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn late_readers_require_a_new_sample_and_share_it() {
        let batch = ReadBatch::<String>::default();
        let (send, recv) = tokio::sync::oneshot::channel();
        let first = batch.sample(|| async {
            recv.await?;
            Ok("old".into())
        });
        let second = batch.sample(|| async { Ok("new".into()) });
        let third = batch.sample(|| async { anyhow::bail!("should share second snapshot") });
        let (a, b, c, _) = tokio::join!(biased;first,second,third,async{send.send(()).unwrap()});
        assert_eq!(
            (a.unwrap(), b.unwrap(), c.unwrap()),
            ("old".into(), "new".into(), "new".into())
        );
        assert!(batch
            .sample(|| async { anyhow::bail!("unavailable") })
            .await
            .is_err());
    }
}
