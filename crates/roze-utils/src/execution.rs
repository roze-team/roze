//! Bounded asynchronous processing. Dropping the consumer cancels pending work.
use futures_util::{Stream, StreamExt, TryStreamExt};
use std::{collections::VecDeque, future::Future, num::NonZeroUsize, time::Duration};
use tokio::time::Instant;

pub use tokio::time::{interval_at, sleep, MissedTickBehavior};
/// Tokio timing wheel with reset and cancellation handles.
pub use tokio_util::time::DelayQueue;

/// Run at most `parallelism` futures, yielding in source order.
pub fn parallel_map<S: Stream, F: FnMut(S::Item) -> Fut, Fut: Future>(
    input: S,
    parallelism: NonZeroUsize,
    map: F,
) -> impl Stream<Item = Fut::Output> {
    input.map(map).buffered(parallelism.get())
}

/// Reduce incrementally without collecting the mapped results.
pub async fn map_reduce<
    S: Stream,
    F: FnMut(S::Item) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    T,
    E,
    A,
>(
    input: S,
    parallelism: NonZeroUsize,
    map: F,
    initial: A,
    mut reduce: impl FnMut(A, T) -> Result<A, E>,
) -> Result<A, E> {
    parallel_map(input, parallelism, map)
        .try_fold(initial, |acc, item| std::future::ready(reduce(acc, item)))
        .await
}

/// Flush at the count limit, max age since first item, or EOF. Await each
/// flush for backpressure. The sink owns a failed batch and its retry policy.
pub async fn run_batches<
    S: Stream,
    F: FnMut(Vec<S::Item>) -> Fut,
    Fut: Future<Output = Result<(), E>>,
    E,
>(
    input: S,
    size: NonZeroUsize,
    max_age: Duration,
    mut flush: F,
) -> Result<(), E> {
    futures_util::pin_mut!(input);
    while let Some(first) = input.next().await {
        let mut batch = vec![first];
        let delay = sleep(max_age);
        tokio::pin!(delay);
        while batch.len() < size.get() {
            tokio::select! {
                biased;
                _ = &mut delay => break,
                item = input.next() => match item {
                    Some(value) => batch.push(value),
                    None => return flush(batch).await,
                }
            }
        }
        flush(batch).await?;
    }
    Ok(())
}

/// Run serially after each period. Skip missed ticks and finish the in-flight
/// task on shutdown. Errors stop the executor and propagate to its owner.
pub async fn run_periodic<F, Fut, E>(
    period: Duration,
    stop: impl Future<Output = ()>,
    mut task: F,
) -> Result<(), E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), E>>,
{
    let mut ticks = interval_at(Instant::now() + period, period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    tokio::pin!(stop);
    loop {
        tokio::select! {
            biased;
            _ = &mut stop => return Ok(()),
            _ = ticks.tick() => task().await?,
        }
    }
}

/// Time window backed by a bounded ring. Oldest entries are evicted first.
pub struct RollingWindow<T> {
    capacity: NonZeroUsize,
    age: Duration,
    entries: VecDeque<(Instant, T)>,
}
impl<T> RollingWindow<T> {
    pub fn new(capacity: NonZeroUsize, age: Duration) -> Self {
        Self {
            capacity,
            age,
            entries: VecDeque::new(),
        }
    }
    pub fn push(&mut self, value: T) {
        self.expire();
        if self.entries.len() == self.capacity.get() {
            self.entries.pop_front();
        }
        self.entries.push_back((Instant::now(), value));
    }
    fn expire(&mut self) {
        let now = Instant::now();
        while self
            .entries
            .front()
            .is_some_and(|(time, _)| now.duration_since(*time) >= self.age)
        {
            self.entries.pop_front();
        }
    }
    pub fn values(&mut self) -> impl Iterator<Item = &T> {
        self.expire();
        self.entries.iter().map(|(_, v)| v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;
    const TWO: NonZeroUsize = NonZeroUsize::new(2).unwrap();

    #[tokio::test]
    async fn ordered_reduction_and_flush() {
        let result = map_reduce(
            stream::iter(1..4),
            TWO,
            |i| async move { Ok::<_, ()>(i * i) },
            0,
            |a, b| Ok(a * 10 + b),
        )
        .await;
        assert_eq!(result, Ok(149));
        let mut batches = Vec::new();
        run_batches(stream::iter(1..4), TWO, Duration::from_secs(5), |batch| {
            batches.push(batch);
            std::future::ready(Ok::<_, ()>(()))
        })
        .await
        .unwrap();
        assert_eq!(batches, vec![vec![1, 2], vec![3]]);
    }

    #[tokio::test]
    async fn idle_input_flushes_and_propagates_failure() {
        let input = stream::iter([1]).chain(stream::pending());
        let run = run_batches(input, TWO, Duration::from_millis(1), |batch| {
            std::future::ready(Err(batch))
        });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), run)
                .await
                .unwrap(),
            Err(vec![1])
        );
    }

    #[test]
    fn window_is_bounded() {
        let mut w = RollingWindow::new(TWO, Duration::from_secs(60));
        for i in 0..3 {
            w.push(i);
        }
        assert_eq!(w.values().copied().collect::<Vec<_>>(), [1, 2]);
        w.age = Duration::ZERO;
        assert_eq!(w.values().count(), 0);
    }

    #[tokio::test]
    async fn periodic_honors_stop_and_failure() {
        let period = Duration::from_millis(1);
        assert_eq!(
            run_periodic(period, async {}, || async { Err("unexpected") }).await,
            Ok(())
        );
        assert_eq!(
            run_periodic(period, std::future::pending(), || async { Err("failed") }).await,
            Err("failed")
        );
    }
}
