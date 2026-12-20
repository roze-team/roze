//! Per-client admission. One lock makes selecting and reserving a probe atomic.
//! No lock is held during network I/O.
use super::{AttemptLease, AttemptOutcome, EwmaP2cBalancer, ServiceInstance, Status};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

const OPEN: Duration = Duration::from_secs(5);
const WARM: Duration = Duration::from_secs(30);
const MAX: usize = 512;

tokio::task_local! {
    pub(super) static PREVIOUS: std::cell::RefCell<Option<String>>;
}

#[derive(Default)]
pub(crate) struct Admission {
    nodes: Mutex<HashMap<String, Node>>,
    next_generation: AtomicU64,
    zone: Option<String>,
}

struct Node {
    generation: u64,
    born: Instant,
    active: usize,
    limit: usize,
    successes: usize,
    failures: u32,
    opened: Option<Instant>,
    probing: bool,
}

impl Node {
    fn new(now: Instant, generation: u64) -> Self {
        Self {
            generation,
            born: now,
            active: 0,
            limit: 64,
            successes: 0,
            failures: 0,
            opened: None,
            probing: false,
        }
    }

    fn available(&self, now: Instant) -> bool {
        if let Some(opened) = self.opened {
            return !self.probing && now.duration_since(opened) >= OPEN;
        }
        let ramp = 4
            + (MAX - 4) * now.duration_since(self.born).min(WARM).as_millis() as usize
                / WARM.as_millis() as usize;
        self.active < self.limit.min(ramp)
    }

    fn release(&mut self, probe: bool, outcome: AttemptOutcome, now: Instant) {
        self.active -= 1;
        if probe {
            self.probing = false;
        }
        // Late completions from before a trip cannot close an open circuit.
        if self.opened.is_some() && !probe {
            return;
        }
        match outcome {
            AttemptOutcome::Cancelled => {}
            AttemptOutcome::Success => {
                if probe {
                    self.born = now;
                }
                self.failures = 0;
                self.opened = None;
                self.successes += 1;
                if self.successes >= self.limit {
                    self.limit = (self.limit + 1).min(MAX);
                    self.successes = 0;
                }
            }
            AttemptOutcome::Failure | AttemptOutcome::Timeout => {
                self.limit = (self.limit / 2).max(1);
                self.successes = 0;
                self.failures += 1;
                if probe || self.failures >= 3 {
                    self.opened = Some(now);
                }
            }
        }
    }
}

pub(crate) struct Reservation {
    owner: Arc<Admission>,
    generation: u64,
    probe: bool,
}

impl std::fmt::Debug for Reservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reservation")
            .field("probe", &self.probe)
            .finish_non_exhaustive()
    }
}

impl Reservation {
    pub(crate) fn finish(self, addr: &str, outcome: AttemptOutcome) {
        let mut nodes = self.owner.nodes.lock().expect("RPC admission lock");
        let generation = self.generation;
        if let Some(node) = nodes.get_mut(addr).filter(|n| n.generation == generation) {
            let previous = node.opened;
            node.release(self.probe, outcome, Instant::now());
            if let Some(opened) = node.opened.filter(|_| node.opened != previous) {
                if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                    let owner = Arc::downgrade(&self.owner);
                    let addr = addr.to_owned();
                    runtime.spawn(async move {
                        tokio::time::sleep(OPEN).await;
                        let Some(owner) = owner.upgrade() else { return };
                        owner.probe(addr, generation, opened).await;
                    });
                }
            }
        }
    }
}

impl Admission {
    // One bounded health check per trip. If the peer has no health service,
    // the next business request can still take the half-open permit.
    async fn probe(&self, addr: String, generation: u64, opened: Instant) {
        {
            let mut nodes = self.nodes.lock().expect("RPC admission lock");
            let Some(node) = nodes.get_mut(&addr) else {
                return;
            };
            if node.generation != generation || node.opened != Some(opened) || node.probing {
                return;
            }
            node.probing = true;
            node.active += 1;
        }
        let check = async {
            let channel = super::connect_channel_with_options(&addr, Default::default()).await?;
            crate::health::check_channel(channel, "").await
        };
        let success = matches!(
            tokio::time::timeout(Duration::from_secs(1), check).await,
            Ok(Ok(()))
        );
        let mut nodes = self.nodes.lock().expect("RPC admission lock");
        if let Some(node) = nodes
            .get_mut(&addr)
            .filter(|node| node.generation == generation && node.opened == Some(opened))
        {
            node.release(
                true,
                if success {
                    AttemptOutcome::Success
                } else {
                    AttemptOutcome::Cancelled
                },
                Instant::now(),
            );
        }
    }

    pub(super) fn prune(&self, active: &std::collections::HashSet<&str>) {
        self.nodes
            .lock()
            .expect("RPC admission lock")
            .retain(|addr, _| active.contains(addr.as_str()));
    }

    pub(super) fn sort_initial(&self, instances: &mut Vec<ServiceInstance>) {
        let nodes = self.nodes.lock().expect("RPC admission lock");
        instances.retain(|i| {
            eligible(i)
                && !nodes
                    .get(&i.addr)
                    .is_some_and(|n| n.opened.is_some() && !n.available(Instant::now()))
        });
        if let Some(zone) = &self.zone {
            instances.sort_by_key(|i| i.metadata.get("zone") != Some(zone));
        }
    }

    pub(super) fn new(zone: Option<String>) -> Self {
        Self {
            zone,
            ..Default::default()
        }
    }

    pub(super) fn acquire(
        self: &Arc<Self>,
        all: &[ServiceInstance],
        balancer: &EwmaP2cBalancer,
    ) -> Result<AttemptLease, Status> {
        let mut nodes = self.nodes.lock().expect("RPC admission lock");
        let now = Instant::now();
        let mut candidates = Vec::with_capacity(all.len());
        let mut saturated = false;
        for i in all {
            if !eligible(i) {
                continue;
            }
            let node = match nodes.get(&i.addr) {
                Some(node) => node,
                // An address can disappear and return within one clock tick.
                None => nodes.entry(i.addr.clone()).or_insert_with(|| {
                    Node::new(now, self.next_generation.fetch_add(1, Ordering::Relaxed))
                }),
            };
            if node.available(now) {
                candidates.push(i);
            } else if node.opened.is_none() {
                saturated = true;
            }
        }
        if candidates.is_empty() {
            if saturated {
                return Err(Status::resource_exhausted("RPC concurrency limit reached"));
            }
            return Err(Status::unavailable("no eligible RPC instances"));
        }
        let _ = PREVIOUS.try_with(|last| {
            if let Some(addr) = last.borrow().as_ref() {
                if candidates.iter().any(|i| &i.addr != addr) {
                    candidates.retain(|i| &i.addr != addr);
                }
            }
        });
        if let Some(zone) = &self.zone {
            if candidates
                .iter()
                .any(|i| i.metadata.get("zone") == Some(zone))
            {
                candidates.retain(|i| i.metadata.get("zone") == Some(zone));
            }
        }
        // Give a recovering node exactly one trial even when EWMA ranks it last.
        if let Some(index) = candidates
            .iter()
            .position(|i| nodes[&i.addr].opened.is_some())
        {
            candidates.swap(0, index);
            candidates.truncate(1);
        }
        let mut lease = balancer
            .pick_candidates(&candidates)
            .ok_or_else(|| Status::unavailable("no available RPC instances"))?;
        let addr = &lease.instance().addr;
        let _ = PREVIOUS.try_with(|last| last.replace(Some(addr.clone())));
        let node = nodes.get_mut(addr).expect("reserved candidate");
        node.active += 1;
        node.probing = node.opened.is_some();
        lease.reservation = Some(Reservation {
            owner: self.clone(),
            generation: node.generation,
            probe: node.probing,
        });
        Ok(lease)
    }
}

pub(super) fn eligible(i: &ServiceInstance) -> bool {
    !i.metadata.get("draining").is_some_and(|v| v == "true")
        && !i
            .metadata
            .get("healthy")
            .is_some_and(|v| matches!(v.as_str(), "false" | "0" | "no"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::{finish_attempt_status, retry_status_for_method, RpcClientOptions};
    use roze_context::Context;

    fn fixture() -> (Arc<Admission>, Vec<ServiceInstance>, EwmaP2cBalancer) {
        let mut local = ServiceInstance::new("test", "local");
        local.metadata.insert("zone".into(), "a".into());
        let mut remote = ServiceInstance::new("test", "remote");
        remote.metadata.insert("zone".into(), "b".into());
        (
            Arc::new(Admission::new(Some("a".into()))),
            vec![local, remote],
            EwmaP2cBalancer::default(),
        )
    }

    #[test]
    fn trip_failover_single_probe_and_recover() {
        let (a, all, b) = fixture();
        for _ in 0..3 {
            finish_attempt_status(
                a.acquire(&all, &b).unwrap(),
                &Err::<(), _>(Status::invalid_argument("bad")),
            );
        }
        for _ in 0..3 {
            let lease = a.acquire(&all, &b).unwrap();
            assert_eq!(lease.instance().addr, "local");
            lease.finish(AttemptOutcome::Timeout);
        }
        assert_eq!(a.acquire(&all, &b).unwrap().instance().addr, "remote");
        for outcome in [AttemptOutcome::Failure, AttemptOutcome::Success] {
            a.nodes.lock().unwrap().get_mut("local").unwrap().opened = Some(Instant::now() - OPEN);
            let probe = a.acquire(&all, &b).unwrap();
            assert_eq!(probe.instance().addr, "local");
            assert_eq!(a.acquire(&all, &b).unwrap().instance().addr, "remote");
            probe.finish(outcome);
        }
        assert_eq!(a.acquire(&all, &b).unwrap().instance().addr, "local");
    }

    #[test]
    fn reregistered_address_is_isolated_from_stale_timeouts() {
        let (a, all, b) = fixture();
        let old: Vec<_> = (0..3).map(|_| a.acquire(&all, &b).unwrap()).collect();
        a.prune(&["remote"].into_iter().collect());
        let current = a.acquire(&all, &b).unwrap();
        for lease in old {
            lease.finish(AttemptOutcome::Timeout);
        }
        {
            let nodes = a.nodes.lock().unwrap();
            assert_eq!(nodes["local"].active, 1);
            assert_eq!(nodes["local"].failures, 0);
        }
        current.finish(AttemptOutcome::Success);
        assert_eq!(a.acquire(&all, &b).unwrap().instance().addr, "local");
    }

    #[test]
    fn warmup_saturation_cancellation_and_adaptive_window() {
        let (a, mut all, b) = fixture();
        all[1].metadata.insert("draining".into(), "true".into());
        let held: Vec<_> = (0..4).map(|_| a.acquire(&all, &b).unwrap()).collect();
        assert_eq!(
            a.acquire(&all, &b).unwrap_err().code(),
            super::super::Code::ResourceExhausted
        );
        drop(held);
        {
            let mut nodes = a.nodes.lock().unwrap();
            let node = nodes.get_mut("local").unwrap();
            assert_eq!(node.active, 0);
            node.born = Instant::now() - WARM;
            node.limit = 8;
        }
        let held: Vec<_> = (0..8).map(|_| a.acquire(&all, &b).unwrap()).collect();
        drop(held);
        a.acquire(&all, &b).unwrap().finish(AttemptOutcome::Failure);
        assert_eq!(a.nodes.lock().unwrap()["local"].limit, 4);
        for _ in 0..4 {
            a.acquire(&all, &b).unwrap().finish(AttemptOutcome::Success);
        }
        assert_eq!(a.nodes.lock().unwrap()["local"].limit, 5);
    }

    #[tokio::test]
    async fn retries_cross_zones_only_within_one_logical_call() {
        let (a, all, b) = fixture();
        let mut governance = roze_config::GovernanceConfig::default();
        governance.routes.insert(
            "SwitchZone".into(),
            roze_config::RouteGovernanceConfig {
                retry: Some(roze_config::RetryConfig {
                    max_attempts: 2,
                    backoff_ms: 0,
                    max_backoff_ms: 0,
                    budget_percent: None,
                }),
                ..Default::default()
            },
        );
        let seen = Mutex::new(Vec::new());
        retry_status_for_method(
            "test",
            &Context::background(),
            || async {
                let lease = a.acquire(&all, &b)?;
                seen.lock().unwrap().push(lease.instance().addr.clone());
                let result = if lease.instance().addr == "local" {
                    Err(Status::unavailable("down"))
                } else {
                    Ok(())
                };
                finish_attempt_status(lease, &result);
                result
            },
            RpcClientOptions::default(),
            Some(&governance),
            "SwitchZone",
        )
        .await
        .unwrap();
        assert_eq!(*seen.lock().unwrap(), ["local", "remote"]);
        assert_eq!(a.acquire(&all, &b).unwrap().instance().addr, "local");
    }
}
