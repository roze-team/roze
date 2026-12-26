//! Opt-in tests for disposable databases only. Redis faults are orchestrated
//! externally so the binary never needs infrastructure administration access.
use super::*;
use std::sync::{atomic::AtomicI32, Arc};
use std::time::{Duration, Instant};

fn step(name: &str) -> anyhow::Result<()> {
    use std::io::Write;
    println!("READY {name}");
    std::io::stdout().flush()?;
    let mut line = String::new();
    std::io::stdin().read_line(&mut line)?;
    anyhow::ensure!(line.trim() == name, "expected fault barrier {name}");
    Ok(())
}

pub async fn fault(ctx: &svc::ServiceContext, mode: &str) -> anyhow::Result<()> {
    let cache = ctx
        .cache
        .as_ref()
        .unwrap()
        .live
        .as_ref()
        .expect("requires live Redis");
    let queue = roze_ent::CacheOutbox::new(&cache.key(""));
    let client = ctx.model();
    let users = client.user();
    ctx.db
        .execute_unprepared("INSERT INTO ent_test_users VALUES(77,'fault',1)")
        .await?;
    let row = roze_cache::model_cache_key("ent_test_users", "id", 77);
    let missing = roze_cache::model_cache_key("ent_test_users", "id", 78);
    // A slow Redis lookup deliberately bypasses cache. Establish the
    // precondition before announcing readiness to the fault controller.
    for attempt in 0..10 {
        assert_eq!(users.find_by_id(77).await?.unwrap().score, Some(1));
        assert!(users.find_by_id(78).await?.is_none());
        if cache.get_json::<serde_json::Value>(&row).await?.is_some()
            && cache
                .get_json::<serde_json::Value>(&missing)
                .await?
                .is_some()
        {
            break;
        }
        anyhow::ensure!(attempt < 9, "could not prewarm fault fixture");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    match mode {
        "split" => {
            // Independent writable clusters with identical keys and no shared
            // replication stream. Neither side observes the other's DEL.
            let seeds = std::env::var("ROZECTL_SPLIT_SEEDS")?
                .split(',')
                .map(str::to_owned)
                .collect::<Vec<_>>();
            let other = roze_cache::RedisCache::connect(&roze_cache::CacheConfig {
                url: seeds[0].clone(),
                cluster_urls: seeds,
                namespace: std::env::var("ROZECTL_CHILD_NAMESPACE")?,
                default_ttl_secs: 120,
            })
            .await?;
            assert!(cache.is_cluster() && other.is_cluster());
            assert_eq!(cache.key(""), other.key(""));
            let mut split = svc::TestCache::default();
            split.live = Some(other);
            let peer = svc::ServiceContext {
                db: ctx.db.clone(),
                cache: Some(split),
            };
            let old = queue.cluster_revision(&ctx.db).await?;
            let untouched = roze_cache::model_cache_key("ent_test_users", "id", 79);
            assert!(users.find_by_id(79).await?.is_none());
            let previous = users.find_by_id(77).await?.unwrap();
            let delayed = roze_cache::model_cache_key("ent_test_users", "name", "fault");
            // Hold a completed old lookup open across the other cluster's
            // commit. A later caller must not inherit this result.
            let (started, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = tokio::sync::oneshot::channel();
            let held = cache.cluster_model_read(&row, || async {
                let rev = cache
                    .model_revision(|| queue.cluster_revision(&ctx.db))
                    .await?;
                let answer = cache
                    .get_or_set_model_option::<UserModel, _, _>(&row, None, None, &rev, || async {
                        anyhow::bail!("missing warm row")
                    })
                    .await?;
                started.send(()).unwrap();
                wait.await?;
                Ok(answer)
            });
            tokio::pin!(held);
            tokio::select! { biased; result=&mut held=>{result?;anyhow::bail!("early release")}, _=ready=>{} }
            let late = cache
                .get_or_set_model_option(&delayed, None, None, &old, || async {
                    let deadline = queue.grant_cluster_revision(&ctx.db, &old).await?;
                    peer.model()
                        .transaction(|tx| {
                            Box::pin(async move {
                                tx.user()
                                    .update_many()
                                    .where_(user::id_eq(77))
                                    .add_score(1)
                                    .await?;
                                tx.user()
                                    .insert_many(vec![UserModel {
                                        id: 78,
                                        name: "added".into(),
                                        score: Some(4),
                                    }])
                                    .await?;
                                Ok(())
                            })
                        })
                        .await?;
                    if let Some(until) = deadline {
                        assert!(Instant::now() >= until);
                    }
                    Ok(Some(previous))
                })
                .await?;
            assert_eq!(late.unwrap().score, Some(1));
            assert!(!queue.pending(&ctx.db).await?);
            let new = queue.cluster_revision(&ctx.db).await?;
            for changed in [&row, &missing, &delayed] {
                assert_ne!(
                    roze_ent::CacheOutbox::key_revision(&old, changed),
                    roze_ent::CacheOutbox::key_revision(&new, changed)
                );
            }
            assert_eq!(
                roze_ent::CacheOutbox::key_revision(&old, &untouched),
                roze_ent::CacheOutbox::key_revision(&new, &untouched)
            );
            let before = svc::read_counts().1;
            assert!(users.find_by_id(79).await?.is_none());
            assert_eq!(
                before,
                svc::read_counts().1,
                "unrelated negative entry reloaded"
            );
            for k in [&row, &missing, &delayed] {
                assert!(cache.get_json::<serde_json::Value>(k).await?.is_some());
            }
            let later = users.find_by_id(77);
            tokio::pin!(later);
            tokio::select! {biased; answer=&mut later=>{answer?;anyhow::bail!("reader bypassed active batch")},_=tokio::task::yield_now()=>{}}
            release.send(()).unwrap();
            let (past, current) = tokio::join!(held, later);
            assert_eq!(past?.unwrap().score, Some(1));
            assert_eq!(current?.unwrap().score, Some(2));
            assert_eq!(users.find_by_id(78).await?.unwrap().score, Some(4));
            assert_eq!(
                users.find_by_name("fault".into()).await?.unwrap().score,
                Some(2)
            );
            assert_eq!(
                peer.model().user().find_by_id(77).await?.unwrap().score,
                Some(2)
            );
            client
                .transaction(|tx| {
                    Box::pin(async move {
                        tx.user()
                            .update_many()
                            .where_(user::id_eq(77))
                            .add_score(1)
                            .await?;
                        Ok(())
                    })
                })
                .await?;
            assert_eq!(
                peer.model().user().find_by_id(77).await?.unwrap().score,
                Some(3)
            );
            peer.cache.as_ref().unwrap().cleanup().await?;
        }
        "promote" => {
            // Keep the negative entry alive across automatic failure detection.
            // Both old payloads must still exist when the replacement takes over.
            cache.del(&missing).await?;
            cache
                .get_or_set_json_option::<UserModel, _, _>(
                    &missing,
                    None,
                    Some(Duration::from_secs(360)),
                    || async { Ok(None) },
                )
                .await?;
            let permit_key = "roze:ent:read-permit:v1";
            cache.revoke_model_cache().await;
            assert!(
                cache
                    .model_cache_ready(|| queue.read_guard(&ctx.db))
                    .await?
            );
            let previous = cache.get_json::<String>(permit_key).await?.unwrap();
            assert!(previous.starts_with("ready:"));
            // Preserve old payloads, as if the replica never received a DEL.
            ctx.db
                .execute_unprepared("UPDATE ent_test_users SET score=2 WHERE id=77")
                .await?;
            ctx.db
                .execute_unprepared("INSERT INTO ent_test_users VALUES(78,'added',1)")
                .await?;
            let key = "model:old-fill";
            let result = cache
                .get_or_set_json_option(key, None, None, || async {
                    step("promote")?;
                    Ok(Some(11_i64))
                })
                .await?;
            assert_eq!(result, Some(11));
            // Replay a still-valid copy to separate primary fencing from expiry.
            cache
                .set_json(permit_key, &previous, Some(Duration::from_millis(200)))
                .await?;
            let checks = AtomicUsize::new(0);
            assert!(
                cache
                    .model_cache_ready(|| async {
                        checks.fetch_add(1, Ordering::SeqCst);
                        queue.read_guard(&ctx.db).await
                    })
                    .await?
            );
            assert_eq!(checks.load(Ordering::SeqCst), 1);
            assert_ne!(
                cache.get_json::<String>(permit_key).await?.unwrap(),
                previous
            );
            assert!(cache.get_json::<serde_json::Value>(key).await?.is_none());
            for k in [&row, &missing] {
                assert!(cache.get_json::<serde_json::Value>(k).await?.is_some());
            }
            assert_eq!(users.find_by_id(77).await?.unwrap().score, Some(2));
            assert!(users.find_by_id(78).await?.is_some());
            assert_eq!(
                cache
                    .get_or_set_json_option(key, None, None, || async { Ok(Some(12_i64)) })
                    .await?,
                Some(12)
            );
            cache.del(key).await?;
        }
        "pause" => {
            step("pause")?;
            let t = Instant::now();
            assert_eq!(users.find_by_id(77).await?.unwrap().score, Some(1));
            let read_ms = t.elapsed().as_millis();
            let t = Instant::now();
            let result = client
                .transaction(|tx| {
                    Box::pin(async move {
                        tx.user()
                            .update_many()
                            .where_(user::id_eq(77))
                            .add_score(1)
                            .await?;
                        Ok(())
                    })
                })
                .await;
            let commit_ms = t.elapsed().as_millis();
            assert!(result
                .unwrap_err()
                .is::<roze_cache::PostCommitInvalidationError>());
            assert!(queue.pending(&ctx.db).await?);
            assert_eq!(users.find_by_id(77).await?.unwrap().score, Some(2));
            println!("paused read_ms={read_ms} transaction_ms={commit_ms}");
            step("resume")?;
            let _worker = ModelClient::start_cache_recovery(&ctx.db, cache).await?;
            tokio::time::timeout(Duration::from_secs(20), async {
                while queue.pending(&ctx.db).await.unwrap() {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await?;
            assert_eq!(users.find_by_id(77).await?.unwrap().score, Some(2));
        }
        _ => anyhow::bail!("unknown fault scenario"),
    }
    ctx.cache.as_ref().unwrap().cleanup().await?;
    println!("fault {mode} passed");
    Ok(())
}

pub async fn mixed(url: &str) -> anyhow::Result<()> {
    let (readers, writers) = if std::env::var_os("ROZECTL_ENT_HEAVY").is_some() {
        (32usize, 8usize)
    } else {
        (8, 2)
    };
    let keys = std::env::var("ROZECTL_ENT_KEYS")
        .unwrap_or_else(|_| "1".into())
        .parse::<usize>()?;
    anyhow::ensure!((1..=256).contains(&keys));
    let total = (writers * 100) as i32;
    let db = DatabaseConnection::connect(
        url,
        PoolOptions {
            max: 16,
            ..Default::default()
        },
    )
    .await?;
    db.execute_unprepared("CREATE TABLE IF NOT EXISTS ent_test_users(id BIGINT PRIMARY KEY,name VARCHAR(100) UNIQUE,score INTEGER)").await?;
    let id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_micros() as i64;
    let ctx = Arc::new(svc::ServiceContext {
        db,
        cache: Some(svc::TestCache::connect().await?),
    });
    let peer = Arc::new(svc::ServiceContext {
        db: ctx.db.clone(),
        cache: Some(ctx.cache.as_ref().unwrap().peer_cache()),
    });
    let client = ctx.model();
    let live = ctx.cache.as_ref().unwrap().live.as_ref().unwrap();
    let _worker = ModelClient::start_cache_recovery(&ctx.db, live).await?;
    let ids = (id..id + keys as i64).collect::<Vec<_>>();
    client
        .user()
        .insert_many(
            ids.iter()
                .map(|&id| UserModel {
                    id,
                    name: format!("bench-{id}"),
                    score: Some(0),
                })
                .collect(),
        )
        .await?;
    assert_eq!(
        peer.model().user().find_by_id(id).await?.unwrap().score,
        Some(0)
    );
    let before = svc::read_counts();
    let completed = Arc::new((0..keys).map(|_| AtomicI32::new(0)).collect::<Vec<_>>());
    let barrier = Arc::new(tokio::sync::Barrier::new(readers + writers));
    let mut tasks = tokio::task::JoinSet::new();
    let start = Instant::now();
    for i in 0..readers + writers {
        let writer = i < writers;
        let ctx = if writer { ctx.clone() } else { peer.clone() };
        let completed = completed.clone();
        let barrier = barrier.clone();
        tasks.spawn(async move {
            let mut times = Vec::new();
            let client = ctx.model();
            barrier.wait().await;
            for j in 0..if writer { 100 } else { 500 } {
                let idx = (i + j) % keys;
                let id = id + idx as i64;
                let completed = &completed[idx];
                let t = Instant::now();
                if writer {
                    client
                        .transaction(|tx| {
                            Box::pin(async move {
                                assert_eq!(
                                    tx.user()
                                        .update_many()
                                        .where_(user::id_eq(id))
                                        .add_score(1)
                                        .await?,
                                    1
                                );
                                Ok(())
                            })
                        })
                        .await?;
                    completed.fetch_add(1, Ordering::SeqCst);
                } else {
                    let floor = completed.load(Ordering::SeqCst);
                    let value = client.user().find_by_id(id).await?.unwrap().score.unwrap();
                    anyhow::ensure!(value >= floor, "stale read {value} below confirmed {floor}");
                }
                times.push(t.elapsed().as_micros());
            }
            Ok::<_, anyhow::Error>((writer, times))
        });
    }
    let (mut reads, mut writes) = (vec![], vec![]);
    while let Some(task) = tasks.join_next().await {
        let (write, times) = task??;
        if write {
            writes.extend(times)
        } else {
            reads.extend(times)
        }
    }
    let elapsed = start.elapsed().as_secs_f64();
    let after = svc::read_counts();
    println!(
        "cluster probes={} loads={}",
        after.0 - before.0,
        after.1 - before.1
    );
    reads.sort_unstable();
    writes.sort_unstable();
    let p95 = |v: &[u128]| v[v.len() * 95 / 100];
    let mut sum = 0;
    for (&id, n) in ids.iter().zip(completed.iter()) {
        let count = n.load(Ordering::SeqCst);
        sum += count;
        assert_eq!(
            peer.model().user().find_by_id(id).await?.unwrap().score,
            Some(count)
        );
        assert_eq!(
            client.user().find_by_id_primary(id).await?.unwrap().score,
            Some(count)
        );
    }
    assert_eq!(sum, total);
    println!("keys={keys}");
    println!(
        "mixed reads={} writes={} ops_s={:.0} read_p95_us={} tx_p95_us={} stale=0",
        reads.len(),
        writes.len(),
        (reads.len() + writes.len()) as f64 / elapsed,
        p95(&reads),
        p95(&writes)
    );
    client.user().delete_many_by_ids(ids).await?;
    peer.cache.as_ref().unwrap().cleanup().await?;
    Ok(())
}
