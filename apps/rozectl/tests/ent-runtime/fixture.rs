// Compiled after rozectl generates the model modules in a temporary service.
mod model;
mod resilience;
mod svc;
use model::*;
use roze_ent::{ConnectionTrait, DatabaseConnection, FromRow, PoolOptions, Statement};
use std::sync::atomic::{AtomicUsize, Ordering};

struct CountReads<'a>(&'a DatabaseConnection, AtomicUsize);
#[async_trait::async_trait]
impl ConnectionTrait for CountReads<'_> {
    fn get_database_backend(&self) -> roze_ent::DbBackend {
        self.0.get_database_backend()
    }
    async fn query_all(
        &self,
        s: roze_ent::Statement,
    ) -> Result<Vec<roze_ent::QueryResult>, roze_ent::DbErr> {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.query_all(s).await
    }
    async fn execute(&self, s: roze_ent::Statement) -> Result<u64, roze_ent::DbErr> {
        self.0.execute(s).await
    }
    async fn execute_unprepared(&self, s: &str) -> Result<(), roze_ent::DbErr> {
        self.0.execute_unprepared(s).await
    }
}
struct Hooks(AtomicUsize);
impl UserMutationHooks for Hooks {
    fn after_write(&self, _: &str, n: u64) -> anyhow::Result<()> {
        self.0.fetch_add(n as usize, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url = std::env::var("ENT_TEST_URL").unwrap_or_else(|_| "sqlite::memory:".into());
    if std::env::var_os("ROZECTL_ENT_MIXED_BENCH").is_some() {
        return resilience::mixed(&url).await;
    }
    let db = DatabaseConnection::connect(
        &url,
        PoolOptions {
            max: 1,
            ..Default::default()
        },
    )
    .await?;
    for statement in "
        CREATE TEMPORARY TABLE ent_test_users(id BIGINT PRIMARY KEY,name VARCHAR(100) UNIQUE,score INTEGER);
        CREATE TEMPORARY TABLE ent_test_orders(id BIGINT PRIMARY KEY,user_id BIGINT,deleted BOOLEAN);
        CREATE TEMPORARY TABLE ent_test_groups(id BIGINT PRIMARY KEY);
        CREATE TEMPORARY TABLE ent_test_memberships(user_id BIGINT,group_id BIGINT,PRIMARY KEY(user_id,group_id));
        CREATE TEMPORARY TABLE ent_test_sessions(id BIGINT PRIMARY KEY,member_user BIGINT,member_group BIGINT,owner_id BIGINT);
        INSERT INTO ent_test_orders VALUES (1,1,FALSE),(2,1,TRUE),(3,2,FALSE),(4,NULL,FALSE);
        INSERT INTO ent_test_groups VALUES(5),(6);
        INSERT INTO ent_test_memberships VALUES(1,5),(1,6),(2,6);
        INSERT INTO ent_test_sessions VALUES(11,1,5,1),(12,2,5,2);
    ".split(';').map(str::trim).filter(|s|!s.is_empty()){
        db.execute_unprepared(statement).await?;
    }
    #[derive(FromRow)]
    struct OrderProjection {
        id: i64,
        user_id: Option<i64>,
    }
    let backend = db.get_database_backend();
    let tx = db.begin().await?;
    let order = OrderProjection::query(Statement::new(
        backend,
        "SELECT id, user_id FROM ent_test_orders WHERE id = 4",
    ))
    .one(&tx)
    .await?
    .unwrap();
    assert_eq!((order.id, order.user_id), (4, None));
    tx.rollback().await?;
    let orders = OrderProjection::query(Statement::new(
        backend,
        "SELECT id, user_id FROM ent_test_orders ORDER BY id",
    ))
    .all(&db)
    .await?;
    assert_eq!(orders.len(), 4);
    assert_eq!(orders[0].user_id, Some(1));
    if backend == roze_ent::DbBackend::Postgres {
        let matches = OrderProjection::query(Statement::from_sql_and_values(
            backend,
            "SELECT id, user_id FROM ent_test_orders WHERE id = ANY($1) AND id::text = ANY($2)",
            [vec![1_i64, 2].into(), vec!["2".to_owned()].into()],
        ))
        .all(&db)
        .await?;
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].id, 2);
        let row = db
            .query_one(Statement::new(
                backend,
                "SELECT ARRAY[1,2]::bigint[] AS ids, ARRAY['one','two']::text[] AS names",
            ))
            .await?
            .unwrap();
        assert_eq!(row.try_get::<Vec<i64>>("ids")?, [1, 2]);
        assert_eq!(row.try_get::<Vec<String>>("names")?, ["one", "two"]);
    }
    let ctx = svc::ServiceContext {
        db,
        cache: Some(svc::TestCache::connect().await?),
    };
    if let Ok(mode) = std::env::var("ROZECTL_ENT_FAULT") {
        return resilience::fault(&ctx, &mode).await;
    }
    let cache = ctx.cache.as_ref().unwrap();
    let hooks = Hooks(AtomicUsize::new(0));
    let client = ctx.model().use_user_mutation_hooks(&hooks);
    let users = client.user();
    let queue = roze_ent::CacheOutbox::new(&cache.key(""));
    if let Some(redis) = &cache.live {
        let key = roze_cache::model_cache_key("ent_test_users", "id", 777);
        match std::env::var("ROZECTL_CACHE_CHILD").as_deref() {
            Ok("commit") => {
                ctx.db
                    .execute_unprepared("INSERT INTO ent_test_users VALUES(777,'previous',1)")
                    .await?;
                assert_eq!(users.find_by_id(777).await?.unwrap().score, Some(1));
                client
                    .transaction(|tx| {
                        Box::pin(async move {
                            tx.user()
                                .update_many()
                                .where_(user::id_eq(777))
                                .add_score(1)
                                .await?;
                            Ok(())
                        })
                    })
                    .await?;
                anyhow::bail!("child should exit before Redis invalidation")
            }
            Ok("cutover") => {
                let fresh = roze_cache::model_read_key(&key);
                assert_ne!(fresh, key);
                assert!(redis.get_json::<serde_json::Value>(&key).await?.is_some());
                assert!(users.find_by_id(777).await?.is_none());
                assert_eq!(
                    redis.get_json::<serde_json::Value>(&fresh).await?,
                    Some(serde_json::json!("Missing"))
                );
                client
                    .transaction(|tx| {
                        Box::pin(async move {
                            tx.user()
                                .insert_many(vec![UserModel {
                                    id: 777,
                                    name: "current".into(),
                                    score: Some(3),
                                }])
                                .await?;
                            Ok(())
                        })
                    })
                    .await?;
                for k in [&fresh, &key] {
                    assert!(redis.get_json::<serde_json::Value>(k).await?.is_none());
                }
                return Ok(());
            }
            Ok("mixed") => {
                assert!(roze_cache::mixed_deployment());
                // A legacy writer can refill stale data without checking our reservation.
                assert!(!queue.pending(&ctx.db).await?);
                assert!(redis.get_json::<serde_json::Value>(&key).await?.is_some());
                assert!(users.find_by_id(777).await?.is_none());
                assert!(redis.get_json::<serde_json::Value>(&key).await?.is_some());
                return Ok(());
            }
            _ => {}
        }
        if backend != roze_ent::DbBackend::Sqlite {
            let prefix = cache.key("");
            let child = |phase: &str| {
                std::process::Command::new(std::env::current_exe().unwrap())
                    .env("ROZECTL_CACHE_CHILD", phase)
                    .env(
                        "ROZE_ENT_CACHE_EPOCH",
                        if phase == "cutover" {
                            "post:rollout"
                        } else {
                            ""
                        },
                    )
                    .env("ROZECTL_CHILD_NAMESPACE", prefix.strip_suffix(':').unwrap())
                    .env(
                        "ROZE_ENT_CACHE_MIXED",
                        if phase == "mixed" { "1" } else { "0" },
                    )
                    .status()
                    .unwrap()
                    .code()
            };
            assert_eq!(child("commit"), Some(86));
            assert!(queue.pending(&ctx.db).await?);
            let stale = redis.get_json::<serde_json::Value>(&key).await?.unwrap();
            assert!(users.find_by_id(777).await?.is_none());
            assert!(
                !roze_ent::CacheOutbox::new(&format!("{prefix}other"))
                    .pending(&ctx.db)
                    .await?
            );
            let worker = ModelClient::start_cache_recovery(&ctx.db, redis).await?;
            tokio::time::timeout(std::time::Duration::from_secs(6), async {
                while queue.pending(&ctx.db).await.unwrap() {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await?;
            drop(worker);
            assert!(redis.get_json::<serde_json::Value>(&key).await?.is_none());
            redis.set_json(&key, &stale, None).await?;
            assert_eq!(child("mixed"), Some(0));
            assert_eq!(child("cutover"), Some(0));
            println!("post-commit process exit, restart and mixed deployment passed");
        }
    }
    let orders = client.order();
    let members = client.membership();
    let groups = client.group();
    let sessions = client.session();
    assert!(users.find_by_id(1).await?.is_none());
    users
        .insert_many(vec![
            UserModel {
                id: 1,
                name: "Ada".into(),
                score: Some(4),
            },
            UserModel {
                id: 2,
                name: "Bob".into(),
                score: None,
            },
        ])
        .await?;
    assert_eq!(hooks.0.load(Ordering::SeqCst), 2);
    assert_eq!(users.find_by_id(1).await?.unwrap().name, "Ada");
    assert_eq!(users.find_by_name("Ada".into()).await?.unwrap().id, 1);
    assert!(users.find_by_name("Alice".into()).await?.is_none());
    assert!(users.query().limit(0).first().await?.is_none());
    assert!(!users.query().limit(0).exists().await?);
    assert!(users
        .query()
        .limit(0)
        .first_with_orders_then_user(&orders, &users)
        .await?
        .is_none());
    assert!(users
        .query()
        .limit(0)
        .first_with_orders_and_groups(&orders, &members, &groups)
        .await?
        .is_none());
    assert_eq!(
        users
            .query()
            .order_by_id_asc()
            .offset(1)
            .first()
            .await?
            .unwrap()
            .id,
        2
    );
    if cache.live.is_some() {
        // A standalone permit survives SQL saturation. An expired cluster lease must
        // wait for the authority even when the old primary is reachable.
        cache.revoke_model_cache().await;
        assert!(users.find_by_id(1).await?.is_some());
        if cache.is_cluster() {
            tokio::time::sleep(std::time::Duration::from_millis(135)).await;
            let mut saved = 0;
            let before = svc::read_counts().0;
            for _ in 0..64 {
                let probes = svc::read_counts().0;
                assert!(users.find_by_id(1).await?.is_some());
                if probes == svc::read_counts().0 {
                    saved += 1;
                }
            }
            println!(
                "sequential reads=64 probes={} saved={saved}",
                svc::read_counts().0 - before
            );
            assert!(saved > 0);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let occupied = ctx.db.begin().await?;
        let hits = async {
            assert!(users.find_by_id(1).await?.is_some());
            assert!(users.find_by_name("Alice".into()).await?.is_none());
            Ok::<_, anyhow::Error>(())
        };
        tokio::pin!(hits);
        if cache.is_cluster() {
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(60), &mut hits)
                    .await
                    .is_err()
            );
            occupied.rollback().await?;
            hits.await?;
        } else {
            tokio::time::timeout(std::time::Duration::from_millis(500), hits).await??;
            occupied.rollback().await?;
        }
    }
    let before = cache.snapshot().await?;
    assert_eq!(before.len(), 3);
    assert!(users
        .insert_many(vec![
            UserModel {
                id: 3,
                name: "Clara".into(),
                score: None
            },
            UserModel {
                id: 1,
                name: "Duplicate".into(),
                score: None
            }
        ])
        .await
        .is_err());
    assert_eq!(users.count().await?, 2);
    assert_eq!(hooks.0.load(Ordering::SeqCst), 2);
    assert_eq!(cache.snapshot().await?, before);
    assert!(users
        .update_many()
        .policy(vec![], || anyhow::anyhow!("denied"))
        .set_name("blocked".into())
        .save()
        .await
        .is_err());
    assert_eq!(cache.snapshot().await?, before);
    let rolled_back: anyhow::Result<()> = client
        .transaction(|tx| {
            Box::pin(async move {
                tx.user()
                    .update_many()
                    .where_(user::id_eq(1))
                    .set_name("Alice".into())
                    .save()
                    .await?;
                assert_eq!(tx.user().find_by_id(1).await?.unwrap().name, "Alice");
                anyhow::bail!("rollback")
            })
        })
        .await;
    assert_eq!(rolled_back.unwrap_err().to_string(), "rollback");
    assert_eq!(cache.snapshot().await?, before);
    client
        .transaction(|tx| {
            Box::pin(async move {
                tx.user()
                    .update_many()
                    .where_(user::id_eq(1))
                    .set_name("Alice".into())
                    .save()
                    .await?;
                Ok(())
            })
        })
        .await?;
    assert!(cache.snapshot().await?.is_empty());
    assert_eq!(users.find_by_name("Alice".into()).await?.unwrap().id, 1);
    assert!(users.find_by_name("Ada".into()).await?.is_none());
    assert_eq!(
        users
            .update_many()
            .where_any([user::id_eq(1), user::id_eq(2)])
            .add_score(3)
            .await?,
        2
    );
    assert_eq!(users.find_by_id(1).await?.unwrap().score, Some(7));
    assert_eq!(users.find_by_id(2).await?.unwrap().score, None);
    {
        let db = CountReads(&ctx.db, AtomicUsize::new(0));
        let roots = UserRepository::on(&db);
        let join = MembershipRepository::on(&db);
        let target = GroupRepository::on(&db);
        let loaded = roots.query().all_with_groups(&join, &target).await?;
        assert_eq!(loaded.len(), 2);
        assert_eq!(db.1.swap(0, Ordering::SeqCst), 3);
        SessionRepository::on(&db)
            .query()
            .all_with_membership(&join)
            .await?;
        assert_eq!(db.1.swap(0, Ordering::SeqCst), 2);
        roots
            .query()
            .all_with_orders_then_user(&OrderRepository::on(&db), &roots)
            .await?;
        assert_eq!(db.1.load(Ordering::SeqCst), 3);
    }
    {
        let db = CountReads(&ctx.db, AtomicUsize::new(0));
        let roots = OrderRepository::on(&db);
        let users = UserRepository::on(&db);
        let missing = roots
            .query()
            .where_(order::id_eq(4))
            .all_with_user(&users)
            .await?;
        assert_eq!(missing.len(), 1);
        assert!(missing[0].edge.is_none());
        assert_eq!(
            db.1.load(Ordering::SeqCst),
            1,
            "all-null foreign keys need no target query"
        );
    }
    {
        let tx = ctx.db.begin().await?;
        let roots = UserRepository::on(&tx);
        let join = MembershipRepository::on(&tx);
        let targets = GroupRepository::on(&tx);
        assert!(roots
            .query()
            .all_with_groups(&members, &targets)
            .await
            .is_err());
        assert!(roots.query().has_groups(&groups, &join).await.is_err());
        assert!(roots.query().all_with_orders(&orders).await.is_err());
        let loaded = roots
            .query()
            .primary()
            .all_with_groups(&join, &targets)
            .await?;
        assert_eq!(loaded.len(), 2);
        tx.rollback().await?;
    }
    let page = users
        .query()
        .has_groups(&groups, &members)
        .await?
        .order_by_id_desc()
        .paginate(2, 1)
        .page()
        .await?;
    assert_eq!(page.total, 2);
    assert_eq!(page.items[0].id, 1);
    assert_eq!(
        orders.query().where_(order::not_has_user()).count().await?,
        1
    );
    let pair = users
        .query()
        .order_by_id_asc()
        .all_with_orders_and_groups(&orders, &members, &groups)
        .await?;
    assert_eq!(pair.len(), 2);
    assert_eq!(pair[0].orders.len(), 1);
    assert_eq!(pair[0].groups.len(), 2);
    assert_eq!(pair[1].groups.len(), 1);
    let mixed = sessions
        .query()
        .order_by_id_asc()
        .all_with_membership_and_owner(&members, &users)
        .await?;
    assert_eq!(mixed[0].membership.as_ref().unwrap().group_id, 5);
    assert!(mixed[1].membership.is_none());
    assert_eq!(mixed[1].owner.as_ref().unwrap().id, 2);
    let tree = users
        .query()
        .where_(user::id_eq(1))
        .all_with_groups_nested(&members, &groups, |q| {
            q.all_with_users_then_orders(&members, &users, &orders)
        })
        .await?;
    assert_eq!(tree[0].edge.iter().map(|g| g.edge.len()).sum::<usize>(), 3);
    assert!(tree[0]
        .edge
        .iter()
        .flat_map(|g| &g.edge)
        .all(|u| u.edge.len() == 1));
    assert_eq!(
        orders.query().not_has_user(&users).await?.only().await?.id,
        4
    );
    assert_eq!(
        users
            .query()
            .where_groups_without(&groups, &members, [group::id_eq(5)])
            .await?
            .only()
            .await?
            .id,
        2
    );
    assert_eq!(
        users
            .query()
            .where_groups_with(&groups, &members, [group::id_eq(5)])
            .await?
            .count()
            .await?,
        1
    );
    assert_eq!(
        sessions
            .query()
            .has_membership(&members)
            .await?
            .count()
            .await?,
        1
    );
    assert_eq!(
        orders
            .query()
            .where_user_with(&users, [user::name_icontains("ali")])
            .await?
            .first()
            .await?
            .unwrap()
            .id,
        1
    );
    assert_eq!(
        members
            .delete_many_by_keys(vec![
                MembershipKey {
                    user_id: 1,
                    group_id: 5
                },
                MembershipKey {
                    user_id: 2,
                    group_id: 6
                }
            ])
            .await?,
        2
    );
    assert_eq!(members.count().await?, 1);
    let ada = users.find_by_id(1).await?.unwrap();
    let group = groups.find_by_id(5).await?.unwrap();
    ada.add_groups(&group, &members).await?;
    assert_eq!(ada.query_groups(&members, &groups).await?.len(), 2);
    assert_eq!(ada.remove_groups(&group, &members).await?, 1);
    assert_eq!(ada.clear_groups(&members).await?, 1);
    assert_eq!(
        orders
            .update_many()
            .where_(order::id_eq(4))
            .set_user(&ada)
            .save()
            .await?,
        1
    );
    assert_eq!(orders.query().not_has_user(&users).await?.count().await?, 0);
    assert_eq!(
        orders
            .update_many()
            .where_(order::id_eq(4))
            .clear_user()
            .save()
            .await?,
        1
    );
    assert_eq!(orders.soft_delete_many_by_ids(vec![1, 3]).await?, 2);
    assert_eq!(orders.count().await?, 1);
    // The write is committed exactly once even if the first two DELs fail.
    cache.fail_next(2);
    client
        .transaction(|tx| {
            Box::pin(async move {
                tx.user()
                    .update_many()
                    .where_(user::id_eq(1))
                    .add_score(1)
                    .await?;
                Ok(())
            })
        })
        .await?;
    assert_eq!(users.find_by_id(1).await?.unwrap().score, Some(8));
    cache.fail_next(3);
    let result = client
        .transaction(|tx| {
            Box::pin(async move {
                tx.user()
                    .update_many()
                    .where_(user::id_eq(1))
                    .add_score(1)
                    .await?;
                Ok(())
            })
        })
        .await;
    let committed = result
        .unwrap_err()
        .downcast::<roze_cache::PostCommitInvalidationError>()
        .unwrap();
    assert_eq!(users.find_by_id_primary(1).await?.unwrap().score, Some(9));
    assert!(!committed.plan().is_empty());
    assert!(queue.pending(&ctx.db).await?);
    assert_eq!(users.find_by_id(1).await?.unwrap().score, Some(9));
    cache.fail_next(1);
    assert!(client.recover_cache().await.is_err());
    assert!(queue.pending(&ctx.db).await?);
    assert_eq!(client.recover_cache().await?, 1);
    assert_eq!(client.recover_cache().await?, 0);
    assert!(!queue.pending(&ctx.db).await?);
    assert_eq!(users.find_by_id(1).await?.unwrap().score, Some(9));
    if std::env::var_os("ROZECTL_ENT_BENCH").is_some() {
        benchmark(cache.live.as_ref().expect("benchmark requires Redis"), &url).await?;
    }
    cache.verify_compatibility().await?;
    assert_eq!(users.delete_many_by_ids(vec![]).await?, 0);
    assert_eq!(users.delete_many_by_ids(vec![1, 2]).await?, 2);
    assert!(users.find_by_id(1).await?.is_none());
    cache.verify_inflight_invalidation().await?;
    cache.cleanup().await?;
    println!("SQL backend {:?}", ctx.db.get_database_backend());
    println!("graph, cache, transactions and bulk writes passed");
    Ok(())
}

/// Opt-in A/B comparison using identical Redis payloads and an eight-connection
/// primary pool. Count guard renewals separately from fallbacks under contention.
async fn benchmark(cache: &roze_cache::RedisCache, url: &str) -> anyhow::Result<()> {
    use roze_ent::CacheOutbox;
    use std::{sync::Arc, time::Instant};
    let db = DatabaseConnection::connect(
        url,
        PoolOptions {
            max: 8,
            ..Default::default()
        },
    )
    .await?;
    let queue = CacheOutbox::new(&cache.key(""));
    queue.prepare(&db).await?;
    // A late grant cannot pass an uncommitted writer, even when the
    // transaction has already removed its transient gate row.
    let tx = db.begin().await?;
    queue
        .enqueue_for_commit(&tx, ["bench:gate"].into_iter(), cache.revoke_model_cache())
        .await?;
    let guard = queue.read_guard(&db);
    tokio::pin!(guard);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(60), &mut guard)
            .await
            .is_err()
    );
    tx.rollback().await?;
    drop(guard.await?.unwrap());
    // A writer must in turn wait for any refresh that is about to publish.
    let permit = queue.read_guard(&db).await?.unwrap();
    let tx = db.begin().await?;
    {
        let fence = queue.fence_commit(&tx);
        tokio::pin!(fence);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(60), &mut fence)
                .await
                .is_err()
        );
        drop(permit);
        fence.await?;
    }
    tx.rollback().await?;
    // Exercise competing insert intentions after refresh rollback. InnoDB
    // can deadlock even with an upsert when the key keeps moving.
    let mut contenders = tokio::task::JoinSet::new();
    for i in 0..8 {
        let db = db.clone();
        let queue = queue.clone();
        contenders.spawn(async move {
            for _ in 0..16 {
                if i % 2 == 0 {
                    drop(queue.read_guard(&db).await?);
                } else {
                    let tx = db.begin().await?;
                    let receipt = queue
                        .enqueue_for_commit(&tx, ["bench:gate"].into_iter(), async {})
                        .await?;
                    tx.commit().await?;
                    queue.acknowledge(&db, &receipt).await?;
                }
            }
            Ok::<(), anyhow::Error>(())
        });
    }
    while let Some(result) = contenders.join_next().await {
        result??;
    }
    assert!(!queue.pending(&db).await?);
    println!("SQL permit interlock passed");
    let key = "model:bench:hot";
    for fast in [false, true] {
        let rev = if fast && cache.is_cluster() {
            roze_ent::CacheOutbox::key_revision(&queue.cluster_revision(&db).await?, key)
        } else {
            String::new()
        };
        cache
            .get_or_set_model_option(key, None, None, &rev, || async { Ok(Some(17_i64)) })
            .await?;
        cache.revoke_model_cache().await;
        let checks = Arc::new(AtomicUsize::new(0));
        let fallback = Arc::new(AtomicUsize::new(0));
        let mut tasks = tokio::task::JoinSet::new();
        let start = Instant::now();
        for _ in 0..8 {
            let (db, cache, q, checks, fallback) = (
                db.clone(),
                cache.clone(),
                queue.clone(),
                checks.clone(),
                fallback.clone(),
            );
            tasks.spawn(async move {
                let mut latencies = Vec::with_capacity(500);
                for _ in 0..500 {
                    let t = Instant::now();
                    let read = || async {
                        let mut revision = String::new();
                        let ready = if fast && cache.is_cluster() {
                            revision = cache
                                .leased_model_revision(
                                    || async {
                                        checks.fetch_add(1, Ordering::Relaxed);
                                        q.cluster_revision(&db).await
                                    },
                                    |ver| {
                                        checks.fetch_add(1, Ordering::Relaxed);
                                        let (q, db) = (&q, &db);
                                        async move { q.grant_cluster_revision(db, &ver).await }
                                    },
                                )
                                .await?;
                            revision = roze_ent::CacheOutbox::key_revision(&revision, key);
                            true
                        } else if fast {
                            cache
                                .model_cache_ready(|| async {
                                    checks.fetch_add(1, Ordering::Relaxed);
                                    q.read_guard(&db).await
                                })
                                .await?
                        } else {
                            checks.fetch_add(1, Ordering::Relaxed);
                            !q.pending(&db).await?
                        };
                        if ready {
                            let result = cache
                                .get_or_set_model_option::<i64, _, _>(
                                    key,
                                    None,
                                    None,
                                    &revision,
                                    || async {
                                        fallback.fetch_add(1, Ordering::Relaxed);
                                        db.query_one(Statement::new(
                                            db.get_database_backend(),
                                            "SELECT 17",
                                        ))
                                        .await?;
                                        Ok(Some(17))
                                    },
                                )
                                .await?;
                            return Ok::<_, anyhow::Error>(result);
                        } else {
                            fallback.fetch_add(1, Ordering::Relaxed);
                            db.query_one(Statement::new(db.get_database_backend(), "SELECT 17"))
                                .await?;
                        }
                        Ok(Some(17))
                    };
                    let result = if fast && cache.is_cluster() {
                        cache.cluster_model_read(key, read).await?
                    } else {
                        read().await?
                    };
                    assert_eq!(result, Some(17));
                    latencies.push(t.elapsed().as_micros());
                }
                Ok::<_, anyhow::Error>(latencies)
            });
        }
        let mut latencies = vec![];
        while let Some(task) = tasks.join_next().await {
            latencies.extend(task??)
        }
        let elapsed = start.elapsed().as_secs_f64();
        latencies.sort_unstable();
        println!(
            "bench fast={fast} n={} qps={:.0} p95_us={} checks={} fallback={}",
            latencies.len(),
            latencies.len() as f64 / elapsed,
            latencies[3800],
            checks.load(Ordering::Relaxed),
            fallback.load(Ordering::Relaxed)
        );
        if fast {
            assert!(checks.load(Ordering::Relaxed) < if cache.is_cluster() { 4000 } else { 400 });
        }
    }
    cache.del(key).await?;
    let tx = db.begin().await?;
    for i in 0..256 {
        let key = format!("bench:delete:{i}");
        cache.set_json(&key, &i, None).await?;
        queue.enqueue(&tx, [key.as_str()].into_iter()).await?;
    }
    queue.fence_commit(&tx).await?;
    cache.revoke_model_cache().await;
    tx.commit().await?;
    let delivered = Arc::new(AtomicUsize::new(0));
    let op = {
        let (calls, redis) = (delivered.clone(), cache.clone());
        move |keys: Vec<String>| {
            let (calls, redis) = (calls.clone(), redis.clone());
            async move {
                calls.fetch_add(1, Ordering::Relaxed);
                redis.invalidate(&keys.into_iter().collect()).await?;
                Ok(())
            }
        }
    };
    let t = Instant::now();
    let mut count = 0;
    while queue.pending(&db).await? {
        let (a, b) = tokio::join!(queue.drain(&db, op.clone()), queue.drain(&db, op.clone()));
        count += a? + b?;
        anyhow::ensure!(t.elapsed().as_secs() < 60, "backlog did not drain");
    }
    println!(
        "backlog plans={count} workers=2 calls={} elapsed_ms={}",
        delivered.load(Ordering::Relaxed),
        t.elapsed().as_millis()
    );
    assert_eq!(count, 256);
    assert_eq!(delivered.load(Ordering::Relaxed), 256);
    for i in 0..256 {
        assert!(cache
            .get_json::<i64>(&format!("bench:delete:{i}"))
            .await?
            .is_none());
    }
    Ok(())
}
