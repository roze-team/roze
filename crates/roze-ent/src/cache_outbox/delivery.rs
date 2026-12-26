//! Optimistic, expiring delivery leases. SQL locks do not span a Redis delete.
use super::*;
use crate::{QueryResult, Value};
use tokio::task::JoinSet;
pub(super) fn stmt(db: &dyn ConnectionTrait, sql: &str, values: Vec<Value>) -> Statement {
    let backend = db.get_database_backend();
    let mut sql = sql.to_owned();
    if backend == DbBackend::Postgres {
        for n in 1..=values.len() {
            sql = sql.replacen('?', &format!("${n}"), 1);
        }
    }
    Statement::from_sql_and_values(backend, sql, values)
}

const PAGE: usize = 32;
const PARALLEL: usize = 4;
const LEASE_MS: i64 = 30_000;
pub(super) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

impl CacheOutbox {
    /// Upgrade old three-column queues once, outside application transactions.
    pub async fn prepare(&self, db: &DatabaseConnection) -> Result<()> {
        self.pending(db).await?;
        Ok(())
    }
    pub(super) async fn upgrade(&self, db: &DatabaseConnection) -> Result<()> {
        let backend = db.get_database_backend();
        let check = |name: &str| {
            Statement::new(
                backend,
                format!("SELECT {name} FROM roze_cache_outbox LIMIT 0"),
            )
        };
        if db
            .query_all(check("available_at,attempts,lease_token"))
            .await
            .is_ok()
        {
            return Ok(());
        }
        for (name, ty) in [
            ("attempts", "BIGINT NOT NULL DEFAULT 0"),
            ("lease_token", "VARCHAR(36) NOT NULL DEFAULT ''"),
            ("available_at", "BIGINT NOT NULL DEFAULT 0"),
        ] {
            if db.query_all(check(name)).await.is_err() {
                let sql = format!("ALTER TABLE roze_cache_outbox ADD COLUMN {name} {ty}");
                if let Err(err) = db.execute_unprepared(&sql).await {
                    // Another replica may have finished the upgrade first.
                    if db.query_all(check(name)).await.is_err() {
                        return Err(err.into());
                    }
                }
            }
        }
        self.index(db).await
    }
    pub(super) async fn index(&self, db: &DatabaseConnection) -> Result<()> {
        if let Err(err)=db.execute_unprepared("CREATE INDEX roze_cache_due ON roze_cache_outbox(cache_scope,available_at,event_id)").await {
            match &err {
                DbErr::Sql(sqlx::Error::Database(e)) if matches!(e.code().as_deref(),Some("42P07"|"1061")) || e.message().contains("Duplicate key name") || e.message().contains("already exists")=>{},
                _=>return Err(err.into())
            }
        }
        Ok(())
    }

    async fn page(&self, db: &DatabaseConnection, manual: bool) -> Result<Vec<QueryResult>> {
        let due = now_ms();
        let force = if manual { " OR lease_token=''" } else { "" };
        let sql=format!("SELECT event_id,attempts,available_at,lease_token FROM roze_cache_outbox WHERE cache_scope=? AND (available_at<=?{force}) ORDER BY available_at,event_id LIMIT {PAGE}");
        Ok(db
            .query_all(stmt(db, &sql, vec![self.scope.clone().into(), due.into()]))
            .await?)
    }

    async fn invalidate_chunks<F, Fut>(
        &self,
        db: &DatabaseConnection,
        id: &str,
        owner: &str,
        mut renewal: i64,
        mut invalidate: F,
    ) -> Result<()>
    where
        F: FnMut(Vec<String>) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let sql="SELECT payload FROM roze_cache_outbox WHERE cache_scope=? AND event_id=? AND lease_token=?";
        let query = self.query(db, sql, vec![id.to_owned(), owner.to_owned()]);
        let Some(row) = db.query_one(query).await? else {
            return Ok(());
        };
        let keys: Vec<String> = serde_json::from_str(&row.try_get::<String>("payload")?)?;
        for (i, chunk) in keys.chunks(128).enumerate() {
            if i > 0 {
                // Never extend a replacement worker's lease.
                renewal = (now_ms() + LEASE_MS).max(renewal + 1);
                let sql="UPDATE roze_cache_outbox SET available_at=? WHERE cache_scope=? AND event_id=? AND lease_token=?";
                let query = stmt(
                    db,
                    sql,
                    vec![
                        renewal.into(),
                        self.scope.clone().into(),
                        id.into(),
                        owner.into(),
                    ],
                );
                if db.execute(query).await? == 0 {
                    return Ok(());
                }
            }
            tokio::time::timeout(Duration::from_secs(5), invalidate(chunk.to_vec())).await??;
        }
        Ok(())
    }

    async fn deliver<F, Fut>(
        &self,
        db: &DatabaseConnection,
        row: QueryResult,
        invalidate: F,
    ) -> Result<bool>
    where
        F: FnMut(Vec<String>) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let id: String = row.try_get("event_id")?;
        let prior: String = row.try_get("lease_token")?;
        let at: i64 = row.try_get("available_at")?;
        let attempts: i64 = row.try_get("attempts")?;
        let owner = Uuid::now_v7().to_string();
        let until = now_ms() + LEASE_MS;

        let sql="UPDATE roze_cache_outbox SET lease_token=?,available_at=? WHERE cache_scope=? AND event_id=? AND available_at=? AND lease_token=? AND attempts=?";
        if db
            .execute(stmt(
                db,
                sql,
                vec![
                    owner.clone().into(),
                    until.into(),
                    self.scope.clone().into(),
                    id.clone().into(),
                    at.into(),
                    prior.into(),
                    attempts.into(),
                ],
            ))
            .await?
            == 0
        {
            return Ok(false);
        }
        let run = self
            .invalidate_chunks(db, &id, &owner, until, invalidate)
            .await;
        let args = vec![id, owner];
        if let Err(err) = run {
            let backoff = (250i64 << attempts.clamp(0, 8)).min(60_000);
            let retry = now_ms() + backoff;
            let sql="UPDATE roze_cache_outbox SET attempts=attempts+1,available_at=?,lease_token='' WHERE cache_scope=? AND event_id=? AND lease_token=?";
            db.execute(stmt(
                db,
                sql,
                vec![
                    retry.into(),
                    self.scope.clone().into(),
                    args[0].clone().into(),
                    args[1].clone().into(),
                ],
            ))
            .await?;
            return Err(err);
        }
        let sql =
            "DELETE FROM roze_cache_outbox WHERE cache_scope=? AND event_id=? AND lease_token=?";
        Ok(db.execute(self.query(db, sql, args)).await? == 1)
    }

    /// Explicit recovery skips retry delays but never steals a live lease.
    pub async fn replay<F, Fut>(&self, db: &DatabaseConnection, mut invalidate: F) -> Result<usize>
    where
        F: FnMut(Vec<String>) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        self.prepare(db).await?;
        let mut count = 0;
        let mut error = None;
        for row in self.page(db, true).await? {
            match self.deliver(db, row, &mut invalidate).await {
                Ok(done) => count += usize::from(done),
                Err(e) => error = Some(e),
            }
        }
        error.map_or(Ok(count), Err)
    }

    /// Drain one scheduled page, with at most four Redis deliveries in flight.
    pub async fn drain<F, Fut>(&self, db: &DatabaseConnection, invalidate: F) -> Result<usize>
    where
        F: FnMut(Vec<String>) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let rows = self.page(db, false).await?;
        let mut workers = JoinSet::new();
        let mut count = 0;
        let mut failures = 0;
        let mut iter = rows.into_iter();
        loop {
            while workers.len() < PARALLEL {
                let Some(row) = iter.next() else { break };
                let (q, db, op) = (self.clone(), db.clone(), invalidate.clone());
                workers.spawn(async move { q.deliver(&db, row, op).await });
            }
            match workers.join_next().await {
                None => break,
                Some(Ok(Ok(done))) => count += usize::from(done),
                Some(_) => failures += 1,
            }
        }
        if failures > 0 {
            log::warn!("{failures} cache deliveries failed, retained for retry");
        }
        Ok(count)
    }

    /// Hold the returned handle for the lifetime of the service.
    pub async fn start<F, Fut>(
        &self,
        db: DatabaseConnection,
        invalidate: F,
    ) -> Result<CacheRecovery>
    where
        F: FnMut(Vec<String>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.prepare(&db).await?;
        let queue = self.clone();
        // Keep the existing FnMut API. Only construction of each future is serialized.
        let callback = Arc::new(std::sync::Mutex::new(invalidate));
        let invalidate = move |keys| (callback.lock().unwrap_or_else(|e| e.into_inner()))(keys);
        let task = tokio::spawn(async move {
            let mut idle_ms = 250;
            loop {
                let delay = match queue.drain(&db, invalidate.clone()).await {
                    Ok(n) if n > 0 => {
                        idle_ms = 250;
                        tokio::task::yield_now().await;
                        continue;
                    }
                    Ok(_) => {
                        let ms = idle_ms;
                        idle_ms = (idle_ms * 2).min(2000);
                        Duration::from_millis(ms)
                    }
                    Err(_) => {
                        log::warn!("cache outbox query failed");
                        Duration::from_secs(2)
                    }
                };
                tokio::time::sleep(delay).await;
            }
        });
        Ok(CacheRecovery(Arc::new(Worker(task))))
    }
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::*;
    use crate::PoolOptions;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn setup() -> Result<(DatabaseConnection, CacheOutbox)> {
        let db = DatabaseConnection::connect(
            "sqlite::memory:",
            PoolOptions {
                max: 1,
                ..Default::default()
            },
        )
        .await?;
        db.execute_unprepared("CREATE TABLE roze_cache_outbox(cache_scope TEXT NOT NULL,event_id TEXT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(cache_scope,event_id))").await?;
        let q = CacheOutbox::new("test:");
        q.prepare(&db).await?;
        q.prepare(&db).await?;
        Ok((db, q))
    }

    #[tokio::test]
    async fn concurrent_claims_isolate_failures_and_recover_abandoned_work() -> Result<()> {
        let (db, q) = setup().await?;
        let tx = db.begin().await?;
        for k in ["poison", "healthy", "abandoned"] {
            q.enqueue(&tx, [k].into_iter()).await?;
        }
        tx.commit().await?;
        db.execute_unprepared("UPDATE roze_cache_outbox SET lease_token='dead', available_at=9999999999999 WHERE payload LIKE '%abandoned%'").await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let op = {
            let calls = calls.clone();
            move |keys: Vec<String>| {
                calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    anyhow::ensure!(keys[0] == "healthy", "injected delivery error");
                    Ok(())
                }
            }
        };
        let (a, b) = tokio::join!(q.drain(&db, op.clone()), q.drain(&db, op.clone()));
        assert_eq!(a? + b?, 1);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let row = db
            .query_one(Statement::new(
                DbBackend::Sqlite,
                "SELECT attempts,available_at FROM roze_cache_outbox WHERE lease_token=''",
            ))
            .await?
            .unwrap();
        assert_eq!(row.try_get::<i64>("attempts")?, 1);
        assert!(row.try_get::<i64>("available_at")? > 0);
        db.execute_unprepared(
            "UPDATE roze_cache_outbox SET available_at=9999999999999 WHERE attempts=1",
        )
        .await?;
        assert_eq!(q.drain(&db, op).await?, 0);
        assert_eq!(
            q.replay(&db, |keys| async move {
                assert_eq!(keys, ["poison"]);
                Ok(())
            })
            .await?,
            1
        );
        db.execute_unprepared(
            "UPDATE roze_cache_outbox SET available_at=0 WHERE lease_token='dead'",
        )
        .await?;
        assert_eq!(
            q.drain(&db, |keys| async move {
                assert_eq!(keys, ["abandoned"]);
                Ok(())
            })
            .await?,
            1
        );
        assert!(!q.pending(&db).await?);
        Ok(())
    }

    #[tokio::test]
    async fn stale_delivery_cannot_ack_reclaimed_lease() -> Result<()> {
        let (db, q) = setup().await?;
        let tx = db.begin().await?;
        q.enqueue(&tx, ["key"].into_iter()).await?;
        tx.commit().await?;
        let other = db.clone();
        let done = q
            .drain(&db, move |_| {
                let db = other.clone();
                async move {
                    db.execute_unprepared("UPDATE roze_cache_outbox SET lease_token='replacement'")
                        .await?;
                    Ok(())
                }
            })
            .await?;
        assert_eq!(done, 0);
        assert!(q.pending(&db).await?);
        Ok(())
    }
}
