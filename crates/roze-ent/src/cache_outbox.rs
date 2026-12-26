//! A transactional log of idempotent cache deletes, scoped by Redis namespace.
//! No DB lock is held during Redis I/O. Concurrent drains may repeat a delete.
use crate::{
    ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend, DbErr, Statement,
};
use anyhow::Result;
use std::{future::Future, sync::Arc, time::Duration};
use uuid::Uuid;

#[derive(Clone)]
pub struct CacheOutbox {
    scope: String,
}

pub struct CacheReceipt(String);

impl CacheOutbox {
    /// Pass the physical namespace prefix (including its separator).
    pub fn new(prefix: &str) -> Self {
        // Hex avoids case folding and trailing-space equality on MySQL.
        Self {
            scope: prefix
                .as_bytes()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect(),
        }
    }

    fn query(&self, db: &dyn ConnectionTrait, sql: &str, extra: Vec<String>) -> Statement {
        let backend = db.get_database_backend();
        let mut sql = sql.to_owned();
        if backend == DbBackend::Postgres {
            for n in 1..=1 + extra.len() {
                sql = sql.replacen('?', &format!("${n}"), 1);
            }
        }
        Statement::from_sql_and_values(
            backend,
            sql,
            std::iter::once(self.scope.clone())
                .chain(extra)
                .map(Into::into),
        )
    }

    async fn probe(&self, db: &DatabaseConnection) -> Result<bool, DbErr> {
        let stmt = self.query(
            db,
            "SELECT event_id FROM roze_cache_outbox WHERE cache_scope=? LIMIT 1",
            vec![],
        );
        Ok(db.query_one(stmt).await?.is_some())
    }

    /// Bootstrap outside the business transaction (MySQL DDL implicitly commits).
    /// With a pre-provisioned table no DDL permissions are needed.
    pub async fn pending(&self, db: &DatabaseConnection) -> Result<bool> {
        anyhow::ensure!(self.scope.len() <= 512, "cache namespace exceeds 256 bytes");
        match self.probe(db).await {
            Ok(found) => return Ok(found),
            Err(DbErr::Sql(sqlx::Error::Database(e)))
                if matches!(e.code().as_deref(), Some("42P01" | "1146" | "42S02"))
                    || (db.get_database_backend() == DbBackend::Sqlite
                        && e.message().contains("no such table: roze_cache_outbox")) => {}
            Err(e) => return Err(e.into()),
        }
        let ddl = match db.get_database_backend() {
            DbBackend::MySql => include_str!("../migrations/cache_outbox.mysql.sql"),
            _ => include_str!("../migrations/cache_outbox.sql"),
        };
        // Concurrent PostgreSQL CREATE IF NOT EXISTS can race in pg_type.
        if let Err(e) = db.execute_unprepared(ddl).await {
            if !e.is_unique_violation() {
                return Err(e.into());
            }
        }
        Ok(self.probe(db).await?)
    }

    pub async fn enqueue<'a>(
        &self,
        tx: &DatabaseTransaction,
        keys: impl Iterator<Item = &'a str> + Send,
    ) -> Result<CacheReceipt> {
        let id = Uuid::now_v7().to_string();
        let payload = serde_json::to_string(&keys.collect::<Vec<_>>())?;
        let stmt = self.query(
            tx,
            "INSERT INTO roze_cache_outbox (cache_scope,event_id,payload) VALUES (?,?,?)",
            vec![id.clone(), payload],
        );
        tx.execute(stmt).await?;
        Ok(CacheReceipt(id))
    }

    pub async fn acknowledge(&self, db: &DatabaseConnection, receipt: &CacheReceipt) -> Result<()> {
        let stmt = self.query(
            db,
            "DELETE FROM roze_cache_outbox WHERE cache_scope=? AND event_id=?",
            vec![receipt.0.clone()],
        );
        db.execute(stmt).await?;
        Ok(())
    }

    /// Replay a bounded page. A crash after DEL but before acknowledgement is safe.
    pub async fn replay<F, Fut>(&self, db: &DatabaseConnection, mut invalidate: F) -> Result<usize>
    where
        F: FnMut(Vec<String>) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let stmt = self.query(
            db,
            "SELECT event_id,payload FROM roze_cache_outbox WHERE cache_scope=? ORDER BY event_id LIMIT 32",
            vec![],
        );
        let mut count = 0;
        for row in db.query_all(stmt).await? {
            let receipt = CacheReceipt(row.try_get("event_id")?);
            let keys: Vec<String> = serde_json::from_str(&row.try_get::<String>("payload")?)?;
            for chunk in keys.chunks(128) {
                tokio::time::timeout(Duration::from_secs(5), invalidate(chunk.to_vec())).await??;
            }
            self.acknowledge(db, &receipt).await?;
            count += 1;
        }
        Ok(count)
    }

    /// Hold the returned handle for the lifetime of the service.
    pub async fn start<F, Fut>(
        &self,
        db: DatabaseConnection,
        mut invalidate: F,
    ) -> Result<CacheRecovery>
    where
        F: FnMut(Vec<String>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.pending(&db).await?;
        let queue = self.clone();
        let task = tokio::spawn(async move {
            loop {
                match queue.replay(&db, &mut invalidate).await {
                    Ok(32) => continue,
                    Ok(_) => {}
                    Err(_) => {
                        log::warn!("cache outbox replay failed, retaining pending invalidations")
                    }
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });
        Ok(CacheRecovery(Arc::new(Worker(task))))
    }
}

#[derive(Clone, Debug)]
pub struct CacheRecovery(#[allow(dead_code)] Arc<Worker>);
#[derive(Debug)]
struct Worker(tokio::task::JoinHandle<()>);
impl Drop for Worker {
    fn drop(&mut self) {
        self.0.abort()
    }
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::*;
    use crate::PoolOptions;

    #[tokio::test]
    async fn rollback_replay_and_late_acknowledgement() -> Result<()> {
        let db = DatabaseConnection::connect(
            "sqlite::memory:",
            PoolOptions {
                max: 1,
                ..Default::default()
            },
        )
        .await?;
        let q = CacheOutbox::new("Shop:");
        assert!(!q.pending(&db).await?);
        let tx = db.begin().await?;
        q.enqueue(&tx, ["rolled back"].into_iter()).await?;
        tx.rollback().await?;
        assert!(!q.pending(&db).await?);
        let tx = db.begin().await?;
        let old = q.enqueue(&tx, ["key' ? $1"].into_iter()).await?;
        tx.commit().await?;
        assert!(!CacheOutbox::new("shop:").pending(&db).await?);
        let mut deliveries = 0;
        let failed = q
            .replay(&db, |keys| {
                assert_eq!(keys, ["key' ? $1"]);
                deliveries += 1;
                async { anyhow::bail!("lost delete response") }
            })
            .await;
        assert!(failed.is_err());
        assert!(q.pending(&db).await?);
        assert_eq!(
            q.replay(&db, |_| {
                deliveries += 1;
                async { Ok(()) }
            })
            .await?,
            1
        );
        assert_eq!(deliveries, 2);
        let tx = db.begin().await?;
        q.enqueue(&tx, ["new"].into_iter()).await?;
        tx.commit().await?;
        q.acknowledge(&db, &old).await?;
        assert!(q.pending(&db).await?);
        assert_eq!(
            q.replay(&db, |keys| async move {
                assert_eq!(keys, ["new"]);
                Ok(())
            })
            .await?,
            1
        );
        assert!(!q.pending(&db).await?);
        Ok(())
    }
}
