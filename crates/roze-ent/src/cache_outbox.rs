//! A transactional log of idempotent cache deletes, scoped by Redis namespace.
//! Delivery leases are persisted without holding SQL locks across Redis deletes.
mod delivery;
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

// Start the reader's clock BEFORE acquiring the marker. Writers start their
// drain AFTER acquiring the same row. Neither host needs the other's clock.
const REVISION_WINDOW: Duration = Duration::from_millis(12);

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
        let args = std::iter::once(self.scope.clone())
            .chain(extra)
            .map(Into::into)
            .collect();
        delivery::stmt(db, sql, args)
    }

    async fn probe(&self, db: &DatabaseConnection) -> Result<bool, DbErr> {
        let stmt = self.query(
            db,
            "SELECT event_id,available_at FROM roze_cache_outbox WHERE cache_scope=? LIMIT 1",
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
            Err(DbErr::Sql(sqlx::Error::Database(e)))
                if matches!(e.code().as_deref(), Some("42703" | "42S22" | "1054"))
                    || e.message().contains("no such column: available_at") =>
            {
                self.upgrade(db).await?;
                return Ok(self.probe(db).await?);
            }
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
        self.index(db).await?;
        Ok(self.probe(db).await?)
    }

    // InnoDB waiters can deadlock on insert intentions when a transient
    // gate is rolled back or its primary key changes. Keep one stable row.
    // Real scopes are hex. Put the overflow nibble in event_id so even a
    // 256-byte namespace has a unique lock outside every delivery queue.
    fn mysql_lock_key(&self) -> (String, String) {
        let (scope, tail) = self.scope.split_at(self.scope.len().min(511));
        (format!("!{scope}"), format!("gate{tail}"))
    }

    // A SQL generation is independent of Redis topology. Cluster readers
    // verify it even if a partition still serves the old primary's data.
    fn revision_key(&self) -> (String, String) {
        let (scope, tail) = self.scope.split_at(self.scope.len().min(511));
        (format!("!{scope}"), format!("revision{tail}"))
    }

    pub async fn cluster_revision(&self, db: &DatabaseConnection) -> Result<String> {
        let (scope, key) = self.revision_key();
        let read = || {
            db.query_one(delivery::stmt(
                db,
                "SELECT payload FROM roze_cache_outbox WHERE cache_scope=? AND event_id=?",
                vec![scope.clone().into(), key.clone().into()],
            ))
        };
        match read().await {
            Ok(Some(row)) => return Ok(row.try_get("payload")?),
            Ok(None) => {}
            Err(_) => self.prepare(db).await?,
        }
        let sql=match db.get_database_backend(){
            DbBackend::MySql=>"INSERT INTO roze_cache_outbox(cache_scope,event_id,payload) VALUES (?,?,?) ON DUPLICATE KEY UPDATE payload=payload",
            _=>"INSERT INTO roze_cache_outbox(cache_scope,event_id,payload) VALUES (?,?,?) ON CONFLICT(cache_scope,event_id) DO NOTHING",
        };
        db.execute(delivery::stmt(
            db,
            sql,
            vec![
                scope.clone().into(),
                key.clone().into(),
                Uuid::now_v7().to_string().into(),
            ],
        ))
        .await?;
        Ok(read()
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing cache revision"))?
            .try_get("payload")?)
    }

    /// The reserved revision row is never a delivery candidate. A fresh nonce
    /// makes a successful grant observable even with MySQL changed-row counts.
    pub async fn grant_cluster_revision(
        &self,
        db: &DatabaseConnection,
        version: &str,
    ) -> Result<Option<std::time::Instant>> {
        let (scope, key) = self.revision_key();
        let sql="UPDATE roze_cache_outbox SET lease_token=? WHERE cache_scope=? AND event_id=? AND payload=?";
        let until = std::time::Instant::now() + REVISION_WINDOW;
        let changed = db
            .execute(delivery::stmt(
                db,
                sql,
                vec![
                    Uuid::now_v7().to_string().into(),
                    scope.into(),
                    key.into(),
                    version.to_owned().into(),
                ],
            ))
            .await?;
        Ok((changed == 1 && std::time::Instant::now() < until).then_some(until))
    }

    // Called only with the revision upsert's exclusive lock held. Clearing
    // rolls back with the mutation, including on cancellation or process exit.
    async fn drain_readers(&self, tx: &DatabaseTransaction) -> Result<()> {
        let until = std::time::Instant::now() + REVISION_WINDOW;
        let (scope, key) = self.revision_key();
        let sql="UPDATE roze_cache_outbox SET lease_token='' WHERE cache_scope=? AND event_id=? AND lease_token<>''";
        if tx
            .execute(delivery::stmt(tx, sql, vec![scope.into(), key.into()]))
            .await?
            != 0
        {
            while let Some(left) = until.checked_duration_since(std::time::Instant::now()) {
                tokio::time::sleep(left).await;
            }
        }
        Ok(())
    }

    /// Autocommit repositories have already written SQL. Rotate before
    /// acknowledging the call. Use ModelClient transactions for crash safety.
    pub async fn advance_cluster_revision(&self, db: &DatabaseConnection) -> Result<()> {
        let (scope, key) = self.revision_key();
        let id = Uuid::now_v7().to_string();
        let mut params = vec![scope.into(), key.into(), id.clone().into()];
        let sql=match db.get_database_backend(){
            DbBackend::MySql=>{ params.push(id.into()); "INSERT INTO roze_cache_outbox(cache_scope,event_id,payload) VALUES (?,?,?) ON DUPLICATE KEY UPDATE payload=?" },
            _=>"INSERT INTO roze_cache_outbox(cache_scope,event_id,payload) VALUES (?,?,?) ON CONFLICT(cache_scope,event_id) DO UPDATE SET payload=excluded.payload"
        };
        let tx = db.begin().await?;
        tx.execute(delivery::stmt(&tx, sql, params)).await?;
        self.drain_readers(&tx).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Rotate the fence and persist the deletion plan in one statement.
    /// The revision row serializes even transactions touching disjoint rows.
    pub async fn enqueue_cluster<'a>(
        &self,
        tx: &DatabaseTransaction,
        keys: impl Iterator<Item = &'a str> + Send,
    ) -> Result<CacheReceipt> {
        let (scope, key) = self.revision_key();
        let id = Uuid::now_v7().to_string();
        let payload = serde_json::to_string(&keys.collect::<Vec<_>>())?;
        let suffix = match tx.get_database_backend() {
            DbBackend::MySql => "ON DUPLICATE KEY UPDATE payload=?",
            _ => "ON CONFLICT(cache_scope,event_id) DO UPDATE SET payload=excluded.payload",
        };
        let sql=format!("INSERT INTO roze_cache_outbox(cache_scope,event_id,payload,available_at) VALUES (?,?,?,0),(?,?,?,?) {suffix}");
        let mut params = vec![
            scope.into(),
            key.into(),
            id.clone().into(),
            self.scope.clone().into(),
            id.clone().into(),
            payload.into(),
            delivery::now_ms().into(),
        ];
        if tx.get_database_backend() == DbBackend::MySql {
            params.push(id.clone().into());
        }
        tx.execute(delivery::stmt(tx, &sql, params)).await?;
        self.drain_readers(tx).await?;
        Ok(CacheReceipt(id))
    }

    async fn mysql_gate(&self, db: &dyn ConnectionTrait) -> Result<()> {
        let (scope, key) = self.mysql_lock_key();
        let sql = "INSERT INTO roze_cache_outbox(cache_scope,event_id,payload) VALUES (?,?,'[]') ON DUPLICATE KEY UPDATE payload='[]'";
        db.execute(delivery::stmt(db, sql, vec![scope.into(), key.into()]))
            .await?;
        Ok(())
    }

    async fn gate(&self, tx: &DatabaseTransaction) -> Result<()> {
        if tx.get_database_backend() == DbBackend::MySql {
            return self.mysql_gate(tx).await;
        }
        let sql =
            "INSERT INTO roze_cache_outbox(cache_scope,event_id,payload) VALUES (?,'gate','[]')";
        tx.execute(self.query(tx, sql, vec![])).await?;
        Ok(())
    }

    /// The caller must retain the returned transaction until publication.
    pub async fn read_guard(&self, db: &DatabaseConnection) -> Result<Option<DatabaseTransaction>> {
        if self.pending(db).await? {
            return Ok(None);
        }
        // Refresh guards are rolled back on drop. Seed before taking the
        // transactional lock so even the first refresh leaves a stable row.
        if db.get_database_backend() == DbBackend::MySql {
            self.mysql_gate(db).await?;
        }
        let tx = db.begin().await?;
        self.gate(&tx).await?;
        let query=self.query(&tx,"SELECT event_id FROM roze_cache_outbox WHERE cache_scope=? AND event_id<>'gate' LIMIT 1",vec![]);
        let pending = tx.query_one(query).await?.is_some();
        if pending {
            tx.rollback().await?;
            Ok(None)
        } else {
            Ok(Some(tx))
        }
    }

    /// Acquire before revoking Redis. Transient gates are deleted so
    /// competing inserts wait for commit or rollback on all three backends.
    pub async fn fence_commit(&self, tx: &DatabaseTransaction) -> Result<()> {
        self.gate(tx).await?;
        if tx.get_database_backend() == DbBackend::MySql {
            return Ok(());
        }
        tx.execute(self.query(
            tx,
            "DELETE FROM roze_cache_outbox WHERE cache_scope=? AND event_id='gate'",
            vec![],
        ))
        .await?;
        Ok(())
    }

    /// Keep the gate locked until commit, including during revocation.
    pub async fn enqueue_for_commit<'a>(
        &self,
        tx: &DatabaseTransaction,
        keys: impl Iterator<Item = &'a str> + Send,
        revoke: impl Future<Output = ()> + Send,
    ) -> Result<CacheReceipt> {
        if tx.get_database_backend() == DbBackend::MySql {
            self.mysql_gate(tx).await?;
            let (receipt, ()) = tokio::join!(self.enqueue(tx, keys), revoke);
            return receipt;
        }
        let id = Uuid::now_v7().to_string();
        let payload = serde_json::to_string(&keys.collect::<Vec<_>>())?;
        self.gate(tx).await?;
        let sql = "UPDATE roze_cache_outbox SET event_id=?,payload=?,available_at=? WHERE cache_scope=? AND event_id='gate'";
        let args = vec![
            id.clone().into(),
            payload.into(),
            delivery::now_ms().into(),
            self.scope.clone().into(),
        ];
        let stmt = delivery::stmt(tx, sql, args);
        let (changed, ()) = tokio::join!(tx.execute(stmt), revoke);
        anyhow::ensure!(changed? == 1, "missing cache commit gate");
        Ok(CacheReceipt(id))
    }

    pub async fn enqueue<'a>(
        &self,
        tx: &DatabaseTransaction,
        keys: impl Iterator<Item = &'a str> + Send,
    ) -> Result<CacheReceipt> {
        let id = Uuid::now_v7().to_string();
        let payload = serde_json::to_string(&keys.collect::<Vec<_>>())?;
        let stmt = delivery::stmt(
            tx,
            "INSERT INTO roze_cache_outbox (cache_scope,event_id,payload,available_at) VALUES (?,?,?,?)",
            vec![self.scope.clone().into(),id.clone().into(),payload.into(),delivery::now_ms().into()],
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
    async fn cluster_fence_survives_ack_and_rolls_back_with_mutation() -> Result<()> {
        let db = DatabaseConnection::connect(
            "sqlite::memory:",
            PoolOptions {
                max: 1,
                ..Default::default()
            },
        )
        .await?;
        let q = CacheOutbox::new("cluster:");
        let initial = q.cluster_revision(&db).await?;
        assert!(q.grant_cluster_revision(&db, "wrong").await?.is_none());
        let deadline = q.grant_cluster_revision(&db, &initial).await?.unwrap();
        let tx = db.begin().await?;
        q.enqueue_cluster(&tx, ["a"].into_iter()).await?;
        assert!(std::time::Instant::now() >= deadline);
        tx.rollback().await?;
        assert_eq!(initial, q.cluster_revision(&db).await?);
        for _ in 0..2 {
            let before = q.cluster_revision(&db).await?;
            let tx = db.begin().await?;
            let receipt = q.enqueue_cluster(&tx, ["a"].into_iter()).await?;
            tx.commit().await?;
            let after = q.cluster_revision(&db).await?;
            assert_ne!(before, after);
            q.acknowledge(&db, &receipt).await?;
            assert_eq!(after, q.cluster_revision(&db).await?);
            assert!(!q.pending(&db).await?);
        }
        Ok(())
    }

    #[test]
    fn mysql_lock_key_is_disjoint_and_preserves_full_length_scopes() {
        let a = CacheOutbox::new(&"a".repeat(256)).mysql_lock_key();
        let b = CacheOutbox::new(&format!("{}b", "a".repeat(255))).mysql_lock_key();
        assert_eq!(a.0.len(), 512);
        assert!(a.0.starts_with('!'));
        assert_eq!(a.0, b.0);
        assert_ne!(a.1, b.1);
        assert_ne!(a, CacheOutbox::new(&"a".repeat(255)).mysql_lock_key());
    }

    #[tokio::test]
    async fn commit_gate_becomes_exactly_one_recoverable_event() -> Result<()> {
        let db = DatabaseConnection::connect(
            "sqlite::memory:",
            PoolOptions {
                max: 1,
                ..Default::default()
            },
        )
        .await?;
        let q = CacheOutbox::new("test:");
        q.prepare(&db).await?;
        for commit in [false, true] {
            let tx = db.begin().await?;
            let mut revoked = false;
            q.enqueue_for_commit(&tx, ["one", "two"].into_iter(), async { revoked = true })
                .await?;
            assert!(revoked);
            if commit {
                tx.commit().await?
            } else {
                tx.rollback().await?
            }
            assert_eq!(q.pending(&db).await?, commit);
        }
        assert_eq!(
            q.replay(&db, |keys| async move {
                assert_eq!(keys, ["one", "two"]);
                Ok(())
            })
            .await?,
            1
        );
        assert!(!q.pending(&db).await?);
        Ok(())
    }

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
