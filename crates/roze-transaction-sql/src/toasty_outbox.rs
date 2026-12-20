use super::*;

impl SqlOutboxStore {
    /// Enqueues messages through a Toasty executor. Passing a
    /// [`toasty::Transaction`] keeps the business mutation and outbox insert
    /// on the same database transaction.
    pub async fn enqueue_with_toasty(
        &self,
        executor: &mut dyn toasty::Executor,
        messages: &[OutboxMessage],
    ) -> Result<()> {
        let placeholder = executor
            .capability()
            .sql_placeholder
            .context("Toasty outbox requires a SQL driver")?;
        ensure_toasty_backend(self.backend, placeholder)?;

        for message in messages {
            let sql = insert_sql(&self.config.table, self.backend);
            let attempts = sql_attempts(message.attempts)?;
            let next_attempt = message.next_attempt_millis.map(millis_to_i64).transpose()?;
            let lease_until = message.lease_until_millis.map(millis_to_i64).transpose()?;
            let result = toasty::sql::statement(sql)
                .bind_typed(message.id.clone(), toasty::schema::db::Type::Text)
                .bind_typed(message.topic.clone(), toasty::schema::db::Type::Text)
                .bind_typed(message.key.clone(), toasty::schema::db::Type::Text)
                .bind_typed(
                    serde_json::to_string(&message.headers)?,
                    toasty::schema::db::Type::Text,
                )
                .bind_typed(
                    message.idempotency_key.clone(),
                    toasty::schema::db::Type::Text,
                )
                .bind_typed(
                    serde_json::to_string(&message.payload)?,
                    toasty::schema::db::Type::Text,
                )
                .bind_typed(
                    status_name(message.status).to_string(),
                    toasty::schema::db::Type::Text,
                )
                .bind_typed(attempts, toasty::schema::db::Type::Integer(4))
                .bind_typed(next_attempt, toasty::schema::db::Type::Integer(8))
                .bind_typed(lease_until, toasty::schema::db::Type::Integer(8))
                .bind_typed(message.last_error.clone(), toasty::schema::db::Type::Text)
                .exec(executor)
                .await;
            let inserted = match result.context("failed to enqueue Toasty SQL outbox message") {
                Ok(affected) => affected == 1,
                Err(error) if self.backend == DbBackend::MySql && is_mysql_duplicate(&error) => {
                    false
                }
                Err(error) => return Err(error),
            };
            self.record_enqueue(inserted);
        }
        Ok(())
    }
}

#[async_trait]
impl<'tx> TransactionalOutbox<toasty::Transaction<'tx>> for SqlOutboxStore {
    async fn enqueue_in_transaction(
        &self,
        transaction: &mut toasty::Transaction<'tx>,
        messages: &[OutboxMessage],
    ) -> Result<()> {
        self.enqueue_with_toasty(transaction, messages).await
    }
}

fn ensure_toasty_backend(backend: DbBackend, placeholder: toasty::SqlPlaceholder) -> Result<()> {
    let matches = matches!(
        (backend, placeholder),
        (DbBackend::Postgres, toasty::SqlPlaceholder::DollarNumber)
            | (DbBackend::MySql, toasty::SqlPlaceholder::QuestionMark)
    );
    anyhow::ensure!(
        matches,
        "Toasty SQL driver does not match the SQL outbox backend"
    );
    Ok(())
}

fn is_mysql_duplicate(error: &anyhow::Error) -> bool {
    error.chain().any(|source| {
        matches!(
            source.downcast_ref::<mysql_async::Error>(),
            Some(mysql_async::Error::Server(error)) if error.code == 1062
        )
    })
}

#[test]
fn rejects_mismatched_toasty_backends() {
    assert!(
        ensure_toasty_backend(DbBackend::Postgres, toasty::SqlPlaceholder::DollarNumber).is_ok()
    );
    assert!(ensure_toasty_backend(DbBackend::MySql, toasty::SqlPlaceholder::QuestionMark).is_ok());
    assert!(
        ensure_toasty_backend(DbBackend::Postgres, toasty::SqlPlaceholder::QuestionMark).is_err()
    );
    assert!(ensure_toasty_backend(
        DbBackend::MySql,
        toasty::SqlPlaceholder::NumberedQuestionMark,
    )
    .is_err());
}

#[cfg(test)]
pub(super) async fn verify_transactions(
    url: &str,
    table: &str,
    store: &SqlOutboxStore,
    peer: &SqlOutboxStore,
) {
    let mut toasty = toasty::Db::builder()
        .models(toasty::models!())
        .connect(url)
        .await
        .expect("connect Toasty database");
    let toasty_committed = OutboxMessage::new(
        format!("{table}-toasty-committed"),
        "captcha.stats",
        format!("{table}-toasty-commit-key"),
        serde_json::json!({"orm": "toasty", "outcome": "committed"}),
    );
    let mut transaction = toasty
        .transaction()
        .await
        .expect("begin Toasty transaction");
    store
        .enqueue_in_transaction(&mut transaction, std::slice::from_ref(&toasty_committed))
        .await
        .expect("enqueue in Toasty transaction");
    tokio::time::timeout(std::time::Duration::from_secs(1), store.notifier.notified())
        .await
        .expect("initial Toasty enqueue notifies the relay");
    store
        .enqueue_in_transaction(&mut transaction, std::slice::from_ref(&toasty_committed))
        .await
        .expect("duplicate enqueue in the same Toasty transaction");
    assert!(tokio::time::timeout(
        std::time::Duration::from_millis(20),
        store.notifier.notified()
    )
    .await
    .is_err());
    transaction
        .commit()
        .await
        .expect("commit Toasty transaction");
    assert!(peer
        .get(&toasty_committed.id)
        .await
        .expect("get Toasty committed message")
        .is_some());

    let toasty_rolled_back = OutboxMessage::new(
        format!("{table}-toasty-rolled-back"),
        "captcha.stats",
        format!("{table}-toasty-rollback-key"),
        serde_json::json!({"orm": "toasty", "outcome": "rolled-back"}),
    );
    let mut transaction = toasty.transaction().await.expect("begin Toasty rollback");
    store
        .enqueue_in_transaction(&mut transaction, std::slice::from_ref(&toasty_rolled_back))
        .await
        .expect("enqueue before Toasty rollback");
    transaction
        .rollback()
        .await
        .expect("rollback Toasty transaction");
    assert!(peer
        .get(&toasty_rolled_back.id)
        .await
        .expect("get Toasty rolled-back message")
        .is_none());
}
