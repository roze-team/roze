#![cfg(feature = "sqlite")]
use roze_ent::*;

#[derive(Debug, PartialEq)]
struct Account {
    id: u64,
    tenant: i64,
    name: String,
    deleted: bool,
}

impl Entity for Account {
    const TABLE: &'static str = "order";
    const COLUMNS: &'static [&'static str] = &["id", "tenant", "name", "deleted"];
    const PRIMARY: &'static [&'static str] = &["id"];
    const TENANT: Option<&'static str> = Some("tenant");
    fn values(&self) -> Vec<Value> {
        vec![
            self.id.into(),
            self.tenant.into(),
            self.name.clone().into(),
            self.deleted.into(),
        ]
    }
    fn decode(row: &QueryResult) -> Result<Self, DbErr> {
        Ok(Self {
            id: row.try_get("id")?,
            tenant: row.try_get("tenant")?,
            name: row.try_get("name")?,
            deleted: row.try_get("deleted")?,
        })
    }
    fn soft_delete() -> Option<(&'static str, Value, Value)> {
        Some(("deleted", false.into(), true.into()))
    }
}

#[tokio::test]
async fn scoped_crud_and_transaction_rollback() -> Result<(), DbErr> {
    let db = DatabaseConnection::connect(
        "sqlite::memory:",
        PoolOptions {
            max: 1,
            ..Default::default()
        },
    )
    .await?;
    db.execute_unprepared(r#"CREATE TABLE "order" (id INTEGER PRIMARY KEY, tenant INTEGER, name TEXT, deleted BOOLEAN)"#).await?;
    let mut account = Account {
        id: 1,
        tenant: 42,
        name: "O'Brien".into(),
        deleted: false,
    };
    insert(&db, &account).await?;
    assert!(Account::select().all(&db).await.is_err());
    let scoped = || Account::select().eq("tenant", 42i64);
    assert_eq!(
        scoped().eq("name", "O'Brien".to_owned()).count(&db).await?,
        1
    );
    assert_eq!(Account::select().eq("tenant", 43i64).count(&db).await?, 0);
    assert!(scoped().delete(&db).await.is_err());
    let tx = db.begin().await?;
    account.name = "temporary".into();
    assert_eq!(update(&tx, &account).await?, 1);
    assert_eq!(scoped().one(&tx).await?.unwrap(), account);
    tx.rollback().await?;
    assert_eq!(scoped().one(&db).await?.unwrap().name, "O'Brien");
    let tx = db.begin().await?;
    assert_eq!(scoped().eq("id", 1u64).delete(&tx).await?, 1);
    tx.commit().await?;
    assert_eq!(scoped().count(&db).await?, 0);
    let row = db
        .query_one(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            r#"SELECT deleted FROM "order""#,
            [],
        ))
        .await?
        .unwrap();
    assert!(row.try_get::<bool>("deleted")?);
    Ok(())
}

#[tokio::test]
async fn batches_are_atomic_and_respect_visibility() -> Result<(), DbErr> {
    let db = DatabaseConnection::connect(
        "sqlite::memory:",
        PoolOptions {
            max: 1,
            ..Default::default()
        },
    )
    .await?;
    db.execute_unprepared(r#"CREATE TABLE "order" (id INTEGER PRIMARY KEY, tenant INTEGER, name TEXT, deleted BOOLEAN)"#).await?;
    let row = |id, tenant, name: &str| Account {
        id,
        tenant,
        name: name.into(),
        deleted: false,
    };
    let scoped = || Account::select().eq("tenant", 42i64);
    assert!(insert_many(&db, &[row(1, 42, "a"), row(1, 42, "b")])
        .await
        .is_err());
    assert_eq!(scoped().count(&db).await?, 0);
    assert_eq!(
        insert_many(&db, &[row(1, 42, "a_b"), row(2, 42, "axb"), row(3, 7, "c")]).await?,
        3
    );
    assert_eq!(
        scoped()
            .where_(Predicate::Compare(
                "name",
                Comparison::Contains,
                "_".to_owned().into()
            ))
            .count(&db)
            .await?,
        1
    );
    assert_eq!(
        scoped()
            .where_(Predicate::Keys(&["id"], vec![]))
            .delete_many(&db)
            .await?,
        0
    );
    assert!(scoped()
        .update_many(&db, &[Change::Set("tenant", 7i64.into())])
        .await
        .is_err());
    assert!(scoped().limit(1).delete_many(&db).await.is_err());
    assert_eq!(scoped().eq("id", 1u64).delete_many(&db).await?, 1);
    assert_eq!(
        upsert_many(
            &db,
            &[
                row(1, 42, "hidden"),
                row(2, 42, "updated"),
                row(3, 42, "wrong"),
                row(4, 42, "new")
            ]
        )
        .await?,
        2
    );
    assert_eq!(
        scoped().order_by("id", true).all(&db).await?,
        vec![row(4, 42, "new"), row(2, 42, "updated")]
    );
    assert_eq!(
        Account::select().eq("tenant", 7i64).one(&db).await?,
        Some(row(3, 7, "c"))
    );
    Ok(())
}

#[tokio::test]
async fn single_row_reads_stop_at_first_result_and_release_connection() -> Result<(), DbErr> {
    let db = DatabaseConnection::connect(
        "sqlite::memory:",
        PoolOptions {
            max: 1,
            ..Default::default()
        },
    )
    .await?;
    let tx = db.begin().await?;
    {
        let conn = &tx;
        // Evaluating the second row would cause SQLite integer overflow.
        let row = conn
            .query_one(Statement::from_sql_and_values(
                DbBackend::Sqlite,
                "SELECT ? AS id UNION ALL SELECT abs(-9223372036854775808)",
                [7_i64.into()],
            ))
            .await?
            .unwrap();
        assert_eq!(row.try_get::<i64>("id")?, 7);
        assert!(conn
            .query_one(Statement::new(DbBackend::Sqlite, "SELECT 1 WHERE FALSE"))
            .await?
            .is_none());
    }
    tx.rollback().await?;
    let row = db
        .query_one(Statement::new(
            DbBackend::Sqlite,
            "SELECT 3 AS id UNION ALL SELECT 4",
        ))
        .await?
        .unwrap();
    assert_eq!(row.try_get::<i64>("id")?, 3);
    Ok(())
}

#[tokio::test]
async fn bulk_validation_precedes_every_write() -> Result<(), DbErr> {
    struct Item(Option<i64>, Option<i64>);
    impl Entity for Item {
        const TABLE: &'static str = "items";
        const COLUMNS: &'static [&'static str] = &["id", "tenant", "price"];
        const PRIMARY: &'static [&'static str] = &["id"];
        const TENANT: Option<&'static str> = Some("tenant");
        fn values(&self) -> Vec<Value> {
            vec![self.0.into(), self.1.into(), 10i64.into()]
        }
        fn decode(_: &QueryResult) -> Result<Self, DbErr> {
            unreachable!()
        }
    }
    let db = DatabaseConnection::connect(
        "sqlite::memory:",
        PoolOptions {
            max: 1,
            ..Default::default()
        },
    )
    .await?;
    db.execute_unprepared(
        "CREATE TABLE items(id INTEGER PRIMARY KEY, tenant INTEGER, price INTEGER)",
    )
    .await?;
    let valid = || Item(Some(1), Some(9));
    assert!(insert_many(&db, &[valid(), Item(Some(2), None)])
        .await
        .is_err());
    assert!(upsert_many(&db, &[valid(), Item(None, Some(9))])
        .await
        .is_err());
    assert!(insert_columns::<Item>(
        &db,
        &["tenant", "tenant"],
        vec![9_i64.into(), 10_i64.into()]
    )
    .await
    .is_err());
    assert_eq!(Item::select().eq("tenant", 9_i64).count(&db).await?, 0);
    assert_eq!(upsert_many(&db, &[valid()]).await?, 1);
    Ok(())
}
