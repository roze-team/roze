#![cfg_attr(
    not(any(feature = "mysql", feature = "postgres", feature = "sqlite")),
    allow(unused_imports, unused_variables, unused_macros, unreachable_code)
)]
use async_trait::async_trait;
use sqlx::{ConnectOptions, Row};
use std::{future::Future, pin::Pin, time::Duration};
use tokio::sync::Mutex;

#[derive(Debug, thiserror::Error)]
pub enum DbErr {
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error("{0}")]
    Custom(String),
}
impl DbErr {
    pub fn is_unique_violation(&self) -> bool {
        matches!(self,Self::Sql(sqlx::Error::Database(e)) if e.is_unique_violation())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbBackend {
    MySql,
    Postgres,
    Sqlite,
}

pub struct PoolOptions {
    pub min: u32,
    pub max: u32,
    pub timeout: Duration,
    pub idle: Duration,
    pub logging: bool,
    pub slow: Duration,
}
impl Default for PoolOptions {
    fn default() -> Self {
        Self {
            min: 0,
            max: 10,
            timeout: Duration::from_secs(30),
            idle: Duration::from_secs(600),
            logging: false,
            slow: Duration::from_secs(1),
        }
    }
}

pub struct Statement {
    backend: DbBackend,
    sql: String,
    values: Vec<Value>,
}
impl Statement {
    pub fn new(backend: DbBackend, sql: impl Into<String>) -> Self {
        Self::from_sql_and_values(backend, sql, [])
    }

    /// SQL must be trusted. Supply application data only via bound values.
    pub fn from_sql_and_values(
        backend: DbBackend,
        sql: impl Into<String>,
        values: impl IntoIterator<Item = Value>,
    ) -> Self {
        Self {
            backend,
            sql: sql.into(),
            values: values.into_iter().collect(),
        }
    }
}

#[async_trait]
pub trait ConnectionTrait: Sync {
    /// Connection wrappers should forward the underlying transaction for graph reads.
    fn transaction_ref(&self) -> Option<&DatabaseTransaction> {
        None
    }
    fn get_database_backend(&self) -> DbBackend;
    async fn execute(&self, stmt: Statement) -> Result<u64, DbErr>;
    async fn query_all(&self, stmt: Statement) -> Result<Vec<QueryResult>, DbErr>;
    async fn query_one(&self, stmt: Statement) -> Result<Option<QueryResult>, DbErr> {
        Ok(self.query_all(stmt).await?.into_iter().next())
    }
    /// Execute trusted SQL, e.g. a static migration script.
    async fn execute_unprepared(&self, sql: &str) -> Result<(), DbErr>;
}

pub trait Decode: Sized {
    fn decode(row: &QueryResult, name: &str) -> Result<Self, DbErr>;
}
impl QueryResult {
    pub fn try_get<T: Decode>(&self, name: &str) -> Result<T, DbErr> {
        T::decode(self, name)
    }
}

macro_rules! drivers {
    ($( $feature:literal => $db:ident, $opts:ty, $scheme:pat ),+ $(,)?)=>{
        #[derive(Debug,Clone)]
        pub enum DatabaseConnection { $( #[cfg(feature=$feature)] $db(sqlx::Pool<sqlx::$db>), )+ }
        pub enum DatabaseTransaction { $( #[cfg(feature=$feature)] $db(Mutex<sqlx::Transaction<'static,sqlx::$db>>), )+ }
        pub enum QueryResult { $( #[cfg(feature=$feature)] $db(<sqlx::$db as sqlx::Database>::Row), )+ }
        impl DatabaseConnection {
            pub async fn connect(url:&str,config:PoolOptions)->Result<Self,DbErr>{
                match url.split(':').next().unwrap_or("") {
                    $( #[cfg(feature=$feature)]
                    $scheme => {
                        let mut opts=url.parse::<$opts>()?;
                        opts=if config.logging{
                            opts.log_statements(log::LevelFilter::Debug).log_slow_statements(log::LevelFilter::Warn,config.slow)
                        } else { opts.disable_statement_logging() };
                        let pool=sqlx::pool::PoolOptions::<sqlx::$db>::new()
                            .min_connections(config.min).max_connections(config.max)
                            .acquire_timeout(config.timeout).idle_timeout(config.idle)
                            .connect_with(opts).await?;
                        Ok(Self::$db(pool))
                    }, )+
                    _=>Err(DbErr::Custom("unsupported or disabled SQL driver".into()))
                }
            }
            pub async fn begin(&self)->Result<DatabaseTransaction,DbErr>{
                match *self { $( #[cfg(feature=$feature)] Self::$db(ref pool)=>Ok(DatabaseTransaction::$db(Mutex::new(pool.begin().await?))), )+ }
            }
            pub async fn transaction<F,T>(&self,f:F)->Result<T,DbErr>
            where F:for<'a> FnOnce(&'a DatabaseTransaction)->Pin<Box<dyn Future<Output=Result<T,DbErr>>+Send+'a>>+Send,T:Send {
                let tx=self.begin().await?;
                match f(&tx).await {
                    Ok(value)=>{tx.commit().await?;Ok(value)}
                    Err(error)=>{tx.rollback().await?;Err(error)}
                }
            }
        }
        impl DatabaseTransaction {
            pub async fn commit(self)->Result<(),DbErr>{
                match self { $( #[cfg(feature=$feature)] Self::$db(tx)=>Ok(tx.into_inner().commit().await?), )+ }
            }
            pub async fn rollback(self)->Result<(),DbErr>{
                match self { $( #[cfg(feature=$feature)] Self::$db(tx)=>Ok(tx.into_inner().rollback().await?), )+ }
            }
        }
        impl_connection!(DatabaseConnection, pool, [], pool, $( $feature => $db ),+);
        impl_connection!(DatabaseTransaction, tx, [fn transaction_ref(&self) -> Option<&DatabaseTransaction> { Some(self) }], &mut **tx.lock().await, $( $feature => $db ),+);
    }
}
macro_rules! impl_connection {
    ($ty:ident, $conn:ident, [$($extra:item)*], $exec:expr, $( $feature:literal => $db:ident ),+) => {
        #[async_trait]
        impl ConnectionTrait for $ty {
            $($extra)*
            fn get_database_backend(&self)->DbBackend {
                match *self { $( #[cfg(feature=$feature)] Self::$db(_)=>DbBackend::$db, )+ }
            }
            async fn execute(&self,stmt:Statement)->Result<u64,DbErr>{
                match *self { $( #[cfg(feature=$feature)] Self::$db(ref $conn)=>Ok(bound_query!(stmt,$db).execute($exec).await?.rows_affected()), )+ }
            }
            async fn query_one(&self, stmt: Statement) -> Result<Option<QueryResult>, DbErr> {
                match *self {
                    $( #[cfg(feature=$feature)]
                    Self::$db(ref $conn) => Ok(bound_query!(stmt,$db)
                        .fetch_optional($exec).await?.map(QueryResult::$db)), )+
                }
            }
            async fn query_all(&self,stmt:Statement)->Result<Vec<QueryResult>,DbErr>{
                match *self { $( #[cfg(feature=$feature)] Self::$db(ref $conn)=>Ok(bound_query!(stmt,$db).fetch_all($exec).await?.into_iter().map(QueryResult::$db).collect()), )+ }
            }
            async fn execute_unprepared(&self,sql:&str)->Result<(),DbErr>{
                use sqlx::Executor;
                match *self { $( #[cfg(feature=$feature)] Self::$db(ref $conn)=>{($exec).execute(sqlx::AssertSqlSafe(sql.to_owned()).into_sql_str()).await?;Ok(())}, )+ }
            }
        }
    }
}
use sqlx::SqlSafeStr;
macro_rules! bind_unsigned {
    ($q:ident,$v:ident, MySql) => {
        $q.bind($v)
    };
    ($q:ident,$v:ident, $db:ident) => {
        $q.bind(
            $v.map(i64::try_from)
                .transpose()
                .map_err(|_| DbErr::Custom("unsigned value exceeds signed SQL range".into()))?,
        )
    };
}
macro_rules! bind_decimal {
    ($q:ident,$v:ident, Sqlite) => {
        $q.bind($v.map(|x| x.to_string()))
    };
    ($q:ident,$v:ident, $db:ident) => {
        $q.bind($v)
    };
}
macro_rules! bind_array {
    ($q:ident, $v:ident, Postgres) => {
        $q.bind($v)
    };
    ($q:ident, $v:ident, $other:ident) => {{
        let _ = $v;
        return Err(DbErr::Custom("array parameters require PostgreSQL".into()));
    }};
}

impl From<Vec<i64>> for Value {
    fn from(values: Vec<i64>) -> Self {
        Self::BigIntArray(values)
    }
}
impl From<Vec<String>> for Value {
    fn from(values: Vec<String>) -> Self {
        Self::TextArray(values)
    }
}

macro_rules! values {
    ($($variant:ident:$ty:ty),+) => {
        #[derive(Clone,Debug,PartialEq)]
        pub enum Value { $($variant(Option<$ty>)),+, Unsigned(Option<u64>), Decimal(Option<rust_decimal::Decimal>), BigIntArray(Vec<i64>), TextArray(Vec<String>) }
impl Value { pub fn is_null(&self)->bool{ match self { $(Self::$variant(v)=>v.is_none(),)+Self::Unsigned(v)=>v.is_none(),Self::Decimal(v)=>v.is_none(), Self::BigIntArray(_) | Self::TextArray(_) => false } } }
        $(
            impl From<$ty> for Value { fn from(v:$ty)->Self{ Self::$variant(Some(v)) } }
            impl From<Option<$ty>> for Value { fn from(v:Option<$ty>)->Self{ Self::$variant(v) } }
            impl Decode for $ty { fn decode(row:&QueryResult,name:&str)->Result<Self,DbErr>{decode!(row,name)} }
            impl Decode for Option<$ty> { fn decode(row:&QueryResult,name:&str)->Result<Self,DbErr>{decode!(row,name)} }
        )+
        macro_rules! bound_query {
            ($stmt:ident,$db:ident)=>{{
                if $stmt.backend != DbBackend::$db { return Err(DbErr::Custom("SQL backend mismatch".into())); }
                let mut q=sqlx::query::<sqlx::$db>(sqlx::AssertSqlSafe($stmt.sql));
                for value in $stmt.values { q=match value { $( Value::$variant(v)=>q.bind(v), )+ Value::Unsigned(v)=>bind_unsigned!(q,v,$db), Value::Decimal(v)=>bind_decimal!(q,v,$db), Value::BigIntArray(v)=>bind_array!(q,v,$db), Value::TextArray(v)=>bind_array!(q,v,$db), }; }
                q
            }}
        }
    }
}
#[cfg(feature = "postgres")]
macro_rules! decode_arrays {
    ($($ty:ty),+) => {$(
        impl Decode for $ty {
            fn decode(row: &QueryResult, name: &str) -> Result<Self, DbErr> {
                match row {
                    QueryResult::Postgres(r) => Ok(r.try_get(name)?),
                    #[cfg(any(feature = "mysql", feature = "sqlite"))]
                    _ => Err(DbErr::Custom("array columns require PostgreSQL".into())),
                }
            }
        }
    )+};
}

#[cfg(feature = "postgres")]
decode_arrays!(Vec<i64>, Vec<String>, Option<Vec<i64>>, Option<Vec<String>>);

macro_rules! decode {
    ($row:ident,$name:ident) => {
        Ok(match *$row {
            #[cfg(feature = "mysql")]
            QueryResult::MySql(ref r) => r.try_get($name)?,
            #[cfg(feature = "postgres")]
            QueryResult::Postgres(ref r) => r.try_get($name)?,
            #[cfg(feature = "sqlite")]
            QueryResult::Sqlite(ref r) => r.try_get($name)?,
        })
    };
}
values!(Text:String, Int:i32, TinyInt:i8, BigInt:i64, SmallInt:i16, Bool:bool, Float:f32, Double:f64, Bytes:Vec<u8>, Json:serde_json::Value, Date:chrono::NaiveDate, Time:chrono::NaiveTime, DateTime:chrono::NaiveDateTime, Timestamp:chrono::DateTime<chrono::Utc>);
drivers!(
    "mysql"=>MySql,sqlx::mysql::MySqlConnectOptions,"mysql"|"mariadb",
    "postgres"=>Postgres,sqlx::postgres::PgConnectOptions,"postgres"|"postgresql",
    "sqlite"=>Sqlite,sqlx::sqlite::SqliteConnectOptions,"sqlite",
);

#[cfg(test)]
mod dialect_tests {
    use super::*;
    use crate::{upsert_many, Entity};
    struct Record;
    impl Entity for Record {
        const TABLE: &'static str = "order";
        const COLUMNS: &'static [&'static str] = &["id", "tenant", "name", "deleted"];
        const PRIMARY: &'static [&'static str] = &["id"];
        const TENANT: Option<&'static str> = Some("tenant");
        fn values(&self) -> Vec<Value> {
            vec![
                1i64.into(),
                2i64.into(),
                "O'Brien".to_string().into(),
                false.into(),
            ]
        }
        fn soft_delete() -> Option<(&'static str, Value, Value)> {
            Some(("deleted", false.into(), true.into()))
        }
        fn decode(_: &QueryResult) -> Result<Self, DbErr> {
            unreachable!()
        }
    }
    struct Capture(DbBackend);
    #[async_trait]
    impl ConnectionTrait for Capture {
        fn get_database_backend(&self) -> DbBackend {
            self.0
        }
        async fn query_all(&self, _: Statement) -> Result<Vec<QueryResult>, DbErr> {
            unreachable!()
        }
        async fn execute_unprepared(&self, _: &str) -> Result<(), DbErr> {
            unreachable!()
        }
        async fn execute(&self, s: Statement) -> Result<u64, DbErr> {
            assert!(!s.sql.contains("O'Brien"));
            assert_eq!(s.values.len(), 9);
            match self.0 {
                DbBackend::Postgres => {
                    assert!(s.sql.contains("($1, $2, $3, $4), ($5, $6, $7, $8)"));
                    assert!(s
                        .sql
                        .contains(r#"ON CONFLICT ("id") DO UPDATE SET "name" = excluded."name""#));
                    assert!(s.sql.ends_with(
                        r#"WHERE "order"."tenant" = excluded."tenant" AND "order"."deleted" = $9"#
                    ));
                }
                DbBackend::MySql => {
                    assert_eq!(s.sql.matches('?').count(), 9);
                    assert!(s.sql.contains("ON DUPLICATE KEY UPDATE `name` = IF("));
                    assert!(s
                        .sql
                        .contains("`tenant` = VALUES(`tenant`) AND `deleted` = ?"));
                }
                _ => unreachable!(),
            }
            Ok(2)
        }
    }
    #[tokio::test]
    async fn scoped_upsert_sql() {
        for backend in [DbBackend::Postgres, DbBackend::MySql] {
            assert_eq!(
                upsert_many(&Capture(backend), &[Record, Record])
                    .await
                    .unwrap(),
                2
            );
        }
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        value.to_owned().into()
    }
}
impl From<&String> for Value {
    fn from(value: &String) -> Self {
        value.as_str().into()
    }
}
impl From<Option<&str>> for Value {
    fn from(value: Option<&str>) -> Self {
        value.map(str::to_owned).into()
    }
}

/// A projection over a parameterized query.
pub trait FromRow: Sized {
    fn from_row(row: &QueryResult) -> Result<Self, DbErr>;

    fn query(stmt: Statement) -> MappedQuery<Self> {
        MappedQuery(stmt, std::marker::PhantomData)
    }
}

pub struct MappedQuery<T>(Statement, std::marker::PhantomData<fn() -> T>);

impl<T: FromRow> MappedQuery<T> {
    pub async fn one(self, db: &dyn ConnectionTrait) -> Result<Option<T>, DbErr> {
        db.query_one(self.0)
            .await?
            .as_ref()
            .map(T::from_row)
            .transpose()
    }

    pub async fn all(self, db: &dyn ConnectionTrait) -> Result<Vec<T>, DbErr> {
        db.query_all(self.0)
            .await?
            .iter()
            .map(T::from_row)
            .collect()
    }
}
