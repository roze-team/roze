use serde::{Deserialize, Serialize};
#[cfg(feature = "mysql")]
use sqlx::mysql::{MySqlPool, MySqlPoolOptions};
#[cfg(feature = "postgres")]
use sqlx::postgres::{PgPool, PgPoolOptions};
#[cfg(feature = "sqlite")]
use sqlx::sqlite::{SqlitePool, SqlitePoolOptions};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SqlxDatabaseKind {
    Sqlite,
    Postgres,
    MySql,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlxConfig {
    pub kind: SqlxDatabaseKind,
    pub url: String,
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
}

#[derive(Debug, Clone)]
pub enum SqlxPool {
    #[cfg(feature = "sqlite")]
    Sqlite(SqlitePool),
    #[cfg(feature = "postgres")]
    Postgres(PgPool),
    #[cfg(feature = "mysql")]
    MySql(MySqlPool),
}

impl SqlxPool {
    pub fn kind(&self) -> SqlxDatabaseKind {
        match *self {
            #[cfg(feature = "sqlite")]
            SqlxPool::Sqlite(_) => SqlxDatabaseKind::Sqlite,
            #[cfg(feature = "postgres")]
            SqlxPool::Postgres(_) => SqlxDatabaseKind::Postgres,
            #[cfg(feature = "mysql")]
            SqlxPool::MySql(_) => SqlxDatabaseKind::MySql,
        }
    }
}

pub async fn connect(config: &SqlxConfig) -> anyhow::Result<SqlxPool> {
    match config.kind {
        #[cfg(not(feature = "sqlite"))]
        SqlxDatabaseKind::Sqlite => anyhow::bail!("SQLite requires roze-sqlx/sqlite"),
        #[cfg(not(feature = "postgres"))]
        SqlxDatabaseKind::Postgres => anyhow::bail!("PostgreSQL requires roze-sqlx/postgres"),
        #[cfg(not(feature = "mysql"))]
        SqlxDatabaseKind::MySql => anyhow::bail!("MySQL requires roze-sqlx/mysql"),
        #[cfg(feature = "sqlite")]
        SqlxDatabaseKind::Sqlite => Ok(SqlxPool::Sqlite(
            SqlitePoolOptions::new()
                .max_connections(config.max_connections)
                .connect(&config.url)
                .await?,
        )),
        #[cfg(feature = "postgres")]
        SqlxDatabaseKind::Postgres => Ok(SqlxPool::Postgres(
            PgPoolOptions::new()
                .max_connections(config.max_connections)
                .connect(&config.url)
                .await?,
        )),
        #[cfg(feature = "mysql")]
        SqlxDatabaseKind::MySql => Ok(SqlxPool::MySql(
            MySqlPoolOptions::new()
                .max_connections(config.max_connections)
                .connect(&config.url)
                .await?,
        )),
    }
}

#[cfg(feature = "sqlite")]
pub async fn connect_sqlite(
    url: impl AsRef<str>,
    max_connections: u32,
) -> anyhow::Result<SqlitePool> {
    Ok(SqlitePoolOptions::new()
        .max_connections(max_connections)
        .connect(url.as_ref())
        .await?)
}

#[cfg(feature = "postgres")]
pub async fn connect_postgres(
    url: impl AsRef<str>,
    max_connections: u32,
) -> anyhow::Result<PgPool> {
    Ok(PgPoolOptions::new()
        .max_connections(max_connections)
        .connect(url.as_ref())
        .await?)
}

#[cfg(feature = "mysql")]
pub async fn connect_mysql(
    url: impl AsRef<str>,
    max_connections: u32,
) -> anyhow::Result<MySqlPool> {
    Ok(MySqlPoolOptions::new()
        .max_connections(max_connections)
        .connect(url.as_ref())
        .await?)
}

fn default_max_connections() -> u32 {
    10
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn config_defaults_make_sense() {
        let cfg = SqlxConfig {
            kind: SqlxDatabaseKind::Sqlite,
            url: "sqlite::memory:".into(),
            max_connections: default_max_connections(),
        };
        assert_eq!(cfg.max_connections, 10);
        let pool = sqlx::SqlitePool::connect_lazy("sqlite::memory:").expect("pool");
        assert!(matches!(
            SqlxPool::Sqlite(pool).kind(),
            SqlxDatabaseKind::Sqlite
        ));
    }

    #[tokio::test]
    async fn disabled_backends_fail_before_parsing_credentials() {
        for (kind, enabled, feature) in [
            (SqlxDatabaseKind::MySql, cfg!(feature = "mysql"), "mysql"),
            (
                SqlxDatabaseKind::Postgres,
                cfg!(feature = "postgres"),
                "postgres",
            ),
            (SqlxDatabaseKind::Sqlite, cfg!(feature = "sqlite"), "sqlite"),
        ] {
            if !enabled {
                let config = SqlxConfig {
                    kind,
                    url: "secret".into(),
                    max_connections: 1,
                };
                let error = connect(&config).await.unwrap_err().to_string();
                assert!(error.contains(&format!("roze-sqlx/{feature}")));
                assert!(!error.contains("secret"));
            }
        }
    }
}
