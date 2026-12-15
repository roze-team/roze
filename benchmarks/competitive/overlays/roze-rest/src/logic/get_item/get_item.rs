use super::super::*;
use redis::AsyncCommands;
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::sync::OnceCell;

struct Store {
    db: sqlx::PgPool,
    connections: Vec<redis::aio::MultiplexedConnection>,
    next: AtomicUsize,
}
static STORE: OnceCell<Store> = OnceCell::const_new();

async fn lookup(id: u64) -> anyhow::Result<ItemResponse> {
    let store = STORE
        .get_or_try_init(|| async {
            let db = sqlx::postgres::PgPoolOptions::new()
                .max_connections(32)
                .acquire_timeout(Duration::from_secs(1))
                .connect(&std::env::var("BENCH_POSTGRES")?)
                .await?;
            let client = redis::Client::open(std::env::var("BENCH_REDIS")?)?;
            let mut connections = Vec::new();
            for _ in 0..32 {
                connections.push(client.get_multiplexed_async_connection().await?);
            }
            Ok::<_, anyhow::Error>(Store {
                db,
                connections,
                next: AtomicUsize::new(0),
            })
        })
        .await?;
    let mut cache = store.connections[store.next.fetch_add(1, Ordering::Relaxed) % 32].clone();
    let key = format!("competitive:item:{id}:v1");
    let cached: Option<String> = cache.get(&key).await?;
    let (version, name, payload): (i64, String, String) = match cached {
        Some(s) => serde_json::from_str(&s)?,
        None => {
            let row: (i64, String, String) =
                sqlx::query_as("SELECT version,name,payload FROM items WHERE id=$1")
                    .bind(id as i64)
                    .fetch_one(&store.db)
                    .await?;
            cache
                .set_ex::<_, _, ()>(&key, serde_json::to_string(&row)?, 300)
                .await?;
            row
        }
    };
    Ok(ItemResponse {
        id,
        version: version as u64,
        name,
        payload,
    })
}

pub async fn get_item(
    _: ServiceContext,
    _: roze_context::Context,
    req: ItemRequest,
) -> Result<ItemResponse, RozeError> {
    lookup(req.id)
        .await
        .map_err(|e| RozeError::Internal(e.to_string()))
}
