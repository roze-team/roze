use super::super::*;
use tokio::sync::OnceCell;

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Event {
    schema_version: u32,
    event_id: String,
    request_id: String,
    trace_id: String,
    idempotency_key: String,
    sequence: i64,
    payload: String,
}

async fn insert(raw: &str) -> anyhow::Result<bool> {
    static DB: OnceCell<sqlx::PgPool> = OnceCell::const_new();
    let e: Event = serde_json::from_str(raw)?;
    anyhow::ensure!(e.schema_version == 1, "unknown event schema");
    let db = DB
        .get_or_try_init(|| async {
            Ok::<_, anyhow::Error>(
                sqlx::postgres::PgPoolOptions::new()
                    .max_connections(32)
                    .acquire_timeout(std::time::Duration::from_secs(1))
                    .connect(&std::env::var("BENCH_POSTGRES")?)
                    .await?,
            )
        })
        .await?;
    let result = sqlx::query(include_str!("persist.sql"))
        .bind(e.event_id)
        .bind(e.request_id)
        .bind(e.trace_id)
        .bind(e.idempotency_key)
        .bind(e.sequence)
        .bind(e.payload)
        .execute(db)
        .await?;
    Ok(result.rows_affected() == 1)
}

pub async fn persist(
    _: ServiceContext,
    _: roze_context::Context,
    req: EventRequest,
) -> Result<EventResponse, RozeError> {
    let accepted = insert(&req.event)
        .await
        .map_err(|e| RozeError::Internal(e.to_string()))?;
    Ok(EventResponse { accepted })
}
