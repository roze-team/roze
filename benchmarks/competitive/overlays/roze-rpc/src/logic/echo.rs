use super::*;

pub async fn echo(
    ctx: ServiceContext,
    request_ctx: roze_context::Context,
    req: EchoRequest,
) -> Result<EchoResponse, RozeError> {
    let _ = ctx;
    if req.payload.starts_with(b"ctx:") {
        let token =
            std::str::from_utf8(req.payload.get(4..36).unwrap_or_default()).unwrap_or_default();
        if request_ctx.request_id() != format!("req-{token}")
            || request_ctx.trace_id() != token
            || request_ctx.idempotency_key() != Some(format!("idem-{token}"))
            || request_ctx.retry_budget_remaining() != Some(1)
            || !request_ctx
                .remaining_timeout()
                .is_some_and(|d| !d.is_zero() && d <= std::time::Duration::from_millis(1700))
        {
            return Err(RozeError::Internal(format!(
                "context mismatch: request={}, trace={}, key={}, budget={:?}, remaining={:?}",
                request_ctx.request_id() == format!("req-{token}"),
                request_ctx.trace_id() == token,
                request_ctx.idempotency_key() == Some(format!("idem-{token}")),
                request_ctx.retry_budget_remaining(),
                request_ctx.remaining_timeout()
            )));
        }
    }
    if let Some(marker) = std::env::var_os("COMPETITIVE_SLOW_MARKER") {
        if std::path::Path::new(&marker).exists() {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    }
    Ok(EchoResponse {
        payload: req.payload,
    })
}
