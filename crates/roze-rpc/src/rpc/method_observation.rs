use std::{future::Future, time::Instant};

use roze_config::GovernanceConfig;
use roze_context::{Context, TRACE_ID_HEADER};
use roze_grpc::transport::{Code, Request, Response, Status};
use roze_rate_limit::RateLimiter;
use roze_trace::{remote_parent, SpanContext, TRACEPARENT_HEADER, TRACESTATE_HEADER};

use super::{
    begin_method, enforce_method_rate_limit, finish_method, metadata_value, request_context,
    ERROR_CODE_METADATA, ERROR_KIND_METADATA,
};

tokio::task_local! {
    static METHOD_OBSERVED: String;
}

pub(super) fn observed_span_id() -> Option<String> {
    METHOD_OBSERVED.try_with(Clone::clone).ok()
}

pub(super) fn method_observed() -> bool {
    METHOD_OBSERVED.try_with(|_| ()).is_ok()
}

fn incoming_parent<T>(request: &Request<T>) -> Option<SpanContext> {
    let parents = request.metadata().get_all(TRACEPARENT_HEADER);
    let mut values = parents.iter();
    let parent = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }
    remote_parent(
        parent,
        metadata_value(request.metadata(), TRACESTATE_HEADER),
    )
}

/// Run a generated unary method within one server span and one terminal observation.
pub async fn run_method<T, U, F, Fut>(
    service: &str,
    method: &str,
    request: Request<T>,
    governance: Option<&GovernanceConfig>,
    limiter: &RateLimiter,
    handler: F,
) -> Result<Response<U>, Status>
where
    F: FnOnce(Request<T>, Context) -> Fut,
    Fut: Future<Output = Result<Response<U>, Status>>,
{
    let has_legacy_trace_id = request.extensions().get::<Context>().is_some()
        || metadata_value(request.metadata(), TRACE_ID_HEADER).is_some_and(|id| !id.is_empty());
    let (context, span) = request_context(&request).start_request_span(
        "rpc.method",
        incoming_parent(&request),
        has_legacy_trace_id,
    );
    let mut log = MethodLog {
        service,
        method,
        request_id: context.request_id(),
        trace_id: context.trace_id(),
        span_id: span.span_context().span_id().to_string(),
        parent_span_id: span.parent_span_id(),
        started: Instant::now(),
        finished: false,
    };
    tracing::info!(
        event = "rpc.method.started",
        protocol = "rpc",
        service,
        method,
        request_id = %log.request_id,
        trace_id = %log.trace_id,
        span_id = %log.span_id,
        parent_span_id = log.parent_span_id.as_deref(),
        "RPC method started"
    );
    let (result, denied_by_governance) = span
        .scope(METHOD_OBSERVED.scope(log.span_id.clone(), async {
            if let Err(status) =
                enforce_method_rate_limit(limiter, service, method, &request, &context, governance)
                    .await
            {
                return (Err(status), false);
            }
            let (context, guard) = match begin_method(service, method, context, governance) {
                Ok(value) => value,
                Err(status) => return (Err(status), true),
            };
            let result = handler(request, context).await;
            let metric = result.as_ref().err().map_or("ok", |status| {
                error_kind(status).unwrap_or_else(|| grpc_code_label(status.code()))
            });
            finish_method(guard, metric);
            (result, false)
        }))
        .await;
    let status = result.as_ref().err();
    if log.finish(status, denied_by_governance, false) {
        span.mark_failed();
    }
    result
}

struct MethodLog<'a> {
    service: &'a str,
    method: &'a str,
    request_id: String,
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    started: Instant,
    finished: bool,
}

impl MethodLog<'_> {
    fn finish(&mut self, status: Option<&Status>, denied: bool, cancelled: bool) -> bool {
        self.finished = true;
        let grpc_code = if cancelled {
            Code::Cancelled
        } else {
            status.map_or(Code::Ok, Status::code)
        };
        let code = status.and_then(|status| {
            metadata_value(status.metadata(), ERROR_CODE_METADATA)?
                .parse::<i32>()
                .ok()
        });
        let kind = status.and_then(error_kind);
        let business_reason = status.and_then(super::business_status_reason);
        macro_rules! terminal {
            ($level:ident, $event:literal, $outcome:literal) => {{
                tracing::event!(
                    tracing::Level::$level,
                    event = $event,
                    protocol = "rpc",
                    service = self.service,
                    method = self.method,
                    grpc_code = grpc_code as i32,
                    code,
                    error_kind = kind,
                    business_reason,
                    outcome = $outcome,
                    elapsed_ms = self.started.elapsed().as_millis() as u64,
                    request_id = %self.request_id,
                    trace_id = %self.trace_id,
                    span_id = %self.span_id,
                    parent_span_id = self.parent_span_id.as_deref(),
                );
            }};
        }
        match grpc_code {
            Code::Ok => terminal!(INFO, "rpc.method.completed", "success"),
            Code::Cancelled => terminal!(WARN, "rpc.method.cancelled", "cancelled"),
            _ if denied => terminal!(WARN, "rpc.method.rejected", "rejected"),
            Code::InvalidArgument
            | Code::NotFound
            | Code::AlreadyExists
            | Code::PermissionDenied
            | Code::ResourceExhausted
            | Code::FailedPrecondition
            | Code::Aborted
            | Code::OutOfRange
            | Code::Unauthenticated => terminal!(WARN, "rpc.method.rejected", "rejected"),
            _ => {
                terminal!(ERROR, "rpc.method.failed", "failed");
                return true;
            }
        }
        false
    }
}

impl Drop for MethodLog<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.finish(None, false, true);
        }
    }
}

fn error_kind(status: &Status) -> Option<&str> {
    let kind = metadata_value(status.metadata(), ERROR_KIND_METADATA)?;
    matches!(
        kind,
        "bad_request"
            | "conflict"
            | "failed_precondition"
            | "unauthorized"
            | "forbidden"
            | "rate_limited"
            | "not_found"
            | "unavailable"
            | "internal"
            | "fallback"
    )
    .then_some(kind)
}

fn grpc_code_label(code: Code) -> &'static str {
    match code {
        Code::Ok => "ok",
        Code::Cancelled => "cancelled",
        Code::Unknown => "unknown",
        Code::InvalidArgument => "invalid_argument",
        Code::DeadlineExceeded => "deadline_exceeded",
        Code::NotFound => "not_found",
        Code::AlreadyExists => "already_exists",
        Code::PermissionDenied => "permission_denied",
        Code::ResourceExhausted => "resource_exhausted",
        Code::FailedPrecondition => "failed_precondition",
        Code::Aborted => "aborted",
        Code::OutOfRange => "out_of_range",
        Code::Unimplemented => "unimplemented",
        Code::Internal => "internal",
        Code::Unavailable => "unavailable",
        Code::DataLoss => "data_loss",
        Code::Unauthenticated => "unauthenticated",
    }
}
