use std::{collections::BTreeMap, sync::Arc, time::Instant};

use roze_context::{Context, HULA_TRACE_ID_HEADER, REQUEST_ID_HEADER, TRACE_ID_HEADER};
use roze_http::{
    extract::{MatchedPath, State},
    http::{HeaderValue, Method},
    middleware::Next,
    response::{request_observed, scope_request_observation, ResponseErrorFields},
    HttpResponse, IncomingRequest,
};
use roze_trace::{remote_parent, RequestSpan, TRACEPARENT_HEADER, TRACESTATE_HEADER};

#[derive(Clone)]
pub(crate) struct HttpObservationConfig {
    pub request_context: bool,
    pub trust_forwarded_headers: bool,
    pub service_name: Option<Arc<str>>,
}

fn start_span(request: &IncomingRequest, config: &HttpObservationConfig) -> (Context, RequestSpan) {
    let headers: BTreeMap<_, _> = request
        .headers()
        .iter()
        .filter_map(|(name, value)| {
            Some((name.as_str().to_owned(), value.to_str().ok()?.to_owned()))
        })
        .collect();
    let parent = config
        .trust_forwarded_headers
        .then(|| {
            let parents = request.headers().get_all(TRACEPARENT_HEADER);
            let mut values = parents.iter();
            let parent = values.next()?.to_str().ok()?;
            if values.next().is_some() {
                return None;
            }
            remote_parent(parent, headers.get(TRACESTATE_HEADER).map(String::as_str))
        })
        .flatten();
    let has_trace_id = [TRACE_ID_HEADER, HULA_TRACE_ID_HEADER]
        .iter()
        .any(|name| headers.get(*name).is_some_and(|id| !id.trim().is_empty()));
    Context::from_propagation_headers(&headers).start_request_span(
        "http.request",
        parent,
        has_trace_id,
    )
}

pub(crate) async fn observe_http_request(
    State(config): State<HttpObservationConfig>,
    mut request: IncomingRequest,
    next: Next,
) -> HttpResponse {
    let (context, span) = start_span(&request, &config);
    let mut log = HttpRequestLog {
        service: config.service_name,
        method: request.method().clone(),
        path: request.extensions().get::<MatchedPath>().cloned(),
        request_id: context.request_id(),
        trace_id: context.trace_id(),
        span_id: span.span_context().span_id().to_string(),
        parent_span_id: span.parent_span_id(),
        started: Instant::now(),
        finished: false,
    };
    tracing::info!(
        event = "http.request.started",
        protocol = "http",
        service = log.service.as_deref(),
        method = %log.method,
        path = log.path.as_ref().map(MatchedPath::as_str),
        request_id = %log.request_id,
        trace_id = %log.trace_id,
        span_id = %log.span_id,
        parent_span_id = log.parent_span_id.as_deref(),
        "HTTP request started"
    );
    if config.request_context {
        request.extensions_mut().insert(context);
    }
    let response = span
        .scope(scope_request_observation(next.run(request)))
        .await;
    if response.status().is_server_error() {
        span.mark_failed();
    }
    log.finish(Some(&response));
    response
}

pub(crate) async fn inject_request_context(
    State(config): State<HttpObservationConfig>,
    mut request: IncomingRequest,
    next: Next,
) -> HttpResponse {
    let (context, span) = match request
        .extensions()
        .get::<Context>()
        .filter(|_| request_observed())
    {
        Some(context) => (context.clone(), None),
        None => {
            let (context, span) = start_span(&request, &config);
            (context, Some(span))
        }
    };
    let request_id = context.request_id();
    let trace_id = context.trace_id();
    let locale = context.locale();
    request.extensions_mut().insert(context);

    let run = roze_error::scope_error_context(
        locale,
        Some(request_id.clone()),
        Some(trace_id.clone()),
        next.run(request),
    );
    let mut response = match span {
        Some(span) => span.scope(run).await,
        None => run.await,
    };
    for (name, value) in [(REQUEST_ID_HEADER, request_id), (TRACE_ID_HEADER, trace_id)] {
        if let Ok(value) = HeaderValue::try_from(value) {
            response.headers_mut().insert(name, value);
        }
    }
    response
}

struct HttpRequestLog {
    service: Option<Arc<str>>,
    method: Method,
    path: Option<MatchedPath>,
    request_id: String,
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    started: Instant,
    finished: bool,
}

impl HttpRequestLog {
    fn finish(&mut self, response: Option<&HttpResponse>) {
        self.finished = true;
        let status = response.map(HttpResponse::status);
        let error =
            response.and_then(|response| response.extensions().get::<ResponseErrorFields>());
        macro_rules! terminal {
            ($level:ident, $event:literal, $outcome:literal) => {{
                tracing::event!(
                    tracing::Level::$level,
                    event = $event,
                    protocol = "http",
                    service = self.service.as_deref(),
                    method = %self.method,
                    path = self.path.as_ref().map(MatchedPath::as_str),
                    status = status.map(|status| status.as_u16()),
                    outcome = $outcome,
                    code = error.map(|error| error.code),
                    error_kind = error.map(|error| error.kind),
                    elapsed_ms = self.started.elapsed().as_millis() as u64,
                    request_id = %self.request_id,
                    trace_id = %self.trace_id,
                    span_id = %self.span_id,
                    parent_span_id = self.parent_span_id.as_deref(),
                );
            }};
        }
        match status {
            Some(status) if status.is_server_error() => {
                terminal!(ERROR, "http.request.failed", "failed")
            }
            Some(status) if status.is_client_error() => {
                terminal!(WARN, "http.request.rejected", "rejected")
            }
            Some(_) => terminal!(INFO, "http.request.completed", "success"),
            None => terminal!(WARN, "http.request.cancelled", "cancelled"),
        }
    }
}

impl Drop for HttpRequestLog {
    fn drop(&mut self) {
        if !self.finished {
            self.finish(None);
        }
    }
}
