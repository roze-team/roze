use std::{
    collections::BTreeMap,
    fs,
    sync::{Arc, Mutex},
};

use futures_util::stream;
use roze_config::{LogFileConfig, LogFormat, LogRotation, LoggingConfig, ServiceConfig};
use roze_context::{Context, REQUEST_ID_HEADER, TRACE_ID_HEADER};
use roze_error::RozeError;
use roze_grpc::transport::{Channel, Code, Endpoint, Request, Response, Server, Status};
use roze_grpc::GrpcRouter;
use roze_http::{
    extract::{Extension, State},
    http,
    routing::post,
    Router,
};
use roze_middleware::{apply_common_for_service, CommonMiddlewareConfig};
use roze_rate_limit::{RateLimiter, RateLimiterConfig};
use roze_rpc::rpc::{
    business_failure, client_request, error_from_status, response_with_context, run_method,
    status_from_error,
};
use roze_trace::{remote_parent, TRACEPARENT_HEADER, TRACESTATE_HEADER};
use serde_json::{json, Value};
use tokio::{net::TcpListener, task::JoinHandle};
use tonic_health::pb::{
    health_client::HealthClient,
    health_server::{Health, HealthServer},
    HealthCheckRequest, HealthCheckResponse,
};
use tower::ServiceExt as _;

const TRACE: &str = "0123456789abcdef0123456789abcdef";
const PARENT: &str = "0123456789abcdef";
const CREDENTIAL: &str = "credential-must-not-appear";
const BODY: &str = "payload-must-not-appear";
const DEPENDENCY_ERROR: &str = "postgres://raw-dependency-error";

type Arrivals = Arc<Mutex<BTreeMap<(String, &'static str), (String, Option<String>)>>>;

struct Hop {
    name: &'static str,
    next: Option<Channel>,
    limiter: RateLimiter,
    arrivals: Arrivals,
}

#[async_trait::async_trait]
impl Health for Hop {
    async fn check(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        let metadata = request.metadata();
        let request_id = metadata.get(REQUEST_ID_HEADER).unwrap().to_str().unwrap();
        let traceparent = metadata.get(TRACEPARENT_HEADER).unwrap().to_str().unwrap();
        let tracestate = metadata
            .get(TRACESTATE_HEADER)
            .map(|state| state.to_str().unwrap().to_owned());
        self.arrivals.lock().unwrap().insert(
            (request_id.to_owned(), self.name),
            (traceparent.to_owned(), tracestate),
        );

        run_method(
            self.name,
            "Check",
            request,
            None,
            &self.limiter,
            |request, context| async move {
                let payload = request.into_inner();
                if let Some(channel) = &self.next {
                    let response = HealthClient::new(channel.clone())
                        .check(outbound(payload, &context))
                        .await
                        .map_err(|status| {
                            status_from_error(error_from_status(&status), &context)
                        })?;
                    return Ok(response_with_context(response.into_inner(), &context));
                }
                match payload.service.split_once(':').unwrap().0 {
                    "fail" => Err(status_from_error(
                        business_failure(
                            &context,
                            "customer_not_in_catalog",
                            RozeError::Internal(DEPENDENCY_ERROR.into()),
                        ),
                        &context,
                    )),
                    "reject" => Err(roze_rpc::business_status(
                        "customer_not_authorized",
                        status_from_error(
                            business_failure(&context, CREDENTIAL, RozeError::Forbidden),
                            &context,
                        ),
                    )),
                    _ => Ok(response_with_context(
                        HealthCheckResponse { status: 1 },
                        &context,
                    )),
                }
            },
        )
        .await
    }

    type WatchStream = stream::Empty<Result<HealthCheckResponse, Status>>;

    async fn watch(
        &self,
        _request: Request<HealthCheckRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        Err(Status::unimplemented("test only uses Check"))
    }
}

fn outbound(payload: HealthCheckRequest, context: &Context) -> Request<HealthCheckRequest> {
    let mut request = client_request(payload, context, Default::default(), None);
    request
        .metadata_mut()
        .insert("authorization", CREDENTIAL.parse().unwrap());
    request
}

async fn start_hop(
    name: &'static str,
    next: Option<Channel>,
    arrivals: Arrivals,
) -> (Channel, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint =
        Endpoint::from_shared(format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let incoming = stream::unfold(listener, |listener| async move {
        let result = listener.accept().await.map(|(connection, _)| connection);
        Some((result, listener))
    });
    let server = tokio::spawn(async move {
        let routes = GrpcRouter::new(HealthServer::new(Hop {
            name,
            next,
            limiter: RateLimiter::from_config(&RateLimiterConfig::default()).unwrap(),
            arrivals,
        }));
        Server::builder()
            .serve_with_incoming(routes, incoming)
            .await
            .unwrap();
    });
    (endpoint.connect().await.unwrap(), server)
}

async fn http_hop(
    State(channel): State<Channel>,
    Extension(context): Extension<Context>,
    body: String,
) -> Result<&'static str, RozeError> {
    HealthClient::new(channel)
        .check(outbound(HealthCheckRequest { service: body }, &context))
        .await
        .map_err(|status| error_from_status(&status))?;
    Ok("ok")
}

#[tokio::test]
async fn http_to_two_grpc_hops_correlate_json_without_otlp() {
    let directory = tempfile::tempdir().unwrap();
    let mut config: ServiceConfig = serde_json::from_value(json!({
        "name": "request-span-test", "governance": {}
    }))
    .unwrap();
    config.logging = LoggingConfig {
        format: LogFormat::Json,
        env_filter: Some(
            "info,roze_http::router=debug,roze_rpc=debug,roze_middleware=debug".into(),
        ),
        stdout: false,
        lossy: false,
        file: Some(LogFileConfig {
            directory: directory.path().into(),
            file_name_pattern: "requests.log".into(),
            rotation: LogRotation::Never,
            maintenance_interval_secs: 0,
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(config.telemetry.is_none());
    let logging = roze_log::init_tracing_with_config(&config).unwrap();
    let arrivals = Arrivals::default();
    let (leaf, leaf_server) = start_hop("leaf", None, arrivals.clone()).await;
    let (middle, middle_server) = start_hop("middle", Some(leaf), arrivals.clone()).await;

    let cases = [
        (
            "trusted",
            "ok",
            true,
            PARENT,
            None,
            "completed",
            200,
            Code::Ok,
        ),
        (
            "legacy",
            "ok",
            true,
            PARENT,
            Some("legacy-trace"),
            "completed",
            200,
            Code::Ok,
        ),
        (
            "invalid",
            "fail",
            true,
            "0000000000000000",
            None,
            "failed",
            500,
            Code::Internal,
        ),
        (
            "public",
            "reject",
            false,
            PARENT,
            None,
            "rejected",
            403,
            Code::PermissionDenied,
        ),
    ];
    for (id, mode, trust, parent, legacy_trace, _, http_status, _) in cases {
        let app = apply_common_for_service(
            Router::new()
                .route("/orders/{id}", post(http_hop))
                .with_state(middle.clone()),
            CommonMiddlewareConfig {
                trust_forwarded_identity_headers: trust,
                ..Default::default()
            },
            "http",
        );
        let traceparent = format!("00-{TRACE}-{parent}-01");
        let mut request = http::Request::post("/orders/path-value-secret?token=query-secret")
            .header(REQUEST_ID_HEADER, id)
            .header(TRACEPARENT_HEADER, traceparent)
            .header(TRACESTATE_HEADER, "test=kept")
            .header("authorization", CREDENTIAL)
            .header("cookie", "cookie-secret");
        if let Some(trace_id) = legacy_trace {
            request = request.header(TRACE_ID_HEADER, trace_id);
        }
        let response = app
            .oneshot(
                request
                    .body(roze_http::body::full(format!("{mode}:{BODY}")))
                    .unwrap(),
            )
            .await
            .unwrap();
        let accepted = trust && parent == PARENT;
        let trace_id = legacy_trace.unwrap_or(if accepted { TRACE } else { id });
        assert_eq!(response.status().as_u16(), http_status);
        assert_eq!(response.headers()[REQUEST_ID_HEADER], id);
        assert_eq!(response.headers()[TRACE_ID_HEADER], trace_id);
        if http_status >= 400 {
            let bytes = roze_http::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            let error: Value = serde_json::from_slice(&bytes).unwrap();
            assert!(!error.to_string().contains("customer_not_in_catalog"));
            assert!(!error.to_string().contains("invalid_reason"));
            assert_eq!(error["request_id"], id);
            assert_eq!(error["trace_id"], trace_id);
        }
    }
    middle_server.abort();
    leaf_server.abort();
    let options = roze_rpc::RpcClientOptions {
        max_retries: 0,
        ..Default::default()
    };
    let ctx = Context::background_with_request_id_and_trace_id("timeout", "timeout-trace");
    let remote = roze_rpc::retry_status(
        "upstream",
        &ctx,
        || async { Err::<(), _>(Status::deadline_exceeded(DEPENDENCY_ERROR)) },
        options,
    )
    .await
    .unwrap_err();
    assert_eq!(remote.code(), Code::DeadlineExceeded);
    let local = roze_rpc::retry_status(
        "local",
        &ctx.with_timeout(std::time::Duration::from_millis(10)),
        std::future::pending::<Result<(), Status>>,
        options,
    )
    .await
    .unwrap_err();
    assert_eq!(local.code(), Code::DeadlineExceeded);
    drop(logging);

    let output = fs::read_to_string(directory.path().join("requests.log")).unwrap();
    for secret in [
        CREDENTIAL,
        BODY,
        DEPENDENCY_ERROR,
        "path-value-secret",
        "query-secret",
        "cookie-secret",
    ] {
        assert!(!output.contains(secret), "leaked {secret}");
    }
    let events: Vec<Value> = output
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let timeouts: Vec<_> = events
        .iter()
        .map(|event| &event["fields"])
        .filter(|fields| fields["event"] == "rpc.client.timeout")
        .collect();
    assert_eq!(timeouts.len(), 2);
    assert_eq!(timeouts[0]["deadline_source"], "call");
    assert_eq!(timeouts[1]["deadline_source"], "local_deadline");
    for timeout in timeouts {
        assert_eq!(timeout["attempt"], 1);
        assert_eq!(timeout["trace_id"], "timeout-trace");
        assert_eq!(timeout["request_id"], "timeout");
    }
    let arrivals = arrivals.lock().unwrap();
    for (id, _, trust, parent, legacy_trace, outcome, http_status, grpc_code) in cases {
        let (failures, request_events): (Vec<_>, Vec<_>) = events
            .iter()
            .map(|event| &event["fields"])
            .filter(|fields| fields["request_id"] == id)
            .partition(|fields| fields["event"] == "rpc.business.failure");
        assert_eq!(failures.len(), usize::from(http_status >= 400));
        if let Some(fields) = failures.first() {
            let reason = if http_status == 403 {
                "invalid_reason"
            } else {
                "customer_not_in_catalog"
            };
            assert_eq!(fields["reason"], reason);
            assert_eq!(fields["trace_id"], request_events[0]["trace_id"]);
        }
        assert_eq!(
            request_events.len(),
            6,
            "extra or missing events for {id}: {request_events:?}"
        );
        let mut spans = Vec::new();
        let accepted = trust && parent == PARENT;
        let trace_id = legacy_trace.unwrap_or(if accepted { TRACE } else { id });
        let expected_state = accepted.then_some("test=kept");
        let mut previous_span = accepted.then_some(parent);
        let mut wire_trace = None;
        for service in ["http", "middle", "leaf"] {
            let records: Vec<_> = request_events
                .iter()
                .copied()
                .filter(|fields| fields["service"] == service)
                .collect();
            let [started, terminal] = records.as_slice() else {
                panic!("expected one start and one terminal for {id}/{service}, got {records:?}");
            };
            let prefix = if service == "http" {
                "http.request"
            } else {
                "rpc.method"
            };
            assert_eq!(started["event"], format!("{prefix}.started"));
            assert_eq!(terminal["event"], format!("{prefix}.{outcome}"));
            if service == "leaf" && http_status >= 400 {
                assert_eq!(failures[0]["span_id"], terminal["span_id"]);
            }
            if service == "leaf" && http_status == 403 {
                assert_eq!(terminal["business_reason"], "customer_not_authorized");
            } else {
                assert!(terminal.get("business_reason").is_none());
            }
            for field in ["request_id", "trace_id", "span_id", "parent_span_id"] {
                assert_eq!(started[field], terminal[field], "{id}/{service}/{field}");
            }
            assert_eq!(terminal["trace_id"], trace_id);
            assert!(terminal["elapsed_ms"].is_u64());
            assert_eq!(started["parent_span_id"].as_str(), previous_span);
            if service == "http" {
                assert_eq!(started["path"], "/orders/{id}");
                assert_eq!(terminal["status"], http_status);
            } else {
                assert_eq!(terminal["grpc_code"], grpc_code as i32);
                let (header, state) = &arrivals[&(id.to_owned(), service)];
                assert_eq!(state.as_deref(), expected_state);
                let wire_parent = remote_parent(header, state.as_deref()).unwrap();
                assert_eq!(wire_parent.span_id().to_string(), previous_span.unwrap());
                let wire_id = wire_parent.trace_id().to_string();
                if accepted {
                    assert_eq!(wire_id, TRACE);
                }
                assert_eq!(wire_trace.get_or_insert_with(|| wire_id.clone()), &wire_id);
            }
            let span = started["span_id"].as_str().unwrap();
            assert_eq!(span.len(), 16);
            assert_ne!(span, "0000000000000000");
            assert!(!spans.contains(&span));
            spans.push(span);
            previous_span = Some(span);
        }
    }
}
