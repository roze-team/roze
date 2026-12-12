use std::{
    collections::HashMap,
    convert::Infallible,
    future::Future,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{stream, StreamExt as _};
use http_body::Frame;
use http_body_util::{BodyExt as _, StreamBody};
use rmcp::{
    model::{ClientJsonRpcMessage, GetExtensions, ServerJsonRpcMessage},
    transport::Transport,
    RoleServer, ServiceExt as _,
};
use roze_context::Context;
use roze_http::{
    body::{self, Bytes},
    http::{header, Method, StatusCode},
    rest::{self, BoxError, HttpResponse, IncomingRequest},
    Router,
};
use tokio::sync::mpsc;
use tower::service_fn;
use uuid::Uuid;

use super::{McpHttpConfig, McpToolServer, ToolRegistry};

type Sessions = Arc<Mutex<HashMap<Uuid, Session>>>;

/// Mount the MCP 2024-11-05 two-endpoint SSE transport alongside the normal MCP endpoint.
pub fn mount_legacy_sse(
    router: Router,
    sse_path: impl Into<String>,
    message_path: impl Into<String>,
    name: impl Into<String>,
    tools: ToolRegistry,
    config: McpHttpConfig,
) -> Router {
    let message_path = message_path.into();
    assert!(
        message_path.starts_with('/')
            && !message_path.starts_with("//")
            && !message_path.contains(['?', '#', '\r', '\n']),
        "legacy MCP message path must be a local route"
    );
    let transport = Arc::new(LegacySse {
        server: McpToolServer {
            name: name.into(),
            tools,
        },
        message_path: message_path.clone(),
        config,
        sessions: Arc::new(Mutex::new(HashMap::new())),
    });
    let sse = transport.clone();
    router
        .route_service(
            sse_path,
            service_fn(move |request| {
                let sse = sse.clone();
                async move { Ok::<_, Infallible>(sse.open(request)) }
            }),
        )
        .route_service(
            message_path,
            service_fn(move |request| {
                let transport = transport.clone();
                async move { Ok::<_, Infallible>(transport.post(request).await) }
            }),
        )
}

struct LegacySse {
    server: McpToolServer,
    message_path: String,
    config: McpHttpConfig,
    sessions: Sessions,
}

#[derive(Clone)]
struct Session {
    sender: mpsc::Sender<ClientJsonRpcMessage>,
    identity: Option<(String, Option<String>)>,
}

impl LegacySse {
    fn check_request(&self, request: &IncomingRequest, expected: Method) -> Option<HttpResponse> {
        if request.method() != expected {
            let mut response =
                rest::text_response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
            response.headers_mut().insert(
                header::ALLOW,
                expected.as_str().parse().expect("valid HTTP method"),
            );
            return Some(response);
        }
        let authority = request.uri().authority().cloned().or_else(|| {
            request
                .headers()
                .get(header::HOST)?
                .to_str()
                .ok()?
                .parse::<roze_http::http::uri::Authority>()
                .ok()
        });
        let allowed = self.config.allowed_hosts.is_empty()
            || authority.is_some_and(|authority| {
                self.config.allowed_hosts.iter().any(|host| {
                    host.eq_ignore_ascii_case(authority.as_str())
                        || host
                            .trim_matches(['[', ']'])
                            .eq_ignore_ascii_case(authority.host().trim_matches(['[', ']']))
                })
            });
        let origin_ok = request.headers().get(header::ORIGIN).is_none_or(|origin| {
            self.config
                .allowed_origins
                .iter()
                .any(|allowed| origin.as_bytes() == allowed.as_bytes())
        });
        if !allowed || !origin_ok {
            return Some(rest::text_response(
                StatusCode::FORBIDDEN,
                "legacy MCP host or origin is not allowed",
            ));
        }
        if self.config.cancellation_token.is_cancelled() {
            return Some(rest::text_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "legacy MCP endpoint is stopping",
            ));
        }
        None
    }

    fn open(&self, request: IncomingRequest) -> HttpResponse {
        if let Some(response) = self.check_request(&request, Method::GET) {
            return response;
        }
        let id = Uuid::new_v4();
        let (input_tx, input_rx) = mpsc::channel(16);
        let (output_tx, output_rx) = mpsc::channel(16);
        {
            let mut sessions = self
                .sessions
                .lock()
                .expect("legacy MCP session lock poisoned");
            if sessions.len() >= 128 {
                return rest::text_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "legacy MCP session limit reached",
                );
            }
            sessions.insert(
                id,
                Session {
                    sender: input_tx,
                    identity: identity(&request),
                },
            );
        }
        let registration = Registration {
            sessions: self.sessions.clone(),
            id,
        };
        let server = self.server.clone();
        let cancelled = self.config.cancellation_token.child_token();
        let transport = LegacyTransport {
            input: input_rx,
            output: Some(output_tx.clone()),
        };
        tokio::spawn(async move {
            let _registration = registration;
            let handshake = tokio::time::timeout(
                Duration::from_secs(15),
                server.serve_with_ct(transport, cancelled.clone()),
            );
            let running = tokio::select! {
                _ = output_tx.closed() => None,
                result = handshake => result.ok().and_then(Result::ok),
            };
            if let Some(running) = running {
                tokio::select! {
                    _ = output_tx.closed() => cancelled.cancel(),
                    _ = running.waiting() => {},
                }
            }
            cancelled.cancel();
        });
        let endpoint = Bytes::from(format!(
            "event: endpoint\ndata: {}?session_id={id}\n\n",
            self.message_path
        ));
        let keep_alive = self
            .config
            .sse_keep_alive
            .filter(|interval| !interval.is_zero());
        let events = stream::once(async move { Ok::<_, BoxError>(Frame::data(endpoint)) }).chain(
            stream::unfold(output_rx, move |mut receiver| async move {
                let message = if let Some(interval) = keep_alive {
                    match tokio::time::timeout(interval, receiver.recv()).await {
                        Ok(message) => message?,
                        Err(_) => {
                            return Some((
                                Ok(Frame::data(Bytes::from_static(b": ping\n\n"))),
                                receiver,
                            ))
                        }
                    }
                } else {
                    receiver.recv().await?
                };
                let frame = serde_json::to_string(&message)
                    .map(|data| {
                        Frame::data(Bytes::from(format!("event: message\ndata: {data}\n\n")))
                    })
                    .map_err(BoxError::new);
                Some((frame, receiver))
            }),
        );
        roze_http::http::Response::builder()
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-store")
            .body(http_body_util::BodyExt::boxed(StreamBody::new(events)))
            .expect("valid legacy MCP SSE response")
    }

    async fn post(&self, request: IncomingRequest) -> HttpResponse {
        if let Some(response) = self.check_request(&request, Method::POST) {
            return response;
        }
        let id = request
            .uri()
            .query()
            .unwrap_or_default()
            .split('&')
            .find_map(|entry| {
                entry
                    .strip_prefix("session_id=")
                    .and_then(|id| Uuid::parse_str(id).ok())
            });
        let session = id.and_then(|id| {
            self.sessions
                .lock()
                .expect("legacy MCP session lock poisoned")
                .get(&id)
                .cloned()
        });
        let Some(session) = session.filter(|session| session.identity == identity(&request)) else {
            return rest::text_response(StatusCode::NOT_FOUND, "legacy MCP session not found");
        };
        let (parts, body) = request.into_parts();
        let bytes = match body::to_bytes(body, self.config.max_request_body_bytes).await {
            Ok(bytes) => bytes,
            Err(body::BodyError::LengthLimitExceeded { .. }) => {
                return rest::text_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "legacy MCP message is too large",
                )
            }
            Err(_) => {
                return rest::text_response(
                    StatusCode::BAD_REQUEST,
                    "could not read legacy MCP message",
                )
            }
        };
        let Ok(mut message) = serde_json::from_slice::<ClientJsonRpcMessage>(&bytes) else {
            return rest::text_response(StatusCode::BAD_REQUEST, "invalid MCP JSON-RPC message");
        };
        if let ClientJsonRpcMessage::Request(request) = &mut message {
            request.request.extensions_mut().insert(parts);
        }
        match session.sender.try_send(message) {
            Ok(()) => rest::text_response(StatusCode::ACCEPTED, "Accepted"),
            Err(mpsc::error::TrySendError::Full(_)) => rest::text_response(
                StatusCode::TOO_MANY_REQUESTS,
                "legacy MCP request queue is full",
            ),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                rest::text_response(StatusCode::NOT_FOUND, "legacy MCP session not found")
            }
        }
    }
}

fn identity(request: &IncomingRequest) -> Option<(String, Option<String>)> {
    request
        .extensions()
        .get::<Context>()?
        .auth()
        .map(|auth| (auth.subject, auth.tenant))
}

struct Registration {
    sessions: Sessions,
    id: Uuid,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.sessions
            .lock()
            .expect("legacy MCP session lock poisoned")
            .remove(&self.id);
    }
}

struct LegacyTransport {
    input: mpsc::Receiver<ClientJsonRpcMessage>,
    output: Option<mpsc::Sender<ServerJsonRpcMessage>>,
}

impl Transport<RoleServer> for LegacyTransport {
    type Error = io::Error;

    fn send(
        &mut self,
        item: ServerJsonRpcMessage,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        let output = self.output.clone();
        async move {
            output
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::BrokenPipe, "legacy MCP session closed")
                })?
                .send(item)
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "legacy MCP session closed"))
        }
    }

    async fn receive(&mut self) -> Option<ClientJsonRpcMessage> {
        self.input.recv().await
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        self.output.take();
        self.input.close();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use roze_context::AuthContext;
    use tower::ServiceExt as _;

    #[tokio::test]
    async fn legacy_client_initializes_and_receives_responses_on_the_sse_connection() {
        let auth = |tenant: &str| {
            Context::background().with_auth(AuthContext {
                subject: "operator".into(),
                roles: Vec::new(),
                tenant: Some(tenant.into()),
            })
        };
        let router = mount_legacy_sse(
            Router::new(),
            "/sse",
            "/messages",
            "legacy",
            ToolRegistry::new(),
            McpHttpConfig::default(),
        );
        let request = roze_http::http::Request::get("/sse")
            .header(header::HOST, "localhost")
            .extension(auth("first"))
            .body(rest::empty_body())
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/event-stream"
        );
        let mut events = response.into_body();
        let first = events.frame().await.unwrap().unwrap().into_data().unwrap();
        let endpoint = std::str::from_utf8(&first)
            .unwrap()
            .lines()
            .nth(1)
            .unwrap()
            .strip_prefix("data: ")
            .unwrap();
        let other_tenant = roze_http::http::Request::post(endpoint)
            .header(header::HOST, "localhost")
            .extension(auth("second"))
            .body(rest::empty_body())
            .unwrap();
        assert_eq!(
            router.clone().oneshot(other_tenant).await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        for message in [
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"legacy-client","version":"1"}}}"#,
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#,
        ] {
            let request = roze_http::http::Request::post(endpoint)
                .header(header::HOST, "localhost")
                .extension(auth("first"))
                .body(rest::full_body(message))
                .unwrap();
            assert_eq!(
                router.clone().oneshot(request).await.unwrap().status(),
                StatusCode::ACCEPTED
            );
        }
        for id in [1, 2] {
            let event = tokio::time::timeout(Duration::from_secs(2), events.frame())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap();
            let data = std::str::from_utf8(&event)
                .unwrap()
                .lines()
                .nth(1)
                .unwrap()
                .strip_prefix("data: ")
                .unwrap();
            let value: serde_json::Value = serde_json::from_str(data).unwrap();
            assert_eq!(value["id"], id);
            assert!(value["result"].is_object(), "{value}");
            if id == 1 {
                assert_eq!(value["result"]["protocolVersion"], "2024-11-05");
            }
        }
    }
}
