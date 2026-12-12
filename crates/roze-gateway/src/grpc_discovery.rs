use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
    time::Duration,
};

use anyhow::{bail, ensure, Context as _};
use bytes::Bytes;
use futures_util::stream;
use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage, MethodDescriptor, Value};
use roze_config::{GatewayService, GovernanceConfig};
use tonic::{client::Grpc, transport::Channel, Code, Request, Status};

use super::{
    compile_routes,
    grpc::{upstream_channel, GrpcBytes, GrpcRoute},
    CompiledRoute,
};

const V1: &str = "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo";
const V1_ALPHA: &str = "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo";

pub(super) async fn discover(
    services: &HashMap<String, GatewayService>,
    governance: Option<&GovernanceConfig>,
    timeout: Duration,
) -> anyhow::Result<Vec<CompiledRoute>> {
    let mut routes = Vec::new();
    let mut seen = BTreeSet::new();
    let mut services: Vec<_> = services
        .values()
        .filter(|service| service.grpc_discovery_prefix.is_some())
        .collect();
    services.sort_by(|a, b| a.name.cmp(&b.name));
    for service in services {
        let prefix = service
            .grpc_discovery_prefix
            .as_deref()
            .unwrap_or_default()
            .trim_end_matches('/');
        let channel = upstream_channel(&service.upstream, service.tls.as_ref())?;
        let timeout = service
            .timeout_ms
            .map(Duration::from_millis)
            .unwrap_or(timeout);
        let pool = tokio::time::timeout(timeout, descriptor_pool(channel))
            .await
            .with_context(|| {
                format!("gRPC reflection timed out for service '{}'", service.name)
            })??;
        for binding in http_bindings(&pool)? {
            let path = format!("{prefix}{}", binding.path);
            let key = (binding.verb.clone(), path.clone());
            ensure!(
                seen.insert(key),
                "duplicate reflected {} route {path}",
                binding.verb
            );
            let methods = if binding.verb == "*" {
                Vec::new()
            } else {
                vec![binding.verb]
            };
            let route = serde_json::from_value(
                serde_json::json!({"path": path, "service": service.name, "methods": methods}),
            )?;
            let mut compiled = compile_routes(vec![route], governance)?
                .pop()
                .context("could not compile reflected gateway route")?;
            compiled.grpc = Some(Arc::new(GrpcRoute::from_method(
                binding.method,
                &compiled.path,
                Some((&binding.body, &binding.response_body)),
            )?));
            routes.push(compiled);
        }
    }
    routes.sort_by_cached_key(|route| (route.sort_key(), route.methods.is_empty()));
    Ok(routes)
}

async fn descriptor_pool(channel: Channel) -> anyhow::Result<DescriptorPool> {
    let mut client = Grpc::new(channel);
    let mut api = V1;
    let list = || reflection_request::Request::ListServices(String::new());
    let names = match reflect(&mut client, api, list()).await {
        Err(error) if error.code() == Code::Unimplemented => {
            api = V1_ALPHA;
            reflect(&mut client, api, list()).await?
        }
        response => response?,
    };
    let reflection_response::Response::Services(names) = names else {
        bail!("gRPC reflection did not return its service list");
    };
    ensure!(
        names.services.len() <= 128,
        "gRPC reflection returned too many services"
    );
    let mut files = BTreeMap::new();
    let mut total_size = 0;
    for service in names.services {
        if service.name.starts_with("grpc.reflection.") {
            continue;
        }
        let response = reflect(
            &mut client,
            api,
            reflection_request::Request::FileContainingSymbol(service.name),
        )
        .await?;
        let reflection_response::Response::Descriptors(descriptors) = response else {
            bail!("gRPC reflection did not return a descriptor");
        };
        for bytes in descriptors.files {
            // Preserve unknown fields such as google.api.http when assembling the descriptor set.
            let name = FileName::decode(bytes.as_slice())?.name;
            ensure!(!name.is_empty(), "reflected descriptor has no file name");
            if let Some(previous) = files.get(&name) {
                ensure!(
                    previous == &bytes,
                    "conflicting reflected descriptor {name}"
                );
            } else {
                total_size += bytes.len();
                ensure!(
                    total_size <= 16 * 1024 * 1024,
                    "reflected descriptor set exceeds 16 MiB"
                );
                files.insert(name, bytes);
            }
        }
    }
    let encoded = DescriptorFiles {
        files: files.into_values().collect(),
    }
    .encode_to_vec();
    Ok(DescriptorPool::decode(encoded.as_slice())?)
}

async fn reflect(
    client: &mut Grpc<Channel>,
    api: &'static str,
    request: reflection_request::Request,
) -> Result<reflection_response::Response, Status> {
    client
        .ready()
        .await
        .map_err(|_| Status::unavailable("gRPC reflection upstream unavailable"))?;
    let bytes = Bytes::from(
        ReflectionRequest {
            request: Some(request),
        }
        .encode_to_vec(),
    );
    let mut replies = client
        .streaming(
            Request::new(stream::iter([bytes])),
            http::uri::PathAndQuery::from_static(api),
            GrpcBytes,
        )
        .await?
        .into_inner();
    let bytes = replies
        .message()
        .await?
        .ok_or_else(|| Status::internal("missing gRPC reflection response"))?;
    match ReflectionResponse::decode(bytes)
        .map_err(|_| Status::internal("invalid gRPC reflection response"))?
        .response
    {
        Some(reflection_response::Response::Error(error)) => Err(Status::new(
            Code::from_i32(error.code),
            "gRPC reflection rejected the request",
        )),
        Some(response) => Ok(response),
        None => Err(Status::internal("missing gRPC reflection response body")),
    }
}

struct Binding {
    verb: String,
    path: String,
    method: MethodDescriptor,
    body: String,
    response_body: String,
}

fn http_bindings(pool: &DescriptorPool) -> anyhow::Result<Vec<Binding>> {
    let Some(extension) = pool.get_extension_by_name("google.api.http") else {
        return Ok(Vec::new());
    };
    let mut bindings = Vec::new();
    for service in pool.services() {
        for method in service.methods() {
            let options = method.options();
            if options.has_extension(&extension) {
                let value = options.get_extension(&extension);
                if let Value::Message(rule) = value.as_ref() {
                    collect_bindings(rule, &method, &mut bindings)?;
                }
            }
        }
    }
    Ok(bindings)
}

fn collect_bindings(
    rule: &DynamicMessage,
    method: &MethodDescriptor,
    bindings: &mut Vec<Binding>,
) -> anyhow::Result<()> {
    let body = string_field(rule, "body").unwrap_or_default();
    let response_body = string_field(rule, "response_body").unwrap_or_default();
    for (field, verb) in [
        ("get", "GET"),
        ("put", "PUT"),
        ("post", "POST"),
        ("delete", "DELETE"),
        ("patch", "PATCH"),
    ] {
        if let Some(path) = string_field(rule, field) {
            ensure!(path.starts_with('/'), "HttpRule path must begin with /");
            bindings.push(Binding {
                verb: verb.into(),
                path,
                method: method.clone(),
                body: body.clone(),
                response_body: response_body.clone(),
            });
        }
    }
    if rule.has_field_by_name("custom") {
        if let Some(Value::Message(custom)) = rule.get_field_by_name("custom").as_deref() {
            let verb = string_field(custom, "kind").context("custom HttpRule method is empty")?;
            let path = string_field(custom, "path").context("custom HttpRule path is empty")?;
            ensure!(path.starts_with('/'), "HttpRule path must begin with /");
            http::Method::from_bytes(verb.as_bytes()).context("invalid custom HttpRule method")?;
            bindings.push(Binding {
                verb,
                path,
                method: method.clone(),
                body,
                response_body,
            });
        }
    }
    if let Some(Value::List(additional)) = rule.get_field_by_name("additional_bindings").as_deref()
    {
        for value in additional {
            if let Value::Message(rule) = value {
                collect_bindings(rule, method, bindings)?;
            }
        }
    }
    Ok(())
}

fn string_field(message: &DynamicMessage, name: &str) -> Option<String> {
    match message.get_field_by_name(name).as_deref() {
        Some(Value::String(value)) if !value.is_empty() => Some(value.clone()),
        _ => None,
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct ReflectionRequest {
    #[prost(oneof = "reflection_request::Request", tags = "4, 7")]
    request: Option<reflection_request::Request>,
}

mod reflection_request {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Request {
        #[prost(string, tag = "4")]
        FileContainingSymbol(String),
        #[prost(string, tag = "7")]
        ListServices(String),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct ReflectionResponse {
    #[prost(oneof = "reflection_response::Response", tags = "4, 6, 7")]
    response: Option<reflection_response::Response>,
}

mod reflection_response {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub(super) enum Response {
        #[prost(message, tag = "4")]
        Descriptors(super::DescriptorFiles),
        #[prost(message, tag = "6")]
        Services(super::Services),
        #[prost(message, tag = "7")]
        Error(super::ReflectionError),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct Services {
    #[prost(message, repeated, tag = "1")]
    services: Vec<FileName>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct DescriptorFiles {
    #[prost(bytes, repeated, tag = "1")]
    files: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct FileName {
    #[prost(string, tag = "1")]
    name: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ReflectionError {
    #[prost(int32, tag = "1")]
    code: i32,
}

#[cfg(test)]
mod tests {
    use std::{
        convert::Infallible,
        future::Future,
        pin::Pin,
        task::{Context, Poll},
    };
    use tonic::{
        body::Body,
        server::{Grpc as GrpcServer, NamedService, StreamingService},
        Response, Streaming,
    };
    use tower::{Service, ServiceExt as _};

    use super::*;

    #[derive(Clone)]
    struct ReflectionMock(Arc<Vec<Vec<u8>>>);

    impl NamedService for ReflectionMock {
        const NAME: &'static str = "grpc.reflection.v1alpha.ServerReflection";
    }

    impl Service<http::Request<Body>> for ReflectionMock {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<Body>) -> Self::Future {
            let handler = self.clone();
            Box::pin(
                async move { Ok(GrpcServer::new(GrpcBytes).streaming(handler, request).await) },
            )
        }
    }

    impl StreamingService<Bytes> for ReflectionMock {
        type Response = Bytes;
        type ResponseStream = stream::Once<std::future::Ready<Result<Bytes, Status>>>;
        type Future =
            Pin<Box<dyn Future<Output = Result<Response<Self::ResponseStream>, Status>> + Send>>;

        fn call(&mut self, request: Request<Streaming<Bytes>>) -> Self::Future {
            let files = self.0.clone();
            Box::pin(async move {
                let bytes = request
                    .into_inner()
                    .message()
                    .await?
                    .ok_or_else(|| Status::invalid_argument("missing request"))?;
                let request = ReflectionRequest::decode(bytes)
                    .map_err(|_| Status::invalid_argument("invalid reflection request"))?;
                let response = match request.request {
                    Some(reflection_request::Request::ListServices(_)) => {
                        reflection_response::Response::Services(Services {
                            services: vec![FileName {
                                name: "grpc.health.v1.Health".into(),
                            }],
                        })
                    }
                    Some(reflection_request::Request::FileContainingSymbol(_)) => {
                        reflection_response::Response::Descriptors(DescriptorFiles {
                            files: (*files).clone(),
                        })
                    }
                    None => return Err(Status::invalid_argument("missing reflection request")),
                };
                let bytes = Bytes::from(
                    ReflectionResponse {
                        response: Some(response),
                    }
                    .encode_to_vec(),
                );
                Ok(Response::new(stream::once(std::future::ready(Ok(bytes)))))
            })
        }
    }

    #[tokio::test]
    async fn discovers_http_annotations_through_v1alpha_reflection_and_routes_real_requests() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("annotations.proto"),
            r#"
syntax = "proto3";
package google.api;
import "google/protobuf/descriptor.proto";
message CustomHttpPattern { string kind = 1; string path = 2; }
message HttpRule {
  oneof pattern { string get = 2; string post = 4; CustomHttpPattern custom = 8; }
  string body = 7;
  repeated HttpRule additional_bindings = 11;
  string response_body = 12;
}
extend google.protobuf.MethodOptions { HttpRule http = 72295728; }
"#,
        )
        .unwrap();
        let health_proto = directory.path().join("health.proto");
        std::fs::write(&health_proto, r#"
syntax = "proto3";
package grpc.health.v1;
import "annotations.proto";
message HealthCheckRequest { string service = 1; }
message HealthCheckResponse { enum ServingStatus { UNKNOWN = 0; SERVING = 1; } ServingStatus status = 1; }
service Health { rpc Check(HealthCheckRequest) returns (HealthCheckResponse) {
  option (google.api.http) = {
    get: "/health/{service}"
    additional_bindings: { post: "/health/{service}" }
    additional_bindings: {
      custom: { kind: "REPORT" path: "/v1/{service=projects/*/objects/**}:inspect" }
      response_body: "status"
    }
    additional_bindings: { post: "/health:check" body: "service" response_body: "status" }
  };
} }
"#).unwrap();
        let mut compiler = protox::Compiler::new([directory.path()]).unwrap();
        compiler
            .include_imports(true)
            .open_file(&health_proto)
            .unwrap();
        let files = DescriptorFiles::decode(compiler.encode_file_descriptor_set().as_slice())
            .unwrap()
            .files;
        let (health, handler) = tonic_health::server::health_reporter();
        health
            .set_service_status("orders", tonic_health::ServingStatus::Serving)
            .await;
        health
            .set_service_status(
                "projects/acme/objects/one%2Ftwo/nested",
                tonic_health::ServingStatus::Serving,
            )
            .await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = format!("http://{}", listener.local_addr().unwrap());
        let incoming = stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        let server = tokio::spawn(async move {
            let routes =
                roze_grpc::GrpcRouter::new(ReflectionMock(Arc::new(files))).add_service(handler);
            roze_grpc::transport::Server::builder()
                .serve_with_incoming(routes, incoming)
                .await
                .unwrap();
        });
        let config = serde_json::from_value(serde_json::json!({"services": [{"name":"health", "upstream":upstream, "grpc_discovery_prefix":"/reflected"}]})).unwrap();
        let gateway = crate::build_router(config, None);
        gateway.discover_grpc_routes().await.unwrap();
        for (method, path, request_body, expected) in [
            (
                "GET",
                "/reflected/health/orders",
                "",
                r#"{"status":"SERVING"}"#,
            ),
            (
                "POST",
                "/reflected/health/orders",
                "",
                r#"{"status":"SERVING"}"#,
            ),
            (
                "REPORT",
                "/reflected/v1/projects/acme/objects/one%2Ftwo/nested:inspect",
                "",
                r#""SERVING""#,
            ),
            (
                "POST",
                "/reflected/health:check",
                r#""orders""#,
                r#""SERVING""#,
            ),
        ] {
            let request = http::Request::builder()
                .method(method)
                .uri(path)
                .body(roze_http::rest::full_body(request_body))
                .unwrap();
            let response = gateway.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), http::StatusCode::OK);
            let body = roze_http::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            assert_eq!(body, expected);
        }
        server.abort();
    }
}
