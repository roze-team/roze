use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use anyhow::{ensure, Context as _};
use bytes::{Buf, BufMut, Bytes};
use http::{header, uri::PathAndQuery, StatusCode};
use prost::Message;
use prost_reflect::{
    DescriptorPool, DynamicMessage, FieldDescriptor, Kind, MessageDescriptor, MethodDescriptor,
};
use roze_config::{GatewayGrpcRouteConfig, GatewayUpstreamTlsConfig};
use roze_http::rest::{self, HttpResponse};
use serde_json::{Map, Value};
use tonic::{
    client::Grpc,
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity},
    Code, Status,
};

use super::{
    grpc_template::PathTemplate,
    grpc_upload::{self, GrpcUpload, UploadError},
    GatewayRuntime, SseBody, UpstreamError, UpstreamRequest,
};
use http_body_util::BodyExt as _;

#[derive(Debug)]
pub(super) struct GrpcRoute {
    method: MethodDescriptor,
    path: PathAndQuery,
    template: PathTemplate,
    captures: Vec<Vec<FieldDescriptor>>,
    body: BodyMapping,
    response_body: Option<FieldDescriptor>,
    channels: Mutex<HashMap<String, Channel>>,
}

impl GrpcRoute {
    pub(super) fn load(config: &GatewayGrpcRouteConfig, http_path: &str) -> anyhow::Result<Self> {
        let bytes = std::fs::read(&config.descriptor_set).with_context(|| {
            format!(
                "read Protobuf descriptors from {}",
                config.descriptor_set.display()
            )
        })?;
        let pool =
            DescriptorPool::decode(bytes.as_slice()).context("decode Protobuf descriptor set")?;
        let (service_name, method_name) = config
            .method
            .rsplit_once('.')
            .context("gRPC method must be a fully qualified Protobuf service and method")?;
        let service = pool
            .get_service_by_name(service_name)
            .with_context(|| format!("unknown gRPC service {service_name}"))?;
        let method = service
            .methods()
            .find(|method| method.name() == method_name)
            .with_context(|| format!("unknown gRPC method {}", config.method))?;
        Self::from_method(method, http_path, None)
    }

    pub(super) fn from_method(
        method: MethodDescriptor,
        http_path: &str,
        annotation: Option<(&str, &str)>,
    ) -> anyhow::Result<Self> {
        let path = format!("/{}/{}", method.parent_service().full_name(), method.name()).parse()?;
        let template = PathTemplate::parse(http_path)?;
        let mut captures = Vec::new();
        for name in template.fields() {
            let fields = field_path(method.input(), name)?;
            let field = fields.last().expect("nonempty Protobuf field path");
            ensure!(
                !field.is_list() && !field.is_map() && !matches!(field.kind(), Kind::Message(_)),
                "Protobuf path field {name} must be a scalar or enum"
            );
            ensure!(
                !captures.contains(&fields),
                "duplicate Protobuf path field {name}"
            );
            captures.push(fields);
        }
        let (body, response_body) =
            match annotation {
                None => (BodyMapping::Legacy, None),
                Some((request, response)) => {
                    let body = match request {
                        "" => BodyMapping::None,
                        "*" => BodyMapping::All,
                        field => BodyMapping::Field(
                            method
                                .input()
                                .get_field_by_name(field)
                                .with_context(|| format!("unknown HttpRule body field {field}"))?,
                        ),
                    };
                    let response =
                        if response.is_empty() {
                            None
                        } else {
                            Some(method.output().get_field_by_name(response).with_context(
                                || format!("unknown HttpRule response_body field {response}"),
                            )?)
                        };
                    (body, response)
                }
            };
        Ok(Self {
            method,
            path,
            template,
            captures,
            body,
            response_body,
            channels: Mutex::new(HashMap::new()),
        })
    }

    pub(super) fn specificity(&self) -> Vec<u8> {
        self.template.specificity()
    }

    pub(super) fn matches_path(&self, path: &str) -> bool {
        self.template.matches(path)
    }

    pub(super) fn is_client_streaming(&self) -> bool {
        self.method.is_client_streaming()
    }

    fn input_mapping(&self, request: &UpstreamRequest<'_>) -> anyhow::Result<InputMapping> {
        let descriptor = self.method.input();
        let mut parameters = Map::new();
        for (fields, value) in self
            .captures
            .iter()
            .zip(self.template.capture_values(request.incoming_path)?)
        {
            insert_parameter(&mut parameters, fields, &value)?;
        }
        for (name, value) in
            url::form_urlencoded::parse(request.query.unwrap_or_default().as_bytes())
        {
            let fields = field_path(descriptor.clone(), &name)?;
            match &self.body {
                BodyMapping::All => anyhow::bail!("HttpRule body * excludes query parameters"),
                BodyMapping::Field(field) => {
                    ensure!(fields[0] != *field, "query field overlaps the HTTP body")
                }
                _ => {}
            }
            insert_parameter(&mut parameters, &fields, &value)?;
        }
        Ok(InputMapping {
            descriptor,
            parameters,
            body: self.body.clone(),
        })
    }

    pub(super) async fn call(
        &self,
        base: &str,
        upstream: &UpstreamRequest<'_>,
        runtime: &GatewayRuntime,
        live_body: Option<rest::Body>,
    ) -> Result<HttpResponse, UpstreamError> {
        let context = upstream.context;
        let Ok(input) = self.input_mapping(upstream) else {
            return Ok(UploadError::Invalid.response());
        };
        let input_error = Arc::new(Mutex::new(None));
        let buffered = if live_body.is_some() {
            None
        } else {
            match input.encode_http(&upstream.body) {
                Ok(bytes) => Some(bytes),
                Err(error) => return Ok(error.response()),
            }
        };
        let timeout = context
            .remaining_timeout()
            .filter(|timeout| !timeout.is_zero())
            .ok_or(UpstreamError::Timeout)?;
        let deadline = tokio::time::Instant::now() + timeout;
        let channel = self
            .channel(base, upstream.service.tls.as_ref())
            .map_err(|error| {
                tracing::warn!(error = %error, "could not configure gRPC upstream transport");
                UpstreamError::Unavailable("gRPC upstream transport unavailable".to_string())
            })?;
        let streaming = self.method.is_server_streaming();
        let permit = if streaming || self.is_client_streaming() {
            runtime.try_acquire_stream_connection(upstream.route, upstream.service, "grpc")?
        } else {
            None
        };
        let mut grpc = Grpc::new(channel);
        let mut request = roze_rpc::rpc::client_request((), context, Default::default(), None);
        for (name, value) in upstream.headers {
            if name == header::AUTHORIZATION {
                if let Ok(value) = tonic::metadata::MetadataValue::try_from(value.as_bytes()) {
                    request.metadata_mut().insert("authorization", value);
                }
            }
        }
        let response = tokio::time::timeout_at(deadline, async {
            grpc.ready()
                .await
                .map_err(|_| Status::unavailable("gRPC upstream unavailable"))?;
            let response = if let Some(body) = live_body {
                let messages = grpc_upload::messages(
                    body,
                    runtime.request_body_limit_bytes,
                    input,
                    input_error.clone(),
                );
                let request = request.map(|()| messages);
                if streaming {
                    GrpcResponse::Streaming(
                        grpc.streaming(request, self.path.clone(), GrpcUpload)
                            .await?
                            .into_inner(),
                    )
                } else {
                    GrpcResponse::Unary(
                        grpc.client_streaming(request, self.path.clone(), GrpcUpload)
                            .await?
                            .into_inner(),
                    )
                }
            } else {
                let request = request.map(|()| buffered.expect("unary gRPC input"));
                if streaming {
                    GrpcResponse::Streaming(
                        grpc.server_streaming(request, self.path.clone(), GrpcBytes)
                            .await?
                            .into_inner(),
                    )
                } else {
                    GrpcResponse::Unary(
                        grpc.unary(request, self.path.clone(), GrpcBytes)
                            .await?
                            .into_inner(),
                    )
                }
            };
            Ok::<_, Status>(response)
        })
        .await
        .map_err(|_| UpstreamError::Timeout)?;

        if let Some(error) = *input_error.lock().expect("gRPC input error lock poisoned") {
            return Ok(error.response());
        }
        let bytes = match response {
            Ok(GrpcResponse::Unary(bytes)) => bytes,
            Ok(GrpcResponse::Streaming(mut response)) => {
                let descriptor = self.method.output();
                let field = self.response_body.clone();
                let stream = async_stream::try_stream! {
                    loop {
                        let message = tokio::time::timeout_at(deadline, response.message()).await
                            .map_err(|_| Status::deadline_exceeded("gRPC stream deadline elapsed"))??;
                        let Some(message) = message else { break };
                        let mut encoded = encode_response(descriptor.clone(), message, field.as_ref())
                            .map_err(|_| Status::internal("invalid Protobuf response from upstream"))?;
                        encoded.push(b'\n');
                        yield Bytes::from(encoded);
                    }
                };
                let idle_timeout = upstream
                    .route
                    .stream_idle_timeout
                    .or_else(|| {
                        upstream
                            .service
                            .stream_idle_timeout_ms
                            .map(std::time::Duration::from_millis)
                    })
                    .or(runtime.global_stream_idle_timeout);
                return Ok(http::Response::builder()
                    .header(header::CONTENT_TYPE, "application/x-ndjson")
                    .header(header::CACHE_CONTROL, "no-store")
                    .body(SseBody::new::<Status>(stream, idle_timeout, permit).boxed())
                    .expect("valid gRPC stream response"));
            }
            Err(status) if status.code() == Code::DeadlineExceeded => {
                return Err(UpstreamError::Timeout)
            }
            Err(status) => {
                let http = http_status(status.code());
                return Ok(rest::json_response(
                    http,
                    &serde_json::json!({ "code": status.code() as i32, "message": status.code().description() }),
                ));
            }
        };
        let output = encode_response(self.method.output(), bytes, self.response_body.as_ref())
            .map_err(|_| {
                UpstreamError::Protocol("invalid Protobuf response from upstream".to_string())
            })?;
        Ok(http::Response::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(rest::full_body(output))
            .expect("valid gRPC JSON response"))
    }

    fn channel(
        &self,
        base: &str,
        tls: Option<&GatewayUpstreamTlsConfig>,
    ) -> anyhow::Result<Channel> {
        let mut channels = self
            .channels
            .lock()
            .expect("gRPC gateway channel cache poisoned");
        if let Some(channel) = channels.get(base) {
            return Ok(channel.clone());
        }
        let channel = upstream_channel(base, tls)?;
        if channels.len() < 128 {
            channels.insert(base.to_string(), channel.clone());
        }
        Ok(channel)
    }
}

pub(super) fn upstream_channel(
    base: &str,
    tls: Option<&GatewayUpstreamTlsConfig>,
) -> anyhow::Result<Channel> {
    let url = reqwest::Url::parse(base).context("invalid gRPC upstream URL")?;
    ensure!(
        url.path() == "/" && url.query().is_none() && url.fragment().is_none(),
        "gRPC upstream must be an origin URL"
    );
    let mut endpoint = Endpoint::from_shared(base.to_string())?;
    if url.scheme() == "https" {
        let mut config = ClientTlsConfig::new().with_native_roots();
        if let Some(tls) = tls {
            for path in &tls.ca_files {
                config = config.ca_certificate(Certificate::from_pem(std::fs::read(path)?));
            }
            if let (Some(cert), Some(key)) = (&tls.client_cert_file, &tls.client_key_file) {
                config = config.identity(Identity::from_pem(
                    std::fs::read(cert)?,
                    std::fs::read(key)?,
                ));
            }
            if let Some(name) = &tls.server_name {
                config = config.domain_name(name);
            }
        }
        endpoint = endpoint.tls_config(config)?;
    } else {
        ensure!(
            url.scheme() == "http" && tls.is_none(),
            "gRPC upstream TLS requires an https:// URL"
        );
    }
    Ok(endpoint.connect_lazy())
}

enum GrpcResponse {
    Unary(Bytes),
    Streaming(tonic::Streaming<Bytes>),
}

#[derive(Debug, Clone)]
enum BodyMapping {
    Legacy,
    None,
    All,
    Field(FieldDescriptor),
}

pub(super) struct InputMapping {
    descriptor: MessageDescriptor,
    parameters: Map<String, Value>,
    body: BodyMapping,
}

impl InputMapping {
    pub(super) fn has_parameters(&self) -> bool {
        !self.parameters.is_empty()
    }

    pub(super) fn encode_http(&self, frame: &[u8]) -> Result<Bytes, UploadError> {
        let value = if frame.is_empty() {
            None
        } else {
            Some(serde_json::from_slice(frame).map_err(|_| UploadError::Invalid)?)
        };
        self.encode_json(value).map_err(|_| UploadError::Invalid)
    }

    fn encode_json(&self, value: Option<Value>) -> anyhow::Result<Bytes> {
        let mut input = match (&self.body, value) {
            (BodyMapping::None, Some(_)) => anyhow::bail!("HttpRule has no request body"),
            (BodyMapping::Field(field), Some(value)) => {
                Value::Object(Map::from_iter([(field.json_name().into(), value)]))
            }
            (_, Some(value)) => value,
            (_, None) => Value::Object(Map::new()),
        };
        if !self.parameters.is_empty() {
            let body = input
                .as_object_mut()
                .context("URL parameters require a JSON object")?;
            merge_parameters(&self.descriptor, body, &self.parameters)?;
        }
        let message = DynamicMessage::deserialize(self.descriptor.clone(), input)?;
        Ok(Bytes::from(message.encode_to_vec()))
    }
}

fn encode_response(
    descriptor: MessageDescriptor,
    bytes: Bytes,
    field: Option<&FieldDescriptor>,
) -> anyhow::Result<Vec<u8>> {
    let message = DynamicMessage::decode(descriptor, bytes)?;
    if let Some(field) = field {
        let options = prost_reflect::SerializeOptions::new().skip_default_fields(false);
        let value = message.serialize_with_options(serde_json::value::Serializer, &options)?;
        Ok(serde_json::to_vec(&value[field.json_name()])?)
    } else {
        Ok(serde_json::to_vec(&message)?)
    }
}

fn field_path(
    mut descriptor: MessageDescriptor,
    expression: &str,
) -> anyhow::Result<Vec<FieldDescriptor>> {
    let mut segments = expression.split('.').peekable();
    let mut result = Vec::new();
    while let Some(segment) = segments.next() {
        let field = descriptor
            .get_field_by_name(segment)
            .or_else(|| descriptor.get_field_by_json_name(segment))
            .with_context(|| format!("unknown Protobuf field {expression}"))?;
        if segments.peek().is_some() {
            ensure!(
                !field.is_list() && !field.is_map(),
                "invalid Protobuf field path {expression}"
            );
            let Kind::Message(nested) = field.kind() else {
                anyhow::bail!("invalid Protobuf field path {expression}");
            };
            descriptor = nested;
        }
        result.push(field);
    }
    Ok(result)
}

fn merge_parameters(
    descriptor: &MessageDescriptor,
    body: &mut Map<String, Value>,
    parameters: &Map<String, Value>,
) -> anyhow::Result<()> {
    for (name, parameter) in parameters {
        let field = descriptor
            .get_field_by_json_name(name)
            .context("unknown Protobuf field")?;
        let body_key = if body.contains_key(field.name()) {
            field.name()
        } else {
            name
        };
        match body.get_mut(body_key) {
            Some(Value::Object(child)) => {
                let (Kind::Message(nested), Value::Object(parameter)) = (field.kind(), parameter)
                else {
                    anyhow::bail!("field is present in the body and URL");
                };
                merge_parameters(&nested, child, parameter)?;
            }
            Some(_) => anyhow::bail!("field is present in the body and URL"),
            None => {
                body.insert(name.clone(), parameter.clone());
            }
        }
    }
    Ok(())
}

fn insert_parameter(
    mut parameters: &mut Map<String, Value>,
    fields: &[FieldDescriptor],
    raw: &str,
) -> anyhow::Result<()> {
    let (field, parents) = fields.split_last().context("empty Protobuf field path")?;
    for parent in parents {
        parameters = parameters
            .entry(parent.json_name())
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
            .context("overlapping URL parameters")?;
    }
    ensure!(
        !field.is_map() && !matches!(field.kind(), Kind::Message(_)),
        "structured fields require the JSON body"
    );
    let value = match field.kind() {
        Kind::Bool => Value::Bool(raw.parse()?),
        Kind::Enum(_) => raw
            .parse::<i32>()
            .map(Value::from)
            .unwrap_or_else(|_| Value::String(raw.into())),
        _ => Value::String(raw.into()),
    };
    if field.is_list() {
        let entry = parameters
            .entry(field.json_name())
            .or_insert_with(|| Value::Array(Vec::new()));
        entry
            .as_array_mut()
            .context("expected list-valued parameter")?
            .push(value);
    } else {
        ensure!(
            parameters.insert(field.json_name().into(), value).is_none(),
            "duplicate Protobuf path or query field"
        );
    }
    Ok(())
}

fn http_status(code: Code) -> StatusCode {
    match code {
        Code::Ok => StatusCode::OK,
        Code::InvalidArgument | Code::OutOfRange | Code::FailedPrecondition => {
            StatusCode::BAD_REQUEST
        }
        Code::Unauthenticated => StatusCode::UNAUTHORIZED,
        Code::PermissionDenied => StatusCode::FORBIDDEN,
        Code::NotFound => StatusCode::NOT_FOUND,
        Code::AlreadyExists | Code::Aborted => StatusCode::CONFLICT,
        Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
        Code::Unimplemented => StatusCode::NOT_IMPLEMENTED,
        Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        Code::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
        _ => StatusCode::BAD_GATEWAY,
    }
}

pub(super) struct GrpcBytes;

impl Codec for GrpcBytes {
    type Encode = Bytes;
    type Decode = Bytes;
    type Encoder = Self;
    type Decoder = Self;

    fn encoder(&mut self) -> Self::Encoder {
        Self
    }
    fn decoder(&mut self) -> Self::Decoder {
        Self
    }
}

impl Encoder for GrpcBytes {
    type Item = Bytes;
    type Error = Status;

    fn encode(&mut self, bytes: Bytes, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.put(bytes);
        Ok(())
    }
}

impl Decoder for GrpcBytes {
    type Item = Bytes;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
        Ok(Some(src.copy_to_bytes(src.remaining())))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        convert::Infallible,
        future::Future,
        pin::Pin,
        task::{Context, Poll},
    };

    use futures_util::stream;
    use prost_types::{
        field_descriptor_proto::Type, DescriptorProto, EnumDescriptorProto,
        EnumValueDescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
        MethodDescriptorProto, ServiceDescriptorProto,
    };
    use tower::ServiceExt as _;

    use super::*;

    #[derive(Clone)]
    struct StreamInput;

    impl tonic::server::NamedService for StreamInput {
        const NAME: &'static str = "grpc.health.v1.StreamInput";
    }

    impl tower::Service<http::Request<tonic::body::Body>> for StreamInput {
        type Response = http::Response<tonic::body::Body>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
            Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(GrpcBytes);
                let response = if request.uri().path().ends_with("/Echo") {
                    let echo = tower::service_fn(
                        |request: tonic::Request<tonic::Streaming<Bytes>>| async move {
                            Ok(tonic::Response::new(request.into_inner()))
                        },
                    );
                    grpc.streaming(echo, request).await
                } else {
                    let last = tower::service_fn(
                        |request: tonic::Request<tonic::Streaming<Bytes>>| async move {
                            let mut input = request.into_inner();
                            let mut last = Bytes::new();
                            while let Some(message) = input.message().await? {
                                last = message;
                            }
                            Ok(tonic::Response::new(last))
                        },
                    );
                    grpc.client_streaming(last, request).await
                };
                Ok(response)
            })
        }
    }

    #[tokio::test]
    async fn gateway_transcodes_json_through_a_real_grpc_service() {
        let (health, service) = tonic_health::server::health_reporter();
        health
            .set_service_status("orders", tonic_health::ServingStatus::Serving)
            .await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures_util::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        let server = tokio::spawn(async move {
            roze_grpc::transport::Server::builder()
                .serve_with_incoming(
                    roze_grpc::GrpcRouter::new(service).add_service(StreamInput),
                    incoming,
                )
                .await
                .unwrap();
        });

        let descriptor = tempfile::NamedTempFile::new().unwrap();
        let descriptors = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("health.proto".into()),
                package: Some("grpc.health.v1".into()),
                syntax: Some("proto3".into()),
                message_type: vec![
                    DescriptorProto {
                        name: Some("HealthCheckRequest".into()),
                        field: vec![FieldDescriptorProto {
                            name: Some("service".into()),
                            number: Some(1),
                            r#type: Some(Type::String as i32),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                    DescriptorProto {
                        name: Some("HealthCheckResponse".into()),
                        field: vec![FieldDescriptorProto {
                            name: Some("status".into()),
                            number: Some(1),
                            r#type: Some(Type::Enum as i32),
                            type_name: Some(
                                ".grpc.health.v1.HealthCheckResponse.ServingStatus".into(),
                            ),
                            ..Default::default()
                        }],
                        enum_type: vec![EnumDescriptorProto {
                            name: Some("ServingStatus".into()),
                            value: vec![
                                EnumValueDescriptorProto {
                                    name: Some("UNKNOWN".into()),
                                    number: Some(0),
                                    ..Default::default()
                                },
                                EnumValueDescriptorProto {
                                    name: Some("SERVING".into()),
                                    number: Some(1),
                                    ..Default::default()
                                },
                            ],
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                ],
                service: vec![
                    ServiceDescriptorProto {
                        name: Some("Health".into()),
                        method: ["Check", "Watch"]
                            .into_iter()
                            .map(|name| MethodDescriptorProto {
                                name: Some(name.into()),
                                input_type: Some(".grpc.health.v1.HealthCheckRequest".into()),
                                output_type: Some(".grpc.health.v1.HealthCheckResponse".into()),
                                server_streaming: Some(name == "Watch"),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    },
                    ServiceDescriptorProto {
                        name: Some("StreamInput".into()),
                        method: ["Last", "Echo"]
                            .into_iter()
                            .map(|name| MethodDescriptorProto {
                                name: Some(name.into()),
                                input_type: Some(".grpc.health.v1.HealthCheckRequest".into()),
                                output_type: Some(".grpc.health.v1.HealthCheckRequest".into()),
                                client_streaming: Some(true),
                                server_streaming: Some(name == "Echo"),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
        };
        std::fs::write(descriptor.path(), descriptors.encode_to_vec()).unwrap();
        let config = serde_json::from_value(serde_json::json!({
            "services": [{"name": "health", "upstream": upstream}],
            "request_body_limit_bytes": 1024,
            "routes": [
                {"path": "/service-health", "service": "health", "methods": ["POST"],
                 "grpc": {"descriptor_set": descriptor.path(), "method": "grpc.health.v1.Health.Check"}},
                {"path": "/service-health/{service}", "service": "health", "methods": ["POST"],
                 "grpc": {"descriptor_set": descriptor.path(), "method": "grpc.health.v1.Health.Check"}},
                {"path": "/watch-health", "service": "health", "methods": ["GET"], "max_stream_connections": 1,
                 "grpc": {"descriptor_set": descriptor.path(), "method": "grpc.health.v1.Health.Watch"}},
                {"path": "/last", "service": "health", "methods": ["POST"],
                 "grpc": {"descriptor_set": descriptor.path(), "method": "grpc.health.v1.StreamInput.Last"}},
                {"path": "/echo", "service": "health", "methods": ["POST"],
                 "grpc": {"descriptor_set": descriptor.path(), "method": "grpc.health.v1.StreamInput.Echo"}}
            ]
        })).unwrap();
        let gateway = crate::build_router(config, None);
        for (path, payload, expected) in [
            ("/service-health", r#"{"service":"orders"}"#, StatusCode::OK),
            (
                "/service-health",
                r#"{"service":"missing"}"#,
                StatusCode::NOT_FOUND,
            ),
            (
                "/service-health",
                r#"{"unknown":true}"#,
                StatusCode::BAD_REQUEST,
            ),
            ("/service-health?service=orders", "", StatusCode::OK),
            ("/service-health/%6Frders", "", StatusCode::OK),
            (
                "/service-health/orders?service=other",
                "",
                StatusCode::BAD_REQUEST,
            ),
        ] {
            let request = http::Request::post(path)
                .body(rest::full_body(payload))
                .unwrap();
            let response = gateway.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), expected);
            if expected == StatusCode::OK {
                assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
                let bytes = roze_http::body::to_bytes(response.into_body(), 1024)
                    .await
                    .unwrap();
                let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(json["status"], "SERVING");
            }
        }
        let watch = || {
            http::Request::get("/watch-health?service=orders")
                .body(rest::empty_body())
                .unwrap()
        };
        let response = gateway.clone().oneshot(watch()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/x-ndjson"
        );
        let mut body = response.into_body();
        let frame = tokio::time::timeout(std::time::Duration::from_secs(2), body.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            frame.into_data().unwrap(),
            Bytes::from_static(b"{\"status\":\"SERVING\"}\n")
        );
        assert_eq!(
            gateway.clone().oneshot(watch()).await.unwrap().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        drop(body);
        assert_eq!(
            gateway.clone().oneshot(watch()).await.unwrap().status(),
            StatusCode::OK
        );
        for (path, content_type, expected) in [
            ("/last", "application/json", "{\"service\":\"second\"}"),
            (
                "/echo",
                "application/x-ndjson",
                "{\"service\":\"first\"}\n{\"service\":\"second\"}\n",
            ),
        ] {
            let request = http::Request::post(path)
                .body(rest::full_body(
                    "{\"service\":\"first\"}\n{\"service\":\"second\"}\n",
                ))
                .unwrap();
            let response = gateway.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[header::CONTENT_TYPE], content_type);
            let response = roze_http::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            assert_eq!(response, expected);
        }
        for (data, expected) in [
            (
                Bytes::from_static(b"{\"service\":]"),
                StatusCode::BAD_REQUEST,
            ),
            (Bytes::from(vec![b' '; 1025]), StatusCode::PAYLOAD_TOO_LARGE),
        ] {
            let frames = stream::iter([Ok::<_, rest::BoxError>(hyper::body::Frame::data(data))]);
            let body = http_body_util::BodyExt::boxed(http_body_util::StreamBody::new(frames));
            let response = gateway
                .clone()
                .oneshot(http::Request::post("/last").body(body).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let gateway_server = tokio::spawn(
            rest::RestServer::new(addr, gateway)
                .with_http2()
                .serve_listener(listener, std::future::pending()),
        );
        let connection = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (mut client, connection) = hyper::client::conn::http2::handshake(
            hyper_util::rt::TokioExecutor::new(),
            hyper_util::rt::TokioIo::new(connection),
        )
        .await
        .unwrap();
        let connection = tokio::spawn(connection);
        let (upload, input) = tokio::sync::mpsc::channel(2);
        let frames = stream::unfold(input, |mut input| async {
            let data = input.recv().await?;
            Some((
                Ok::<_, rest::BoxError>(hyper::body::Frame::data(data)),
                input,
            ))
        });
        let body = http_body_util::BodyExt::boxed(http_body_util::StreamBody::new(frames));
        upload.send(Bytes::from_static(b"{\"serv")).await.unwrap();
        upload
            .send(Bytes::from_static(b"ice\": \"first\"}"))
            .await
            .unwrap();
        let request = http::Request::post(format!("http://{addr}/echo"))
            .body(body)
            .unwrap();
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            client.send_request(request),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.version(), http::Version::HTTP_2);
        let mut response = response.into_body();
        for expected in [
            b"{\"service\":\"first\"}\n".as_slice(),
            b"{\"service\":\"second\"}\n",
        ] {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(3), response.frame())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(frame.into_data().unwrap(), expected);
            if expected == b"{\"service\":\"first\"}\n" {
                upload
                    .send(Bytes::from_static(b"{\"service\":\"second\"}\n"))
                    .await
                    .unwrap();
            }
        }
        drop(upload);
        let tail = tokio::time::timeout(std::time::Duration::from_secs(3), response.collect())
            .await
            .unwrap()
            .unwrap()
            .to_bytes();
        assert!(tail.is_empty());
        connection.abort();
        gateway_server.abort();
        server.abort();
    }
}
