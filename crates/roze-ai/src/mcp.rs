//! Serve application-registered Roze AI tools over MCP Streamable HTTP.

use std::{convert::Infallible, sync::Arc, time::Duration};

use http_body_util::BodyExt;
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ErrorData,
        Implementation, ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig,
        Tool,
    },
    service::RequestContext,
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpService,
    },
    RoleServer, ServerHandler,
};
use roze_context::Context;
use roze_http::{
    http::request::Parts,
    rest::{BoxError, IncomingRequest},
    Router,
};
use serde_json::Value;
use tower::{service_fn, ServiceExt as _};

use crate::{AiError, ToolCall, ToolRegistry};

mod legacy_sse;
pub use legacy_sse::mount_legacy_sse;

pub use rmcp::transport::streamable_http_server::StreamableHttpServerConfig as McpHttpConfig;

/// Mount an MCP endpoint and use the Roze request's authenticated context for tool authorization.
pub fn mount(
    router: Router,
    path: impl Into<String>,
    name: impl Into<String>,
    tools: ToolRegistry,
    config: McpHttpConfig,
) -> Router {
    let server = McpToolServer {
        name: name.into(),
        tools,
    };
    let service = StreamableHttpService::new(
        move || Ok(server.clone()),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    router.route_service(
        path,
        service_fn(move |request: IncomingRequest| {
            let service = service.clone();
            async move {
                let response = service.oneshot(request).await?;
                Ok::<_, Infallible>(response.map(|body| {
                    body.map_err(|error| BoxError::new(std::io::Error::other(error.to_string())))
                        .boxed()
                }))
            }
        }),
    )
}

#[derive(Clone)]
struct McpToolServer {
    name: String,
    tools: ToolRegistry,
}

impl ServerHandler for McpToolServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new(self.name.clone(), env!("CARGO_PKG_VERSION")),
        )
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        request: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let context = request_context(&request);
        let tools = self
            .tools
            .definitions()
            .into_iter()
            .filter(|tool| context.has_permissions(&tool.required_permissions))
            .filter_map(|tool| {
                let Value::Object(schema) = tool.parameters else {
                    return None;
                };
                Some(Tool::new(tool.name, tool.description, schema))
            })
            .collect();
        Ok(ListToolsResult::with_all_items(tools))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        rpc: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let context = request_context(&rpc);
        let default_timeout = Duration::from_secs(30);
        let timeout = context
            .remaining_timeout()
            .map_or(default_timeout, |time| time.min(default_timeout));
        let context = context.with_timeout(timeout);
        let call = ToolCall::new(
            context.request_id(),
            request.name.into_owned(),
            Value::Object(request.arguments.unwrap_or_default()),
        );
        let result = tokio::select! {
            _ = rpc.ct.cancelled() => Err(AiError::Cancelled),
            result = tokio::time::timeout(timeout, self.tools.invoke(&context, &call)) => {
                result.unwrap_or(Err(AiError::DeadlineExceeded))
            }
        };
        let response = match result {
            Ok(output) if output.is_object() => CallToolResult::structured(output),
            Ok(output) => CallToolResult::success(vec![ContentBlock::text(output.to_string())]),
            Err(AiError::PermissionDenied(_) | AiError::ToolNotFound(_)) => {
                return Err(ErrorData::invalid_params("tool is unavailable", None))
            }
            Err(AiError::Cancelled) => {
                CallToolResult::error(vec![ContentBlock::text("tool call cancelled")])
            }
            Err(AiError::DeadlineExceeded) => {
                CallToolResult::error(vec![ContentBlock::text("tool call timed out")])
            }
            Err(_) => CallToolResult::error(vec![ContentBlock::text("tool call failed")]),
        };
        Ok(response.into())
    }
}

fn request_context(request: &RequestContext<RoleServer>) -> Context {
    request
        .extensions
        .get::<Parts>()
        .and_then(|parts| parts.extensions.get::<Context>())
        .cloned()
        .unwrap_or_else(Context::background)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Tool as RozeTool, ToolDefinition};
    use roze_http::{
        body,
        http::{Request, StatusCode},
    };

    struct PrivateTool;

    #[async_trait::async_trait]
    impl RozeTool for PrivateTool {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition::new(
                "lookup",
                "Look up a record",
                serde_json::json!({"type": "object"}),
            )
            .with_permissions(["records.read"])
        }

        async fn invoke(&self, _context: &Context, arguments: Value) -> Result<Value, AiError> {
            Ok(serde_json::json!({"query": arguments}))
        }
    }

    #[tokio::test]
    async fn mcp_router_uses_permissions_on_each_http_request() {
        let mut tools = ToolRegistry::new();
        tools.register(PrivateTool).unwrap();
        let mut config = McpHttpConfig::default();
        config.legacy_session_mode = false;
        config.json_response = true;
        let router = mount(Router::new(), "/mcp", "test", tools, config);
        let authorized = Context::background().with_permissions(["records.read"]);
        for (method, params, context, expected) in [
            ("tools/list", Value::Null, Context::background(), false),
            ("tools/list", Value::Null, authorized.clone(), true),
            (
                "tools/call",
                serde_json::json!({"name":"lookup", "arguments":{"id":1}}),
                Context::background(),
                false,
            ),
            (
                "tools/call",
                serde_json::json!({"name":"lookup", "arguments":{"id":1}}),
                authorized,
                true,
            ),
        ] {
            let payload =
                serde_json::json!({"jsonrpc":"2.0", "id":1, "method":method, "params":params});
            let request = Request::post("/mcp")
                .header("host", "localhost")
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .header("mcp-protocol-version", "2025-11-25")
                .extension(context)
                .body(body::full(payload.to_string()))
                .unwrap();
            let response = router.clone().oneshot(request).await.unwrap();
            let status = response.status();
            let bytes = body::to_bytes(response.into_body(), 16 * 1024)
                .await
                .unwrap();
            assert_eq!(
                status,
                StatusCode::OK,
                "{}",
                String::from_utf8_lossy(&bytes)
            );
            let json: Value = serde_json::from_slice(&bytes).unwrap();
            let accessible = if method == "tools/list" {
                !json["result"]["tools"].as_array().unwrap().is_empty()
            } else {
                json["result"]["structuredContent"]["query"]["id"] == 1
            };
            assert_eq!(accessible, expected, "{json}");
        }
    }
}
