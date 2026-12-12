use std::{fmt::Write as _, fs, path::Path};

use anyhow::{ensure, Context as _};

use super::*;

pub(crate) fn write(spec: &ApiSpec, out: &Path, package: Option<&str>) -> anyhow::Result<()> {
    let service = lower_camel(&spec.service);
    let mut parts = service.chars();
    let first = parts
        .next()
        .context("Swift SDK requires an API service name")?;
    let default_name = format!("{}{}SDK", first.to_ascii_uppercase(), parts.as_str());
    let package = package.unwrap_or(&default_name);
    ensure!(
        !package.is_empty() && identifier(package) == package,
        "Swift package name must be a Swift identifier"
    );
    let source = render(spec)?;
    let plan = crate::generator::plan::GenerationPlan::prepare_component(out)?;
    let sources = plan.staged().join("Sources").join(package);
    fs::create_dir_all(&sources)?;
    let name = swift_string(package);
    fs::write(
        plan.staged().join("Package.swift"),
        format!(
            "// swift-tools-version: 5.9\nimport PackageDescription\n\nlet package = Package(\n    name: {name},\n    platforms: [.iOS(.v15), .macOS(.v12)],\n    products: [.library(name: {name}, targets: [{name}])],\n    targets: [.target(name: {name})]\n)\n"
        ),
    )?;
    fs::write(sources.join("Client.swift"), source)?;
    plan.commit()
}

fn render(spec: &ApiSpec) -> anyhow::Result<String> {
    let mut output = include_str!("swift_runtime.swift").to_owned();
    let mut names = [
        "APIClient",
        "APIClientError",
        "JSONValue",
        "JSONEncoder",
        "JSONDecoder",
        "String",
        "Data",
        "Decodable",
        "Encodable",
        "Codable",
        "Sendable",
        "CodingKey",
        "Error",
        "URL",
        "URLComponents",
        "URLRequest",
        "URLQueryItem",
        "URLSession",
        "URLSessionWebSocketTask",
        "HTTPURLResponse",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect::<HashSet<_>>();
    for model in &spec.types {
        ensure!(
            names.insert(identifier(&model.name)),
            "duplicate Swift model name {}",
            model.name
        );
        render_model(&mut output, spec, model)?;
    }
    output.push_str("\npublic extension APIClient {\n");
    let mut handlers = HashSet::new();
    for route in &spec.rest_routes {
        let name = identifier(&lower_camel(&resolved_handler_name(route)));
        ensure!(
            handlers.insert(name.clone()),
            "duplicate Swift endpoint name {name}"
        );
        render_route(&mut output, spec, route, &name)?;
    }
    output.push_str("}\n");
    Ok(output)
}

fn render_model(output: &mut String, spec: &ApiSpec, model: &TypeDef) -> anyhow::Result<()> {
    let name = identifier(&model.name);
    // Reference types support recursive Protobuf-style and REST model definitions.
    writeln!(output, "\npublic final class {name}: Codable, Sendable {{")?;
    let mut names = HashSet::new();
    let fields = expanded_client_fields(spec, model)
        .into_iter()
        .map(|field| {
            let property = identifier(&field.name);
            ensure!(
                names.insert(property.clone()),
                "duplicate Swift property {}.{}",
                name,
                field.name
            );
            let wire = field
                .json_name
                .clone()
                .unwrap_or_else(|| field_wire_name(field));
            let mut ty = swift_type(spec, &field.ty);
            if field_is_optional(field) && !ty.ends_with('?') {
                ty.push('?');
            }
            Ok((property, wire, ty))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    for (property, _, ty) in &fields {
        writeln!(output, "    public let {property}: {ty}")?;
    }
    let params = fields
        .iter()
        .map(|(property, _, ty)| {
            let default = if ty.ends_with('?') { " = nil" } else { "" };
            format!("{property}: {ty}{default}")
        })
        .collect::<Vec<_>>()
        .join(", ");
    writeln!(output, "    public init({params}) {{")?;
    for (property, _, _) in &fields {
        writeln!(output, "        self.{property} = {property}")?;
    }
    writeln!(output, "    }}")?;
    if !fields.is_empty() {
        writeln!(output, "    private enum CodingKeys: String, CodingKey {{")?;
        for (property, wire, _) in &fields {
            writeln!(output, "        case {property} = {}", swift_string(wire))?;
        }
        writeln!(output, "    }}")?;
    }
    writeln!(output, "}}")?;
    Ok(())
}

fn render_route(
    output: &mut String,
    spec: &ApiSpec,
    route: &RestRoute,
    name: &str,
) -> anyhow::Result<()> {
    let model = spec
        .types
        .iter()
        .find(|ty| ty.name == route.request)
        .with_context(|| format!("missing Swift request model {}", route.request))?;
    let fields = expanded_client_fields(spec, model);
    let request_type = identifier(&model.name);
    let default = if fields.is_empty() { " = .init()" } else { "" };
    let idempotency = route_uses_idempotency(spec, route) && !route.websocket;
    let key = if idempotency {
        ", idempotencyKey: String"
    } else {
        ""
    };
    let no_content = !route.documents_response_body()
        || matches!(route.method, HttpMethod::Head)
        || route.response == "EmptyResp";
    let response = if route.websocket {
        "URLSessionWebSocketTask".into()
    } else if no_content {
        "Void".into()
    } else if route.maud {
        "String".into()
    } else {
        swift_type(spec, &route.response)
    };
    let async_suffix = if route.websocket { "" } else { " async" };
    writeln!(output, "    func {name}(_ request: {request_type}{default}{key}, headers: [String: String] = [:]){async_suffix} throws -> {response} {{")?;
    let path = rest::full_route_path_for_openapi(spec, route);
    let mut segments = Vec::new();
    for segment in path.trim_start_matches('/').split('/') {
        if let Some(parameter) = segment
            .strip_prefix('{')
            .and_then(|s| s.strip_suffix('}'))
            .or_else(|| segment.strip_prefix(':'))
        {
            let field = fields
                .iter()
                .find(|field| {
                    normalize_ident(&field_wire_name(field)) == normalize_ident(parameter)
                })
                .with_context(|| {
                    format!("missing Swift path field {parameter} in {}", route.request)
                })?;
            segments.push(format!(
                "try Self.pathParameter(request.{})",
                identifier(&field.name)
            ));
        } else {
            segments.push(format!("Self.pathSegment({})", swift_string(segment)));
        }
    }
    writeln!(
        output,
        "        let path = \"/\" + [{}].joined(separator: \"/\")",
        segments.join(", ")
    )?;
    let query_only = route.websocket
        || matches!(
            route.method,
            HttpMethod::Get | HttpMethod::Head | HttpMethod::Delete
        );
    let fields_with_source = fields
        .into_iter()
        .map(|field| {
            let source = match resolve_field_source(field, route) {
                FieldSource::Form if query_only => FieldSource::Query,
                source => source,
            };
            (field, source)
        })
        .collect::<Vec<_>>();
    ensure!(
        !fields_with_source
            .iter()
            .any(|(_, source)| *source == FieldSource::Json)
            || !fields_with_source
                .iter()
                .any(|(_, source)| *source == FieldSource::Form),
        "Swift endpoint {name} cannot mix JSON and form fields in one HTTP body"
    );
    let mut arguments = Vec::new();
    for (source, parameter, ty) in [
        (FieldSource::Query, "query", "[URLQueryItem]"),
        (FieldSource::Header, "headers", "[String: String]"),
        (FieldSource::Json, "json", "[String: JSONValue]"),
        (FieldSource::Form, "form", "[URLQueryItem]"),
    ] {
        if route.websocket && matches!(source, FieldSource::Json | FieldSource::Form) {
            continue;
        }
        let selected = fields_with_source
            .iter()
            .filter(|(_, actual)| *actual == source)
            .map(|(field, _)| *field)
            .collect::<Vec<_>>();
        if selected.is_empty() && !(source == FieldSource::Header && idempotency) {
            if source == FieldSource::Header {
                arguments.push("headers: headers".into());
            }
            continue;
        }
        let (variable, initial) = match source {
            FieldSource::Header => ("requestHeaders", "headers"),
            FieldSource::Json => (parameter, "[:]"),
            _ => (parameter, "[]"),
        };
        writeln!(output, "        var {variable}: {ty} = {initial}")?;
        for field in selected {
            let wire = swift_string(&field_wire_name(field));
            let property = identifier(&field.name);
            match source {
                FieldSource::Json => writeln!(output, "        json[{wire}] = try Self.value(request.{property})")?,
                FieldSource::Header => writeln!(output, "        {variable}[{wire}] = try Self.wireString(Self.value(request.{property}))")?,
                _ => writeln!(output, "        try Self.append({wire}, value: request.{property}, to: &{variable})")?,
            }
        }
        if source == FieldSource::Header && idempotency {
            writeln!(output, "        guard !idempotencyKey.isEmpty else {{ throw APIClientError.missingIdempotencyKey }}")?;
            writeln!(
                output,
                "        {variable}[\"Idempotency-Key\"] = idempotencyKey"
            )?;
        }
        arguments.push(format!("{parameter}: {variable}"));
    }
    if route.websocket {
        arguments.push("websocket: true".into());
    }
    writeln!(
        output,
        "        let operation = try buildRequest(method: {}, path: path, {})",
        swift_string(http_method(&route.method)),
        arguments.join(", ")
    )?;
    if route.websocket {
        output.push_str("        let task = session.webSocketTask(with: operation)\n        task.resume()\n        return task\n");
    } else if no_content {
        writeln!(
            output,
            "        _ = try await send(operation, expectedStatus: {})",
            route.responses.status()
        )?;
    } else {
        writeln!(
            output,
            "        let data = try await send(operation, expectedStatus: {})",
            route.responses.status()
        )?;
        if route.maud {
            output.push_str("        return String(decoding: data, as: UTF8.self)\n");
        } else {
            writeln!(
                output,
                "        return try Self.decode({response}.self, from: data)"
            )?;
        }
    }
    writeln!(output, "    }}\n")?;
    Ok(())
}

fn swift_type(spec: &ApiSpec, raw: &str) -> String {
    let ty = raw.trim();
    if let Some(inner) = ty.strip_prefix('*').or_else(|| generic_inner(ty, "Option")) {
        let ty = swift_type(spec, inner);
        return if ty.ends_with('?') {
            ty
        } else {
            format!("{ty}?")
        };
    }
    if let Some(inner) = ty
        .strip_prefix("[]")
        .or_else(|| generic_inner(ty, "Vec"))
        .or_else(|| generic_inner(ty, "Array"))
    {
        return format!("[{}]", swift_type(spec, inner));
    }
    if let Some((_, value)) = map_key_value_types(ty) {
        return format!("[String: {}]", swift_type(spec, value));
    }
    match ty {
        "String" | "string" => "String".into(),
        "bool" | "boolean" => "Bool".into(),
        "int8" | "i8" => "Int8".into(),
        "int16" | "i16" => "Int16".into(),
        "int32" | "i32" => "Int32".into(),
        "int" | "int64" | "i64" => "Int64".into(),
        "byte" | "uint8" | "u8" => "UInt8".into(),
        "uint16" | "u16" => "UInt16".into(),
        "uint32" | "u32" => "UInt32".into(),
        "uint" | "uint64" | "u64" => "UInt64".into(),
        "float32" | "f32" => "Float".into(),
        "float" | "float64" | "double" | "f64" => "Double".into(),
        "bytes" => "[UInt8]".into(),
        _ if spec.types.iter().any(|model| model.name == ty) => identifier(ty),
        _ => "JSONValue".into(),
    }
}

fn identifier(raw: &str) -> String {
    let mut result = raw
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect::<String>();
    if result.is_empty()
        || result.starts_with(|ch: char| ch.is_ascii_digit())
        || matches!(
            result.as_str(),
            "_" | "associatedtype"
                | "class"
                | "deinit"
                | "enum"
                | "extension"
                | "fileprivate"
                | "func"
                | "import"
                | "init"
                | "inout"
                | "internal"
                | "let"
                | "open"
                | "operator"
                | "private"
                | "protocol"
                | "public"
                | "rethrows"
                | "static"
                | "struct"
                | "subscript"
                | "typealias"
                | "var"
                | "break"
                | "case"
                | "catch"
                | "continue"
                | "default"
                | "defer"
                | "do"
                | "else"
                | "fallthrough"
                | "for"
                | "guard"
                | "if"
                | "in"
                | "repeat"
                | "return"
                | "switch"
                | "throw"
                | "where"
                | "while"
                | "as"
                | "Any"
                | "false"
                | "is"
                | "nil"
                | "self"
                | "Self"
                | "super"
                | "throws"
                | "true"
                | "try"
                | "await"
                | "async"
                | "actor"
                | "Type"
                | "Protocol"
                | "CodingKeys"
        )
    {
        result.insert(0, '_');
    }
    result
}

fn swift_string(raw: &str) -> String {
    let mut result = String::from("\"");
    for ch in raw.chars() {
        match ch {
            '\\' => result.push_str("\\\\"),
            '"' => result.push_str("\\\""),
            ch if ch.is_control() => {
                write!(result, "\\u{{{:x}}}", ch as u32).expect("write to a string")
            }
            ch => result.push(ch),
        }
    }
    result.push('"');
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packages_swift_models_and_routes_for_ios() {
        let spec = crate::parser::parse_api(
            r#"
syntax = "v1"

type ItemReq {
    ID string `path:"id"`
    Tags []string `query:"tags,optional"`
    Session string `header:"X-Session"`
    DisplayName *string `json:"display_name,optional"`
}
type Item {
    Name string `json:"name"`
    Count int64 `json:"count"`
}

service catalog-api {
    @handler UpdateItem
    patch /items/:id (ItemReq) returns (Item)
}
"#,
        )
        .unwrap();
        let fixture = tempfile::tempdir().unwrap();
        let out = fixture.path().join("sdk");
        write(&spec, &out, Some("CatalogSDK")).unwrap();
        let package = fs::read_to_string(out.join("Package.swift")).unwrap();
        assert!(package.contains(".iOS(.v15)"));
        let client = fs::read_to_string(out.join("Sources/CatalogSDK/Client.swift")).unwrap();
        for expected in [
            "func updateItem(_ request: ItemReq",
            "try Self.pathParameter(request.ID)",
            "try Self.append(\"tags\", value: request.Tags",
            "requestHeaders[\"X-Session\"]",
            "json[\"display_name\"]",
            "public let DisplayName: String?",
            "public let Count: Int64",
            "try Self.decode(Item.self, from: data)",
        ] {
            assert!(client.contains(expected), "missing {expected}");
        }
    }
}
