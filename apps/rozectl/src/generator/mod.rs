pub mod ai;
pub mod client;
pub mod model;
pub mod native;
mod plan;
pub mod rest;
pub mod rpc;
pub mod search;
pub mod types;

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, Context};

use crate::parser::{ApiSpec, HttpMethod, RpcMethod};

const ROZE_GIT_URL: &str = "https://github.com/roze-team/roze.git";
const ROZE_GIT_REV: &str = env!("ROZE_GIT_REV");
const REST_ROZE_CRATES: [&str; 24] = [
    "roze-config",
    "roze-error",
    "roze-health",
    "roze-http",
    "roze-log",
    "roze-metrics",
    "roze-middleware",
    "roze-rate-limit",
    "roze-jwt",
    "roze-cache",
    "roze-context",
    "roze-db",
    "roze-mq",
    "roze-nats",
    "roze-openapi",
    "roze-query",
    "roze-report",
    "roze-result",
    "roze-service",
    "roze-storage",
    "roze-transaction",
    "roze-transaction-sql",
    "roze-validation",
    "roze-rpc",
];

const RPC_ROZE_CRATES: [&str; 24] = [
    "roze-config",
    "roze-context",
    "roze-db",
    "roze-mongo",
    "roze-error",
    "roze-grpc",
    "roze-health",
    "roze-jwt",
    "roze-log",
    "roze-middleware",
    "roze-rate-limit",
    "roze-cache",
    "roze-mq",
    "roze-nats",
    "roze-result",
    "roze-query",
    "roze-report",
    "roze-rpc",
    "roze-service",
    "roze-storage",
    "roze-trace",
    "roze-transaction",
    "roze-transaction-sql",
    "roze-validation",
];

const STREAM_ROZE_CRATES: [&str; 7] = [
    "roze-config",
    "roze-kafka",
    "roze-log",
    "roze-mq",
    "roze-service",
    "roze-shutdown",
    "roze-validation",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProjectKind {
    Rest,
    Rpc,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RpcClientBinding {
    name: String,
    dep_name: String,
    crate_name: String,
    path: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedRpcClient {
    pub name: String,
    pub dependency_name: String,
    pub path: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenerateMode {
    Create,
    Update,
    Force,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DependencySource {
    Git,
    Path,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StreamBroker {
    #[default]
    Memory,
    Rdkafka,
    RdkafkaCmake,
    RustNative,
}

impl StreamBroker {
    const fn provider_name(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Rdkafka => "rdkafka",
            Self::RdkafkaCmake => "rdkafka-cmake",
            Self::RustNative => "rust-native",
        }
    }

    const fn runtime_provider_name(self) -> &'static str {
        match self {
            Self::RdkafkaCmake => "rdkafka",
            broker => broker.provider_name(),
        }
    }

    const fn cargo_feature(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Rdkafka => "rdkafka",
            Self::RdkafkaCmake => "rdkafka-cmake",
            Self::RustNative => "rskafka",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GenerateOptions {
    pub mode: GenerateMode,
    pub dependency_source: DependencySource,
}

impl GenerateOptions {
    pub const fn new(mode: GenerateMode, dependency_source: DependencySource) -> Self {
        Self {
            mode,
            dependency_source,
        }
    }
}

#[derive(Debug, Clone)]
pub enum GeneratorCommand {
    ApiGenerate {
        api: PathBuf,
        out: PathBuf,
        options: GenerateOptions,
    },
    ApiNew {
        name: String,
        out: PathBuf,
        options: GenerateOptions,
    },
    RpcGenerate {
        api: PathBuf,
        out: PathBuf,
        options: GenerateOptions,
    },
    RpcNew {
        name: String,
        out: PathBuf,
        options: GenerateOptions,
    },
    ModelGenerate {
        schema: PathBuf,
        out: PathBuf,
        options: GenerateOptions,
        format: model::ModelFormat,
        orm: model::ModelOrm,
    },
    ModelInspect {
        table: String,
        schema: Option<String>,
        db_url: String,
        db_kind: model::InspectDatabaseKind,
        sample_size: u64,
        out: PathBuf,
        options: GenerateOptions,
        orm: model::ModelOrm,
    },
}

impl GeneratorCommand {
    pub fn key(&self) -> &'static str {
        match self {
            Self::ApiGenerate { .. } => "api.generate",
            Self::ApiNew { .. } => "api.new",
            Self::RpcGenerate { .. } => "rpc.generate",
            Self::RpcNew { .. } => "rpc.new",
            Self::ModelGenerate { .. } => "model.generate",
            Self::ModelInspect { .. } => "model.inspect",
        }
    }

    /// The application-owned project directory targeted by this command.
    pub fn output_dir(&self) -> &Path {
        match self {
            Self::ApiGenerate { out, .. }
            | Self::ApiNew { out, .. }
            | Self::RpcGenerate { out, .. }
            | Self::RpcNew { out, .. }
            | Self::ModelGenerate { out, .. }
            | Self::ModelInspect { out, .. } => out,
        }
    }

    fn with_out(mut self, next_out: PathBuf) -> Self {
        match &mut self {
            Self::ApiGenerate { out, .. }
            | Self::ApiNew { out, .. }
            | Self::RpcGenerate { out, .. }
            | Self::RpcNew { out, .. }
            | Self::ModelGenerate { out, .. }
            | Self::ModelInspect { out, .. } => {
                *out = next_out;
            }
        }
        self
    }
}

pub type GeneratorHandler = fn(GeneratorCommand) -> anyhow::Result<()>;

/// Versioned, compile-time extension contract for rozectl generators.
///
/// Extensions receive an immutable command snapshot, run in registration
/// order before generation and reverse order afterwards, and own only files
/// they create outside rozectl's `@generated` artifacts.
pub const GENERATOR_EXTENSION_API_VERSION: u32 = 1;

pub struct GeneratorExtensionContext<'a> {
    pub api_version: u32,
    pub command: &'a GeneratorCommand,
}

pub trait GeneratorExtension: Send + Sync {
    fn name(&self) -> &'static str;

    fn before_generate(&self, _context: &GeneratorExtensionContext<'_>) -> anyhow::Result<()> {
        Ok(())
    }

    fn after_generate(
        &self,
        _context: &GeneratorExtensionContext<'_>,
        _succeeded: bool,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

struct GeneratorEntry {
    key: &'static str,
    handler: GeneratorHandler,
}

const GENERATOR_ENTRIES: &[GeneratorEntry] = &[
    GeneratorEntry {
        key: "api.generate",
        handler: api_generate_handler,
    },
    GeneratorEntry {
        key: "api.new",
        handler: api_new_handler,
    },
    GeneratorEntry {
        key: "rpc.generate",
        handler: rpc_generate_handler,
    },
    GeneratorEntry {
        key: "rpc.new",
        handler: rpc_new_handler,
    },
    GeneratorEntry {
        key: "model.generate",
        handler: model_generate_handler,
    },
    GeneratorEntry {
        key: "model.inspect",
        handler: model_inspect_handler,
    },
];

#[derive(Default)]
pub struct GeneratorRegistry {
    handlers: std::collections::BTreeMap<&'static str, GeneratorHandler>,
    extensions: Vec<Arc<dyn GeneratorExtension>>,
}

impl GeneratorRegistry {
    pub fn new() -> Self {
        let mut registry = Self::default();
        for entry in GENERATOR_ENTRIES {
            registry.register(entry.key, entry.handler);
        }
        registry
    }

    pub fn register(&mut self, key: &'static str, handler: GeneratorHandler) {
        self.handlers.insert(key, handler);
    }

    pub fn register_extension<E>(&mut self, extension: E)
    where
        E: GeneratorExtension + 'static,
    {
        self.extensions.push(Arc::new(extension));
    }

    pub fn dispatch(&self, command: GeneratorCommand) -> anyhow::Result<()> {
        let key = command.key();
        let handler = self
            .handlers
            .get(key)
            .ok_or_else(|| anyhow::anyhow!("no generator registered for `{key}`"))?;
        let context = GeneratorExtensionContext {
            api_version: GENERATOR_EXTENSION_API_VERSION,
            command: &command,
        };
        for extension in &self.extensions {
            extension.before_generate(&context).with_context(|| {
                format!(
                    "generator extension `{}` failed before `{key}`",
                    extension.name()
                )
            })?;
        }
        let result = handler(command.clone());
        let succeeded = result.is_ok();
        for extension in self.extensions.iter().rev() {
            extension
                .after_generate(&context, succeeded)
                .with_context(|| {
                    format!(
                        "generator extension `{}` failed after `{key}`",
                        extension.name()
                    )
                })?;
        }
        result
    }
}

pub fn registry() -> GeneratorRegistry {
    GeneratorRegistry::new()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiffStatus {
    Added,
    Modified,
    Deleted,
}

impl DiffStatus {
    fn marker(self) -> &'static str {
        match self {
            Self::Added => "A",
            Self::Modified => "M",
            Self::Deleted => "D",
        }
    }
}

#[derive(Debug)]
struct DiffWorkspace {
    root: PathBuf,
}

impl DiffWorkspace {
    fn new(target: &Path) -> anyhow::Result<Self> {
        let parent = target
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let root = parent.join(format!(".rozectl-diff-{nanos}"));
        fs::create_dir_all(&root)
            .with_context(|| format!("failed to create diff workspace {}", root.display()))?;
        Ok(Self { root })
    }

    fn output_path(&self, target: &Path) -> PathBuf {
        let name = target
            .file_name()
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| std::ffi::OsStr::new("project"));
        self.root.join(name)
    }
}

impl Drop for DiffWorkspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

pub fn diff_project(
    target: &Path,
    command: GeneratorCommand,
    registry: &GeneratorRegistry,
) -> anyhow::Result<String> {
    let workspace = DiffWorkspace::new(target)?;
    let generated = workspace.output_path(target);
    if target.exists() {
        copy_dir_recursive(target, &generated)?;
    }
    registry.dispatch(command.with_out(generated.clone()))?;
    render_project_diff(target, &generated)
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> anyhow::Result<()> {
    if !src.exists() {
        return Ok(());
    }
    if src.is_file() {
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(src, dst)
            .with_context(|| format!("failed to copy {} to {}", src.display(), dst.display()))?;
        return Ok(());
    }

    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src).with_context(|| format!("failed to read {}", src.display()))? {
        let entry = entry?;
        let path = entry.path();
        if should_skip_diff_path(&path) {
            continue;
        }
        let next_dst = dst.join(entry.file_name());
        if path.is_dir() {
            copy_dir_recursive(&path, &next_dst)?;
        } else if path.is_file() {
            fs::copy(&path, &next_dst).with_context(|| {
                format!(
                    "failed to copy {} to {}",
                    path.display(),
                    next_dst.display()
                )
            })?;
        }
    }
    Ok(())
}

fn render_project_diff(before: &Path, after: &Path) -> anyhow::Result<String> {
    let before_files = collect_files(before)?;
    let after_files = collect_files(after)?;
    let mut paths = BTreeSet::new();
    paths.extend(before_files.keys().cloned());
    paths.extend(after_files.keys().cloned());

    let mut lines = Vec::new();
    for path in paths {
        let status = match (before_files.get(&path), after_files.get(&path)) {
            (None, Some(_)) => Some(DiffStatus::Added),
            (Some(_), None) => Some(DiffStatus::Deleted),
            (Some(before_path), Some(after_path)) => {
                if files_equal(before_path, after_path)? {
                    None
                } else {
                    Some(DiffStatus::Modified)
                }
            }
            (None, None) => None,
        };
        if let Some(status) = status {
            lines.push(format!("{} {}", status.marker(), path.display()));
        }
    }

    if lines.is_empty() {
        Ok(String::new())
    } else {
        lines.push(String::new());
        Ok(lines.join("\n"))
    }
}

fn collect_files(root: &Path) -> anyhow::Result<BTreeMap<PathBuf, PathBuf>> {
    let mut files = BTreeMap::new();
    if !root.exists() {
        return Ok(files);
    }
    collect_files_inner(root, root, &mut files)?;
    Ok(files)
}

fn collect_files_inner(
    root: &Path,
    current: &Path,
    files: &mut BTreeMap<PathBuf, PathBuf>,
) -> anyhow::Result<()> {
    if should_skip_diff_path(current) {
        return Ok(());
    }
    if current.is_file() {
        let relative = current
            .strip_prefix(root)
            .with_context(|| format!("failed to relativize {}", current.display()))?
            .to_path_buf();
        files.insert(relative, current.to_path_buf());
        return Ok(());
    }
    if !current.is_dir() {
        return Ok(());
    }
    for entry in
        fs::read_dir(current).with_context(|| format!("failed to read {}", current.display()))?
    {
        let entry = entry?;
        collect_files_inner(root, &entry.path(), files)?;
    }
    Ok(())
}

fn files_equal(left: &Path, right: &Path) -> anyhow::Result<bool> {
    let left = fs::read(left).with_context(|| format!("failed to read {}", left.display()))?;
    let right = fs::read(right).with_context(|| format!("failed to read {}", right.display()))?;
    Ok(left == right)
}

fn should_skip_diff_path(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return false;
    };
    name == ".git"
        || name == "target"
        || name.starts_with(".rozectl-diff-")
        || name.starts_with(".rozectl-plan-")
}

pub fn template(name: &str) -> anyhow::Result<String> {
    match name {
        "api" => Ok(api_template("demo")),
        "rpc" => Ok(rpc_template("demo")),
        "model" => Ok(
            "model User {\n  table: users\n  primary: id\n  cache: true\n  cache_key: id,username\n  field id ObjectId\n  field username String\n}\n"
                .to_string(),
        ),
        other => bail!("unknown template `{other}`; expected api, rpc or model"),
    }
}

pub fn init_templates(out: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(out).with_context(|| format!("failed to create {}", out.display()))?;
    fs::write(out.join("api.api"), template("api")?)?;
    fs::write(out.join("rpc.api"), template("rpc")?)?;
    fs::write(out.join("model.model"), template("model")?)?;
    Ok(())
}

pub fn write_service_markdown_doc(api: &Path, out: &Path, force: bool) -> anyhow::Result<()> {
    write_api_markdown_doc_with(api, out, force, render_service_markdown_doc)
}

pub fn write_ai_context_markdown_doc(api: &Path, out: &Path, force: bool) -> anyhow::Result<()> {
    write_api_markdown_doc_with(api, out, force, render_ai_context_markdown_doc)
}

pub fn write_mock_server_project(api: &Path, out: &Path, force: bool) -> anyhow::Result<()> {
    if out.exists() && !force {
        bail!(
            "{} already exists; pass --force to overwrite mock server files",
            out.display()
        );
    }

    let source = read_api_source(api)?;
    let spec = crate::parser::parse_api(&source)
        .with_context(|| format!("failed to parse api file {}", api.display()))?;
    validate_project_kind(&spec, ProjectKind::Rest)?;

    fs::create_dir_all(out.join("src"))
        .with_context(|| format!("failed to create {}", out.join("src").display()))?;
    fs::write(out.join("Cargo.toml"), render_mock_cargo_toml(&spec))
        .with_context(|| format!("failed to write {}", out.join("Cargo.toml").display()))?;
    fs::write(out.join("src/main.rs"), render_mock_main(&spec))
        .with_context(|| format!("failed to write {}", out.join("src/main.rs").display()))?;
    fs::write(out.join("README.md"), render_mock_readme(&spec, api))
        .with_context(|| format!("failed to write {}", out.join("README.md").display()))?;
    Ok(())
}

pub fn write_http_smoke_test_project(
    api: &Path,
    out: &Path,
    base_url: &str,
    _force: bool,
) -> anyhow::Result<()> {
    let source = read_api_source(api)?;
    let spec = crate::parser::parse_api(&source)
        .with_context(|| format!("failed to parse api file {}", api.display()))?;
    validate_project_kind(&spec, ProjectKind::Rest)?;

    fs::create_dir_all(out.join("tests"))
        .with_context(|| format!("failed to create {}", out.join("tests").display()))?;
    fs::write(
        out.join("Cargo.toml"),
        render_http_smoke_test_cargo_toml(&spec),
    )
    .with_context(|| format!("failed to write {}", out.join("Cargo.toml").display()))?;
    fs::write(
        out.join("tests/http_smoke.rs"),
        render_http_smoke_tests(&spec, base_url),
    )
    .with_context(|| {
        format!(
            "failed to write {}",
            out.join("tests/http_smoke.rs").display()
        )
    })?;
    fs::write(
        out.join("tests/multi_service_smoke.rs"),
        render_multi_service_smoke_tests(),
    )
    .with_context(|| {
        format!(
            "failed to write {}",
            out.join("tests/multi_service_smoke.rs").display()
        )
    })?;
    write_application_owned_file(
        &out.join("tests/fixtures.rs"),
        &render_http_smoke_fixtures(),
    )?;
    write_application_owned_file(
        &out.join("tests/assertions.rs"),
        &render_http_smoke_assertions(),
    )?;
    fs::write(
        out.join("README.md"),
        render_http_smoke_test_readme(&spec, api, base_url),
    )
    .with_context(|| format!("failed to write {}", out.join("README.md").display()))?;
    Ok(())
}

fn write_application_owned_file(path: &Path, content: &str) -> anyhow::Result<()> {
    if path.exists() {
        return Ok(());
    }
    fs::write(path, content).with_context(|| format!("failed to write {}", path.display()))
}

pub fn write_stream_worker_project(
    api: &Path,
    out: &Path,
    options: GenerateOptions,
) -> anyhow::Result<()> {
    write_stream_worker_project_with_broker(api, out, options, StreamBroker::Memory)
}

pub fn write_stream_worker_project_with_broker(
    api: &Path,
    out: &Path,
    options: GenerateOptions,
    broker: StreamBroker,
) -> anyhow::Result<()> {
    let source = read_api_source(api)?;
    let spec = crate::parser::parse_api(&source)
        .with_context(|| format!("failed to parse api file {}", api.display()))?;
    if spec.rpc_methods.is_empty() {
        bail!(
            "{} has no rpc methods to map to stream topics",
            api.display()
        );
    }

    let plan = plan::GenerationPlan::prepare(out, options.mode)?;
    write_stream_worker_project_in_place(&spec, api, plan.staged(), out, options, broker)?;
    format_new_project_rust(plan.staged(), options.mode)?;
    plan.commit()?;
    register_workspace_member(out)?;
    Ok(())
}

fn write_stream_worker_project_in_place(
    spec: &ApiSpec,
    api: &Path,
    out: &Path,
    logical_out: &Path,
    options: GenerateOptions,
    broker: StreamBroker,
) -> anyhow::Result<()> {
    ensure_output(out, options.mode)?;
    fs::create_dir_all(out.join("src/config"))
        .with_context(|| format!("failed to create {}", out.join("src/config").display()))?;
    fs::create_dir_all(out.join("src/stream"))
        .with_context(|| format!("failed to create {}", out.join("src/stream").display()))?;
    fs::create_dir_all(out.join("src/types"))
        .with_context(|| format!("failed to create {}", out.join("src/types").display()))?;

    write_stream_cargo_toml(spec, out, logical_out, options, broker)?;
    fs::write(
        out.join("README.md"),
        render_stream_readme(spec, api, broker),
    )
    .with_context(|| format!("failed to write {}", out.join("README.md").display()))?;
    write_preserved(
        &out.join("config.yaml"),
        render_stream_config_yaml(spec, broker),
        options.mode,
    )?;
    fs::write(out.join("src/main.rs"), render_stream_main(spec))
        .with_context(|| format!("failed to write {}", out.join("src/main.rs").display()))?;
    write_preserved(
        &out.join("src/config/mod.rs"),
        render_stream_config_rs(),
        options.mode,
    )?;
    fs::write(
        out.join("src/types/mod.rs"),
        types::render_types(&spec.types),
    )
    .with_context(|| format!("failed to write {}", out.join("src/types/mod.rs").display()))?;
    fs::write(out.join("src/stream/mod.rs"), render_stream_mod()).with_context(|| {
        format!(
            "failed to write {}",
            out.join("src/stream/mod.rs").display()
        )
    })?;
    fs::write(
        out.join("src/stream/envelope.rs"),
        render_stream_envelope(spec),
    )
    .with_context(|| {
        format!(
            "failed to write {}",
            out.join("src/stream/envelope.rs").display()
        )
    })?;
    fs::write(
        out.join("src/stream/producer.rs"),
        render_stream_producer(spec),
    )
    .with_context(|| {
        format!(
            "failed to write {}",
            out.join("src/stream/producer.rs").display()
        )
    })?;
    write_preserved(
        &out.join("src/stream/consumer.rs"),
        render_stream_consumer(spec),
        options.mode,
    )?;
    Ok(())
}

fn write_api_markdown_doc_with(
    api: &Path,
    out: &Path,
    force: bool,
    render: fn(&ApiSpec, &Path) -> String,
) -> anyhow::Result<()> {
    if out.exists() && !force {
        bail!(
            "{} already exists; pass --force to overwrite it",
            out.display()
        );
    }

    let source = read_api_source(api)?;
    let spec = crate::parser::parse_api(&source)
        .with_context(|| format!("failed to parse api file {}", api.display()))?;
    if let Some(parent) = out.parent().filter(|parent| !parent.as_os_str().is_empty()) {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    fs::write(out, render(&spec, api)).with_context(|| format!("failed to write {}", out.display()))
}

fn write_stream_cargo_toml(
    spec: &ApiSpec,
    out: &Path,
    logical_out: &Path,
    options: GenerateOptions,
    broker: StreamBroker,
) -> anyhow::Result<()> {
    let workspace_root = find_parent_workspace_root(logical_out)?;
    let in_workspace = if let Some(root) = workspace_root.as_deref() {
        !workspace_excludes_path(root, logical_out)?
    } else {
        false
    };
    let local_crates_prefix = match options.dependency_source {
        DependencySource::Git => None,
        DependencySource::Path => Some(local_crates_prefix(
            logical_out,
            workspace_root.as_deref().ok_or_else(|| {
                anyhow::anyhow!(
                    "--roze-source path requires a Cargo workspace containing the Roze crates"
                )
            })?,
        )?),
    };
    let path = out.join("Cargo.toml");
    let explicit_manifest = render_stream_cargo_toml(
        spec,
        logical_out,
        options.dependency_source,
        local_crates_prefix.as_deref(),
        false,
        broker,
    );
    let mut generated_manifest = render_stream_cargo_toml(
        spec,
        logical_out,
        options.dependency_source,
        local_crates_prefix.as_deref(),
        in_workspace,
        broker,
    );
    normalize_generated_workspace_dependencies(
        &mut generated_manifest,
        workspace_root.as_deref(),
        &explicit_manifest,
    )?;

    let manifest = if options.mode == GenerateMode::Update && path.is_file() {
        merge_stream_cargo_toml(
            &fs::read_to_string(&path)
                .with_context(|| format!("failed to read {}", path.display()))?,
            &generated_manifest,
            workspace_root.as_deref(),
            &explicit_manifest,
        )?
    } else {
        generated_manifest
    };
    fs::write(&path, manifest).with_context(|| format!("failed to write {}", path.display()))
}

fn merge_stream_cargo_toml(
    existing: &str,
    generated: &str,
    workspace_root: Option<&Path>,
    explicit_manifest: &str,
) -> anyhow::Result<String> {
    let mut document = existing
        .parse::<toml_edit::DocumentMut>()
        .context("failed to parse existing Stream Cargo.toml")?;
    let generated_document = generated
        .parse::<toml_edit::DocumentMut>()
        .context("failed to parse generated Stream Cargo.toml")?;
    let generated_dependencies = generated_document
        .get("dependencies")
        .and_then(toml_edit::Item::as_table)
        .context("generated Stream Cargo.toml has no [dependencies] table")?;
    let dependencies = document
        .get_mut("dependencies")
        .and_then(toml_edit::Item::as_table_mut)
        .context("existing Stream Cargo.toml has no [dependencies] table")?;
    validate_roze_dependency_sources(dependencies)?;

    for (name, generated_item) in generated_dependencies {
        if name.starts_with("roze-") && dependencies.contains_key(name) {
            continue;
        }
        if name.starts_with("roze-") {
            if let Some(inherited) = inherited_roze_dependency(dependencies, name)? {
                dependencies.insert(name, inherited);
                continue;
            }
        }
        let unchanged = dependencies
            .get(name)
            .is_some_and(|existing_item| existing_item.to_string() == generated_item.to_string());
        if !unchanged {
            dependencies.insert(name, generated_item.clone());
        }
    }

    normalize_workspace_dependency_document(
        &mut document,
        workspace_root,
        explicit_manifest,
        false,
    )?;
    Ok(document.to_string())
}

fn render_stream_cargo_toml(
    spec: &ApiSpec,
    out: &Path,
    dependency_source: DependencySource,
    local_crates_prefix: Option<&str>,
    in_workspace: bool,
    broker: StreamBroker,
) -> String {
    let package_name = package_name_from_output(out, spec);
    let package = if in_workspace {
        r#"edition = "2021"
license.workspace = true
version.workspace = true"#
    } else {
        r#"edition = "2021"
license = "MIT"
version = "0.1.0""#
    };
    let common_dependencies = if in_workspace {
        r#"anyhow.workspace = true
config.workspace = true
serde.workspace = true
serde_json.workspace = true
tokio.workspace = true
tracing.workspace = true
validator.workspace = true"#
    } else {
        r#"anyhow = "1"
config = { version = "0.15.24", default-features = false, features = ["json", "yaml", "toml"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal", "sync", "time"] }
tracing = "0.1"
validator = { version = "0.21", features = ["derive"] }"#
    };
    let workspace_boundary = if in_workspace { "" } else { "\n[workspace]\n" };
    let mut roze_dependencies =
        roze_dependencies(dependency_source, local_crates_prefix, &STREAM_ROZE_CRATES);
    let plain_kafka = match dependency_source {
        DependencySource::Git => {
            format!(r#"roze-kafka = {{ git = "{ROZE_GIT_URL}", rev = "{ROZE_GIT_REV}" }}"#)
        }
        DependencySource::Path => format!(
            r#"roze-kafka = {{ path = "{}/roze-kafka" }}"#,
            local_crates_prefix.expect("local crates prefix")
        ),
    };
    let configured_kafka = match dependency_source {
        DependencySource::Git => format!(
            r#"roze-kafka = {{ git = "{ROZE_GIT_URL}", rev = "{ROZE_GIT_REV}", default-features = false, features = ["{}"] }}"#,
            broker.cargo_feature()
        ),
        DependencySource::Path => format!(
            r#"roze-kafka = {{ path = "{}/roze-kafka", default-features = false, features = ["{}"] }}"#,
            local_crates_prefix.expect("local crates prefix"),
            broker.cargo_feature()
        ),
    };
    roze_dependencies = roze_dependencies.replace(&plain_kafka, &configured_kafka);

    format!(
        r#"[package]
name = "{package_name}"
{package}

[dependencies]
{common_dependencies}
{roze_dependencies}
{workspace_boundary}
"#
    )
}

fn render_stream_readme(spec: &ApiSpec, api: &Path, broker: StreamBroker) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    writeln!(&mut out, "# {} Stream Worker", spec.service).unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "Generated by `rozectl stream gen`.").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "- Kafka provider: `{}`", broker.provider_name()).unwrap();
    if broker == StreamBroker::RustNative {
        writeln!(
            &mut out,
            "- `rust-native` is experimental and publish-only; stream consumption fails fast because rskafka does not implement consumer groups or offset commits."
        )
        .unwrap();
    }
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Source").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "- API: `{}`", api.display()).unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Topics").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "| Method | Topic | DLQ | Request | Response |").unwrap();
    writeln!(&mut out, "| --- | --- | --- | --- | --- |").unwrap();
    for method in &spec.rpc_methods {
        writeln!(
            &mut out,
            "| `{}` | `{}` | `{}` | `{}` | `{}` |",
            method.name,
            stream_topic(spec, method),
            stream_dlq_topic(spec, method),
            method.request,
            method.response
        )
        .unwrap();
    }
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Editable Files").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "- `src/stream/consumer.rs` owns business handling and is preserved during `--update`."
    )
    .unwrap();
    writeln!(
        &mut out,
        "- `config.yaml` owns deploy-time stream settings and is preserved during `--update`."
    )
    .unwrap();
    writeln!(
        &mut out,
        "- Targets excluded by a parent Cargo workspace use standalone package metadata and explicit dependency versions."
    )
    .unwrap();
    out
}

fn render_stream_config_yaml(spec: &ApiSpec, broker: StreamBroker) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    writeln!(&mut out, "name: {}-stream", to_snake_case(&spec.service)).unwrap();
    writeln!(&mut out, "profile: development").unwrap();
    writeln!(&mut out, "logging:").unwrap();
    writeln!(&mut out, "  enabled: true").unwrap();
    writeln!(&mut out, "  level: info").unwrap();
    writeln!(&mut out, "  format: text").unwrap();
    writeln!(&mut out, "  stdout: true").unwrap();
    writeln!(&mut out, "  ansi: true").unwrap();
    writeln!(&mut out, "  target: true").unwrap();
    writeln!(&mut out, "kafka:").unwrap();
    writeln!(&mut out, "  provider: {}", broker.runtime_provider_name()).unwrap();
    writeln!(&mut out, "  brokers: [\"127.0.0.1:9092\"]").unwrap();
    writeln!(
        &mut out,
        "  group: {}-workers",
        to_snake_case(&spec.service)
    )
    .unwrap();
    writeln!(&mut out, "  enable_manual_ack: true").unwrap();
    writeln!(
        &mut out,
        "  retry_topic: {}.retry",
        to_snake_case(&spec.service)
    )
    .unwrap();
    writeln!(
        &mut out,
        "  dead_letter_topic: {}.dlq",
        to_snake_case(&spec.service)
    )
    .unwrap();
    writeln!(&mut out, "stream:").unwrap();
    writeln!(
        &mut out,
        "  consumer_group: {}-workers",
        to_snake_case(&spec.service)
    )
    .unwrap();
    writeln!(&mut out, "  topics:").unwrap();
    for method in &spec.rpc_methods {
        writeln!(&mut out, "    - method: {}", method.name).unwrap();
        writeln!(&mut out, "      topic: {}", stream_topic(spec, method)).unwrap();
        writeln!(
            &mut out,
            "      dead_letter_topic: {}",
            stream_dlq_topic(spec, method)
        )
        .unwrap();
    }
    out
}

fn render_stream_config_rs() -> String {
    r#"use std::path::Path;

use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub name: String,
    #[serde(default)]
    pub profile: roze_config::ServiceProfile,
    #[serde(default)]
    pub logging: roze_config::LoggingConfig,
    pub kafka: roze_kafka::KafkaConfig,
    pub stream: StreamConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StreamConfig {
    pub consumer_group: String,
    pub topics: Vec<StreamTopic>,
}

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub struct StreamTopic {
    pub method: String,
    pub topic: String,
    pub dead_letter_topic: String,
}

pub fn load(path: impl AsRef<Path>) -> anyhow::Result<AppConfig> {
    let config = ::config::Config::builder()
        .add_source(::config::File::from(path.as_ref()).required(false))
        .build()?;
    Ok(config.try_deserialize()?)
}
"#
    .to_string()
}

fn render_stream_main(_spec: &ApiSpec) -> String {
    r#"mod config;
mod stream;
mod types;

use std::path::PathBuf;

use roze_service::ServiceGroup;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = config::load(config_path())?;
    let _tracing_guard = roze_log::init_tracing_with_logging(&config.logging)?;
    let kafka = roze_kafka::build_runtime(&config.kafka).await?;
    tracing::info!(event = roze_log::events::SERVICE_CONFIG_LOADED, service = %config.name, protocol = "stream", profile = ?config.profile, provider = %kafka.provider, group = %config.stream.consumer_group, topics = config.stream.topics.len(), "service configuration loaded");
    let service_name = config.name.clone();
    let stream_config = config.stream.clone();
    let subscriber = kafka.subscriber;
    let mut group = ServiceGroup::new();
    group.add_fn(service_name.clone(), move |shutdown| {
        let subscriber = subscriber.clone();
        let stream_config = stream_config.clone();
        async move {
            stream::consumer::run(subscriber.as_ref(), &stream_config, shutdown).await
        }
    });
    tracing::info!(event = roze_log::events::SERVICE_STARTING, service = %service_name, protocol = "stream", "service starting");
    let result = group.start().await;
    match &result {
        Ok(()) => tracing::info!(event = roze_log::events::SERVICE_STOPPED, service = %service_name, protocol = "stream", "service stopped"),
        Err(_) => tracing::error!(event = roze_log::events::SERVICE_FAILED, service = %service_name, protocol = "stream", error_kind = "lifecycle", "service failed"),
    }
    result
}

fn config_path() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let manifest_config = manifest_dir.join("config.yaml");
    if manifest_config.exists() {
        manifest_config
    } else {
        PathBuf::from("config.yaml")
    }
}
"#
    .to_string()
}

fn render_stream_mod() -> String {
    r#"pub mod consumer;
pub mod envelope;
pub mod producer;
"#
    .to_string()
}

fn render_stream_envelope(spec: &ApiSpec) -> String {
    use std::fmt::Write as _;
    let mut out = String::from(
        "#![allow(dead_code)]\n\n#[derive(Debug, Clone, Copy, PartialEq, Eq)]\npub struct TopicBinding {\n    pub method: &'static str,\n    pub topic: &'static str,\n    pub dead_letter_topic: &'static str,\n    pub request: &'static str,\n    pub response: &'static str,\n}\n\n",
    );
    for method in &spec.rpc_methods {
        writeln!(
            &mut out,
            "pub const {}: &str = {:?};",
            stream_topic_const(method),
            stream_topic(spec, method)
        )
        .unwrap();
        writeln!(
            &mut out,
            "pub const {}: &str = {:?};",
            stream_dlq_const(method),
            stream_dlq_topic(spec, method)
        )
        .unwrap();
    }
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "pub const BINDINGS: &[TopicBinding] = &[").unwrap();
    for method in &spec.rpc_methods {
        writeln!(
            &mut out,
            "    TopicBinding {{ method: {:?}, topic: {}, dead_letter_topic: {}, request: {:?}, response: {:?} }},",
            method.name,
            stream_topic_const(method),
            stream_dlq_const(method),
            method.request,
            method.response
        )
        .unwrap();
    }
    writeln!(&mut out, "];").unwrap();
    out
}

fn render_stream_producer(spec: &ApiSpec) -> String {
    use std::fmt::Write as _;
    let mut out = String::from(
        "#![allow(dead_code)]\n\nuse roze_mq::{Message, Publisher};\n\nuse crate::stream::envelope::*;\nuse crate::types::*;\n\n",
    );
    for method in &spec.rpc_methods {
        let fn_name = format!("publish_{}", to_snake_case(&method.name));
        writeln!(
            &mut out,
            "pub async fn {fn_name}<P>(publisher: &P, payload: {request}) -> anyhow::Result<()>\nwhere\n    P: Publisher + ?Sized,\n{{\n    let payload = serde_json::to_value(payload)?;\n    let idempotency_key = format!(\"{{}}:{{}}\", {topic_const}, payload);\n    let message = Message::new({topic_const}, payload)\n        .with_event_contract({event_type:?}, 1, \"1\", {producer:?})\n        .with_dead_letter_topic({dlq_const})\n        .with_idempotency_key(idempotency_key);\n    publisher.publish(message).await\n}}\n",
            request = method.request,
            topic_const = stream_topic_const(method),
            dlq_const = stream_dlq_const(method),
            event_type = format!("{}.{}", spec.service, method.name),
            producer = spec.service,
        )
        .unwrap();
    }
    out
}

fn render_stream_consumer(spec: &ApiSpec) -> String {
    use std::fmt::Write as _;
    let mut out = String::from(
        "use roze_mq::{Delivery, Subscriber};\nuse roze_shutdown::ShutdownListener;\n\nuse crate::stream::envelope::*;\nuse crate::types::*;\n\npub async fn run<S>(subscriber: &S, config: &crate::config::StreamConfig, shutdown: ShutdownListener) -> anyhow::Result<()>\nwhere\n    S: Subscriber + ?Sized,\n{\n    tracing::info!(event = \"stream.subscriptions.starting\", protocol = \"stream\", group = %config.consumer_group, topics = config.topics.len(), \"subscribing stream topics\");\n    let mut workers = tokio::task::JoinSet::new();\n    for binding in BINDINGS {\n        let mut rx = subscriber.subscribe(binding.topic).await?;\n        let topic = binding.topic;\n        tracing::info!(event = \"stream.subscription.ready\", protocol = \"stream\", topic = %topic, \"stream subscription ready\");\n        let worker_shutdown = shutdown.clone();\n        workers.spawn(async move {\n            loop {\n                tokio::select! {\n                    _ = worker_shutdown.clone().wait() => {\n                        tracing::info!(event = \"stream.worker.stopping\", protocol = \"stream\", topic = %topic, \"stream worker stopping\");\n                        break;\n                    },\n                    received = rx.recv() => {\n                        match received {\n                            Ok(delivery) => {\n                                if let Err(error) = dispatch(&delivery).await {\n                                    tracing::error!(event = \"stream.message.failed\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), ?error, \"stream message failed\");\n                                    if let Err(error) = delivery.nack().await {\n                                        tracing::error!(event = \"stream.message.nack_failed\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), ?error, \"failed to nack stream message\");\n                                    } else {\n                                        tracing::warn!(event = \"stream.message.nacked\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), \"stream message nacked\");\n                                    }\n                                } else if let Err(error) = delivery.ack().await {\n                                    tracing::error!(event = \"stream.message.ack_failed\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), ?error, \"failed to ack stream message\");\n                                } else {\n                                    tracing::info!(event = \"stream.message.completed\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), \"stream message completed\");\n                                }\n                            }\n                            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {\n                                tracing::warn!(event = \"stream.receiver.lagged\", protocol = \"stream\", topic = %topic, skipped, \"stream receiver lagged\");\n                                anyhow::bail!(\"stream worker for {topic} missed {skipped} deliveries\");\n                            }\n                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,\n                        }\n                    }\n                }\n            }\n            Ok::<_, anyhow::Error>(topic)\n        });\n    }\n\n    tokio::select! {\n        biased;\n        _ = shutdown.clone().wait() => {},\n        exited = workers.join_next(), if !workers.is_empty() => {\n            match exited {\n                Some(Ok(Ok(topic))) => anyhow::bail!(\"stream worker for {topic} exited before shutdown\"),\n                Some(Ok(Err(error))) => return Err(error),\n                Some(Err(error)) => return Err(error.into()),\n                None => {}\n            }\n        }\n    }\n    tracing::info!(event = \"stream.shutdown.requested\", protocol = \"stream\", workers = workers.len(), \"stream shutdown requested\");\n    while let Some(worker) = workers.join_next().await {\n        worker??;\n    }\n    tracing::info!(event = \"stream.workers.stopped\", protocol = \"stream\", \"stream workers stopped\");\n    Ok(())\n}\n\nasync fn dispatch(delivery: &Delivery) -> anyhow::Result<()> {\n    match delivery.message().topic.as_str() {\n",
    );
    out = out.replace(
        "use roze_shutdown::ShutdownListener;\n",
        "use roze_shutdown::ShutdownListener;\nuse tracing::Instrument as _;\n",
    );
    out = out.replace(
        "        let topic = binding.topic;\n",
        "        let topic = binding.topic;\n        tracing::info!(event = \"stream.binding.resolved\", protocol = \"stream\", topic = %topic, consumer_group = %config.consumer_group, \"stream topic binding resolved\");\n",
    );
    out = out.replace(
        "                            Ok(delivery) => {\n",
        "                            Ok(delivery) => {\n                                let message_ctx = delivery.message().context();\n                                let request_id = message_ctx.request_id();\n                                let trace_id = message_ctx.trace_id();\n                                let message_span = tracing::info_span!(\"stream.message\", request_id = %request_id, trace_id = %trace_id);\n                                tracing::info!(event = \"stream.message.received\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), attempt = delivery.message().attempt, partition = ?delivery.message().partition, offset = ?delivery.message().offset, request_id = %request_id, trace_id = %trace_id, \"stream message received\");\n",
    );
    out = out.replace(
        "if let Err(error) = dispatch(&delivery).await {\n                                    tracing::error!(event = \"stream.message.failed\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), ?error, \"stream message failed\");",
        "let dispatch_started = std::time::Instant::now();\n                                if dispatch(&delivery).instrument(message_span).await.is_err() {\n                                    tracing::error!(event = \"stream.message.failed\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), elapsed_ms = dispatch_started.elapsed().as_millis(), error_kind = \"dispatch\", request_id = %request_id, trace_id = %trace_id, \"stream message failed\");",
    );
    out = out.replace(
        "if let Err(error) = delivery.nack().await {\n                                        tracing::error!(event = \"stream.message.nack_failed\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), ?error, \"failed to nack stream message\");",
        "if delivery.nack().await.is_err() {\n                                        tracing::error!(event = \"stream.message.nack_failed\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), error_kind = \"broker\", request_id = %request_id, trace_id = %trace_id, \"failed to nack stream message\");\n                                        anyhow::bail!(\"failed to nack stream message for {topic}\");",
    );
    out = out.replace(
        "tracing::warn!(event = \"stream.message.nacked\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), \"stream message nacked\");",
        "tracing::warn!(event = \"stream.message.nacked\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), request_id = %request_id, trace_id = %trace_id, \"stream message nacked\");",
    );
    out = out.replace(
        "} else if let Err(error) = delivery.ack().await {\n                                    tracing::error!(event = \"stream.message.ack_failed\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), ?error, \"failed to ack stream message\");",
        "} else if delivery.ack().await.is_err() {\n                                    tracing::error!(event = \"stream.message.ack_failed\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), error_kind = \"broker\", request_id = %request_id, trace_id = %trace_id, \"failed to ack stream message\");\n                                    anyhow::bail!(\"failed to ack stream message for {topic}\");",
    );
    out = out.replace(
        "tracing::info!(event = \"stream.message.completed\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), \"stream message completed\");",
        "tracing::info!(event = \"stream.message.completed\", protocol = \"stream\", topic = %topic, message_id = %delivery.message().debug_id(), elapsed_ms = dispatch_started.elapsed().as_millis(), request_id = %request_id, trace_id = %trace_id, \"stream message completed\");",
    );
    for method in &spec.rpc_methods {
        writeln!(
            &mut out,
            "        {topic_const} => {{\n            let payload: {request} = serde_json::from_value(delivery.message().payload.clone())?;\n            handle_{method_name}(payload).await\n        }},",
            topic_const = stream_topic_const(method),
            request = method.request,
            method_name = to_snake_case(&method.name)
        )
        .unwrap();
    }
    out.push_str(
        "        topic => anyhow::bail!(\"unknown stream topic `{topic}`\"),\n    }\n}\n\n",
    );
    for method in &spec.rpc_methods {
        writeln!(
            &mut out,
            "pub async fn handle_{method_name}(_payload: {request}) -> anyhow::Result<()> {{\n    tracing::info!(event = \"application.logic.started\", protocol = \"stream\", operation = {:?}, \"stream application logic started\");\n    tracing::info!(event = \"application.logic.completed\", protocol = \"stream\", operation = {:?}, success = true, \"stream application logic completed\");\n    Ok(())\n}}\n",
            method.name,
            method.name,
            method_name = to_snake_case(&method.name),
            request = method.request
        )
        .unwrap();
    }
    out
}

fn stream_topic(spec: &ApiSpec, method: &RpcMethod) -> String {
    format!(
        "{}.{}",
        to_snake_case(&spec.service),
        to_snake_case(&method.name)
    )
}

fn stream_dlq_topic(spec: &ApiSpec, method: &RpcMethod) -> String {
    format!("{}.dlq", stream_topic(spec, method))
}

fn stream_topic_const(method: &RpcMethod) -> String {
    format!("TOPIC_{}", to_snake_case(&method.name).to_ascii_uppercase())
}

fn stream_dlq_const(method: &RpcMethod) -> String {
    format!("DLQ_{}", to_snake_case(&method.name).to_ascii_uppercase())
}

fn render_service_markdown_doc(spec: &ApiSpec, api: &Path) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let service = &spec.service;

    writeln!(&mut out, "# {service} Service").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "Generated by `rozectl doc service`.").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Purpose").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "- Owns the `{service}` API surface declared in `{}`.",
        api.display()
    )
    .unwrap();
    writeln!(
        &mut out,
        "- Business behavior belongs in generated logic stubs; shared declarations and imports belong in `src/logic/prelude.rs` or a REST group's `prelude.rs`."
    )
    .unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## API Surface").unwrap();
    writeln!(&mut out).unwrap();
    if spec.rest_routes.is_empty() {
        writeln!(&mut out, "- No REST routes declared.").unwrap();
    } else {
        writeln!(
            &mut out,
            "| Transport | Method | Path | Handler | Request | Response |"
        )
        .unwrap();
        writeln!(&mut out, "| --- | --- | --- | --- | --- | --- |").unwrap();
        for route in &spec.rest_routes {
            writeln!(
                &mut out,
                "| {} | {} | `{}` | `{}` | `{}` | `{}` |",
                if route.websocket {
                    "WebSocket"
                } else if route.maud {
                    "Maud HTML"
                } else {
                    "HTTP"
                },
                http_method_name(&route.method),
                route.path,
                route.handler.as_deref().unwrap_or("-"),
                route.request,
                route.response
            )
            .unwrap();
        }
    }
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## RPC Surface").unwrap();
    writeln!(&mut out).unwrap();
    if spec.rpc_methods.is_empty() {
        writeln!(&mut out, "- No RPC methods declared.").unwrap();
    } else {
        writeln!(&mut out, "| Method | Request | Response |").unwrap();
        writeln!(&mut out, "| --- | --- | --- |").unwrap();
        for method in &spec.rpc_methods {
            writeln!(
                &mut out,
                "| `{}` | `{}` | `{}` |",
                method.name, method.request, method.response
            )
            .unwrap();
        }
    }
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Ownership").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "| Path | Owner | Update rule |").unwrap();
    writeln!(&mut out, "| --- | --- | --- |").unwrap();
    writeln!(
        &mut out,
        "| `src/route/**` | framework | refreshed by `rozectl api generate --update` |"
    )
    .unwrap();
    writeln!(
        &mut out,
        "| `src/handler/**` | framework | refreshed by `rozectl api generate --update` |"
    )
    .unwrap();
    writeln!(
        &mut out,
        "| `src/types/**` | contract | refreshed from `.api` |"
    )
    .unwrap();
    writeln!(
        &mut out,
        "| `src/openapi/**` | contract | refreshed from `.api` |"
    )
    .unwrap();
    writeln!(
        &mut out,
        "| `src/logic/prelude.rs` | application | preserved during `--update` |"
    )
    .unwrap();
    if !spec.rest_routes.is_empty() {
        writeln!(
            &mut out,
            "| `src/logic/<group>/prelude.rs` | application | preserved during REST `--update` |"
        )
        .unwrap();
    }
    writeln!(
        &mut out,
        "| `src/logic/<handler>.rs` | application | preserved during `--update` |"
    )
    .unwrap();
    writeln!(
        &mut out,
        "| `src/logic/**/mod.rs` | framework | refreshed during `--update` |"
    )
    .unwrap();
    writeln!(
        &mut out,
        "| `src/svc/mod.rs` | framework/dependencies | refreshed by `rozectl ... generate --update` |"
    )
    .unwrap();
    writeln!(
        &mut out,
        "| `src/application.rs` | application | async context configuration hook preserved during `--update` |"
    )
    .unwrap();
    writeln!(
        &mut out,
        "| `src/middleware/app.rs` | application | service-wide Router hook preserved during `--update` |"
    )
    .unwrap();
    writeln!(
        &mut out,
        "| `src/middleware/<custom>.rs` | application | preserved during `--update` |"
    )
    .unwrap();
    writeln!(
        &mut out,
        "| `config.yaml` | application/deploy | preserved during `--update` |"
    )
    .unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Common Commands").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "- Generate/update: `rozectl api generate {} --out . --update`",
        api.display()
    )
    .unwrap();
    writeln!(
        &mut out,
        "- Preview changes: `rozectl diff api {} --out .`",
        api.display()
    )
    .unwrap();
    writeln!(
        &mut out,
        "- Format/check: `cargo fmt --check && cargo test`"
    )
    .unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## AI Notes").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "- Prefer editing generated logic stubs, root/group logic preludes, and application-owned extension files."
    )
    .unwrap();
    writeln!(
        &mut out,
        "- Do not hand-edit generated route, handler, type, or OpenAPI files unless regenerating is impossible."
    )
    .unwrap();
    writeln!(
        &mut out,
        "- Run `rozectl diff` before applying generated updates when changing the contract."
    )
    .unwrap();

    out
}

fn render_ai_context_markdown_doc(spec: &ApiSpec, api: &Path) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let service = &spec.service;

    writeln!(&mut out, "# AI Context for {service}").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "Generated by `rozectl doc ai-context`.").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Contract").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "- Source: `{}`", api.display()).unwrap();
    writeln!(&mut out, "- Service: `{service}`").unwrap();
    writeln!(&mut out, "- REST routes: {}", spec.rest_routes.len()).unwrap();
    writeln!(&mut out, "- RPC methods: {}", spec.rpc_methods.len()).unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Editable Paths").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "- generated REST/RPC logic handler files").unwrap();
    writeln!(&mut out, "- `src/logic/prelude.rs`").unwrap();
    if !spec.rest_routes.is_empty() {
        writeln!(&mut out, "- `src/logic/<group>/prelude.rs`").unwrap();
    }
    writeln!(&mut out, "- `src/middleware/app.rs`").unwrap();
    writeln!(&mut out, "- `src/application.rs`").unwrap();
    writeln!(&mut out, "- `src/middleware/<custom>.rs`").unwrap();
    writeln!(&mut out, "- `src/model/*_ext.rs`").unwrap();
    writeln!(
        &mut out,
        "- service-specific docs such as `SERVICE.md` and `AI_CONTEXT.md`"
    )
    .unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Generated Paths").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "- `src/route/**`, `src/handler/**`, `src/types/**`, and `src/openapi/**` are generated from `.api`."
    )
    .unwrap();
    writeln!(
        &mut out,
        "- `src/lib.rs`, `src/server/**`, `src/client/**`, and proto/build files are generated for RPC projects."
    )
    .unwrap();
    writeln!(
        &mut out,
        "- `src/model/<model>.rs`, `src/model/<model>_fields.rs`, and `src/model/mod.rs` are schema-owned generated model files."
    )
    .unwrap();
    writeln!(
        &mut out,
        "- Prefer changing the contract or schema and regenerating instead of hand-editing generated files."
    )
    .unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Contract Change Flow").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "1. Edit `{}` or the source schema/model file.",
        api.display()
    )
    .unwrap();
    writeln!(
        &mut out,
        "2. Preview with `rozectl diff api {} --out .`.",
        api.display()
    )
    .unwrap();
    writeln!(
        &mut out,
        "3. Apply with `rozectl api generate {} --out . --update`.",
        api.display()
    )
    .unwrap();
    writeln!(
        &mut out,
        "4. Keep custom behavior in application-owned files."
    )
    .unwrap();
    writeln!(&mut out, "5. Run formatting and tests before shipping.").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Verification Commands").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "- `cargo fmt --check`").unwrap();
    writeln!(&mut out, "- `cargo test`").unwrap();
    writeln!(
        &mut out,
        "- `cargo test -p rozectl -- --ignored --skip postgres --skip mysql` for generated model compile smoke"
    )
    .unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Interface Summary").unwrap();
    writeln!(&mut out).unwrap();
    if spec.rest_routes.is_empty() {
        writeln!(&mut out, "- REST: none").unwrap();
    } else {
        writeln!(&mut out, "- REST:").unwrap();
        for route in &spec.rest_routes {
            writeln!(
                &mut out,
                "  - [{}] {} `{}` -> `{}`",
                if route.websocket {
                    "WebSocket"
                } else if route.maud {
                    "Maud HTML"
                } else {
                    "HTTP"
                },
                http_method_name(&route.method),
                route.path,
                route.response
            )
            .unwrap();
        }
    }
    if spec.rpc_methods.is_empty() {
        writeln!(&mut out, "- RPC: none").unwrap();
    } else {
        writeln!(&mut out, "- RPC:").unwrap();
        for method in &spec.rpc_methods {
            writeln!(
                &mut out,
                "  - `{}`: `{}` -> `{}`",
                method.name, method.request, method.response
            )
            .unwrap();
        }
    }

    out
}

fn render_mock_cargo_toml(spec: &ApiSpec) -> String {
    let package = sanitize_package_name(&format!("{}-mock", spec.service));
    format!(
        r#"[package]
name = "{package}"
version = "0.1.0"
edition = "2021"

[dependencies]
roze_http = {{ version = "0.8", default-features = false, features = ["http1", "json", "tokio"] }}
serde_json = "1"
tokio = {{ version = "1", features = ["macros", "net", "rt-multi-thread"] }}
"#
    )
}

fn render_mock_main(spec: &ApiSpec) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let response_imports = if spec.rest_routes.iter().any(|route| route.maud) {
        "Html, Json"
    } else {
        "Json"
    };
    writeln!(
        &mut out,
        "use roze_http::{{routing::{{delete, get, head, patch, post, put}}, {response_imports}, Router}};"
    )
    .unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "#[tokio::main]").unwrap();
    writeln!(&mut out, "async fn main() {{").unwrap();
    if spec.rest_routes.iter().all(|route| route.websocket) {
        writeln!(&mut out, "    let app = Router::new();").unwrap();
    } else {
        writeln!(&mut out, "    let app = Router::new()").unwrap();
        for (idx, route) in spec
            .rest_routes
            .iter()
            .enumerate()
            .filter(|(_, route)| !route.websocket)
        {
            let path = mock_roze_http_path(&rest::full_route_path_for_route(spec, route));
            let method = mock_roze_http_method(&route.method);
            let handler = mock_handler_ident(route, idx);
            writeln!(&mut out, "        .route({path:?}, {method}({handler}))").unwrap();
        }
        writeln!(&mut out, "        ;").unwrap();
    }
    writeln!(
        &mut out,
        "    let listener = tokio::net::TcpListener::bind(\"127.0.0.1:3000\")"
    )
    .unwrap();
    writeln!(&mut out, "        .await").unwrap();
    writeln!(&mut out, "        .expect(\"bind mock server\");").unwrap();
    writeln!(
        &mut out,
        "    println!(\"mock server listening on http://127.0.0.1:3000\");"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    roze_http::serve(listener, app).await.expect(\"serve mock server\");"
    )
    .unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out).unwrap();

    for (idx, route) in spec
        .rest_routes
        .iter()
        .enumerate()
        .filter(|(_, route)| !route.websocket)
    {
        let handler = mock_handler_ident(route, idx);
        if route.maud {
            writeln!(&mut out, "async fn {handler}() -> Html<&'static str> {{").unwrap();
            writeln!(
                &mut out,
                "    Html(\"<!DOCTYPE html><html><body><h1>Roze + Maud</h1></body></html>\")"
            )
            .unwrap();
        } else {
            let value = serde_json::json!({
                "code": 0,
                "msg": "OK",
                "data": mock_json_for_type(spec, &route.response),
            });
            let json = serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".to_string());
            writeln!(
                &mut out,
                "async fn {handler}() -> Json<serde_json::Value> {{"
            )
            .unwrap();
            writeln!(&mut out, "    Json(serde_json::json!({json}))").unwrap();
        }
        writeln!(&mut out, "}}").unwrap();
        writeln!(&mut out).unwrap();
    }

    out
}

fn render_mock_readme(spec: &ApiSpec, api: &Path) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    writeln!(&mut out, "# {} Mock Server", spec.service).unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "Generated from `{}` by `rozectl mock gen`.",
        api.display()
    )
    .unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Run").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "```bash").unwrap();
    writeln!(&mut out, "cargo run").unwrap();
    writeln!(&mut out, "```").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "The mock server listens on `127.0.0.1:3000`.").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Routes").unwrap();
    writeln!(&mut out).unwrap();
    if spec.rest_routes.is_empty() {
        writeln!(&mut out, "- No REST routes declared.").unwrap();
    } else {
        for route in &spec.rest_routes {
            let transport = if route.websocket {
                "WebSocket"
            } else if route.maud {
                "Maud HTML"
            } else {
                "HTTP"
            };
            writeln!(
                &mut out,
                "- [{transport}] `{}` `{}` -> `{}`",
                http_method_name(&route.method),
                rest::full_route_path_for_route(spec, route),
                route.response
            )
            .unwrap();
        }
    }
    out
}

fn render_http_smoke_test_cargo_toml(spec: &ApiSpec) -> String {
    let package = sanitize_package_name(&format!("{}-contract-tests", spec.service));
    format!(
        r#"[package]
name = "{package}"
version = "0.1.0"
edition = "2021"

[dev-dependencies]
reqwest = {{ version = "0.12", default-features = false, features = ["json", "rustls-tls"] }}
serde_json = "1"
tokio = {{ version = "1", features = ["macros", "rt-multi-thread"] }}
"#
    )
}

fn render_http_smoke_fixtures() -> String {
    r#"#[derive(Debug, Clone, Default)]
pub struct RequestFixture {
    pub headers: Vec<(String, String)>,
    pub query: Vec<(String, String)>,
    pub json_body: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceFixture {
    pub name: String,
    pub base_url: String,
}

pub fn request(_route: &str) -> RequestFixture {
    RequestFixture::default()
}

pub fn services() -> Vec<ServiceFixture> {
    std::env::var("ROZE_E2E_SERVICES")
        .unwrap_or_default()
        .split(',')
        .filter_map(|entry| {
            let (name, base_url) = entry.split_once('=')?;
            Some(ServiceFixture {
                name: name.trim().to_string(),
                base_url: base_url.trim().trim_end_matches('/').to_string(),
            })
        })
        .filter(|service| !service.name.is_empty() && !service.base_url.is_empty())
        .collect()
}
"#
    .to_string()
}

fn render_http_smoke_assertions() -> String {
    r#"pub async fn assert_route(
    _route: &str,
    _status: reqwest::StatusCode,
    _body: Option<&serde_json::Value>,
) -> Result<(), Box<dyn std::error::Error>> {
    Ok(())
}

pub async fn assert_service_ready(
    _name: &str,
    status: reqwest::StatusCode,
    _body: &serde_json::Value,
) -> Result<(), Box<dyn std::error::Error>> {
    assert!(status.is_success(), "service readiness returned {status}");
    Ok(())
}
"#
    .to_string()
}

fn render_multi_service_smoke_tests() -> String {
    r#"#[path = "assertions.rs"]
mod assertions;
#[path = "fixtures.rs"]
mod fixtures;

#[tokio::test]
async fn smoke_configured_services_are_ready() -> Result<(), Box<dyn std::error::Error>> {
    let services = fixtures::services();
    if services.is_empty() {
        return Ok(());
    }
    let client = reqwest::Client::new();
    for service in services {
        let response = client
            .get(format!("{}/readyz", service.base_url))
            .send()
            .await?;
        let status = response.status();
        let body: serde_json::Value = response.json().await?;
        assertions::assert_service_ready(&service.name, status, &body).await?;
    }
    Ok(())
}
"#
    .to_string()
}

fn render_http_smoke_tests(spec: &ApiSpec, base_url: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    writeln!(&mut out, "#[path = \"assertions.rs\"]").unwrap();
    writeln!(&mut out, "mod assertions;").unwrap();
    writeln!(&mut out, "#[path = \"fixtures.rs\"]").unwrap();
    writeln!(&mut out, "mod fixtures;").unwrap();
    writeln!(&mut out, "use reqwest::StatusCode;").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "fn base_url() -> String {{ std::env::var(\"ROZE_TEST_BASE_URL\").unwrap_or_else(|_| {:?}.to_string()) }}",
        base_url.trim_end_matches('/')
    )
    .unwrap();
    writeln!(&mut out).unwrap();

    render_framework_http_smoke_tests(&mut out, spec);

    for (idx, route) in spec
        .rest_routes
        .iter()
        .enumerate()
        .filter(|(_, route)| !route.websocket)
    {
        let test_name = http_smoke_test_name(route, idx);
        let method = http_method_name(&route.method).to_ascii_lowercase();
        let path = http_smoke_sample_path(spec, route);
        let headers = http_smoke_header_fields(spec, route);
        let query = http_smoke_query_fields(spec, route);
        let form = http_smoke_form_fields(spec, route);
        let body = http_smoke_json_body(spec, route);
        writeln!(&mut out, "#[tokio::test]").unwrap();
        writeln!(
            &mut out,
            "async fn {test_name}() -> Result<(), Box<dyn std::error::Error>> {{"
        )
        .unwrap();
        writeln!(&mut out, "    let client = reqwest::Client::new();").unwrap();
        writeln!(
            &mut out,
            "    let url = format!(\"{{}}{{}}\", base_url().trim_end_matches('/'), {:?});",
            path
        )
        .unwrap();
        writeln!(&mut out, "    let mut request = client.{method}(url)").unwrap();
        for (name, value) in headers {
            writeln!(&mut out, "        .header({name:?}, {value:?})").unwrap();
        }
        if !query.is_empty() {
            writeln!(
                &mut out,
                "        .query(&{:?})",
                query
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str()))
                    .collect::<Vec<_>>()
            )
            .unwrap();
        }
        if !form.is_empty() {
            writeln!(
                &mut out,
                "        .form(&{:?})",
                form.iter()
                    .map(|(name, value)| (name.as_str(), value.as_str()))
                    .collect::<Vec<_>>()
            )
            .unwrap();
        } else if let Some(body) = body {
            let body = serde_json::to_string_pretty(&body).unwrap_or_else(|_| "{}".to_string());
            writeln!(&mut out, "        .json(&serde_json::json!({body}))").unwrap();
        }
        writeln!(&mut out, "        ;").unwrap();
        writeln!(
            &mut out,
            "    let fixture = fixtures::request({test_name:?});"
        )
        .unwrap();
        writeln!(
            &mut out,
            "    for (name, value) in fixture.headers {{ request = request.header(name, value); }}"
        )
        .unwrap();
        writeln!(
            &mut out,
            "    if !fixture.query.is_empty() {{ request = request.query(&fixture.query); }}"
        )
        .unwrap();
        writeln!(
            &mut out,
            "    if let Some(body) = fixture.json_body {{ request = request.json(&body); }}"
        )
        .unwrap();
        writeln!(&mut out, "    let response = request.send().await?;").unwrap();
        writeln!(&mut out).unwrap();
        writeln!(
            &mut out,
            "    assert!(response.status().is_success(), \"expected success, got {{}}\", response.status());"
        )
        .unwrap();
        writeln!(&mut out, "    let status = response.status();").unwrap();
        if route.maud {
            writeln!(
                &mut out,
                "    let content_type = response.headers().get(reqwest::header::CONTENT_TYPE).and_then(|value| value.to_str().ok()).unwrap_or(\"\");"
            )
            .unwrap();
            writeln!(
                &mut out,
                "    assert!(content_type.starts_with(\"text/html\"), \"expected HTML response, got {{content_type}}\");"
            )
            .unwrap();
            writeln!(&mut out, "    let body = response.text().await?;").unwrap();
            writeln!(
                &mut out,
                "    assert!(!body.is_empty(), \"generated Maud route returned an empty document\");"
            )
            .unwrap();
            writeln!(
                &mut out,
                "    assertions::assert_route({test_name:?}, status, None).await?;"
            )
            .unwrap();
            writeln!(&mut out, "    Ok(())").unwrap();
            writeln!(&mut out, "}}").unwrap();
            writeln!(&mut out).unwrap();
            continue;
        }
        writeln!(
            &mut out,
            "    let body = if status != StatusCode::NO_CONTENT {{"
        )
        .unwrap();
        writeln!(
            &mut out,
            "        let content_type = response.headers().get(reqwest::header::CONTENT_TYPE).and_then(|value| value.to_str().ok()).unwrap_or(\"\");"
        )
        .unwrap();
        writeln!(
            &mut out,
            "        assert!(content_type.contains(\"json\"), \"expected JSON response, got {{content_type}}\");"
        )
        .unwrap();
        writeln!(
            &mut out,
            "        Some(response.json::<serde_json::Value>().await?)"
        )
        .unwrap();
        writeln!(&mut out, "    }} else {{ None }};").unwrap();
        writeln!(
            &mut out,
            "    assert_eq!(body.as_ref().and_then(|body| body.get(\"code\")).and_then(|code| code.as_i64()), Some(0), \"generated route must use numeric success code 0\");"
        )
        .unwrap();
        writeln!(
            &mut out,
            "    assertions::assert_route({test_name:?}, status, body.as_ref()).await?;"
        )
        .unwrap();
        writeln!(&mut out, "    Ok(())").unwrap();
        writeln!(&mut out, "}}").unwrap();
        writeln!(&mut out).unwrap();
    }

    out
}

fn render_framework_http_smoke_tests(out: &mut String, spec: &ApiSpec) {
    let endpoints = [
        (
            "framework_healthz",
            rest::full_route_path(spec, "/healthz"),
            Vec::<(&str, &str)>::new(),
            None,
            true,
            false,
        ),
        (
            "framework_readyz",
            rest::full_route_path(spec, "/readyz"),
            Vec::<(&str, &str)>::new(),
            None,
            true,
            false,
        ),
        (
            "framework_startupz",
            rest::full_route_path(spec, "/startupz"),
            Vec::<(&str, &str)>::new(),
            None,
            true,
            false,
        ),
        (
            "framework_metrics",
            rest::full_route_path(spec, "/metrics"),
            Vec::<(&str, &str)>::new(),
            None,
            false,
            false,
        ),
        (
            "framework_openapi",
            rest::full_route_path(spec, "/openapi.json"),
            Vec::<(&str, &str)>::new(),
            None,
            true,
            false,
        ),
        (
            "framework_report_export",
            rest::full_route_path(spec, "/reports/exports"),
            Vec::<(&str, &str)>::new(),
            Some(r#"serde_json::json!({"report":"smoke","format":"csv","columns":["id"]})"#),
            true,
            true,
        ),
        (
            "framework_chart_query",
            rest::full_route_path(spec, "/charts/query"),
            Vec::<(&str, &str)>::new(),
            Some(
                r#"serde_json::json!({"chart":"smoke","dimensions":["time"],"measures":["count"],"time_bucket":"1m","limit":100})"#,
            ),
            true,
            true,
        ),
    ];
    for (name, path, query, body, expects_json, requires_report_source) in endpoints {
        render_framework_http_smoke_test(
            out,
            name,
            &path,
            &query,
            body,
            expects_json,
            requires_report_source,
        );
    }
}

fn render_framework_http_smoke_test(
    out: &mut String,
    name: &str,
    path: &str,
    query: &[(&str, &str)],
    json_body: Option<&str>,
    expects_json: bool,
    requires_report_source: bool,
) {
    use std::fmt::Write as _;
    writeln!(out, "#[tokio::test]").unwrap();
    writeln!(
        out,
        "async fn smoke_{name}() -> Result<(), Box<dyn std::error::Error>> {{"
    )
    .unwrap();
    writeln!(out, "    let client = reqwest::Client::new();").unwrap();
    writeln!(
        out,
        "    let url = format!(\"{{}}{{}}\", base_url().trim_end_matches('/'), {:?});",
        path
    )
    .unwrap();
    writeln!(
        out,
        "    let response = client.{}(url)",
        if json_body.is_some() { "post" } else { "get" }
    )
    .unwrap();
    if !query.is_empty() {
        writeln!(out, "        .query(&{query:?})").unwrap();
    }
    if let Some(json_body) = json_body {
        writeln!(out, "        .json(&{json_body})").unwrap();
    }
    writeln!(out, "        .send()").unwrap();
    writeln!(out, "        .await?;").unwrap();
    writeln!(out).unwrap();
    if requires_report_source {
        writeln!(
            out,
            "    if std::env::var(\"ROZE_REPORT_SOURCE_CONFIGURED\").ok().as_deref() == Some(\"1\") {{"
        )
        .unwrap();
        writeln!(
            out,
            "        assert!(response.status().is_success(), \"expected configured report source success, got {{}}\", response.status());"
        )
        .unwrap();
        writeln!(out, "    }} else {{").unwrap();
        writeln!(
            out,
            "        assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE, \"unconfigured report source must fail explicitly\");"
        )
        .unwrap();
        writeln!(out, "    }}").unwrap();
    } else {
        writeln!(
            out,
            "    assert!(response.status().is_success(), \"expected success, got {{}}\", response.status());"
        )
        .unwrap();
    }
    if expects_json {
        writeln!(
            out,
            "    let content_type = response.headers().get(reqwest::header::CONTENT_TYPE).and_then(|value| value.to_str().ok()).unwrap_or(\"\");"
        )
        .unwrap();
        writeln!(
            out,
            "    assert!(content_type.contains(\"json\"), \"expected JSON response, got {{content_type}}\");"
        )
        .unwrap();
        writeln!(
            out,
            "    let _: serde_json::Value = response.json().await?;"
        )
        .unwrap();
    } else {
        writeln!(out, "    let _ = response.bytes().await?;").unwrap();
    }
    writeln!(out, "    Ok(())").unwrap();
    writeln!(out, "}}").unwrap();
    writeln!(out).unwrap();
}

fn render_http_smoke_test_readme(spec: &ApiSpec, api: &Path, base_url: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    writeln!(&mut out, "# {} Contract Tests", spec.service).unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "Generated from `{}` by `rozectl test gen`.",
        api.display()
    )
    .unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Run").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "```bash").unwrap();
    writeln!(&mut out, "ROZE_TEST_BASE_URL={} cargo test", base_url).unwrap();
    writeln!(&mut out, "```").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "If `ROZE_TEST_BASE_URL` is not set, tests use `{}`.",
        base_url
    )
    .unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "`tests/fixtures.rs` and `tests/assertions.rs` are application-owned and preserved across regeneration.").unwrap();
    writeln!(&mut out, "Set `ROZE_E2E_SERVICES=name=http://host:port,...` to run the generated multi-service readiness flow.").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Framework Smoke").unwrap();
    writeln!(&mut out).unwrap();
    for path in [
        "/healthz",
        "/readyz",
        "/startupz",
        "/metrics",
        "/openapi.json",
        "/reports/exports",
        "/charts/query",
    ] {
        let method = if matches!(path, "/reports/exports" | "/charts/query") {
            "POST"
        } else {
            "GET"
        };
        writeln!(
            &mut out,
            "- `{method}` `{}`",
            rest::full_route_path(spec, path)
        )
        .unwrap();
    }
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "## Routes").unwrap();
    writeln!(&mut out).unwrap();
    if spec.rest_routes.is_empty() {
        writeln!(&mut out, "- No REST routes declared.").unwrap();
    } else {
        for route in &spec.rest_routes {
            writeln!(
                &mut out,
                "- `{}` `{}`",
                http_method_name(&route.method),
                rest::full_route_path_for_route(spec, route)
            )
            .unwrap();
        }
    }
    out
}

fn http_smoke_test_name(route: &crate::parser::RestRoute, idx: usize) -> String {
    let base = route.handler.as_deref().unwrap_or(route.path.as_str());
    format!("smoke_{}_{}", sanitize_rust_ident(base), idx)
}

fn http_smoke_sample_path(spec: &ApiSpec, route: &crate::parser::RestRoute) -> String {
    let request_ty = spec.types.iter().find(|ty| ty.name == route.request);
    let mut path = rest::full_route_path_for_route(spec, route);
    for param in route_path_params(&path) {
        let value = request_ty
            .and_then(|ty| {
                ty.fields
                    .iter()
                    .find(|field| normalize_ident(&field_wire_name(field)) == param)
            })
            .map(|field| http_smoke_sample_string(&field.ty))
            .unwrap_or_else(|| "1".to_string());
        path = path.replace(&format!(":{param}"), &value);
        path = path.replace(&format!("{{{param}}}"), &value);
    }
    path
}

fn http_smoke_query_fields(
    spec: &ApiSpec,
    route: &crate::parser::RestRoute,
) -> Vec<(String, String)> {
    http_smoke_fields_for_source(spec, route, crate::parser::FieldSource::Query)
}

fn http_smoke_header_fields(
    spec: &ApiSpec,
    route: &crate::parser::RestRoute,
) -> Vec<(String, String)> {
    http_smoke_fields_for_source(spec, route, crate::parser::FieldSource::Header)
}

fn http_smoke_form_fields(
    spec: &ApiSpec,
    route: &crate::parser::RestRoute,
) -> Vec<(String, String)> {
    http_smoke_fields_for_source(spec, route, crate::parser::FieldSource::Form)
}

fn http_smoke_fields_for_source(
    spec: &ApiSpec,
    route: &crate::parser::RestRoute,
    source: crate::parser::FieldSource,
) -> Vec<(String, String)> {
    let Some(request_ty) = spec.types.iter().find(|ty| ty.name == route.request) else {
        return Vec::new();
    };
    request_ty
        .fields
        .iter()
        .filter(|field| openapi_field_source(field, route) == source)
        .map(|field| (field_wire_name(field), http_smoke_sample_string(&field.ty)))
        .collect()
}

fn http_smoke_json_body(
    spec: &ApiSpec,
    route: &crate::parser::RestRoute,
) -> Option<serde_json::Value> {
    let request_ty = spec.types.iter().find(|ty| ty.name == route.request)?;
    let mut map = serde_json::Map::new();
    for field in &request_ty.fields {
        if openapi_field_source(field, route) == crate::parser::FieldSource::Json {
            map.insert(
                field_wire_name(field),
                mock_json_for_field_type(spec, &field.ty),
            );
        }
    }
    if map.is_empty() {
        None
    } else {
        Some(serde_json::Value::Object(map))
    }
}

fn http_smoke_sample_string(ty: &str) -> String {
    let normalized = ty.trim();
    if normalized.starts_with("[]") {
        return "string".to_string();
    }
    match normalized {
        "bool" | "boolean" => "true".to_string(),
        "i8" | "i16" | "i32" | "i64" | "int" | "int8" | "int16" | "int32" | "int64" | "u8"
        | "u16" | "u32" | "u64" | "uint" | "uint8" | "uint16" | "uint32" | "uint64" => {
            "1".to_string()
        }
        "f32" | "f64" | "float" | "double" => "1.0".to_string(),
        "json" | "any" | "serde_json::Value" => "{}".to_string(),
        _ => "string".to_string(),
    }
}

fn mock_roze_http_method(method: &crate::parser::HttpMethod) -> &'static str {
    match method {
        crate::parser::HttpMethod::Get => "get",
        crate::parser::HttpMethod::Head => "head",
        crate::parser::HttpMethod::Post => "post",
        crate::parser::HttpMethod::Put => "put",
        crate::parser::HttpMethod::Patch => "patch",
        crate::parser::HttpMethod::Delete => "delete",
    }
}

fn mock_roze_http_path(path: &str) -> String {
    path.split('/')
        .map(|segment| {
            if let Some(param) = segment.strip_prefix(':') {
                format!("{{{param}}}")
            } else {
                segment.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn mock_handler_ident(route: &crate::parser::RestRoute, idx: usize) -> String {
    let base = route
        .handler
        .as_deref()
        .map(str::to_string)
        .unwrap_or_else(|| format!("{}_{}", mock_roze_http_method(&route.method), route.path));
    format!("{}_{}", sanitize_rust_ident(&base), idx)
}

fn mock_json_for_type(spec: &ApiSpec, ty: &str) -> serde_json::Value {
    let Some(type_def) = spec.types.iter().find(|item| item.name == ty) else {
        return serde_json::json!({});
    };
    let mut map = serde_json::Map::new();
    for field in &type_def.fields {
        map.insert(
            field_wire_name(field),
            mock_json_for_field_type(spec, &field.ty),
        );
    }
    serde_json::Value::Object(map)
}

fn mock_json_for_field_type(spec: &ApiSpec, ty: &str) -> serde_json::Value {
    let normalized = ty.trim();
    if let Some(inner) = normalized.strip_prefix("[]") {
        return serde_json::Value::Array(vec![mock_json_for_field_type(spec, inner)]);
    }
    match normalized {
        "String" | "string" => serde_json::json!("string"),
        "bool" | "boolean" => serde_json::json!(true),
        "i8" | "i16" | "i32" | "i64" | "int" | "int8" | "int16" | "int32" | "int64" | "u8"
        | "u16" | "u32" | "u64" | "uint" | "uint8" | "uint16" | "uint32" | "uint64" => {
            serde_json::json!(1)
        }
        "f32" | "f64" | "float" | "double" => serde_json::json!(1.0),
        "json" | "any" | "serde_json::Value" => serde_json::json!({ "example": true }),
        other => mock_json_for_type(spec, other),
    }
}

fn sanitize_package_name(input: &str) -> String {
    let mut out = input
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' {
                ch.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect::<String>();
    while out.contains("--") {
        out = out.replace("--", "-");
    }
    let trimmed = out.trim_matches('-');
    if trimmed.is_empty() {
        "mock-server".to_string()
    } else {
        trimmed.to_string()
    }
}

fn sanitize_rust_ident(input: &str) -> String {
    let mut out = String::new();
    for ch in input.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push('_');
        }
    }
    while out.contains("__") {
        out = out.replace("__", "_");
    }
    let out = out.trim_matches('_');
    if out.is_empty() || out.chars().next().is_some_and(|ch| ch.is_ascii_digit()) {
        format!("mock_{out}")
    } else {
        out.to_string()
    }
}

fn http_method_name(method: &HttpMethod) -> &'static str {
    match method {
        HttpMethod::Get => "GET",
        HttpMethod::Head => "HEAD",
        HttpMethod::Post => "POST",
        HttpMethod::Put => "PUT",
        HttpMethod::Patch => "PATCH",
        HttpMethod::Delete => "DELETE",
    }
}

pub fn write_openapi_json(api: &Path, out: &Path) -> anyhow::Result<()> {
    let document = openapi_document_from_api(api)?;
    if let Some(parent) = out.parent().filter(|parent| !parent.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    fs::write(out, serde_json::to_string_pretty(&document)?)
        .with_context(|| format!("failed to write {}", out.display()))
}

pub fn write_openapi_yaml(api: &Path, out: &Path) -> anyhow::Result<()> {
    let document = openapi_document_from_api(api)?;
    if let Some(parent) = out.parent().filter(|parent| !parent.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    fs::write(out, render_yaml_document(&document))
        .with_context(|| format!("failed to write {}", out.display()))
}

fn openapi_document_from_api(api: &Path) -> anyhow::Result<serde_json::Value> {
    let source = read_api_source(api)?;
    let spec = crate::parser::parse_api(&source)?;
    validate_project_kind(&spec, ProjectKind::Rest)?;
    Ok(openapi_document(&spec))
}

fn render_yaml_document(value: &serde_json::Value) -> String {
    let mut out = String::new();
    render_yaml_value(value, 0, &mut out);
    if !out.ends_with('\n') {
        out.push('\n');
    }
    out
}

fn render_yaml_value(value: &serde_json::Value, indent: usize, out: &mut String) {
    match value {
        serde_json::Value::Object(map) if map.is_empty() => {
            out.push_str(&" ".repeat(indent));
            out.push_str("{}\n");
        }
        serde_json::Value::Object(map) => {
            for (key, value) in map {
                out.push_str(&" ".repeat(indent));
                out.push_str(&render_yaml_key(key));
                if yaml_scalar(value).is_some() || is_empty_collection(value) {
                    out.push_str(": ");
                    out.push_str(&render_yaml_inline(value));
                    out.push('\n');
                } else {
                    out.push_str(":\n");
                    render_yaml_value(value, indent + 2, out);
                }
            }
        }
        serde_json::Value::Array(values) if values.is_empty() => {
            out.push_str(&" ".repeat(indent));
            out.push_str("[]\n");
        }
        serde_json::Value::Array(values) => {
            for value in values {
                out.push_str(&" ".repeat(indent));
                if yaml_scalar(value).is_some() || is_empty_collection(value) {
                    out.push_str("- ");
                    out.push_str(&render_yaml_inline(value));
                    out.push('\n');
                } else {
                    out.push_str("-\n");
                    render_yaml_value(value, indent + 2, out);
                }
            }
        }
        value => {
            out.push_str(&" ".repeat(indent));
            out.push_str(&render_yaml_inline(value));
            out.push('\n');
        }
    }
}

fn render_yaml_inline(value: &serde_json::Value) -> String {
    match yaml_scalar(value) {
        Some(scalar) => scalar,
        None if matches!(value, serde_json::Value::Array(values) if values.is_empty()) => {
            "[]".to_string()
        }
        None if matches!(value, serde_json::Value::Object(map) if map.is_empty()) => {
            "{}".to_string()
        }
        None => quote_yaml_string(&value.to_string()),
    }
}

fn yaml_scalar(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::Null => Some("null".to_string()),
        serde_json::Value::Bool(value) => Some(value.to_string()),
        serde_json::Value::Number(value) => Some(value.to_string()),
        serde_json::Value::String(value) => Some(quote_yaml_string(value)),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => None,
    }
}

fn is_empty_collection(value: &serde_json::Value) -> bool {
    matches!(value, serde_json::Value::Array(values) if values.is_empty())
        || matches!(value, serde_json::Value::Object(map) if map.is_empty())
}

fn render_yaml_key(key: &str) -> String {
    if !key.is_empty()
        && key
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
    {
        key.to_string()
    } else {
        quote_yaml_string(key)
    }
}

fn quote_yaml_string(value: &str) -> String {
    let escaped = value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t");
    format!("\"{escaped}\"")
}

const SIGNATURE_HEADERS: [(&str, &str); 4] = [
    ("rozeKeyId", "X-Roze-Key-Id"),
    ("rozeTimestamp", "X-Roze-Timestamp"),
    ("rozeNonce", "X-Roze-Nonce"),
    ("rozeSignature", "X-Roze-Signature"),
];

pub fn openapi_document(spec: &ApiSpec) -> serde_json::Value {
    let mut paths = serde_json::Map::<String, serde_json::Value>::new();
    for route in &spec.rest_routes {
        if route.websocket {
            continue;
        }
        let path = openapi_path(&rest::full_route_path_for_openapi(spec, route));
        let method = openapi_method_name(&route.method);
        let path_item = paths
            .entry(path)
            .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
        let serde_json::Value::Object(path_item) = path_item else {
            continue;
        };
        path_item.insert(method.to_string(), openapi_operation(spec, route));
    }

    let mut schemas = serde_json::Map::new();
    for ty in &spec.types {
        schemas.insert(ty.name.clone(), openapi_type_schema_for_spec(spec, ty));
    }

    let mut components = serde_json::Map::new();
    components.insert("schemas".to_string(), serde_json::Value::Object(schemas));
    let mut security_schemes = serde_json::Map::new();
    if spec
        .rest_routes
        .iter()
        .any(|route| !route.websocket && route_has_jwt(spec, route))
    {
        security_schemes.insert(
            "bearerAuth".to_string(),
            serde_json::json!({
                "type": "http",
                "scheme": "bearer",
                "bearerFormat": "JWT"
            }),
        );
    }
    if spec.rest_routes.iter().any(|route| route.signature) {
        for (scheme, header) in SIGNATURE_HEADERS {
            security_schemes.insert(
                scheme.to_string(),
                serde_json::json!({
                    "type": "apiKey",
                    "in": "header",
                    "name": header
                }),
            );
        }
    }
    if !security_schemes.is_empty() {
        components.insert(
            "securitySchemes".to_string(),
            serde_json::Value::Object(security_schemes),
        );
    }

    serde_json::json!({
        "openapi": "3.0.0",
        "info": { "title": spec.service, "version": "0.1.0" },
        "servers": openapi_servers(spec),
        "paths": paths,
        "components": components
    })
}

fn openapi_operation(spec: &ApiSpec, route: &crate::parser::RestRoute) -> serde_json::Value {
    let request_ty = spec.types.iter().find(|ty| ty.name == route.request);
    let mut operation = serde_json::Map::new();
    operation.insert(
        "operationId".to_string(),
        serde_json::json!(route
            .handler
            .clone()
            .unwrap_or_else(|| rest::handler_name_for_openapi(&route.method, &route.path))),
    );
    operation.insert("tags".to_string(), serde_json::json!([spec.service]));
    if let Some(server) = &route.server {
        if let Some(ms) = server.timeout_ms {
            operation.insert("x-timeout-ms".into(), ms.into());
        }
        if let Some(bytes) = server.max_bytes {
            operation.insert("x-max-bytes".into(), bytes.into());
        }
    }
    if let Some(doc) = &route.doc {
        operation.insert("summary".to_string(), serde_json::json!(doc));
    }
    let mut security = serde_json::Map::new();
    if route_has_jwt(spec, route)
        || route
            .middlewares
            .iter()
            .any(|mw| mw == "auth" || mw == "jwt")
    {
        security.insert("bearerAuth".to_string(), serde_json::json!([]));
    }
    if route.signature {
        for (scheme, _) in SIGNATURE_HEADERS {
            security.insert(scheme.to_string(), serde_json::json!([]));
        }
    }
    if !security.is_empty() {
        operation.insert("security".to_string(), serde_json::json!([security]));
    }
    if !route.permissions.is_empty() {
        operation.insert(
            "x-roze-permissions".to_string(),
            serde_json::json!(route.permissions),
        );
    }

    let mut parameters = Vec::new();
    let mut json_body_fields = Vec::new();
    let mut form_body_fields = Vec::new();
    if let Some(request_ty) = request_ty {
        for field in expanded_api_fields(spec, request_ty) {
            match openapi_field_source(field, route) {
                crate::parser::FieldSource::Path => {
                    parameters.push(openapi_parameter(field, "path", true))
                }
                crate::parser::FieldSource::Query => {
                    parameters.push(openapi_parameter(field, "query", false))
                }
                crate::parser::FieldSource::Header => {
                    parameters.push(openapi_parameter(field, "header", false))
                }
                crate::parser::FieldSource::Form => form_body_fields.push(field),
                crate::parser::FieldSource::Json => json_body_fields.push(field),
                crate::parser::FieldSource::Auto => {}
            }
        }
    }
    if !parameters.is_empty() {
        operation.insert(
            "parameters".to_string(),
            serde_json::Value::Array(parameters),
        );
    }

    if !form_body_fields.is_empty() {
        operation.insert(
            "requestBody".to_string(),
            openapi_request_body("application/x-www-form-urlencoded", &form_body_fields),
        );
    } else if !json_body_fields.is_empty()
        || (request_ty.is_some_and(|ty| !expanded_api_fields(spec, ty).is_empty())
            && matches!(
                route.method,
                crate::parser::HttpMethod::Post
                    | crate::parser::HttpMethod::Put
                    | crate::parser::HttpMethod::Patch
            ))
    {
        operation.insert(
            "requestBody".to_string(),
            if json_body_fields.is_empty() {
                serde_json::json!({
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": { "$ref": format!("#/components/schemas/{}", route.request) }
                        }
                    }
                })
            } else {
                openapi_request_body("application/json", &json_body_fields)
            },
        );
    }

    let status = route.responses.status();
    let description = route.responses.description();
    let success = if !route.documents_response_body() {
        serde_json::json!({ "description": description })
    } else if route.sse() {
        serde_json::json!({"description":description,"content":{"text/event-stream":{"schema":{"type":"string"}}}})
    } else if route.maud {
        serde_json::json!({
            "description": description,
            "content": {
                "text/html": {
                    "schema": { "type": "string" }
                }
            }
        })
    } else {
        serde_json::json!({
            "description": description,
            "content": {
                "application/json": {
                    "schema": {
                        "type": "object",
                        "required": ["code", "msg", "data"],
                        "properties": {
                            "code": { "type": "integer", "format": "int32", "enum": [0] },
                            "msg": { "type": "string" },
                            "data": { "$ref": format!("#/components/schemas/{}", route.response) }
                        }
                    }
                }
            }
        })
    };
    let mut responses: serde_json::Map<_, _> = route
        .responses
        .descriptions
        .iter()
        .map(|(code, description)| {
            (
                code.to_string(),
                serde_json::json!({ "description": description }),
            )
        })
        .collect();
    responses.insert(status.to_string(), success);
    operation.insert(
        "responses".to_string(),
        serde_json::Value::Object(responses),
    );

    serde_json::Value::Object(operation)
}

fn openapi_servers(spec: &ApiSpec) -> serde_json::Value {
    let mut seen = HashSet::new();
    let mut servers = Vec::new();
    if let Some(prefix) = spec
        .server
        .as_ref()
        .and_then(|server| server.prefix.as_deref())
    {
        if seen.insert(prefix.to_string()) {
            servers.push(serde_json::json!({ "url": prefix }));
        }
    }
    for route in &spec.rest_routes {
        if let Some(prefix) = route
            .server
            .as_ref()
            .and_then(|server| server.prefix.as_deref())
        {
            if seen.insert(prefix.to_string()) {
                servers.push(serde_json::json!({ "url": prefix }));
            }
        }
    }
    if servers.is_empty() {
        servers.push(serde_json::json!({ "url": "/" }));
    }
    serde_json::Value::Array(servers)
}

fn route_has_jwt(spec: &ApiSpec, route: &crate::parser::RestRoute) -> bool {
    route
        .server
        .as_ref()
        .and_then(|server| server.jwt.as_ref())
        .or_else(|| spec.server.as_ref().and_then(|server| server.jwt.as_ref()))
        .is_some()
        || route.transition().is_some()
}

fn openapi_type_schema_for_spec(spec: &ApiSpec, ty: &crate::parser::TypeDef) -> serde_json::Value {
    let mut properties = serde_json::Map::new();
    let mut required = Vec::new();
    for field in expanded_api_fields(spec, ty) {
        properties.insert(field_wire_name(field), openapi_field_schema(field));
        if !openapi_field_is_optional(field) {
            required.push(serde_json::Value::String(field_wire_name(field)));
        }
    }
    serde_json::json!({
        "type": "object",
        "properties": properties,
        "required": required
    })
}

fn openapi_parameter(
    field: &crate::parser::Field,
    location: &str,
    required: bool,
) -> serde_json::Value {
    serde_json::json!({
        "name": field_wire_name(field),
        "in": location,
        "required": required || !openapi_field_is_optional(field),
        "schema": openapi_field_schema(field)
    })
}

fn openapi_request_body(content_type: &str, fields: &[&crate::parser::Field]) -> serde_json::Value {
    let mut properties = serde_json::Map::new();
    let mut required = Vec::new();
    for field in fields {
        properties.insert(field_wire_name(field), openapi_field_schema(field));
        if !openapi_field_is_optional(field) {
            required.push(serde_json::Value::String(field_wire_name(field)));
        }
    }
    serde_json::json!({
        "required": true,
        "content": {
            content_type: {
                "schema": {
                    "type": "object",
                    "properties": properties,
                    "required": required
                }
            }
        }
    })
}

fn expanded_api_fields<'a>(
    spec: &'a ApiSpec,
    ty: &'a crate::parser::TypeDef,
) -> Vec<&'a crate::parser::Field> {
    let mut fields = Vec::new();
    let mut stack = HashSet::new();
    expand_api_fields(spec, ty, &mut stack, &mut fields);
    fields
}

fn expand_api_fields<'a>(
    spec: &'a ApiSpec,
    ty: &'a crate::parser::TypeDef,
    stack: &mut HashSet<String>,
    fields: &mut Vec<&'a crate::parser::Field>,
) {
    if !stack.insert(ty.name.clone()) {
        return;
    }
    for field in &ty.fields {
        if field.embedded {
            if let Some(nested) = spec
                .types
                .iter()
                .find(|candidate| candidate.name == field.ty)
            {
                expand_api_fields(spec, nested, stack, fields);
                continue;
            }
        }
        fields.push(field);
    }
    stack.remove(&ty.name);
}

fn openapi_schema(ty: &str) -> serde_json::Value {
    if let Some((_, value)) = map_key_value_types(ty) {
        return serde_json::json!({
            "type": "object",
            "additionalProperties": openapi_schema(&value)
        });
    }
    if let Some(inner) = collection_element_type(ty) {
        return serde_json::json!({
            "type": "array",
            "items": openapi_schema(&inner)
        });
    }
    match ty {
        "String" | "string" => serde_json::json!({ "type": "string" }),
        "bool" | "boolean" => serde_json::json!({ "type": "boolean" }),
        "i32" | "int32" => serde_json::json!({ "type": "integer", "format": "int32" }),
        "i64" | "int" | "int64" => serde_json::json!({ "type": "integer", "format": "int64" }),
        "u32" | "uint32" => serde_json::json!({ "type": "integer", "format": "uint32" }),
        "u64" | "uint" | "uint64" => serde_json::json!({ "type": "integer", "format": "uint64" }),
        "f32" | "float" => serde_json::json!({ "type": "number", "format": "float" }),
        "f64" | "double" => serde_json::json!({ "type": "number", "format": "double" }),
        "json" | "any" | "serde_json::Value" => serde_json::json!({}),
        other => serde_json::json!({ "$ref": format!("#/components/schemas/{other}") }),
    }
}

fn openapi_field_schema(field: &crate::parser::Field) -> serde_json::Value {
    let mut schema = openapi_schema(&field.ty);
    if let Some(rules) = field.validate.as_deref() {
        apply_openapi_rules(&mut schema, rules);
        if let Some(object) = schema.as_object_mut() {
            object.insert(
                "x-roze-validator".to_string(),
                serde_json::Value::String(rules.to_string()),
            );
        }
    }
    schema
}

fn openapi_field_is_optional(field: &crate::parser::Field) -> bool {
    field.wire_option("optional").is_some()
        || field.validate.as_deref().is_some_and(|rules| {
            openapi_has_rule(rules, "optional") || openapi_has_rule(rules, "omitempty")
        })
}

fn apply_openapi_rules(schema: &mut serde_json::Value, rules: &str) {
    let Some(object) = schema.as_object_mut() else {
        return;
    };
    let schema_type = object
        .get("type")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    let outer_rules = rules.split_once(",dive").map_or(rules, |(outer, _)| outer);

    match schema_type.as_deref() {
        Some("string") => apply_openapi_string_rules(object, outer_rules),
        Some("integer") | Some("number") => apply_openapi_numeric_rules(object, outer_rules),
        Some("array") => {
            apply_openapi_size_rules(object, outer_rules, "minItems", "maxItems");
            if let Some(inner_rules) = rules.split_once("dive,").map(|(_, inner)| inner) {
                if let Some(items) = object.get_mut("items") {
                    apply_openapi_rules(items, inner_rules);
                }
            }
        }
        Some("object") => {
            apply_openapi_size_rules(object, outer_rules, "minProperties", "maxProperties");
            if let Some(inner_rules) = rules.split_once("dive,").map(|(_, inner)| inner) {
                let (key_rules, value_rules) = split_openapi_map_rules(inner_rules);
                if let Some(key_rules) = key_rules {
                    let mut key_schema = serde_json::json!({ "type": "string" });
                    apply_openapi_rules(&mut key_schema, key_rules);
                    object.insert("x-roze-map-key-schema".to_string(), key_schema);
                }
                if let Some(values) = object.get_mut("additionalProperties") {
                    apply_openapi_rules(values, value_rules);
                }
            }
        }
        _ => {}
    }

    if let Some(values) = openapi_rule_value(outer_rules, "oneof") {
        let values = values
            .split_whitespace()
            .map(|value| openapi_enum_value(value, schema_type.as_deref()))
            .collect::<Vec<_>>();
        if !values.is_empty() {
            object.insert("enum".to_string(), serde_json::Value::Array(values));
        }
    }
}

fn split_openapi_map_rules(rules: &str) -> (Option<&str>, &str) {
    let Some(key_rules) = rules.strip_prefix("keys,") else {
        return (None, rules);
    };
    if let Some((keys, values)) = key_rules.split_once(",endkeys,") {
        return (Some(keys), values);
    }
    if let Some(keys) = key_rules.strip_suffix(",endkeys") {
        return (Some(keys), "");
    }
    (None, rules)
}

fn apply_openapi_string_rules(
    object: &mut serde_json::Map<String, serde_json::Value>,
    rules: &str,
) {
    apply_openapi_size_rules(object, rules, "minLength", "maxLength");
    if let Some(length) = openapi_rule_number(rules, "len") {
        object.insert("minLength".to_string(), length.clone());
        object.insert("maxLength".to_string(), length);
    }
    let format = [
        ("uuid", "uuid"),
        ("email", "email"),
        ("url", "uri"),
        ("ipv4", "ipv4"),
        ("ipv6", "ipv6"),
    ]
    .into_iter()
    .find_map(|(rule, format)| openapi_has_rule(rules, rule).then_some(format));
    if let Some(format) = format {
        object.insert(
            "format".to_string(),
            serde_json::Value::String(format.to_string()),
        );
    } else if openapi_has_rule(rules, "ip") {
        object.insert(
            "oneOf".to_string(),
            serde_json::json!([{ "format": "ipv4" }, { "format": "ipv6" }]),
        );
    }
}

fn apply_openapi_numeric_rules(
    object: &mut serde_json::Map<String, serde_json::Value>,
    rules: &str,
) {
    for (rule, keyword) in [
        ("gte", "minimum"),
        ("min", "minimum"),
        ("lte", "maximum"),
        ("max", "maximum"),
    ] {
        if let Some(value) = openapi_rule_number(rules, rule) {
            object.insert(keyword.to_string(), value);
        }
    }
    if let Some(value) = openapi_rule_number(rules, "gt") {
        object.insert("minimum".to_string(), value);
        object.insert(
            "exclusiveMinimum".to_string(),
            serde_json::Value::Bool(true),
        );
    }
    if let Some(value) = openapi_rule_number(rules, "lt") {
        object.insert("maximum".to_string(), value);
        object.insert(
            "exclusiveMaximum".to_string(),
            serde_json::Value::Bool(true),
        );
    }
    if openapi_has_rule(rules, "nonnegative") {
        object.insert("minimum".to_string(), serde_json::json!(0));
    }
    if openapi_has_rule(rules, "page") {
        object.insert("minimum".to_string(), serde_json::json!(1));
    }
    if openapi_has_rule(rules, "limit") {
        object.insert("minimum".to_string(), serde_json::json!(1));
    }
}

fn apply_openapi_size_rules(
    object: &mut serde_json::Map<String, serde_json::Value>,
    rules: &str,
    minimum: &str,
    maximum: &str,
) {
    let min = openapi_rule_number(rules, "min_items")
        .or_else(|| openapi_rule_number(rules, "min"))
        .or_else(|| openapi_rule_number(rules, "gte"));
    let max = openapi_rule_number(rules, "max_items")
        .or_else(|| openapi_rule_number(rules, "max"))
        .or_else(|| openapi_rule_number(rules, "lte"));
    if let Some(length) = openapi_rule_number(rules, "len") {
        object.insert(minimum.to_string(), length.clone());
        object.insert(maximum.to_string(), length);
    } else {
        if let Some(min) = min {
            object.insert(minimum.to_string(), min);
        }
        if let Some(max) = max {
            object.insert(maximum.to_string(), max);
        }
    }
}

fn openapi_enum_value(value: &str, schema_type: Option<&str>) -> serde_json::Value {
    match schema_type {
        Some("integer") => value
            .parse::<i64>()
            .map_or_else(|_| serde_json::json!(value), serde_json::Value::from),
        Some("number") => value
            .parse::<f64>()
            .map_or_else(|_| serde_json::json!(value), serde_json::Value::from),
        Some("boolean") => value
            .parse::<bool>()
            .map_or_else(|_| serde_json::json!(value), serde_json::Value::from),
        _ => serde_json::json!(value),
    }
}

fn openapi_has_rule(rules: &str, name: &str) -> bool {
    rules.split(',').map(str::trim).any(|rule| rule == name)
}

fn openapi_rule_value<'a>(rules: &'a str, name: &str) -> Option<&'a str> {
    rules.split(',').map(str::trim).find_map(|rule| {
        let (key, value) = rule.split_once('=')?;
        (key.trim() == name).then_some(value.trim())
    })
}

fn openapi_rule_number(rules: &str, name: &str) -> Option<serde_json::Value> {
    let value = openapi_rule_value(rules, name)?;
    if let Ok(value) = value.parse::<i64>() {
        return Some(serde_json::Value::from(value));
    }
    value.parse::<f64>().ok().map(serde_json::Value::from)
}

fn collection_element_type(ty: &str) -> Option<String> {
    let ty = ty.trim();
    if let Some(inner) = ty.strip_prefix("[]") {
        return Some(inner.trim_start_matches('*').trim().to_string());
    }
    if let Some(inner) = ty
        .strip_prefix("Vec<")
        .and_then(|raw| raw.strip_suffix('>'))
    {
        return Some(inner.trim_start_matches('*').trim().to_string());
    }
    None
}

fn map_key_value_types(ty: &str) -> Option<(String, String)> {
    let ty = ty.trim();
    if let Some(rest) = ty.strip_prefix("map[") {
        let (key, value) = rest.split_once(']')?;
        return Some((key.trim().to_string(), value.trim().to_string()));
    }
    if let Some(inner) = ty
        .strip_prefix("HashMap<")
        .and_then(|raw| raw.strip_suffix('>'))
    {
        let (key, value) = inner.split_once(',')?;
        return Some((key.trim().to_string(), value.trim().to_string()));
    }
    None
}

fn openapi_field_source(
    field: &crate::parser::Field,
    route: &crate::parser::RestRoute,
) -> crate::parser::FieldSource {
    match field.source {
        crate::parser::FieldSource::Auto => {
            let name = normalize_ident(&field_wire_name(field));
            if route_path_params(&route.path).contains(&name) {
                crate::parser::FieldSource::Path
            } else if matches!(
                route.method,
                crate::parser::HttpMethod::Get
                    | crate::parser::HttpMethod::Head
                    | crate::parser::HttpMethod::Delete
            ) {
                crate::parser::FieldSource::Query
            } else {
                crate::parser::FieldSource::Json
            }
        }
        other => other,
    }
}

fn openapi_path(path: &str) -> String {
    let mut out = String::new();
    let mut chars = path.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == ':' {
            let mut name = String::new();
            while let Some(&next) = chars.peek() {
                if next == '/' {
                    break;
                }
                name.push(next);
                chars.next();
            }
            if name.is_empty() {
                out.push(':');
            } else {
                out.push('{');
                out.push_str(&name);
                out.push('}');
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn route_path_params(path: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut chars = path.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            ':' => {
                let mut name = String::new();
                while let Some(&next) = chars.peek() {
                    if next == '/' {
                        break;
                    }
                    name.push(next);
                    chars.next();
                }
                if !name.is_empty() {
                    names.push(normalize_ident(&name));
                }
            }
            '{' => {
                let mut name = String::new();
                for next in chars.by_ref() {
                    if next == '}' {
                        break;
                    }
                    name.push(next);
                }
                if !name.is_empty() {
                    names.push(normalize_ident(&name));
                }
            }
            _ => {}
        }
    }
    names
}

fn field_wire_name(field: &crate::parser::Field) -> String {
    field
        .wire_name
        .as_deref()
        .or(field.json_name.as_deref())
        .unwrap_or(&field.name)
        .to_string()
}

fn normalize_ident(input: &str) -> String {
    input.replace('-', "_")
}

fn openapi_method_name(method: &crate::parser::HttpMethod) -> &'static str {
    match method {
        crate::parser::HttpMethod::Get => "get",
        crate::parser::HttpMethod::Head => "head",
        crate::parser::HttpMethod::Post => "post",
        crate::parser::HttpMethod::Put => "put",
        crate::parser::HttpMethod::Patch => "patch",
        crate::parser::HttpMethod::Delete => "delete",
    }
}

pub fn write_ts_client(api: &Path, out: &Path) -> anyhow::Result<()> {
    let source = read_api_source(api)?;
    let spec = crate::parser::parse_api(&source)?;
    validate_project_kind(&spec, ProjectKind::Rest)?;
    if let Some(parent) = out.parent().filter(|parent| !parent.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    fs::write(out, client::render_ts_client(&spec))
        .with_context(|| format!("failed to write {}", out.display()))
}

pub fn write_js_client(api: &Path, out: &Path) -> anyhow::Result<()> {
    let source = read_api_source(api)?;
    let spec = crate::parser::parse_api(&source)?;
    validate_project_kind(&spec, ProjectKind::Rest)?;
    if let Some(parent) = out.parent().filter(|parent| !parent.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    fs::write(out, client::render_js_client(&spec))
        .with_context(|| format!("failed to write {}", out.display()))
}

pub fn write_swift_client(api: &Path, out: &Path, package: Option<&str>) -> anyhow::Result<()> {
    let source = read_api_source(api)?;
    let spec = crate::parser::parse_api(&source)?;
    validate_project_kind(&spec, ProjectKind::Rest)?;
    client::swift::write(&spec, out, package)
}

fn api_generate_handler(command: GeneratorCommand) -> anyhow::Result<()> {
    match command {
        GeneratorCommand::ApiGenerate { api, out, options } => {
            let rpc_clients = merge_rpc_client_bindings(
                read_api_rpc_client_bindings(&api)?,
                read_project_rpc_client_bindings(&out)?,
            );
            let source = read_api_source(&api)?;
            let spec = crate::parser::parse_api(&source)?;
            validate_project_kind(&spec, ProjectKind::Rest)?;
            generate_rest_project_with_rpc_clients(&spec, &out, options, &rpc_clients)
                .with_context(|| format!("failed to generate api project at {}", out.display()))
        }
        other => bail!("unexpected command variant for api.generate: {other:?}"),
    }
}

fn api_new_handler(command: GeneratorCommand) -> anyhow::Result<()> {
    match command {
        GeneratorCommand::ApiNew { name, out, options } => create_api_project(&name, &out, options)
            .with_context(|| format!("failed to create api project at {}", out.display())),
        other => bail!("unexpected command variant for api.new: {other:?}"),
    }
}

fn rpc_generate_handler(command: GeneratorCommand) -> anyhow::Result<()> {
    match command {
        GeneratorCommand::RpcGenerate { api, out, options } => {
            let source = read_api_source(&api)?;
            let spec = crate::parser::parse_api(&source)?;
            validate_project_kind(&spec, ProjectKind::Rpc)?;
            generate_rpc_project(&spec, &out, options)
                .with_context(|| format!("failed to generate rpc project at {}", out.display()))
        }
        other => bail!("unexpected command variant for rpc.generate: {other:?}"),
    }
}

fn rpc_new_handler(command: GeneratorCommand) -> anyhow::Result<()> {
    match command {
        GeneratorCommand::RpcNew { name, out, options } => create_rpc_project(&name, &out, options)
            .with_context(|| format!("failed to create rpc project at {}", out.display())),
        other => bail!("unexpected command variant for rpc.new: {other:?}"),
    }
}

fn model_generate_handler(command: GeneratorCommand) -> anyhow::Result<()> {
    match command {
        GeneratorCommand::ModelGenerate {
            schema,
            out,
            options,
            format,
            orm,
        } => {
            let source = fs::read_to_string(&schema)
                .with_context(|| format!("failed to read {}", schema.display()))?;
            model::generate_model_project(&source, &out, options, format, orm)
                .with_context(|| format!("failed to generate model scaffold at {}", out.display()))
        }
        other => bail!("unexpected command variant for model.generate: {other:?}"),
    }
}

fn model_inspect_handler(command: GeneratorCommand) -> anyhow::Result<()> {
    match command {
        GeneratorCommand::ModelInspect {
            table,
            schema,
            db_url,
            db_kind,
            sample_size,
            out,
            options,
            orm,
        } => {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .context("failed to create async runtime for model inspection")?;
            rt.block_on(async move {
                model::inspect_model_project(
                    &table,
                    schema.as_deref(),
                    &db_url,
                    db_kind,
                    sample_size,
                    &out,
                    options,
                    orm,
                )
                .await
                .with_context(|| format!("failed to inspect model for table `{table}`"))
            })
        }
        other => bail!("unexpected command variant for model.inspect: {other:?}"),
    }
}

fn validate_project_kind(spec: &ApiSpec, kind: ProjectKind) -> anyhow::Result<()> {
    match kind {
        ProjectKind::Rest => {
            if spec.rest_routes.is_empty() {
                bail!("api projects require at least one REST route");
            }
            if !spec.rpc_methods.is_empty() {
                bail!("api projects cannot contain `rpc` methods; use `rozectl rpc generate`");
            }
        }
        ProjectKind::Rpc => {
            if spec.rpc_methods.is_empty() {
                bail!("rpc projects require at least one `rpc` method");
            }
            if !spec.rest_routes.is_empty() {
                bail!("rpc projects cannot contain REST routes; use `rozectl api generate`");
            }
        }
    }
    Ok(())
}

pub fn create_api_project(
    service: &str,
    out: &Path,
    options: GenerateOptions,
) -> anyhow::Result<()> {
    let source = api_template(service);
    create_api_project_from_source(service, out, options, source)
}

pub fn create_api_project_from_source(
    service: &str,
    out: &Path,
    options: GenerateOptions,
    source: String,
) -> anyhow::Result<()> {
    let spec = crate::parser::parse_api(&source)?;
    let rpc_clients = read_project_rpc_client_bindings(out)?;
    let plan = plan::GenerationPlan::prepare(out, options.mode)?;
    generate_rest_project_in_place(&spec, plan.staged(), out, options, &rpc_clients)?;
    let api_path = plan.staged().join(format!("{}.api", service));
    fs::write(&api_path, &source)
        .with_context(|| format!("failed to write {}", api_path.display()))?;
    plan.commit()?;
    register_workspace_member(out)?;
    Ok(())
}

pub fn create_rpc_project(
    service: &str,
    out: &Path,
    options: GenerateOptions,
) -> anyhow::Result<()> {
    let source = rpc_template(service);
    create_rpc_project_from_source(service, out, options, source)
}

pub fn create_rpc_project_from_source(
    service: &str,
    out: &Path,
    options: GenerateOptions,
    source: String,
) -> anyhow::Result<()> {
    let spec = crate::parser::parse_api(&source)?;
    let rpc_clients = read_project_rpc_client_bindings(out)?;
    let plan = plan::GenerationPlan::prepare(out, options.mode)?;
    generate_rpc_project_in_place(&spec, plan.staged(), out, options, &rpc_clients)?;
    let api_path = plan.staged().join(format!("{}.api", service));
    fs::write(&api_path, &source)
        .with_context(|| format!("failed to write {}", api_path.display()))?;
    plan.commit()?;
    register_workspace_member(out)?;
    Ok(())
}

fn cleanup_rest_project(out: &Path) -> anyhow::Result<()> {
    remove_path_if_exists(&out.join("build.rs"))?;
    remove_path_if_exists(&out.join("proto"))?;
    remove_path_if_exists(&out.join("src/client.rs"))?;
    remove_path_if_exists(&out.join("src/pb.rs"))?;
    remove_path_if_exists(&out.join("src/rpc.rs"))?;
    Ok(())
}

pub(super) fn cleanup_rpc_project(out: &Path) -> anyhow::Result<()> {
    remove_path_if_exists(&out.join("src/handler"))?;
    remove_path_if_exists(&out.join("src/logic"))?;
    remove_path_if_exists(&out.join("src/openapi.rs"))?;
    Ok(())
}

fn remove_path_if_exists(path: &Path) -> anyhow::Result<()> {
    if !path.exists() {
        return Ok(());
    }
    if path.is_dir() {
        fs::remove_dir_all(path).with_context(|| format!("failed to remove {}", path.display()))
    } else {
        fs::remove_file(path).with_context(|| format!("failed to remove {}", path.display()))
    }
}

fn migrate_flat_module_file(
    out: &Path,
    old_relative: &str,
    new_relative: &str,
    mode: GenerateMode,
) -> anyhow::Result<()> {
    let old_path = out.join(old_relative);
    let new_path = out.join(new_relative);
    if !old_path.exists() {
        return Ok(());
    }
    if mode == GenerateMode::Update && !new_path.exists() {
        if let Some(parent) = new_path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::rename(&old_path, &new_path).with_context(|| {
            format!(
                "failed to migrate {} to {}",
                old_path.display(),
                new_path.display()
            )
        })?;
        return Ok(());
    }
    remove_path_if_exists(&old_path)
}

#[cfg(test)]
fn generate_rest_project(
    spec: &ApiSpec,
    out: &Path,
    options: GenerateOptions,
) -> anyhow::Result<()> {
    let rpc_clients = read_project_rpc_client_bindings(out)?;
    generate_rest_project_with_rpc_clients(spec, out, options, &rpc_clients)
}

fn generate_rest_project_with_rpc_clients(
    spec: &ApiSpec,
    out: &Path,
    options: GenerateOptions,
    rpc_clients: &[RpcClientBinding],
) -> anyhow::Result<()> {
    let plan = plan::GenerationPlan::prepare(out, options.mode)?;
    generate_rest_project_in_place(spec, plan.staged(), out, options, rpc_clients)?;
    sync_managed_service_if_present(plan.staged())?;
    plan.commit()
}

fn generate_rest_project_in_place(
    spec: &ApiSpec,
    out: &Path,
    logical_out: &Path,
    options: GenerateOptions,
    rpc_clients: &[RpcClientBinding],
) -> anyhow::Result<()> {
    ensure_output(out, options.mode)?;
    if matches!(options.mode, GenerateMode::Force) {
        cleanup_rest_project(out)?;
    }
    remove_path_if_exists(&out.join("src/handler"))?;

    fs::create_dir_all(out.join("src"))?;
    fs::create_dir_all(out.join("src/config"))?;
    fs::create_dir_all(out.join("src/handler"))?;
    fs::create_dir_all(out.join("src/logic"))?;
    fs::create_dir_all(out.join("src/middleware"))?;
    fs::create_dir_all(out.join("src/openapi"))?;
    fs::create_dir_all(out.join("src/route"))?;
    fs::create_dir_all(out.join("src/svc"))?;
    fs::create_dir_all(out.join("src/types"))?;
    fs::create_dir_all(out.join("ops"))?;
    fs::create_dir_all(out.join(".cargo"))?;
    fs::create_dir_all(out.join(".github/workflows"))?;
    write_cargo_toml_with_rpc_clients(
        spec,
        out,
        logical_out,
        options,
        ProjectKind::Rest,
        rpc_clients,
    )?;
    fs::write(out.join(".cargo/config.toml"), cargo_config())?;
    fs::write(out.join("README.md"), readme(spec, ProjectKind::Rest))?;
    fs::write(
        out.join("ops/production-evidence.md"),
        production_evidence_runbook(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/governance-baseline.yaml"),
        governance_baseline_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/prometheus-rules.yaml"),
        prometheus_rules_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/grafana-dashboard.json"),
        grafana_dashboard_json(spec, ProjectKind::Rest),
    )?;
    fs::write(out.join("ops/slo.yaml"), slo_yaml(spec, ProjectKind::Rest))?;
    fs::write(
        out.join("ops/failure-injection-plan.yaml"),
        failure_injection_plan_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/release-rollout.yaml"),
        release_rollout_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/incident-response.yaml"),
        incident_response_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/capacity-plan.yaml"),
        capacity_plan_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/security-readiness.yaml"),
        security_readiness_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/production-gate.yaml"),
        production_gate_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/regeneration-policy.yaml"),
        regeneration_policy_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/client-contract.yaml"),
        client_contract_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/config-governance.yaml"),
        config_governance_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/reliable-events.yaml"),
        reliable_events_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/dependency-governance.yaml"),
        dependency_governance_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/data-consistency.yaml"),
        data_consistency_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/observability-contract.yaml"),
        observability_contract_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/runtime-hardening.yaml"),
        runtime_hardening_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/error-contract.yaml"),
        error_contract_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/deployment-topology.yaml"),
        deployment_topology_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/service-communication.yaml"),
        service_communication_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/cache-governance.yaml"),
        cache_governance_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/data-access-governance.yaml"),
        data_access_governance_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/interface-governance.yaml"),
        interface_governance_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/production-verify.ps1"),
        production_verify_ps1(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/production-verify.sh"),
        production_verify_sh(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/ci-evidence-policy.yaml"),
        ci_evidence_policy_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join("ops/evidence-manifest.yaml"),
        evidence_manifest_yaml(spec, ProjectKind::Rest),
    )?;
    fs::write(
        out.join(".github/workflows/roze-production-verify.yml"),
        production_verify_workflow_yml(spec, ProjectKind::Rest),
    )?;
    write_preserved(
        &out.join("config.yaml"),
        config_yaml(spec, ProjectKind::Rest),
        options.mode,
    )?;
    remove_path_if_exists(&out.join("src/config.rs"))?;
    remove_path_if_exists(&out.join("src/openapi.rs"))?;
    remove_path_if_exists(&out.join("src/types.rs"))?;
    let config_migration = migrate_legacy_config_module(out, options.mode)?;
    write_preserved(&out.join("src/config/mod.rs"), config_rs(), options.mode)?;
    fs::write(out.join("src/openapi/mod.rs"), rest::render_openapi(spec))?;
    fs::write(
        out.join("src/handler/mod.rs"),
        rest::render_handler_mod(spec),
    )?;
    fs::write(out.join("src/route/mod.rs"), rest::render_route_mod(spec))?;
    for (group, content) in rest::render_route_group_mods(spec) {
        fs::write(out.join("src/route").join(format!("{group}.rs")), content)?;
    }
    for (group, content) in rest::render_handler_group_mods(spec) {
        let dir = out.join("src/handler").join(&group);
        fs::create_dir_all(&dir)?;
        fs::write(dir.join("mod.rs"), content)?;
    }
    for (group, handler, content) in rest::render_handler_files(spec) {
        let dir = out.join("src/handler").join(&group);
        fs::create_dir_all(&dir)?;
        fs::write(dir.join(format!("{handler}.rs")), content)?;
    }
    migrate_flat_module_file(
        out,
        "src/middleware.rs",
        "src/middleware/mod.rs",
        options.mode,
    )?;
    fs::write(
        out.join("src/middleware/mod.rs"),
        rest::render_middleware_mod(spec),
    )?;
    write_preserved(
        &out.join("src/middleware/app.rs"),
        rest::render_application_middleware(),
        options.mode,
    )?;
    migrate_legacy_application_hook(out, options.mode)?;
    write_preserved(
        &out.join("src/application.rs"),
        application_context_rs(),
        options.mode,
    )?;
    write_preserved(
        &out.join("src/application_config.rs"),
        application_config_rs(),
        options.mode,
    )?;
    for (name, content) in rest::render_middleware_files(spec) {
        write_preserved(
            &out.join("src/middleware").join(format!("{name}.rs")),
            content,
            options.mode,
        )?;
    }
    let logic_groups = rest::render_logic_group_mods(spec);
    let logic_files = rest::render_logic_files(spec);
    let generated_groups = logic_groups
        .iter()
        .map(|(group, _)| group.clone())
        .collect();
    migrate_legacy_logic_prelude(
        &out.join("src/logic/mod.rs"),
        &out.join("src/logic/prelude.rs"),
        &generated_groups,
        options.mode,
    )?;
    fs::write(out.join("src/logic/mod.rs"), rest::render_logic_mod(spec))?;
    write_preserved(
        &out.join("src/logic/prelude.rs"),
        logic_prelude_rs(),
        options.mode,
    )?;
    for (group, content) in logic_groups {
        let dir = out.join("src/logic").join(&group);
        fs::create_dir_all(&dir)?;
        let generated_handlers = logic_files
            .iter()
            .filter(|(handler_group, _, _)| handler_group == &group)
            .map(|(_, handler, _)| handler.clone())
            .collect();
        migrate_legacy_logic_prelude(
            &dir.join("mod.rs"),
            &dir.join("prelude.rs"),
            &generated_handlers,
            options.mode,
        )?;
        fs::write(dir.join("mod.rs"), content)?;
        write_preserved(
            &dir.join("prelude.rs"),
            logic_group_prelude_rs(&group),
            options.mode,
        )?;
    }
    for (group, handler, content) in logic_files {
        let dir = out.join("src/logic").join(&group);
        fs::create_dir_all(&dir)?;
        write_preserved_logic(&dir.join(format!("{handler}.rs")), content, options.mode)?;
    }
    fs::write(
        out.join("src/types/mod.rs"),
        types::render_types(&spec.types),
    )?;
    fs::write(
        out.join("src/svc/mod.rs"),
        rest_service_context_rs(rpc_clients, spec_uses_idempotency(spec)),
    )?;
    fs::write(
        out.join("src/main.rs"),
        rest::render_rest_main(spec, config_migration != ConfigMigration::PreservedCustom),
    )?;
    ensure_model_module(out)?;
    if model::is_mongo_model_project(out) {
        model::restore_mongo_service_wiring(out)?;
    }
    format_new_project_rust(out, options.mode)?;
    Ok(())
}

pub(super) fn generate_rpc_project(
    spec: &ApiSpec,
    out: &Path,
    options: GenerateOptions,
) -> anyhow::Result<()> {
    let rpc_clients = read_project_rpc_client_bindings(out)?;
    generate_rpc_project_with_rpc_clients(spec, out, options, &rpc_clients)
}

fn generate_rpc_project_with_rpc_clients(
    spec: &ApiSpec,
    out: &Path,
    options: GenerateOptions,
    rpc_clients: &[RpcClientBinding],
) -> anyhow::Result<()> {
    let plan = plan::GenerationPlan::prepare(out, options.mode)?;
    generate_rpc_project_in_place(spec, plan.staged(), out, options, rpc_clients)?;
    sync_managed_service_if_present(plan.staged())?;
    plan.commit()
}

pub(super) fn sync_managed_service_if_present(out: &Path) -> anyhow::Result<()> {
    if out.join("roze-service.yaml").is_file() {
        crate::service::sync(out, false)?;
    }
    Ok(())
}

fn generate_rpc_project_in_place(
    spec: &ApiSpec,
    out: &Path,
    logical_out: &Path,
    options: GenerateOptions,
    rpc_clients: &[RpcClientBinding],
) -> anyhow::Result<()> {
    ensure_output(out, options.mode)?;
    if matches!(options.mode, GenerateMode::Force) {
        cleanup_rpc_project(out)?;
    }

    fs::create_dir_all(out.join("src"))?;
    fs::create_dir_all(out.join("src/client"))?;
    fs::create_dir_all(out.join("src/config"))?;
    fs::create_dir_all(out.join("src/logic"))?;
    fs::create_dir_all(out.join("src/pb"))?;
    fs::create_dir_all(out.join("src/server"))?;
    fs::create_dir_all(out.join("src/svc"))?;
    fs::create_dir_all(out.join("src/types"))?;
    fs::create_dir_all(out.join("ops"))?;
    fs::create_dir_all(out.join("proto"))?;
    fs::create_dir_all(out.join(".cargo"))?;
    fs::create_dir_all(out.join(".github/workflows"))?;
    remove_path_if_exists(&out.join("src/client.rs"))?;
    remove_path_if_exists(&out.join("src/config.rs"))?;
    remove_path_if_exists(&out.join("src/pb.rs"))?;
    remove_path_if_exists(&out.join("src/rpc.rs"))?;
    remove_path_if_exists(&out.join("src/types.rs"))?;
    write_cargo_toml_with_rpc_clients(
        spec,
        out,
        logical_out,
        options,
        ProjectKind::Rpc,
        rpc_clients,
    )?;
    fs::write(out.join(".cargo/config.toml"), cargo_config())?;
    fs::write(out.join("README.md"), readme(spec, ProjectKind::Rpc))?;
    fs::write(
        out.join("ops/production-evidence.md"),
        production_evidence_runbook(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/governance-baseline.yaml"),
        governance_baseline_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/prometheus-rules.yaml"),
        prometheus_rules_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/grafana-dashboard.json"),
        grafana_dashboard_json(spec, ProjectKind::Rpc),
    )?;
    fs::write(out.join("ops/slo.yaml"), slo_yaml(spec, ProjectKind::Rpc))?;
    fs::write(
        out.join("ops/failure-injection-plan.yaml"),
        failure_injection_plan_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/release-rollout.yaml"),
        release_rollout_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/incident-response.yaml"),
        incident_response_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/capacity-plan.yaml"),
        capacity_plan_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/security-readiness.yaml"),
        security_readiness_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/production-gate.yaml"),
        production_gate_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/regeneration-policy.yaml"),
        regeneration_policy_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/client-contract.yaml"),
        client_contract_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/config-governance.yaml"),
        config_governance_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/reliable-events.yaml"),
        reliable_events_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/dependency-governance.yaml"),
        dependency_governance_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/data-consistency.yaml"),
        data_consistency_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/observability-contract.yaml"),
        observability_contract_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/runtime-hardening.yaml"),
        runtime_hardening_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/error-contract.yaml"),
        error_contract_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/deployment-topology.yaml"),
        deployment_topology_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/service-communication.yaml"),
        service_communication_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/cache-governance.yaml"),
        cache_governance_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/data-access-governance.yaml"),
        data_access_governance_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/interface-governance.yaml"),
        interface_governance_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/production-verify.ps1"),
        production_verify_ps1(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/production-verify.sh"),
        production_verify_sh(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/ci-evidence-policy.yaml"),
        ci_evidence_policy_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join("ops/evidence-manifest.yaml"),
        evidence_manifest_yaml(spec, ProjectKind::Rpc),
    )?;
    fs::write(
        out.join(".github/workflows/roze-production-verify.yml"),
        production_verify_workflow_yml(spec, ProjectKind::Rpc),
    )?;
    fs::write(out.join("build.rs"), build_rs())?;
    write_preserved(
        &out.join("config.yaml"),
        config_yaml(spec, ProjectKind::Rpc),
        options.mode,
    )?;
    let config_migration = migrate_legacy_config_module(out, options.mode)?;
    write_preserved(&out.join("src/config/mod.rs"), config_rs(), options.mode)?;
    fs::write(out.join("src/pb/mod.rs"), render_pb(spec))?;
    let (optional_mongo, shared_lib) = rpc_manifest_options(out)?;
    fs::write(
        out.join("src/types/mod.rs"),
        types::render_types(&spec.types),
    )?;
    fs::write(
        out.join("src/svc/mod.rs"),
        rpc_service_context_rs(rpc_clients, spec_uses_idempotency(spec), optional_mongo),
    )?;
    migrate_legacy_application_hook(out, options.mode)?;
    write_preserved(
        &out.join("src/application.rs"),
        application_context_rs(),
        options.mode,
    )?;
    write_preserved(
        &out.join("src/application_config.rs"),
        application_config_rs(),
        options.mode,
    )?;
    fs::write(out.join("src/server/mod.rs"), rpc::render_rpc(spec))?;
    fs::write(out.join("src/client/mod.rs"), rpc::render_client(spec))?;
    let logic_files = rpc::render_logic_files(spec);
    let generated_methods = logic_files
        .iter()
        .map(|(method, _)| method.clone())
        .collect();
    migrate_legacy_logic_prelude(
        &out.join("src/logic/mod.rs"),
        &out.join("src/logic/prelude.rs"),
        &generated_methods,
        options.mode,
    )?;
    fs::write(out.join("src/logic/mod.rs"), rpc::render_logic_mod(spec))?;
    write_preserved(
        &out.join("src/logic/prelude.rs"),
        logic_prelude_rs(),
        options.mode,
    )?;
    for (method, content) in logic_files {
        write_preserved_logic(
            &out.join("src/logic").join(format!("{method}.rs")),
            content,
            options.mode,
        )?;
    }
    fs::write(out.join("src/lib.rs"), rpc::render_lib())?;
    fs::write(
        out.join("src/main.rs"),
        rpc::render_main(
            spec,
            config_migration != ConfigMigration::PreservedCustom,
            shared_lib.as_deref(),
        ),
    )?;
    fs::write(out.join("proto/service.proto"), render_proto(spec)?)?;
    ensure_model_module(out)?;
    format_new_project_rust(out, options.mode)?;
    Ok(())
}

fn format_new_project_rust(out: &Path, mode: GenerateMode) -> anyhow::Result<()> {
    let mut rust_files = Vec::new();
    collect_rust_files(&out.join("src"), &mut rust_files)?;
    let build_rs = out.join("build.rs");
    if build_rs.is_file() {
        rust_files.push(build_rs);
    }
    if mode == GenerateMode::Update {
        rust_files.retain(|path| is_framework_owned_rust_file(out, path));
    }
    format_generated_rust_files(out, &rust_files)
}

pub(super) fn format_generated_rust_files(
    out: &Path,
    rust_files: &[PathBuf],
) -> anyhow::Result<()> {
    let mut rust_files = rust_files.to_vec();
    rust_files.sort();
    rust_files.dedup();
    if rust_files.is_empty() {
        return Ok(());
    }

    let status = Command::new("rustfmt")
        .args(["--edition", "2021"])
        .args(["--config", "skip_children=true"])
        .args(&rust_files)
        .status()
        .context("failed to run rustfmt for generated Rust files")?;
    if !status.success() {
        bail!("rustfmt failed for generated project at {}", out.display());
    }
    Ok(())
}

fn is_framework_owned_rust_file(out: &Path, path: &Path) -> bool {
    let Ok(relative) = path.strip_prefix(out) else {
        return false;
    };
    let normalized = relative.to_string_lossy().replace('\\', "/");
    if matches!(
        normalized.as_str(),
        "build.rs" | "src/lib.rs" | "src/main.rs"
    ) {
        return true;
    }
    if [
        "src/client/",
        "src/handler/",
        "src/openapi/",
        "src/pb/",
        "src/route/",
        "src/server/",
        "src/types/",
    ]
    .iter()
    .any(|prefix| normalized.starts_with(prefix))
    {
        return true;
    }
    if normalized == "src/middleware/mod.rs" {
        return true;
    }
    if normalized == "src/logic/mod.rs"
        || (normalized.starts_with("src/logic/") && normalized.ends_with("/mod.rs"))
    {
        return true;
    }
    if normalized == "src/svc/mod.rs" {
        return true;
    }
    if matches!(
        normalized.as_str(),
        "src/stream/mod.rs" | "src/stream/envelope.rs" | "src/stream/producer.rs"
    ) {
        return true;
    }
    false
}

fn collect_rust_files(dir: &Path, files: &mut Vec<PathBuf>) -> anyhow::Result<()> {
    for entry in fs::read_dir(dir).with_context(|| {
        format!(
            "failed to read generated source directory {}",
            dir.display()
        )
    })? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            collect_rust_files(&path, files)?;
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
    Ok(())
}

fn ensure_output(out: &Path, mode: GenerateMode) -> anyhow::Result<()> {
    if out.exists() && mode == GenerateMode::Create && has_entries(out)? {
        bail!(
            "{} already exists and is not empty; pass --update to preserve business files or --force to overwrite all generated files",
            out.display()
        );
    }
    fs::create_dir_all(out).with_context(|| format!("failed to create {}", out.display()))
}

fn write_preserved(path: &Path, content: String, mode: GenerateMode) -> anyhow::Result<()> {
    // Business-owned files, such as generated logic and middleware stubs, must not be
    // overwritten during --update because users are expected to edit them.
    if mode == GenerateMode::Update && path.exists() {
        return Ok(());
    }
    fs::write(path, content).with_context(|| format!("failed to write {}", path.display()))
}

fn write_preserved_logic(path: &Path, content: String, mode: GenerateMode) -> anyhow::Result<()> {
    if mode == GenerateMode::Update && path.exists() {
        let existing = fs::read_to_string(path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        if !is_generated_default_logic_stub(&existing) {
            return Ok(());
        }
    }
    fs::write(path, content).with_context(|| format!("failed to write {}", path.display()))
}

fn is_generated_default_logic_stub(content: &str) -> bool {
    let lines = content
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();

    if lines.is_empty()
        || !lines[0].starts_with("use super")
        || lines
            .iter()
            .filter(|line| line.starts_with("pub async fn "))
            .count()
            != 1
        || !lines.contains(&"let _ = ctx;")
        || !lines.contains(&"let _ = request_ctx;")
        || !lines.contains(&"let _ = req;")
    {
        return false;
    }

    lines.iter().all(|line| {
        line.starts_with("use super")
            || line.starts_with("pub async fn ")
            || *line == "{"
            || *line == "}"
            || *line == "let _ = ctx;"
            || *line == "let _ = request_ctx;"
            || *line == "let _ = req;"
            || line.starts_with("Ok(")
            || line.starts_with("})")
            || matches!(
                *line,
                "(maud::DOCTYPE)"
                    | "html {"
                    | "head { meta charset=\"utf-8\"; title { \"Roze\" } }"
                    | "body { h1 { \"Roze + Maud\" } }"
            )
            || is_default_stub_field_line(line)
    })
}

fn is_default_stub_field_line(line: &str) -> bool {
    let Some((field, value)) = line.trim_end_matches(',').split_once(':') else {
        return false;
    };
    let field = field.trim();
    let value = value.trim();
    !field.is_empty()
        && field
            .chars()
            .all(|ch| ch == '_' || ch == '#' || ch.is_ascii_alphanumeric())
        && matches!(
            value,
            "Default::default()"
                | "String::new()"
                | "Vec::new()"
                | "std::collections::HashMap::new()"
                | "false"
                | "true"
                | "0"
                | "0.0"
        )
}

fn ensure_model_module(out: &Path) -> anyhow::Result<()> {
    let model_dir = out.join("src/model");
    fs::create_dir_all(&model_dir)
        .with_context(|| format!("failed to create {}", model_dir.display()))?;
    let module = model_dir.join("mod.rs");
    if module.is_file() {
        return Ok(());
    }
    fs::write(
        &module,
        r#"//! Generated model context hook.

use crate::svc::ServiceContext;

pub async fn configure_context(ctx: ServiceContext) -> anyhow::Result<ServiceContext> {
    Ok(ctx)
}
"#,
    )
    .with_context(|| format!("failed to write {}", module.display()))
}

fn write_cargo_toml_with_rpc_clients(
    spec: &ApiSpec,
    out: &Path,
    logical_out: &Path,
    options: GenerateOptions,
    kind: ProjectKind,
    rpc_clients: &[RpcClientBinding],
) -> anyhow::Result<()> {
    let path = out.join("Cargo.toml");
    let package_name = package_name_from_output(logical_out, spec);
    let workspace_root = find_parent_workspace_root(logical_out)?;
    let in_workspace = if let Some(root) = workspace_root.as_deref() {
        !workspace_excludes_path(root, logical_out)?
    } else {
        false
    };
    let local_crates_prefix = match options.dependency_source {
        DependencySource::Git => None,
        DependencySource::Path => Some(local_crates_prefix(
            logical_out,
            workspace_root.as_deref().ok_or_else(|| {
                anyhow::anyhow!(
                    "--roze-source path requires a Cargo workspace containing the Roze crates"
                )
            })?,
        )?),
    };
    let explicit_manifest = cargo_toml(
        &package_name,
        options.dependency_source,
        local_crates_prefix.as_deref(),
        false,
        kind,
        logical_out,
        CargoTemplateOptions {
            rpc_clients,
            with_maud: spec.rest_routes.iter().any(|route| route.maud),
        },
    );
    let mut generated_manifest = cargo_toml(
        &package_name,
        options.dependency_source,
        local_crates_prefix.as_deref(),
        in_workspace,
        kind,
        logical_out,
        CargoTemplateOptions {
            rpc_clients,
            with_maud: spec.rest_routes.iter().any(|route| route.maud),
        },
    );
    normalize_generated_workspace_dependencies(
        &mut generated_manifest,
        workspace_root.as_deref(),
        &explicit_manifest,
    )?;
    if options.mode != GenerateMode::Update || !path.exists() {
        if kind == ProjectKind::Rpc {
            // Keep the legacy default, but let consumers omit the Mongo driver.
            let mut manifest = generated_manifest.parse::<toml_edit::DocumentMut>()?;
            manifest["dependencies"]["roze-mongo"]
                .as_inline_table_mut()
                .context("expected an inline RPC Mongo dependency")?
                .insert("optional", true.into());
            let mut defaults = toml_edit::Array::new();
            defaults.push("roze-mongo");
            manifest["features"] = toml_edit::Item::Table(toml_edit::Table::new());
            manifest["features"]["default"] = toml_edit::value(defaults);
            generated_manifest =
                format!("{manifest}\n[package.metadata.roze]\nshared-rpc-modules = true\n");
        }
        return fs::write(&path, generated_manifest)
            .with_context(|| format!("failed to write {}", path.display()));
    }

    let content =
        fs::read_to_string(&path).with_context(|| format!("failed to read {}", path.display()))?;
    let mut document = content
        .parse::<toml_edit::DocumentMut>()
        .with_context(|| format!("failed to parse {}", path.display()))?;
    let generated_document = generated_manifest
        .parse::<toml_edit::DocumentMut>()
        .context("failed to parse generated Cargo.toml")?;
    let generated_dependencies = generated_document["dependencies"]
        .as_table()
        .context("generated Cargo.toml has no [dependencies] table")?;
    let generated_build_dependencies = generated_document
        .get("build-dependencies")
        .and_then(toml_edit::Item::as_table);
    if kind == ProjectKind::Rpc {
        remove_legacy_grpc_build_dependency(&mut document, out);
    }
    let generated_validator = generated_dependencies.get("validator").cloned();
    let fallback_roze_dependency = workspace_roze_dependency(workspace_root.as_deref())?
        .unwrap_or_else(|| {
            dependency_item(
                "roze-config",
                options.dependency_source,
                local_crates_prefix.as_deref(),
            )
        });
    let canonical_roze_dependency =
        canonical_roze_dependency(&document, Some(&fallback_roze_dependency))?;
    normalize_roze_dependency_document(&mut document, canonical_roze_dependency.as_ref());
    if let Some(generated_validator) = generated_validator.as_ref() {
        migrate_legacy_generated_validator(&mut document, generated_validator);
    }

    let dependencies = document
        .get_mut("dependencies")
        .and_then(toml_edit::Item::as_table_mut)
        .ok_or_else(|| anyhow::anyhow!("{} has no [dependencies] table", path.display()))?;
    merge_missing_dependencies(dependencies, generated_dependencies);

    for name in project_roze_crates(kind) {
        if dependencies.contains_key(name) {
            continue;
        }
        let item = inherited_roze_dependency(dependencies, name)?.unwrap_or_else(|| {
            dependency_item(
                name,
                options.dependency_source,
                local_crates_prefix.as_deref(),
            )
        });
        dependencies.insert(name, item);
    }
    for client in rpc_clients {
        dependencies.insert(
            &client.dep_name,
            toml_edit::value(toml_edit::InlineTable::from_iter([(
                "path",
                toml_edit::Value::from(rpc_client_dependency_path(logical_out, client)),
            )])),
        );
    }
    if kind == ProjectKind::Rest && spec.rest_routes.iter().any(|route| route.maud) {
        dependencies.insert(
            "maud",
            if in_workspace {
                let mut dependency = toml_edit::InlineTable::new();
                dependency.insert("workspace", true.into());
                toml_edit::Item::Value(toml_edit::Value::InlineTable(dependency))
            } else {
                toml_edit::value("0.27")
            },
        );
    }

    if let Some(generated_build_dependencies) = generated_build_dependencies {
        if !document.contains_key("build-dependencies") {
            document.insert(
                "build-dependencies",
                toml_edit::Item::Table(toml_edit::Table::new()),
            );
        }
        let build_dependencies = document
            .get_mut("build-dependencies")
            .and_then(toml_edit::Item::as_table_mut)
            .expect("inserted build-dependencies table");
        merge_missing_dependencies(build_dependencies, generated_build_dependencies);
    }
    normalize_roze_dependency_document(&mut document, canonical_roze_dependency.as_ref());

    normalize_workspace_dependency_document(
        &mut document,
        workspace_root.as_deref(),
        &explicit_manifest,
        false,
    )?;

    fs::write(&path, document.to_string())
        .with_context(|| format!("failed to write {}", path.display()))
}

fn remove_legacy_grpc_build_dependency(document: &mut toml_edit::DocumentMut, out: &Path) {
    let Some(build) = document
        .get_mut("build-dependencies")
        .and_then(toml_edit::Item::as_table_mut)
    else {
        return;
    };
    let Some(dep) = build
        .get("roze-grpc")
        .and_then(toml_edit::Item::as_table_like)
    else {
        return;
    };
    // Only migrate the stock script and dependency forms emitted by older generators.
    let managed = (dep.len() == 1
        && (dep.get("workspace").and_then(toml_edit::Item::as_bool) == Some(true)
            || dep
                .get("path")
                .and_then(toml_edit::Item::as_str)
                .is_some_and(|p| p.ends_with("/roze-grpc"))))
        || (dep.get("git").and_then(toml_edit::Item::as_str) == Some(ROZE_GIT_URL)
            && dep.iter().all(|(key, _)| matches!(key, "git" | "rev")));
    if managed
        && fs::read_to_string(out.join("build.rs"))
            .is_ok_and(|source| source.replace("\r\n", "\n").trim() == LEGACY_RPC_BUILD.trim())
    {
        build.remove("roze-grpc");
    }
}

fn merge_missing_dependencies(target: &mut toml_edit::Table, generated: &toml_edit::Table) {
    for (name, dependency) in generated {
        if !target.contains_key(name) {
            target.insert(name, dependency.clone());
        }
    }
}

fn visit_dependency_tables(
    document: &toml_edit::DocumentMut,
    mut visit: impl FnMut(&toml_edit::Table),
) {
    for section in ["dependencies", "dev-dependencies", "build-dependencies"] {
        if let Some(dependencies) = document.get(section).and_then(toml_edit::Item::as_table) {
            visit(dependencies);
        }
    }
    if let Some(targets) = document.get("target").and_then(toml_edit::Item::as_table) {
        for (_, target) in targets {
            let Some(target) = target.as_table() else {
                continue;
            };
            for section in ["dependencies", "dev-dependencies", "build-dependencies"] {
                if let Some(dependencies) = target.get(section).and_then(toml_edit::Item::as_table)
                {
                    visit(dependencies);
                }
            }
        }
    }
}

fn visit_dependency_tables_mut(
    document: &mut toml_edit::DocumentMut,
    mut visit: impl FnMut(&mut toml_edit::Table),
) {
    for section in ["dependencies", "dev-dependencies", "build-dependencies"] {
        if let Some(dependencies) = document
            .get_mut(section)
            .and_then(toml_edit::Item::as_table_mut)
        {
            visit(dependencies);
        }
    }
    if let Some(targets) = document
        .get_mut("target")
        .and_then(toml_edit::Item::as_table_mut)
    {
        for (_, target) in targets.iter_mut() {
            let Some(target) = target.as_table_mut() else {
                continue;
            };
            for section in ["dependencies", "dev-dependencies", "build-dependencies"] {
                if let Some(dependencies) = target
                    .get_mut(section)
                    .and_then(toml_edit::Item::as_table_mut)
                {
                    visit(dependencies);
                }
            }
        }
    }
}

pub(crate) fn canonical_roze_dependency(
    document: &toml_edit::DocumentMut,
    fallback: Option<&toml_edit::Item>,
) -> anyhow::Result<Option<toml_edit::Item>> {
    let mut candidates = toml_edit::Table::new();
    let mut index = 0usize;
    visit_dependency_tables(document, |dependencies| {
        for (name, dependency) in dependencies {
            if name.starts_with("roze-") {
                candidates.insert(&format!("roze-candidate-{index}"), dependency.clone());
                index += 1;
            }
        }
    });
    let existing = inherited_roze_dependency(&candidates, "__roze_source_validation__")?;
    Ok(match existing {
        Some(existing) if dependency_uses_workspace(&existing) && fallback.is_some() => {
            fallback.cloned()
        }
        Some(existing)
            if git_url(&existing).is_some()
                && git_pin(&existing).is_none()
                && fallback.is_some_and(|fallback| {
                    git_url(fallback) == git_url(&existing) && git_pin(fallback).is_some()
                }) =>
        {
            fallback.cloned()
        }
        Some(existing) => Some(existing),
        None => fallback.cloned(),
    })
}

pub(crate) fn normalize_roze_dependency_document(
    document: &mut toml_edit::DocumentMut,
    canonical: Option<&toml_edit::Item>,
) {
    let Some(canonical) = canonical else {
        return;
    };
    visit_dependency_tables_mut(document, |dependencies| {
        normalize_roze_git_dependencies(dependencies, canonical);
    });
}

pub(crate) fn migrate_legacy_generated_validator(
    document: &mut toml_edit::DocumentMut,
    replacement: &toml_edit::Item,
) {
    visit_dependency_tables_mut(document, |dependencies| {
        let Some(validator) = dependencies.get_mut("validator") else {
            return;
        };
        if is_legacy_generated_validator(validator) {
            *validator = replacement.clone();
        }
    });
}

fn is_legacy_generated_validator(item: &toml_edit::Item) -> bool {
    let Some(dependency) = item.as_inline_table() else {
        return false;
    };
    if dependency.len() != 2
        || dependency.get("version").and_then(toml_edit::Value::as_str) != Some("0.20")
    {
        return false;
    }
    let Some(features) = dependency
        .get("features")
        .and_then(toml_edit::Value::as_array)
    else {
        return false;
    };
    features.len() == 1 && features.get(0).and_then(toml_edit::Value::as_str) == Some("derive")
}

pub(crate) fn inherited_roze_dependency(
    dependencies: &toml_edit::Table,
    target: &str,
) -> anyhow::Result<Option<toml_edit::Item>> {
    let mut candidates = Vec::new();
    let mut has_workspace_source = false;
    for (name, item) in dependencies {
        if !name.starts_with("roze-") || name == target {
            continue;
        }
        let Some(table) = item.as_inline_table() else {
            continue;
        };
        if table.get("workspace").and_then(toml_edit::Value::as_bool) == Some(true) {
            has_workspace_source = true;
            continue;
        }
        if let Some(git) = table.get("git").and_then(toml_edit::Value::as_str) {
            let mut inherited = toml_edit::InlineTable::new();
            inherited.insert("git", git.into());
            for key in ["rev", "tag", "branch"] {
                if let Some(value) = table.get(key).and_then(toml_edit::Value::as_str) {
                    inherited.insert(key, value.into());
                }
            }
            candidates.push(toml_edit::Item::Value(toml_edit::Value::InlineTable(
                inherited,
            )));
            continue;
        }
        if let Some(path) = table.get("path").and_then(toml_edit::Value::as_str) {
            let sibling = Path::new(path)
                .parent()
                .unwrap_or_else(|| Path::new(""))
                .join(target)
                .to_string_lossy()
                .replace('\\', "/");
            candidates.push(format!(r#"{{ path = "{sibling}" }}"#).parse::<toml_edit::Item>()?);
        }
    }
    candidates.sort_by_key(ToString::to_string);
    candidates.dedup_by(|left, right| left.to_string() == right.to_string());
    if let Some(pinned_url) = candidates
        .iter()
        .find_map(git_pin)
        .map(|(url, _)| url.to_string())
    {
        candidates.retain(|candidate| {
            git_pin(candidate).is_some() || git_url(candidate).is_none_or(|url| url != pinned_url)
        });
    }
    if candidates.len() > 1 {
        let sources = candidates
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        bail!("conflicting Roze dependency sources in Cargo.toml: {sources}");
    }
    Ok(candidates.pop().or_else(|| {
        has_workspace_source
            .then(|| r#"{ workspace = true }"#.parse::<toml_edit::Item>().expect("valid item"))
    }))
}

pub(crate) fn validate_roze_dependency_sources(
    dependencies: &mut toml_edit::Table,
) -> anyhow::Result<()> {
    let canonical = inherited_roze_dependency(dependencies, "__roze_source_validation__")?;
    if let Some(canonical) = canonical.as_ref() {
        normalize_roze_git_dependencies(dependencies, canonical);
    }
    Ok(())
}

fn git_url(item: &toml_edit::Item) -> Option<&str> {
    item.as_inline_table()?.get("git")?.as_str()
}

fn git_pin(item: &toml_edit::Item) -> Option<(&str, (&'static str, &str))> {
    let table = item.as_inline_table()?;
    let url = table.get("git")?.as_str()?;
    for key in ["rev", "tag", "branch"] {
        if let Some(value) = table.get(key).and_then(toml_edit::Value::as_str) {
            return Some((url, (key, value)));
        }
    }
    None
}

fn normalize_roze_git_dependencies(
    dependencies: &mut toml_edit::Table,
    canonical: &toml_edit::Item,
) {
    let Some(canonical_url) = git_url(canonical) else {
        return;
    };
    let canonical_pin = git_pin(canonical).map(|(_, pin)| pin);
    for (name, item) in dependencies.iter_mut() {
        if !name.starts_with("roze-") {
            continue;
        }
        let Some(table) = item.as_inline_table_mut() else {
            continue;
        };
        if table.get("git").and_then(toml_edit::Value::as_str) != Some(canonical_url) {
            continue;
        }
        let existing_pin = ["rev", "tag", "branch"].into_iter().find_map(|key| {
            table
                .get(key)
                .and_then(toml_edit::Value::as_str)
                .map(|value| (key, value))
        });
        if existing_pin == canonical_pin {
            continue;
        }
        for key in ["rev", "tag", "branch"] {
            table.remove(key);
        }
        if let Some((pin_key, pin_value)) = canonical_pin {
            table.insert(pin_key, pin_value.into());
        }
    }
}

fn workspace_roze_dependency(
    workspace_root: Option<&Path>,
) -> anyhow::Result<Option<toml_edit::Item>> {
    let Some(workspace_root) = workspace_root else {
        return Ok(None);
    };
    let manifest_path = workspace_root.join("Cargo.toml");
    let document = fs::read_to_string(&manifest_path)
        .with_context(|| format!("failed to read {}", manifest_path.display()))?
        .parse::<toml_edit::DocumentMut>()
        .with_context(|| format!("failed to parse {}", manifest_path.display()))?;
    let Some(dependencies) = document
        .get("workspace")
        .and_then(|item| item.get("dependencies"))
        .and_then(toml_edit::Item::as_table)
    else {
        return Ok(None);
    };
    inherited_roze_dependency(dependencies, "__roze_workspace_source__")
}

fn normalize_generated_workspace_dependencies(
    manifest: &mut String,
    workspace_root: Option<&Path>,
    explicit_manifest: &str,
) -> anyhow::Result<()> {
    let Some(workspace_root) = workspace_root else {
        return Ok(());
    };
    let mut document = manifest
        .parse::<toml_edit::DocumentMut>()
        .context("failed to parse generated Cargo.toml")?;
    normalize_workspace_dependency_document(
        &mut document,
        Some(workspace_root),
        explicit_manifest,
        true,
    )?;
    *manifest = document.to_string();
    Ok(())
}

fn normalize_workspace_dependency_document(
    document: &mut toml_edit::DocumentMut,
    workspace_root: Option<&Path>,
    explicit_manifest: &str,
    generated: bool,
) -> anyhow::Result<()> {
    let Some(workspace_root) = workspace_root else {
        return Ok(());
    };
    let workspace_manifest_path = workspace_root.join("Cargo.toml");
    let workspace_manifest = fs::read_to_string(&workspace_manifest_path)
        .with_context(|| format!("failed to read {}", workspace_manifest_path.display()))?;
    let workspace_document = workspace_manifest
        .parse::<toml_edit::DocumentMut>()
        .with_context(|| format!("failed to parse {}", workspace_manifest_path.display()))?;
    let workspace_dependencies = workspace_document
        .get("workspace")
        .and_then(|item| item.get("dependencies"))
        .and_then(toml_edit::Item::as_table);
    let explicit_document = explicit_manifest
        .parse::<toml_edit::DocumentMut>()
        .context("failed to parse explicit generated Cargo.toml")?;

    // Inherit a matching workspace feature policy only for new entries.
    // Existing package overrides and excluded standalone projects stay local.
    let inherit = generated && !document.contains_key("workspace");
    for section in ["dependencies", "build-dependencies"] {
        let Some(explicit_dependencies) = explicit_document
            .get(section)
            .and_then(toml_edit::Item::as_table)
        else {
            continue;
        };
        let Some(dependencies) = document
            .get_mut(section)
            .and_then(toml_edit::Item::as_table_mut)
        else {
            continue;
        };
        for (name, explicit) in explicit_dependencies {
            let Some(item) = dependencies.get_mut(name) else {
                continue;
            };
            let Some(shared) = workspace_dependencies.and_then(|table| table.get(name)) else {
                if dependency_uses_workspace(item) {
                    *item = explicit.clone();
                }
                continue;
            };
            if inherit
                && matches!(name, "roze-grpc" | "roze-transaction-sql")
                && git_pin(item).is_some()
                && git_pin(item) == git_pin(shared)
                && shared
                    .get("default-features")
                    .and_then(toml_edit::Item::as_bool)
                    == Some(false)
            {
                let mut dependency = toml_edit::InlineTable::new();
                dependency.insert("workspace", true.into());
                *item = toml_edit::value(dependency);
            }
        }
    }
    Ok(())
}

fn dependency_uses_workspace(item: &toml_edit::Item) -> bool {
    item.as_inline_table()
        .and_then(|table| table.get("workspace"))
        .and_then(toml_edit::Value::as_bool)
        .or_else(|| {
            item.as_table()
                .and_then(|table| table.get("workspace"))
                .and_then(toml_edit::Item::as_bool)
        })
        .unwrap_or(false)
}

fn has_entries(path: &Path) -> anyhow::Result<bool> {
    Ok(fs::read_dir(path)?.next().is_some())
}

pub(super) fn read_api_source(path: &Path) -> anyhow::Result<String> {
    let mut seen = HashSet::new();
    read_api_source_inner(path, &mut seen, true)
}

fn read_api_source_inner(
    path: &Path,
    seen: &mut HashSet<PathBuf>,
    include_pure_rpc: bool,
) -> anyhow::Result<String> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let absolute = absolute
        .canonicalize()
        .with_context(|| format!("failed to resolve {}", path.display()))?;
    if !seen.insert(absolute.clone()) {
        return Ok(String::new());
    }
    let source = fs::read_to_string(&absolute)
        .with_context(|| format!("failed to read {}", absolute.display()))?;
    let source = crate::parser::strip_api_comments(&source)
        .with_context(|| format!("failed to parse comments in {}", absolute.display()))?;
    if !include_pure_rpc && source_is_pure_rpc_contract(&source) {
        return Ok(String::new());
    }
    let base = absolute
        .parent()
        .ok_or_else(|| anyhow::anyhow!("{} has no parent directory", absolute.display()))?;
    let mut out = String::new();
    let mut lines = source.lines();
    while let Some(raw) = lines.next() {
        let line = raw.trim();
        if let Some(import) = parse_import_line(line) {
            let import_path = base.join(import);
            out.push_str(&read_api_source_inner(&import_path, seen, false)?);
            out.push('\n');
        } else if is_import_block_start(line) {
            for import_raw in lines.by_ref() {
                let import_line = import_raw.trim();
                if import_line == ")" {
                    break;
                }
                if import_line.is_empty() {
                    continue;
                }
                if let Some(import) = parse_import_path(import_line) {
                    let import_path = base.join(import);
                    out.push_str(&read_api_source_inner(&import_path, seen, false)?);
                    out.push('\n');
                } else {
                    anyhow::bail!(
                        "invalid import entry `{}` in {}",
                        import_line,
                        absolute.display()
                    );
                }
            }
        } else {
            out.push_str(raw);
            out.push('\n');
        }
    }
    Ok(out)
}

fn read_api_rpc_client_bindings(path: &Path) -> anyhow::Result<Vec<RpcClientBinding>> {
    let mut seen = HashSet::new();
    let mut bindings = BTreeSet::new();
    collect_api_rpc_client_bindings(path, true, &mut seen, &mut bindings)?;
    Ok(bindings.into_iter().collect())
}

fn read_project_rpc_client_bindings(out: &Path) -> anyhow::Result<Vec<RpcClientBinding>> {
    let manifest_path = out.join("Cargo.toml");
    if !manifest_path.is_file() {
        return Ok(Vec::new());
    }
    let content = fs::read_to_string(&manifest_path)
        .with_context(|| format!("failed to read {}", manifest_path.display()))?;
    let document = content
        .parse::<toml_edit::DocumentMut>()
        .with_context(|| format!("failed to parse {}", manifest_path.display()))?;
    let Some(dependencies) = document
        .get("dependencies")
        .and_then(toml_edit::Item::as_table)
    else {
        return Ok(Vec::new());
    };

    let mut clients = Vec::new();
    for (dep_name, item) in dependencies {
        if dep_name == "roze-rpc" || !dep_name.ends_with("-rpc") {
            continue;
        }
        let Some(path) = dependency_path(item) else {
            continue;
        };
        let service_name = dep_name
            .strip_suffix("-rpc")
            .unwrap_or(dep_name)
            .rsplit('-')
            .next()
            .unwrap_or(dep_name)
            .to_string();
        clients.push(RpcClientBinding {
            name: service_name,
            dep_name: dep_name.to_string(),
            crate_name: dep_name.replace('-', "_"),
            path: path.to_string(),
        });
    }
    clients.sort();
    Ok(clients)
}

/// Synchronizes the managed RPC-client sections in an existing generated
/// service context from the project's `*-rpc` path dependencies.
pub fn sync_project_rpc_clients(
    out: &Path,
    managed_clients: &[ManagedRpcClient],
    check: bool,
) -> anyhow::Result<bool> {
    let service_context = out.join("src/svc/mod.rs");
    if !service_context.is_file() {
        bail!(
            "{} is not a generated Roze service: missing src/svc/mod.rs",
            out.display()
        );
    }
    let clients = managed_clients
        .iter()
        .map(|client| RpcClientBinding {
            name: client.name.clone(),
            dep_name: client.dependency_name.clone(),
            crate_name: client.dependency_name.replace('-', "_"),
            path: client.path.clone(),
        })
        .collect::<Vec<_>>();
    let existing = fs::read_to_string(&service_context)
        .with_context(|| format!("failed to read {}", service_context.display()))?;
    let updated = format_rust_source(&inject_rpc_clients_into_service_context(
        existing.clone(),
        &clients,
    ))?;
    if updated == existing {
        return Ok(false);
    }
    if check {
        bail!(
            "{} is not synchronized; run `rozectl service sync --project {}`",
            service_context.display(),
            out.display()
        );
    }
    fs::write(&service_context, updated)
        .with_context(|| format!("failed to write {}", service_context.display()))?;
    Ok(true)
}

fn format_rust_source(content: &str) -> anyhow::Result<String> {
    let mut child = Command::new("rustfmt")
        .args(["--edition", "2021", "--emit", "stdout"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .context("failed to start rustfmt for service dependency synchronization")?;
    child
        .stdin
        .take()
        .context("rustfmt stdin is unavailable")?
        .write_all(content.as_bytes())
        .context("failed to write service context to rustfmt")?;
    let output = child
        .wait_with_output()
        .context("failed to wait for rustfmt during service dependency synchronization")?;
    if !output.status.success() {
        bail!("rustfmt failed while synchronizing managed RPC clients");
    }
    String::from_utf8(output.stdout).context("rustfmt emitted invalid UTF-8")
}

fn dependency_path(item: &toml_edit::Item) -> Option<&str> {
    item.as_value()
        .and_then(toml_edit::Value::as_inline_table)
        .and_then(|table| table.get("path"))
        .and_then(toml_edit::Value::as_str)
        .or_else(|| {
            item.as_table()
                .and_then(|table| table.get("path"))
                .and_then(toml_edit::Item::as_str)
        })
}

fn merge_rpc_client_bindings(
    explicit: Vec<RpcClientBinding>,
    discovered: Vec<RpcClientBinding>,
) -> Vec<RpcClientBinding> {
    let mut bindings = BTreeMap::new();
    for binding in discovered.into_iter().chain(explicit) {
        bindings.insert(binding.name.clone(), binding);
    }
    bindings.into_values().collect()
}

fn collect_api_rpc_client_bindings(
    path: &Path,
    root: bool,
    seen: &mut HashSet<PathBuf>,
    bindings: &mut BTreeSet<RpcClientBinding>,
) -> anyhow::Result<()> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let absolute = absolute
        .canonicalize()
        .with_context(|| format!("failed to resolve {}", path.display()))?;
    if !seen.insert(absolute.clone()) {
        return Ok(());
    }
    let source = fs::read_to_string(&absolute)
        .with_context(|| format!("failed to read {}", absolute.display()))?;
    let source = crate::parser::strip_api_comments(&source)
        .with_context(|| format!("failed to parse comments in {}", absolute.display()))?;
    if !root && source_is_pure_rpc_contract(&source) {
        bindings.insert(rpc_client_binding_for_import(path, &absolute)?);
        return Ok(());
    }

    let base = absolute
        .parent()
        .ok_or_else(|| anyhow::anyhow!("{} has no parent directory", absolute.display()))?;
    let mut lines = source.lines();
    while let Some(raw) = lines.next() {
        let line = raw.trim();
        if let Some(import) = parse_import_line(line) {
            collect_api_rpc_client_bindings(&base.join(import), false, seen, bindings)?;
        } else if is_import_block_start(line) {
            for import_raw in lines.by_ref() {
                let import_line = import_raw.trim();
                if import_line == ")" {
                    break;
                }
                if import_line.is_empty() {
                    continue;
                }
                if let Some(import) = parse_import_path(import_line) {
                    collect_api_rpc_client_bindings(&base.join(import), false, seen, bindings)?;
                } else {
                    anyhow::bail!(
                        "invalid import entry `{}` in {}",
                        import_line,
                        absolute.display()
                    );
                }
            }
        }
    }
    Ok(())
}

fn source_is_pure_rpc_contract(source: &str) -> bool {
    crate::parser::parse_api(source)
        .map(|spec| !spec.rpc_methods.is_empty() && spec.rest_routes.is_empty())
        .unwrap_or(false)
}

fn rpc_client_binding_for_import(
    import_path: &Path,
    absolute: &Path,
) -> anyhow::Result<RpcClientBinding> {
    let package = absolute
        .parent()
        .and_then(Path::file_name)
        .and_then(|name| name.to_str())
        .or_else(|| absolute.file_stem().and_then(|name| name.to_str()))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "failed to infer rpc client crate for {}",
                absolute.display()
            )
        })?;
    let dep_name = normalize_crate_name(package);
    let service_name = dep_name
        .strip_suffix("-rpc")
        .unwrap_or(&dep_name)
        .rsplit('-')
        .next()
        .unwrap_or(dep_name.as_str())
        .to_string();
    let path = import_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_string_lossy()
        .replace('\\', "/");
    Ok(RpcClientBinding {
        name: service_name,
        dep_name,
        crate_name: normalize_crate_name(package).replace('-', "_"),
        path,
    })
}

fn parse_import_line(line: &str) -> Option<&str> {
    let rest = line.strip_prefix("import ")?;
    parse_import_path(rest)
}

fn is_import_block_start(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("import") else {
        return false;
    };
    rest.trim_start() == "("
}

fn parse_import_path(line: &str) -> Option<&str> {
    let rest = line.trim();
    rest.strip_prefix('"')?.strip_suffix('"')
}

fn cargo_config() -> &'static str {
    r#"[net]
git-fetch-with-cli = true
"#
}

#[derive(Clone, Copy)]
struct CargoTemplateOptions<'a> {
    rpc_clients: &'a [RpcClientBinding],
    with_maud: bool,
}

fn cargo_toml(
    package_name: &str,
    dependency_source: DependencySource,
    local_crates_prefix: Option<&str>,
    in_workspace: bool,
    kind: ProjectKind,
    out: &Path,
    cargo_options: CargoTemplateOptions<'_>,
) -> String {
    let roze_dependencies = roze_dependencies(
        dependency_source,
        local_crates_prefix,
        project_roze_crates(kind),
    );
    let package = if in_workspace {
        r#"edition = "2021"
license.workspace = true
version.workspace = true"#
    } else {
        r#"edition = "2021"
license = "MIT"
version = "0.1.0""#
    };
    let (dependencies, remaining_dependencies, build_dependencies) = match kind {
        ProjectKind::Rest => (
            if in_workspace {
                r#"anyhow.workspace = true
config.workspace = true"#
            } else {
                r#"anyhow = "1"
config = { version = "0.15.24", default-features = false, features = ["json", "yaml", "toml"] }"#
            },
            if in_workspace {
                r#"serde.workspace = true
serde_json.workspace = true
validator.workspace = true
tokio.workspace = true
tracing.workspace = true
veil.workspace = true"#
            } else {
                r#"serde = { version = "1", features = ["derive"] }
serde_json = "1"
validator = { version = "0.21", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal", "sync", "time"] }
tracing = "0.1"
veil = { version = "0.3.0", default-features = false }"#
            },
            "",
        ),
        ProjectKind::Rpc => (
            if in_workspace {
                r#"anyhow.workspace = true
config.workspace = true
prost.workspace = true"#
            } else {
                r#"anyhow = "1"
config = { version = "0.15.24", default-features = false, features = ["json", "yaml", "toml"] }
prost = "0.14""#
            },
            if in_workspace {
                r#"serde.workspace = true
serde_json.workspace = true
async-trait.workspace = true
tokio.workspace = true
tonic.workspace = true
tonic-prost.workspace = true
validator.workspace = true
tracing.workspace = true
veil.workspace = true"#
            } else {
                r#"serde = { version = "1", features = ["derive"] }
serde_json = "1"
async-trait = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal", "sync", "time"] }
tonic = "0.14.6"
tonic-prost = "0.14.6"
validator = { version = "0.21", features = ["derive"] }
tracing = "0.1"
veil = { version = "0.3.0", default-features = false }"#
            },
            if in_workspace {
                r#"protoc-bin-vendored.workspace = true
tonic-prost-build.workspace = true"#
            } else {
                "protoc-bin-vendored = \"3\"\ntonic-prost-build = \"0.14.6\""
            },
        ),
    };
    let build_dependencies_section = if build_dependencies.trim().is_empty() {
        String::new()
    } else {
        format!("\n[build-dependencies]\n{build_dependencies}\n")
    };
    let workspace_boundary = if in_workspace { "" } else { "\n[workspace]\n" };
    let rpc_client_dependencies = render_rpc_client_dependencies(out, cargo_options.rpc_clients);
    let maud_dependency = if kind == ProjectKind::Rest && cargo_options.with_maud {
        if in_workspace {
            "maud.workspace = true\n"
        } else {
            "maud = \"0.27\"\n"
        }
    } else {
        ""
    };

    format!(
        r#"[package]
name = "{package_name}"
{package}

[dependencies]
{dependencies}
{roze_dependencies}
{rpc_client_dependencies}
{maud_dependency}
{remaining_dependencies}
{build_dependencies_section}{workspace_boundary}"#,
        package_name = package_name,
        package = package,
        dependencies = dependencies,
        roze_dependencies = roze_dependencies,
        rpc_client_dependencies = rpc_client_dependencies,
        maud_dependency = maud_dependency,
        remaining_dependencies = remaining_dependencies,
        build_dependencies_section = build_dependencies_section,
        workspace_boundary = workspace_boundary,
    )
}

fn render_rpc_client_dependencies(out: &Path, rpc_clients: &[RpcClientBinding]) -> String {
    rpc_clients
        .iter()
        .map(|client| {
            format!(
                r#"{} = {{ path = "{}" }}"#,
                client.dep_name,
                rpc_client_dependency_path(out, client)
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn rpc_client_dependency_path(out: &Path, client: &RpcClientBinding) -> String {
    let path = Path::new(&client.path);
    if path.is_absolute() {
        if let Some(parent) = out.parent() {
            if let (Ok(parent), Ok(client_path)) = (parent.canonicalize(), path.canonicalize()) {
                if let Ok(stripped) = client_path.strip_prefix(&parent) {
                    return format!("../{}", path_to_forward_slashes(stripped));
                }
            }
        }
    }
    path_to_forward_slashes(path)
}

fn path_to_forward_slashes(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn package_name_from_output(out: &Path, spec: &ApiSpec) -> String {
    out.file_name()
        .and_then(|name| name.to_str())
        .map(normalize_crate_name)
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| normalize_crate_name(&spec.service))
}

fn normalize_crate_name(input: &str) -> String {
    let mut out = String::new();
    let mut last_was_sep = false;
    for ch in to_snake_case(input).chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            last_was_sep = false;
        } else if !last_was_sep {
            out.push('-');
            last_was_sep = true;
        }
    }
    out.trim_matches('-').to_string()
}

fn roze_dependencies(
    source: DependencySource,
    local_crates_prefix: Option<&str>,
    crates: &'static [&'static str],
) -> String {
    crates
        .iter()
        .map(|name| match source {
            DependencySource::Git => {
                format!(r#"{name} = {{ git = "{ROZE_GIT_URL}", rev = "{ROZE_GIT_REV}" }}"#)
            }
            DependencySource::Path => {
                let prefix = local_crates_prefix.expect("local crates prefix");
                format!(r#"{name} = {{ path = "{prefix}/{name}" }}"#)
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn project_roze_crates(kind: ProjectKind) -> &'static [&'static str] {
    match kind {
        ProjectKind::Rest => &REST_ROZE_CRATES,
        ProjectKind::Rpc => &RPC_ROZE_CRATES,
    }
}

fn dependency_item(
    name: &str,
    source: DependencySource,
    local_crates_prefix: Option<&str>,
) -> toml_edit::Item {
    let mut dependency = toml_edit::InlineTable::new();
    match source {
        DependencySource::Git => {
            dependency.insert("git", ROZE_GIT_URL.into());
            dependency.insert("rev", ROZE_GIT_REV.into());
        }
        DependencySource::Path => {
            let prefix = local_crates_prefix.expect("local crates prefix");
            dependency.insert("path", format!("{prefix}/{name}").into());
        }
    }
    toml_edit::Item::Value(toml_edit::Value::InlineTable(dependency))
}

pub(super) fn local_crates_prefix(out: &Path, workspace_root: &Path) -> anyhow::Result<String> {
    let absolute_out = if out.is_absolute() {
        out.to_path_buf()
    } else {
        std::env::current_dir()?.join(out)
    };
    let relative = absolute_out.strip_prefix(workspace_root).with_context(|| {
        format!(
            "{} is not inside workspace {}",
            out.display(),
            workspace_root.display()
        )
    })?;
    let depth = relative.components().count();
    if depth == 0 {
        bail!("project output cannot be the workspace root");
    }

    Ok(format!("{}crates", "../".repeat(depth)))
}

fn readme(spec: &ApiSpec, kind: ProjectKind) -> String {
    match kind {
        ProjectKind::Rest => format!(
            r#"# {name}

Generated by `rozectl`.

## Run

```bash
cargo run
```

## Endpoints

- REST: `GET /healthz`
- REST: `GET /readyz`
- REST: `GET /startupz`
- REST: `GET /metrics`
- REST: `GET /openapi.json`
{rest_routes}

## Config

Set `ROZE_CONFIG_PATH` to an external deployment-owned YAML file. When it is
unset, `config.yaml` is loaded from the crate directory first, then the current
working directory.

## Production Evidence

Use `ops/production-evidence.md` before promoting this service beyond a controlled production path.
Run `powershell -ExecutionPolicy Bypass -File ops\production-verify.ps1` or `bash ops/production-verify.sh` in CI to fail fast on missing generated ops assets, format drift, compile errors, or test failures. GitHub Actions wiring is generated at `.github/workflows/roze-production-verify.yml`; CI evidence policy is generated at `ops/ci-evidence-policy.yaml`; the evidence index is generated at `ops/evidence-manifest.yaml`.
"#,
            name = spec.service,
            rest_routes = spec
                .rest_routes
                .iter()
                .map(|route| format!("- `{}` `{}`", method_name(&route.method), route.path))
                .collect::<Vec<_>>()
                .join("\n"),
        ),
        ProjectKind::Rpc => format!(
            r#"# {name}

Generated by `rozectl`.

## Run

```bash
cargo run
```

## RPC Methods

{rpc_methods}

## Config

Set `ROZE_CONFIG_PATH` to an external deployment-owned YAML file. When it is
unset, `config.yaml` is loaded from the crate directory first, then the current
working directory.

## Production Evidence

Use `ops/production-evidence.md` before promoting this service beyond a controlled production path.
Run `powershell -ExecutionPolicy Bypass -File ops\production-verify.ps1` or `bash ops/production-verify.sh` in CI to fail fast on missing generated ops assets, format drift, compile errors, or test failures. GitHub Actions wiring is generated at `.github/workflows/roze-production-verify.yml`; CI evidence policy is generated at `ops/ci-evidence-policy.yaml`; the evidence index is generated at `ops/evidence-manifest.yaml`.
"#,
            name = spec.service,
            rpc_methods = spec
                .rpc_methods
                .iter()
                .map(|method| format!("- `{}` -> `{}`", method.name, method.request))
                .collect::<Vec<_>>()
                .join("\n"),
        ),
    }
}

fn production_evidence_runbook(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "REST",
        ProjectKind::Rpc => "RPC",
    };
    let workload = match kind {
        ProjectKind::Rest => {
            if spec.rest_routes.is_empty() {
                "health/readiness/startup probes, metrics scrape, and representative REST traffic"
                    .to_string()
            } else {
                format!(
                    "health/readiness/startup probes, metrics scrape, and representative REST traffic for {} route(s)",
                    spec.rest_routes.len()
                )
            }
        }
        ProjectKind::Rpc => {
            if spec.rpc_methods.is_empty() {
                "startup, client RPC calls, graceful shutdown, and dependency failure drills"
                    .to_string()
            } else {
                format!(
                    "startup, client RPC calls for {} method(s), graceful shutdown, and dependency failure drills",
                    spec.rpc_methods.len()
                )
            }
        }
    };
    let failure_injection = match kind {
        ProjectKind::Rest => {
            "shutdown signal, dependency timeout, invalid config reload, slow handler, readiness failure"
        }
        ProjectKind::Rpc => {
            "shutdown signal, dependency timeout, upstream deadline exceeded, invalid config reload"
        }
    };

    format!(
        r#"# Production Evidence Runbook: {name}

Generated by `rozectl` for the {boundary} boundary.

Roze services are not long-run verified by declaration alone. Keep this file
with the service and attach completed reports under `docs/evidence/` or your
team evidence store before broad rollout.

## Required Gates

- `cargo fmt --all -- --check`
- `cargo test`
- Generated project compile check in the Roze workspace
- Runtime smoke against `/healthz`, `/readyz`, `/startupz`, `/metrics`, `/openapi.json`, `/reports/exports`, and `/charts/query` for REST services
- Graceful shutdown and lifecycle snapshot evidence
- Resource trend capture: CPU, memory, file descriptors, connections, and restart count
- Failure timeline with recovery outcome

## Architecture Borrowed And Extended

This generated service follows the strong parts of go-zero style architecture:

- Simple IDL-first boundaries and one generated ownership layout
- Failure-oriented resilience: timeout, rate limit, circuit breaker, load shedding, retry budget, and deadline propagation must be configured before broad rollout
- Service governance: discovery, load balancing, tracing, metrics, health checks, and structured logs must be observable in one dashboard
- Developer-friendly extension points: keep business logic in `logic`, dependencies in `svc`, transport glue in generated modules
- Easy extension without forking generated ownership: add middleware, dependencies, and background tasks through Roze extension points

Roze extends that baseline with generated evidence gates. Production readiness
requires reproducible reports, lifecycle snapshots, failure timelines, and
resource trends instead of relying on maturity claims alone.

The machine-readable governance baseline is generated at
`ops/governance-baseline.yaml`; wire CI or platform checks to that file before
promotion.
Prometheus alert templates are generated at `ops/prometheus-rules.yaml`; review
metric names against your registry, then attach the enabled rules to the
evidence report.
Grafana dashboard templates are generated at `ops/grafana-dashboard.json`; use
them to attach latency, throughput, error, and resilience panels to the report.
SLO and error-budget defaults are generated at `ops/slo.yaml`; tune them with
the service owner before launch and attach burn-rate evidence to the report.
Failure-injection plans are generated at `ops/failure-injection-plan.yaml`; run
them in staging before promotion and copy observed recovery into the report.
Release rollout gates are generated at `ops/release-rollout.yaml`; use them for
canary, blue-green, rollback, and post-release evidence before broad rollout.
Incident response playbooks are generated at `ops/incident-response.yaml`; use
them to connect alerts to triage, mitigation, rollback, and postmortem evidence.
Capacity plans are generated at `ops/capacity-plan.yaml`; use them to prove
load, soak, burst, resource trend, and scaling behavior before broad rollout.
Security readiness plans are generated at `ops/security-readiness.yaml`; use
them to prove auth, authorization, tenant isolation, key rotation, mTLS, and
audit evidence before broad rollout.
Production gates are generated at `ops/production-gate.yaml`; use that file as
the CI or platform entrypoint that validates all generated production assets.
Regeneration policies are generated at `ops/regeneration-policy.yaml`; use them
to block unsafe IDL drift, generated ownership edits, and missing evidence reruns.
Client contracts are generated at `ops/client-contract.yaml`; use them to
validate generated SDK/OpenAPI/proto projections, typed errors, auth injection,
timeouts, retry budget, and trace propagation.
Config governance plans are generated at `ops/config-governance.yaml`; use them
to validate config schema, diff, audit, canary rollout, hot reload isolation,
rollback, and snapshot recovery evidence.
Reliable event plans are generated at `ops/reliable-events.yaml`; use them to
validate event envelopes, idempotency, outbox/inbox, DLQ, replay, lag, retry
budget, and retry storm protection before enabling asynchronous workflows.
Dependency governance plans are generated at `ops/dependency-governance.yaml`;
use them to validate service discovery, load balancing, connection pools,
deadline propagation, circuit breakers, bulkheads, outlier behavior, and
fallback evidence for every downstream.
Data consistency plans are generated at `ops/data-consistency.yaml`; use them to
validate transactions, migrations, idempotent writes, outbox, and external
DTM/Saga coordination, plus read-write consistency, backup restore, and data
rollback evidence.
Observability contracts are generated at `ops/observability-contract.yaml`; use
them to validate metrics, logs, traces, profiles, sampling, label cardinality,
debug queries, and evidence retention.
Runtime hardening contracts are generated at `ops/runtime-hardening.yaml`; use
them to validate timeout, rate limit, circuit breaker, load shedding, retry
budget, deadline propagation, graceful shutdown, backpressure, and resource
guard evidence.
Error contracts are generated at `ops/error-contract.yaml`; use them to validate
typed errors, transport status mapping, retryability, trace correlation, client
behavior, redaction, and failure metrics.
Deployment topology contracts are generated at `ops/deployment-topology.yaml`;
use them to validate probes, resources, scaling, disruption budgets,
configuration, secrets, registry, network policy, and rollback wiring.
Service communication contracts are generated at `ops/service-communication.yaml`;
use them to validate discovery, load balancing, client deadlines, retries,
circuit breakers, fallback, outlier handling, and trace propagation for service
calls.
Cache governance contracts are generated at `ops/cache-governance.yaml`; use
them to validate TTL, key ownership, local/remote cache policy, singleflight,
penetration/breakdown/avalanche protection, invalidation, consistency, and cache
metrics.
Data access governance contracts are generated at
`ops/data-access-governance.yaml`; use them to validate query deadlines,
connection pools, slow-query budgets, pagination, index review, read/write
splitting, N+1 prevention, and data-access metrics.
Interface governance contracts are generated at
`ops/interface-governance.yaml`; use them to validate generated framework
interfaces, business IDL interfaces, OpenAPI/proto projection, framework smoke
coverage, typed errors, auth boundaries, and bounded observability labels.
Executable production verification is generated at `ops/production-verify.ps1`
and `ops/production-verify.sh`; run one in CI to fail fast on missing generated
ops assets, format drift, compile errors, and test failures before collecting
long-run evidence.
Generated GitHub Actions wiring is available at
`.github/workflows/roze-production-verify.yml`; it runs the verification scripts
on Linux and Windows so generated services prove the same production gates on
both runner families.
CI evidence policy is generated at `ops/ci-evidence-policy.yaml`; use it to
validate artifact naming, retention, uploaded evidence paths, blocking gates,
and the promotion rule that CI success is only a precondition for long-run
production evidence.
Evidence manifests are generated at `ops/evidence-manifest.yaml`; use them as
the machine-readable index for every generated ops contract, verification
script, workflow, smoke surface, and promotion evidence requirement uploaded in
the CI artifact.

## Evidence Scaffold

From the Roze workspace, generate a report scaffold with:

```bash
bash scripts/production-evidence.sh \
  --area generated-services \
  --duration 24h \
  --workload "{workload}" \
  --failure-injection "{failure_injection}" \
  --command "cargo run"
```

For lifecycle soak evidence, copy the complete `roze_lifecycle_soak` summary
line into:

```bash
bash scripts/production-evidence.sh \
  --area lifecycle \
  --duration 24h \
  --workload "start, drain, shutdown, failed task, timeout hooks" \
  --failure-injection "stuck task, signal shutdown, hook timeout" \
  --command "ROZE_LIFECYCLE_SOAK_SECONDS=86400 ROZE_LIFECYCLE_SOAK_CYCLES=100000000 bash scripts/production-soak-lifecycle.sh" \
  --lifecycle-summary "roze_lifecycle_soak cycles=... worker_exits=... stop_hooks=... running_snapshots=... stopped_snapshots=... max_service_count=..."
```

The lifecycle summary is rejected unless all fields are numeric and internally
consistent.

## Promotion Rule

Do not mark this service battle-tested until the generated-services
report, lifecycle report, logs, metrics, traces, and rollback notes are complete.
"#,
        name = spec.service,
        boundary = boundary,
        workload = workload,
        failure_injection = failure_injection,
    )
}

fn production_verify_ps1(spec: &ApiSpec, kind: ProjectKind) -> String {
    use std::fmt::Write as _;

    let boundary = match kind {
        ProjectKind::Rest => "REST",
        ProjectKind::Rpc => "RPC",
    };
    let service = ps_single_quoted(&spec.service);
    let mut out = String::new();

    writeln!(&mut out, "# Generated by rozectl.").unwrap();
    writeln!(&mut out, "# service: {service}").unwrap();
    writeln!(&mut out, "# boundary: {boundary}").unwrap();
    match kind {
        ProjectKind::Rest => {
            writeln!(&mut out, "# rest_routes: {}", spec.rest_routes.len()).unwrap();
        }
        ProjectKind::Rpc => {
            writeln!(&mut out, "# rpc_methods: {}", spec.rpc_methods.len()).unwrap();
        }
    }
    writeln!(&mut out, "param(").unwrap();
    writeln!(&mut out, "    [switch]$SkipTests,").unwrap();
    writeln!(&mut out, "    [switch]$SkipEvidenceInventory,").unwrap();
    writeln!(
        &mut out,
        "    [string]$ManifestPath = (Join-Path (Split-Path -Parent $PSScriptRoot) 'Cargo.toml')"
    )
    .unwrap();
    writeln!(&mut out, ")").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "Set-StrictMode -Version Latest").unwrap();
    writeln!(&mut out, "$ErrorActionPreference = 'Stop'").unwrap();
    writeln!(&mut out, "$ProjectRoot = Split-Path -Parent $PSScriptRoot").unwrap();
    writeln!(&mut out, "$ServiceName = '{service}'").unwrap();
    writeln!(&mut out, "$Boundary = '{boundary}'").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "function Invoke-Step {{").unwrap();
    writeln!(&mut out, "    param(").unwrap();
    writeln!(
        &mut out,
        "        [Parameter(Mandatory = $true)][string]$Name,"
    )
    .unwrap();
    writeln!(
        &mut out,
        "        [Parameter(Mandatory = $true)][scriptblock]$Command"
    )
    .unwrap();
    writeln!(&mut out, "    )").unwrap();
    writeln!(&mut out, "    Write-Host \"==> $Name\"").unwrap();
    writeln!(&mut out, "    $global:LASTEXITCODE = 0").unwrap();
    writeln!(&mut out, "    & $Command").unwrap();
    writeln!(&mut out, "    if ($LASTEXITCODE -ne 0) {{").unwrap();
    writeln!(
        &mut out,
        "        throw \"$Name failed with exit code $LASTEXITCODE\""
    )
    .unwrap();
    writeln!(&mut out, "    }}").unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "$requiredOpsFiles = @(").unwrap();
    for path in [
        "ops/production-evidence.md",
        "ops/governance-baseline.yaml",
        "ops/prometheus-rules.yaml",
        "ops/grafana-dashboard.json",
        "ops/slo.yaml",
        "ops/failure-injection-plan.yaml",
        "ops/release-rollout.yaml",
        "ops/incident-response.yaml",
        "ops/capacity-plan.yaml",
        "ops/security-readiness.yaml",
        "ops/production-gate.yaml",
        "ops/regeneration-policy.yaml",
        "ops/client-contract.yaml",
        "ops/config-governance.yaml",
        "ops/reliable-events.yaml",
        "ops/dependency-governance.yaml",
        "ops/data-consistency.yaml",
        "ops/observability-contract.yaml",
        "ops/runtime-hardening.yaml",
        "ops/error-contract.yaml",
        "ops/deployment-topology.yaml",
        "ops/service-communication.yaml",
        "ops/cache-governance.yaml",
        "ops/data-access-governance.yaml",
        "ops/interface-governance.yaml",
        "ops/production-verify.ps1",
        "ops/production-verify.sh",
        "ops/ci-evidence-policy.yaml",
        "ops/evidence-manifest.yaml",
        ".github/workflows/roze-production-verify.yml",
    ] {
        writeln!(&mut out, "    '{path}'").unwrap();
    }
    writeln!(&mut out, ")").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "$EvidenceManifestPath = Join-Path $ProjectRoot 'ops/evidence-manifest.yaml'"
    )
    .unwrap();
    writeln!(
        &mut out,
        "$CiEvidencePolicyPath = Join-Path $ProjectRoot 'ops/ci-evidence-policy.yaml'"
    )
    .unwrap();
    writeln!(
        &mut out,
        "$VerifyReportPath = Join-Path $ProjectRoot 'ops/production-verify-report.json'"
    )
    .unwrap();
    writeln!(
        &mut out,
        "$DependencyGovernancePath = Join-Path $ProjectRoot 'ops/dependency-governance.yaml'"
    )
    .unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "if (-not $SkipEvidenceInventory) {{").unwrap();
    writeln!(
        &mut out,
        "    Invoke-Step 'generated ops asset inventory' {{"
    )
    .unwrap();
    writeln!(
        &mut out,
        "        foreach ($relativePath in $requiredOpsFiles) {{"
    )
    .unwrap();
    writeln!(
        &mut out,
        "            $candidate = Join-Path $ProjectRoot $relativePath"
    )
    .unwrap();
    writeln!(
        &mut out,
        "            if (-not (Test-Path -LiteralPath $candidate)) {{"
    )
    .unwrap();
    writeln!(
        &mut out,
        "                throw \"Missing generated ops asset: $relativePath\""
    )
    .unwrap();
    writeln!(&mut out, "            }}").unwrap();
    writeln!(&mut out, "        }}").unwrap();
    writeln!(&mut out, "    }}").unwrap();
    writeln!(&mut out, "    Invoke-Step 'evidence manifest coverage' {{").unwrap();
    writeln!(
        &mut out,
        "        $manifest = Get-Content -LiteralPath $EvidenceManifestPath -Raw"
    )
    .unwrap();
    writeln!(
        &mut out,
        "        foreach ($relativePath in $requiredOpsFiles) {{"
    )
    .unwrap();
    writeln!(
        &mut out,
        "            $manifestEntry = \"path: $relativePath\""
    )
    .unwrap();
    writeln!(
        &mut out,
        "            if (-not $manifest.Contains($manifestEntry)) {{"
    )
    .unwrap();
    writeln!(
        &mut out,
        "                throw \"Evidence manifest does not index generated asset entry: $manifestEntry\""
    )
    .unwrap();
    writeln!(&mut out, "            }}").unwrap();
    writeln!(&mut out, "        }}").unwrap();
    writeln!(&mut out, "    }}").unwrap();
    writeln!(&mut out, "    Invoke-Step 'ci evidence policy coverage' {{").unwrap();
    writeln!(
        &mut out,
        "        $policy = Get-Content -LiteralPath $CiEvidencePolicyPath -Raw"
    )
    .unwrap();
    writeln!(
        &mut out,
        "        foreach ($relativePath in $requiredOpsFiles) {{"
    )
    .unwrap();
    writeln!(
        &mut out,
        "            $policyEntry = \"    - $relativePath\""
    )
    .unwrap();
    writeln!(
        &mut out,
        "            if (-not $policy.Contains($policyEntry)) {{"
    )
    .unwrap();
    writeln!(
        &mut out,
        "                throw \"CI evidence policy does not require generated asset path: $policyEntry\""
    )
    .unwrap();
    writeln!(&mut out, "            }}").unwrap();
    writeln!(&mut out, "        }}").unwrap();
    writeln!(&mut out, "    }}").unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "Invoke-Step 'dependency transport security contract' {{"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    $dependencyGovernance = Get-Content -LiteralPath $DependencyGovernancePath -Raw"
    )
    .unwrap();
    writeln!(&mut out, "    foreach ($requiredEntry in @(").unwrap();
    for entry in [
        "transport_security:",
        "hostname_or_server_name_validation_required: true",
        "client_certificate_and_private_key_must_be_paired: true",
        "invalid_tls_update_keeps_last_valid_snapshot: true",
        "plaintext_fallback_forbidden: true",
        "transport_security_test_passed: true",
    ] {
        writeln!(&mut out, "        '{}'", ps_single_quoted(entry)).unwrap();
    }
    writeln!(&mut out, "    )) {{").unwrap();
    writeln!(
        &mut out,
        "        if (-not $dependencyGovernance.Contains($requiredEntry)) {{"
    )
    .unwrap();
    writeln!(
        &mut out,
        "            throw \"Dependency transport security contract is missing: $requiredEntry\""
    )
    .unwrap();
    writeln!(&mut out, "        }}").unwrap();
    writeln!(&mut out, "    }}").unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "Invoke-Step 'cargo fmt generated service' {{ cargo fmt --manifest-path $ManifestPath -- --check }}"
    )
    .unwrap();
    writeln!(
        &mut out,
        "Invoke-Step 'cargo check generated service' {{ cargo check --manifest-path $ManifestPath }}"
    )
    .unwrap();
    writeln!(&mut out, "if (-not $SkipTests) {{").unwrap();
    writeln!(
        &mut out,
        "    Invoke-Step 'cargo test generated service' {{ cargo test --manifest-path $ManifestPath }}"
    )
    .unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out).unwrap();
    match kind {
        ProjectKind::Rest => {
            writeln!(&mut out, "$frameworkSmoke = @(").unwrap();
            for endpoint in [
                "GET /healthz",
                "GET /readyz",
                "GET /startupz",
                "GET /metrics",
                "GET /openapi.json",
                "POST /reports/exports",
                "POST /charts/query",
            ] {
                writeln!(&mut out, "    '{endpoint}'").unwrap();
            }
            for route in &spec.rest_routes {
                writeln!(
                    &mut out,
                    "    '{} {}'",
                    method_name(&route.method),
                    ps_single_quoted(&route.path)
                )
                .unwrap();
            }
            writeln!(&mut out, ")").unwrap();
            writeln!(
                &mut out,
                "Write-Host ('REST smoke endpoints required: ' + ($frameworkSmoke -join ', '))"
            )
            .unwrap();
        }
        ProjectKind::Rpc => {
            writeln!(&mut out, "$rpcSmoke = @(").unwrap();
            for method in &spec.rpc_methods {
                writeln!(
                    &mut out,
                    "    '{} -> {}'",
                    ps_single_quoted(&method.name),
                    ps_single_quoted(&method.request)
                )
                .unwrap();
            }
            writeln!(&mut out, ")").unwrap();
            writeln!(
                &mut out,
                "Write-Host ('RPC smoke methods required: ' + ($rpcSmoke -join ', '))"
            )
            .unwrap();
        }
    }
    writeln!(&mut out, "$rustcVersion = (& rustc --version) -join ''").unwrap();
    writeln!(&mut out, "$cargoVersion = (& cargo --version) -join ''").unwrap();
    writeln!(&mut out, "$rozeRevision = 'unknown'").unwrap();
    writeln!(
        &mut out,
        "if (Get-Command git -ErrorAction SilentlyContinue) {{"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    $gitRevision = & git -C $ProjectRoot rev-parse HEAD 2>$null"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    if ($LASTEXITCODE -eq 0) {{ $rozeRevision = ($gitRevision -join '') }}"
    )
    .unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out, "$verifyReport = [ordered]@{{").unwrap();
    writeln!(&mut out, "    service = $ServiceName").unwrap();
    writeln!(&mut out, "    boundary = $Boundary.ToLowerInvariant()").unwrap();
    writeln!(&mut out, "    generated_by = 'rozectl'").unwrap();
    writeln!(&mut out, "    verdict = 'pass_ci_precondition'").unwrap();
    writeln!(
        &mut out,
        "    broad_production = 'requires_long_run_evidence'"
    )
    .unwrap();
    writeln!(&mut out, "    skip_tests = [bool]$SkipTests").unwrap();
    writeln!(
        &mut out,
        "    timestamp_utc = (Get-Date).ToUniversalTime().ToString('o')"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    os = [System.Runtime.InteropServices.RuntimeInformation]::OSDescription"
    )
    .unwrap();
    writeln!(&mut out, "    rustc = $rustcVersion").unwrap();
    writeln!(&mut out, "    cargo = $cargoVersion").unwrap();
    writeln!(&mut out, "    roze_revision = $rozeRevision").unwrap();
    writeln!(&mut out, "    gates = @(").unwrap();
    for gate in [
        "generated_ops_asset_inventory",
        "evidence_manifest_coverage",
        "ci_evidence_policy_coverage",
        "dependency_transport_security_contract",
        "cargo_fmt_check",
        "cargo_check",
        "cargo_test_unless_skipped",
        "smoke_surface_declared",
        "production_verification_report_schema",
    ] {
        writeln!(&mut out, "        '{gate}'").unwrap();
    }
    writeln!(&mut out, "    )").unwrap();
    writeln!(&mut out, "    required_followup_evidence = @(").unwrap();
    for evidence in [
        "24h_or_72h_soak_report",
        "failure_injection_report",
        "dashboard_and_alert_evidence",
        "rollback_or_rollforward_evidence",
        "security_readiness_signoff",
        "capacity_and_resource_trend",
    ] {
        writeln!(&mut out, "        '{evidence}'").unwrap();
    }
    writeln!(&mut out, "    )").unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(
        &mut out,
        "$verifyReport | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $VerifyReportPath -Encoding UTF8"
    )
    .unwrap();
    writeln!(
        &mut out,
        "Invoke-Step 'production verification report schema' {{"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    $report = Get-Content -LiteralPath $VerifyReportPath -Raw | ConvertFrom-Json"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    if ($report.service -ne $ServiceName) {{ throw 'Verification report service does not match generated service.' }}"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    if ($report.boundary -ne $Boundary.ToLowerInvariant()) {{ throw 'Verification report boundary does not match generated boundary.' }}"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    if ($report.generated_by -ne 'rozectl') {{ throw 'Verification report generator identity is invalid.' }}"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    if ($report.verdict -ne 'pass_ci_precondition') {{ throw 'Verification report verdict is invalid.' }}"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    if ($report.broad_production -ne 'requires_long_run_evidence') {{ throw 'Verification report production scope is invalid.' }}"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    if (-not ($report.gates -contains 'production_verification_report_schema')) {{ throw 'Verification report schema gate is missing.' }}"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    if (-not ($report.gates -contains 'dependency_transport_security_contract')) {{ throw 'Verification report dependency transport security gate is missing.' }}"
    )
    .unwrap();
    writeln!(
        &mut out,
        "    if (-not ($report.required_followup_evidence -contains '24h_or_72h_soak_report')) {{ throw 'Verification report long-run evidence requirement is missing.' }}"
    )
    .unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(
        &mut out,
        "Write-Host \"Production verification report: $VerifyReportPath\""
    )
    .unwrap();
    writeln!(
        &mut out,
        "Write-Host \"Production verification passed for $ServiceName ($Boundary). Attach long-run soak, failure-injection, dashboard, alert, and rollback evidence before broad rollout.\""
    )
    .unwrap();

    out
}

fn production_verify_sh(spec: &ApiSpec, kind: ProjectKind) -> String {
    use std::fmt::Write as _;

    let boundary = match kind {
        ProjectKind::Rest => "REST",
        ProjectKind::Rpc => "RPC",
    };
    let service = sh_single_quoted(&spec.service);
    let mut out = String::new();

    writeln!(&mut out, "#!/usr/bin/env bash").unwrap();
    writeln!(&mut out, "# Generated by rozectl.").unwrap();
    writeln!(&mut out, "# service: {service}").unwrap();
    writeln!(&mut out, "# boundary: {boundary}").unwrap();
    match kind {
        ProjectKind::Rest => {
            writeln!(&mut out, "# rest_routes: {}", spec.rest_routes.len()).unwrap();
        }
        ProjectKind::Rpc => {
            writeln!(&mut out, "# rpc_methods: {}", spec.rpc_methods.len()).unwrap();
        }
    }
    writeln!(&mut out, "set -euo pipefail").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "SCRIPT_DIR=\"$(cd \"$(dirname \"${{BASH_SOURCE[0]}}\")\" && pwd)\""
    )
    .unwrap();
    writeln!(&mut out, "PROJECT_ROOT=\"$(cd \"$SCRIPT_DIR/..\" && pwd)\"").unwrap();
    writeln!(
        &mut out,
        "MANIFEST_PATH=\"${{MANIFEST_PATH:-$PROJECT_ROOT/Cargo.toml}}\""
    )
    .unwrap();
    writeln!(
        &mut out,
        "EVIDENCE_MANIFEST_PATH=\"$PROJECT_ROOT/ops/evidence-manifest.yaml\""
    )
    .unwrap();
    writeln!(
        &mut out,
        "CI_EVIDENCE_POLICY_PATH=\"$PROJECT_ROOT/ops/ci-evidence-policy.yaml\""
    )
    .unwrap();
    writeln!(
        &mut out,
        "VERIFY_REPORT_PATH=\"$PROJECT_ROOT/ops/production-verify-report.json\""
    )
    .unwrap();
    writeln!(
        &mut out,
        "DEPENDENCY_GOVERNANCE_PATH=\"$PROJECT_ROOT/ops/dependency-governance.yaml\""
    )
    .unwrap();
    writeln!(&mut out, "SKIP_TESTS=\"${{SKIP_TESTS:-0}}\"").unwrap();
    writeln!(
        &mut out,
        "SKIP_EVIDENCE_INVENTORY=\"${{SKIP_EVIDENCE_INVENTORY:-0}}\""
    )
    .unwrap();
    writeln!(&mut out, "SERVICE_NAME={service}").unwrap();
    writeln!(&mut out, "BOUNDARY={}", sh_single_quoted(boundary)).unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "run_step() {{").unwrap();
    writeln!(&mut out, "  local name=\"$1\"").unwrap();
    writeln!(&mut out, "  shift").unwrap();
    writeln!(&mut out, "  echo \"==> $name\"").unwrap();
    writeln!(&mut out, "  \"$@\"").unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "check_dependency_transport_security() {{").unwrap();
    writeln!(&mut out, "  local required_entry").unwrap();
    writeln!(&mut out, "  for required_entry in \\").unwrap();
    for entry in [
        "transport_security:",
        "hostname_or_server_name_validation_required: true",
        "client_certificate_and_private_key_must_be_paired: true",
        "invalid_tls_update_keeps_last_valid_snapshot: true",
        "plaintext_fallback_forbidden: true",
        "transport_security_test_passed: true",
    ] {
        writeln!(&mut out, "    {} \\", sh_single_quoted(entry)).unwrap();
    }
    writeln!(&mut out, "  ; do").unwrap();
    writeln!(
        &mut out,
        "    if ! grep -Fq -- \"$required_entry\" \"$DEPENDENCY_GOVERNANCE_PATH\"; then"
    )
    .unwrap();
    writeln!(
        &mut out,
        "      echo \"Dependency transport security contract is missing: $required_entry\" >&2"
    )
    .unwrap();
    writeln!(&mut out, "      return 1").unwrap();
    writeln!(&mut out, "    fi").unwrap();
    writeln!(&mut out, "  done").unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "json_escape() {{").unwrap();
    writeln!(&mut out, "  local value=\"$1\"").unwrap();
    writeln!(&mut out, "  value=${{value//\\\\/\\\\\\\\}}").unwrap();
    writeln!(&mut out, "  value=${{value//\\\"/\\\\\\\"}}").unwrap();
    writeln!(&mut out, "  value=${{value//$'\\n'/ }}").unwrap();
    writeln!(&mut out, "  printf '%s' \"$value\"").unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "required_ops_files=(").unwrap();
    for path in [
        "ops/production-evidence.md",
        "ops/governance-baseline.yaml",
        "ops/prometheus-rules.yaml",
        "ops/grafana-dashboard.json",
        "ops/slo.yaml",
        "ops/failure-injection-plan.yaml",
        "ops/release-rollout.yaml",
        "ops/incident-response.yaml",
        "ops/capacity-plan.yaml",
        "ops/security-readiness.yaml",
        "ops/production-gate.yaml",
        "ops/regeneration-policy.yaml",
        "ops/client-contract.yaml",
        "ops/config-governance.yaml",
        "ops/reliable-events.yaml",
        "ops/dependency-governance.yaml",
        "ops/data-consistency.yaml",
        "ops/observability-contract.yaml",
        "ops/runtime-hardening.yaml",
        "ops/error-contract.yaml",
        "ops/deployment-topology.yaml",
        "ops/service-communication.yaml",
        "ops/cache-governance.yaml",
        "ops/data-access-governance.yaml",
        "ops/interface-governance.yaml",
        "ops/production-verify.ps1",
        "ops/production-verify.sh",
        "ops/ci-evidence-policy.yaml",
        "ops/evidence-manifest.yaml",
        ".github/workflows/roze-production-verify.yml",
    ] {
        writeln!(&mut out, "  {}", sh_single_quoted(path)).unwrap();
    }
    writeln!(&mut out, ")").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "check_ops_inventory() {{").unwrap();
    writeln!(&mut out, "  local relative_path").unwrap();
    writeln!(&mut out, "  local candidate").unwrap();
    writeln!(
        &mut out,
        "  for relative_path in \"${{required_ops_files[@]}}\"; do"
    )
    .unwrap();
    writeln!(&mut out, "    candidate=\"$PROJECT_ROOT/$relative_path\"").unwrap();
    writeln!(&mut out, "    if [[ ! -e \"$candidate\" ]]; then").unwrap();
    writeln!(
        &mut out,
        "      echo \"Missing generated ops asset: $relative_path\" >&2"
    )
    .unwrap();
    writeln!(&mut out, "      return 1").unwrap();
    writeln!(&mut out, "    fi").unwrap();
    writeln!(&mut out, "  done").unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "check_evidence_manifest_coverage() {{").unwrap();
    writeln!(&mut out, "  local relative_path").unwrap();
    writeln!(&mut out, "  local manifest_entry").unwrap();
    writeln!(
        &mut out,
        "  for relative_path in \"${{required_ops_files[@]}}\"; do"
    )
    .unwrap();
    writeln!(&mut out, "    manifest_entry=\"path: $relative_path\"").unwrap();
    writeln!(
        &mut out,
        "    if ! grep -Fq -- \"$manifest_entry\" \"$EVIDENCE_MANIFEST_PATH\"; then"
    )
    .unwrap();
    writeln!(
        &mut out,
        "      echo \"Evidence manifest does not index generated asset entry: $manifest_entry\" >&2"
    )
    .unwrap();
    writeln!(&mut out, "      return 1").unwrap();
    writeln!(&mut out, "    fi").unwrap();
    writeln!(&mut out, "  done").unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(&mut out, "check_ci_evidence_policy_coverage() {{").unwrap();
    writeln!(&mut out, "  local relative_path").unwrap();
    writeln!(&mut out, "  local policy_entry").unwrap();
    writeln!(
        &mut out,
        "  for relative_path in \"${{required_ops_files[@]}}\"; do"
    )
    .unwrap();
    writeln!(&mut out, "    policy_entry=\"    - $relative_path\"").unwrap();
    writeln!(
        &mut out,
        "    if ! grep -Fq -- \"$policy_entry\" \"$CI_EVIDENCE_POLICY_PATH\"; then"
    )
    .unwrap();
    writeln!(
        &mut out,
        "      echo \"CI evidence policy does not require generated asset path: $policy_entry\" >&2"
    )
    .unwrap();
    writeln!(&mut out, "      return 1").unwrap();
    writeln!(&mut out, "    fi").unwrap();
    writeln!(&mut out, "  done").unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "if [[ \"$SKIP_EVIDENCE_INVENTORY\" != \"1\" ]]; then"
    )
    .unwrap();
    writeln!(
        &mut out,
        "  run_step \"generated ops asset inventory\" check_ops_inventory"
    )
    .unwrap();
    writeln!(
        &mut out,
        "  run_step \"evidence manifest coverage\" check_evidence_manifest_coverage"
    )
    .unwrap();
    writeln!(
        &mut out,
        "  run_step \"ci evidence policy coverage\" check_ci_evidence_policy_coverage"
    )
    .unwrap();
    writeln!(&mut out, "fi").unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "run_step \"dependency transport security contract\" check_dependency_transport_security"
    )
    .unwrap();
    writeln!(&mut out).unwrap();
    writeln!(
        &mut out,
        "run_step \"cargo fmt generated service\" cargo fmt --manifest-path \"$MANIFEST_PATH\" -- --check"
    )
    .unwrap();
    writeln!(
        &mut out,
        "run_step \"cargo check generated service\" cargo check --manifest-path \"$MANIFEST_PATH\""
    )
    .unwrap();
    writeln!(&mut out, "if [[ \"$SKIP_TESTS\" != \"1\" ]]; then").unwrap();
    writeln!(
        &mut out,
        "  run_step \"cargo test generated service\" cargo test --manifest-path \"$MANIFEST_PATH\""
    )
    .unwrap();
    writeln!(&mut out, "fi").unwrap();
    writeln!(&mut out).unwrap();
    match kind {
        ProjectKind::Rest => {
            writeln!(&mut out, "framework_smoke=(").unwrap();
            for endpoint in [
                "GET /healthz",
                "GET /readyz",
                "GET /startupz",
                "GET /metrics",
                "GET /openapi.json",
                "POST /reports/exports",
                "POST /charts/query",
            ] {
                writeln!(&mut out, "  {}", sh_single_quoted(endpoint)).unwrap();
            }
            for route in &spec.rest_routes {
                let smoke = format!("{} {}", method_name(&route.method), route.path);
                writeln!(&mut out, "  {}", sh_single_quoted(&smoke)).unwrap();
            }
            writeln!(&mut out, ")").unwrap();
            writeln!(
                &mut out,
                "printf 'REST smoke endpoints required: %s\\n' \"${{framework_smoke[*]}}\""
            )
            .unwrap();
        }
        ProjectKind::Rpc => {
            writeln!(&mut out, "rpc_smoke=(").unwrap();
            for method in &spec.rpc_methods {
                let smoke = format!("{} -> {}", method.name, method.request);
                writeln!(&mut out, "  {}", sh_single_quoted(&smoke)).unwrap();
            }
            writeln!(&mut out, ")").unwrap();
            writeln!(
                &mut out,
                "printf 'RPC smoke methods required: %s\\n' \"${{rpc_smoke[*]}}\""
            )
            .unwrap();
        }
    }
    writeln!(&mut out, "rustc_version=\"$(rustc --version)\"").unwrap();
    writeln!(&mut out, "cargo_version=\"$(cargo --version)\"").unwrap();
    writeln!(&mut out, "roze_revision=\"unknown\"").unwrap();
    writeln!(
        &mut out,
        "if command -v git >/dev/null 2>&1 && git -C \"$PROJECT_ROOT\" rev-parse HEAD >/dev/null 2>&1; then"
    )
    .unwrap();
    writeln!(
        &mut out,
        "  roze_revision=\"$(git -C \"$PROJECT_ROOT\" rev-parse HEAD)\""
    )
    .unwrap();
    writeln!(&mut out, "fi").unwrap();
    writeln!(&mut out, "skip_tests_json=false").unwrap();
    writeln!(
        &mut out,
        "if [[ \"$SKIP_TESTS\" == \"1\" ]]; then skip_tests_json=true; fi"
    )
    .unwrap();
    writeln!(&mut out, "cat > \"$VERIFY_REPORT_PATH\" <<JSON").unwrap();
    writeln!(&mut out, "{{").unwrap();
    writeln!(
        &mut out,
        "  \"service\": \"$(json_escape \"$SERVICE_NAME\")\","
    )
    .unwrap();
    writeln!(
        &mut out,
        "  \"boundary\": \"$(json_escape \"${{BOUNDARY,,}}\")\","
    )
    .unwrap();
    writeln!(&mut out, "  \"generated_by\": \"rozectl\",").unwrap();
    writeln!(&mut out, "  \"verdict\": \"pass_ci_precondition\",").unwrap();
    writeln!(
        &mut out,
        "  \"broad_production\": \"requires_long_run_evidence\","
    )
    .unwrap();
    writeln!(&mut out, "  \"skip_tests\": $skip_tests_json,").unwrap();
    writeln!(
        &mut out,
        "  \"timestamp_utc\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\","
    )
    .unwrap();
    writeln!(
        &mut out,
        "  \"os\": \"$(json_escape \"$(uname -s)-$(uname -m)\")\","
    )
    .unwrap();
    writeln!(
        &mut out,
        "  \"rustc\": \"$(json_escape \"$rustc_version\")\","
    )
    .unwrap();
    writeln!(
        &mut out,
        "  \"cargo\": \"$(json_escape \"$cargo_version\")\","
    )
    .unwrap();
    writeln!(
        &mut out,
        "  \"roze_revision\": \"$(json_escape \"$roze_revision\")\","
    )
    .unwrap();
    writeln!(
        &mut out,
        "  \"gates\": [\"generated_ops_asset_inventory\", \"evidence_manifest_coverage\", \"ci_evidence_policy_coverage\", \"dependency_transport_security_contract\", \"cargo_fmt_check\", \"cargo_check\", \"cargo_test_unless_skipped\", \"smoke_surface_declared\", \"production_verification_report_schema\"],"
    )
    .unwrap();
    writeln!(
        &mut out,
        "  \"required_followup_evidence\": [\"24h_or_72h_soak_report\", \"failure_injection_report\", \"dashboard_and_alert_evidence\", \"rollback_or_rollforward_evidence\", \"security_readiness_signoff\", \"capacity_and_resource_trend\"]"
    )
    .unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(&mut out, "JSON").unwrap();
    writeln!(&mut out, "check_verify_report_schema() {{").unwrap();
    writeln!(&mut out, "  local required_entry").unwrap();
    writeln!(&mut out, "  if [[ ! -s \"$VERIFY_REPORT_PATH\" ]]; then").unwrap();
    writeln!(
        &mut out,
        "    echo 'Production verification report is missing or empty.' >&2"
    )
    .unwrap();
    writeln!(&mut out, "    return 1").unwrap();
    writeln!(&mut out, "  fi").unwrap();
    writeln!(&mut out, "  for required_entry in \\").unwrap();
    for entry in [
        "\"generated_by\": \"rozectl\"",
        "\"verdict\": \"pass_ci_precondition\"",
        "\"broad_production\": \"requires_long_run_evidence\"",
        "\"dependency_transport_security_contract\"",
        "\"production_verification_report_schema\"",
        "\"24h_or_72h_soak_report\"",
    ] {
        writeln!(&mut out, "    {} \\", sh_single_quoted(entry)).unwrap();
    }
    writeln!(&mut out, "  ; do").unwrap();
    writeln!(
        &mut out,
        "    if ! grep -Fq -- \"$required_entry\" \"$VERIFY_REPORT_PATH\"; then"
    )
    .unwrap();
    writeln!(
        &mut out,
        "      echo \"Production verification report is missing required contract entry: $required_entry\" >&2"
    )
    .unwrap();
    writeln!(&mut out, "      return 1").unwrap();
    writeln!(&mut out, "    fi").unwrap();
    writeln!(&mut out, "  done").unwrap();
    writeln!(&mut out, "}}").unwrap();
    writeln!(
        &mut out,
        "run_step \"production verification report schema\" check_verify_report_schema"
    )
    .unwrap();
    writeln!(
        &mut out,
        "printf 'Production verification report: %s\\n' \"$VERIFY_REPORT_PATH\""
    )
    .unwrap();
    writeln!(
        &mut out,
        "printf 'Production verification passed for %s (%s). Attach long-run soak, failure-injection, dashboard, alert, and rollback evidence before broad rollout.\\n' \"$SERVICE_NAME\" \"$BOUNDARY\""
    )
    .unwrap();

    out
}

fn production_verify_workflow_yml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };

    format!(
        r#"# Generated by rozectl. Keep this workflow aligned with ops/production-verify.*.
name: Roze Production Verify

on:
  pull_request:
  push:
    branches:
      - main
      - master
  workflow_dispatch:
    inputs:
      skip_tests:
        description: "Skip cargo test and run compile/asset gates only"
        required: false
        default: "false"

permissions:
  contents: read

env:
  CARGO_TERM_COLOR: always
  ROZE_SERVICE_NAME: {service}
  ROZE_BOUNDARY: {boundary}

jobs:
  verify:
    name: ${{{{ matrix.os }}}} production gates
    runs-on: ${{{{ matrix.os }}}}
    strategy:
      fail-fast: false
      matrix:
        os:
          - ubuntu-latest
          - windows-latest

    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Install Rust
        uses: dtolnay/rust-toolchain@1.98.0

      - name: Verify generated service on Linux
        if: runner.os != 'Windows'
        shell: bash
        env:
          SKIP_TESTS: ${{{{ github.event_name == 'workflow_dispatch' && inputs.skip_tests == 'true' && '1' || '0' }}}}
        run: bash ops/production-verify.sh

      - name: Verify generated service on Windows
        if: runner.os == 'Windows'
        shell: pwsh
        run: |
          $skipTests = "${{{{ github.event_name == 'workflow_dispatch' && inputs.skip_tests == 'true' && 'true' || 'false' }}}}" -eq "true"
          powershell -ExecutionPolicy Bypass -File ops\production-verify.ps1 -SkipTests:$skipTests

      - name: Upload production evidence bundle
        if: always()
        uses: actions/upload-artifact@v4
        with:
          name: roze-production-evidence-${{{{ matrix.os }}}}
          retention-days: 30
          if-no-files-found: error
          path: |
            ops/**
            .github/workflows/roze-production-verify.yml
"#,
        service = spec.service,
        boundary = boundary,
    )
}

fn ci_evidence_policy_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let smoke_surface = match kind {
        ProjectKind::Rest => "framework_probes_report_export_chart_query_and_business_routes",
        ProjectKind::Rpc => "startup_readiness_metrics_and_representative_rpc_methods",
    };

    format!(
        r#"# Generated by rozectl. Keep this policy machine-readable for CI and release tooling.
service: {service}
boundary: {boundary}
policy: ci_evidence
workflow: .github/workflows/roze-production-verify.yml
artifact:
  name_pattern: roze-production-evidence-${{{{ matrix.os }}}}
  retention_days: 30
  upload_on: always
  if_no_files_found: error
  required_paths:
    - ops/production-evidence.md
    - ops/governance-baseline.yaml
    - ops/prometheus-rules.yaml
    - ops/grafana-dashboard.json
    - ops/slo.yaml
    - ops/failure-injection-plan.yaml
    - ops/release-rollout.yaml
    - ops/incident-response.yaml
    - ops/capacity-plan.yaml
    - ops/security-readiness.yaml
    - ops/production-gate.yaml
    - ops/regeneration-policy.yaml
    - ops/client-contract.yaml
    - ops/config-governance.yaml
    - ops/reliable-events.yaml
    - ops/dependency-governance.yaml
    - ops/data-consistency.yaml
    - ops/observability-contract.yaml
    - ops/runtime-hardening.yaml
    - ops/error-contract.yaml
    - ops/deployment-topology.yaml
    - ops/service-communication.yaml
    - ops/cache-governance.yaml
    - ops/data-access-governance.yaml
    - ops/interface-governance.yaml
    - ops/production-verify.ps1
    - ops/production-verify.sh
    - ops/ci-evidence-policy.yaml
    - ops/evidence-manifest.yaml
    - .github/workflows/roze-production-verify.yml
  produced_paths:
    - ops/production-verify-report.json
required_runner_matrix:
  - ubuntu-latest
  - windows-latest
required_gates:
  - generated_ops_asset_inventory
  - evidence_manifest_coverage
  - ci_evidence_policy_coverage
  - dependency_transport_security_contract
  - cargo_fmt_check
  - cargo_check
  - cargo_test_unless_explicitly_skipped
  - {smoke_surface}
  - production_verification_report_schema
blocking_conditions:
  - missing_generated_ops_asset
  - missing_ci_evidence_policy
  - missing_evidence_manifest
  - missing_github_actions_workflow
  - fmt_drift
  - compile_failure
  - test_failure_without_approved_skip
  - invalid_production_verification_report
  - invalid_dependency_transport_security_contract
  - artifact_upload_missing
promotion:
  ci_success_is: precondition
  broad_production_requires:
    - 24h_or_72h_soak_report
    - failure_injection_report
    - dashboard_and_alert_evidence
    - rollback_or_rollforward_evidence
    - security_readiness_signoff
    - capacity_and_resource_trend
"#,
        service = spec.service,
        boundary = boundary,
        smoke_surface = smoke_surface,
    )
}

fn evidence_manifest_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    use std::fmt::Write as _;

    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let mut out = String::new();

    writeln!(
        &mut out,
        "# Generated by rozectl. Keep this manifest machine-readable for evidence indexing."
    )
    .unwrap();
    writeln!(&mut out, "service: {}", spec.service).unwrap();
    writeln!(&mut out, "boundary: {boundary}").unwrap();
    writeln!(&mut out, "manifest: production_evidence").unwrap();
    writeln!(&mut out, "version: 1").unwrap();
    writeln!(&mut out, "generated_from: idl").unwrap();
    writeln!(&mut out, "artifacts:").unwrap();
    for (path, kind, purpose, blocking) in [
        (
            "ops/production-evidence.md",
            "runbook",
            "human production evidence workflow",
            true,
        ),
        (
            "ops/governance-baseline.yaml",
            "governance",
            "go-zero inspired resilience and ownership baseline",
            true,
        ),
        (
            "ops/prometheus-rules.yaml",
            "observability",
            "alert rule scaffold",
            true,
        ),
        (
            "ops/grafana-dashboard.json",
            "observability",
            "dashboard scaffold",
            true,
        ),
        ("ops/slo.yaml", "slo", "availability and error budget", true),
        (
            "ops/failure-injection-plan.yaml",
            "resilience",
            "failure drills and recovery evidence",
            true,
        ),
        (
            "ops/release-rollout.yaml",
            "release",
            "canary blue-green rollback gates",
            true,
        ),
        (
            "ops/incident-response.yaml",
            "operations",
            "alert triage rollback and postmortem playbook",
            true,
        ),
        (
            "ops/capacity-plan.yaml",
            "capacity",
            "load soak burst and scaling evidence",
            true,
        ),
        (
            "ops/security-readiness.yaml",
            "security",
            "auth tenant isolation key rotation mtls audit evidence",
            true,
        ),
        (
            "ops/production-gate.yaml",
            "gate",
            "release promotion gate",
            true,
        ),
        (
            "ops/regeneration-policy.yaml",
            "generation",
            "IDL drift and generated ownership policy",
            true,
        ),
        (
            "ops/client-contract.yaml",
            "contract",
            "SDK OpenAPI proto typed error and auth contract",
            true,
        ),
        (
            "ops/config-governance.yaml",
            "config",
            "config diff reload rollback and audit policy",
            true,
        ),
        (
            "ops/reliable-events.yaml",
            "events",
            "event envelope idempotency DLQ and retry storm policy",
            true,
        ),
        (
            "ops/dependency-governance.yaml",
            "dependency",
            "discovery load balancing deadline breaker and fallback evidence",
            true,
        ),
        (
            "ops/data-consistency.yaml",
            "data",
            "transaction migration outbox and external DTM coordination evidence",
            true,
        ),
        (
            "ops/observability-contract.yaml",
            "observability",
            "metric log trace profile and cardinality contract",
            true,
        ),
        (
            "ops/runtime-hardening.yaml",
            "runtime",
            "timeout rate limit breaker load shedding retry and shutdown evidence",
            true,
        ),
        (
            "ops/error-contract.yaml",
            "contract",
            "typed error mapping retryability and redaction evidence",
            true,
        ),
        (
            "ops/deployment-topology.yaml",
            "deployment",
            "probes resources scaling registry network and rollback topology",
            true,
        ),
        (
            "ops/service-communication.yaml",
            "dependency",
            "service call discovery balancing retry fallback and tracing policy",
            true,
        ),
        (
            "ops/cache-governance.yaml",
            "cache",
            "TTL ownership singleflight invalidation and cache metrics",
            true,
        ),
        (
            "ops/data-access-governance.yaml",
            "data",
            "query deadline pool slow query pagination and index review",
            true,
        ),
        (
            "ops/interface-governance.yaml",
            "interface",
            "framework and business interface smoke contract",
            true,
        ),
        (
            "ops/production-verify.ps1",
            "verification",
            "Windows fail-fast production verification",
            true,
        ),
        (
            "ops/production-verify.sh",
            "verification",
            "Linux fail-fast production verification",
            true,
        ),
        (
            "ops/ci-evidence-policy.yaml",
            "ci",
            "CI artifact and promotion evidence policy",
            true,
        ),
        (
            "ops/evidence-manifest.yaml",
            "manifest",
            "machine-readable evidence index",
            true,
        ),
        (
            ".github/workflows/roze-production-verify.yml",
            "ci",
            "cross-platform production verification workflow",
            true,
        ),
    ] {
        writeln!(&mut out, "  - path: {path}").unwrap();
        writeln!(&mut out, "    kind: {kind}").unwrap();
        writeln!(&mut out, "    purpose: {purpose}").unwrap();
        writeln!(&mut out, "    blocking: {blocking}").unwrap();
    }
    writeln!(&mut out, "runtime_artifacts:").unwrap();
    writeln!(&mut out, "  - path: ops/production-verify-report.json").unwrap();
    writeln!(&mut out, "    kind: verification_report").unwrap();
    writeln!(
        &mut out,
        "    purpose: machine-readable CI gate verdict and follow-up evidence checklist"
    )
    .unwrap();
    writeln!(&mut out, "    producer: ops/production-verify.*").unwrap();
    writeln!(&mut out, "    blocking: false").unwrap();
    writeln!(&mut out, "smoke_surface:").unwrap();
    match kind {
        ProjectKind::Rest => {
            writeln!(&mut out, "  framework:").unwrap();
            for endpoint in [
                "GET /healthz",
                "GET /readyz",
                "GET /startupz",
                "GET /metrics",
                "GET /openapi.json",
                "POST /reports/exports",
                "POST /charts/query",
            ] {
                writeln!(&mut out, "    - {}", yaml_double_quoted(endpoint)).unwrap();
            }
            writeln!(&mut out, "  business:").unwrap();
            if spec.rest_routes.is_empty() {
                writeln!(&mut out, "    - none_declared").unwrap();
            } else {
                for route in &spec.rest_routes {
                    writeln!(&mut out, "    - method: {}", method_name(&route.method)).unwrap();
                    writeln!(&mut out, "      path: {}", yaml_double_quoted(&route.path)).unwrap();
                    writeln!(
                        &mut out,
                        "      request: {}",
                        yaml_double_quoted(&route.request)
                    )
                    .unwrap();
                    writeln!(
                        &mut out,
                        "      response: {}",
                        yaml_double_quoted(&route.response)
                    )
                    .unwrap();
                }
            }
        }
        ProjectKind::Rpc => {
            writeln!(&mut out, "  framework:").unwrap();
            writeln!(&mut out, "    - startup_readiness_metrics").unwrap();
            writeln!(&mut out, "    - client_deadline_and_cancel").unwrap();
            writeln!(&mut out, "  methods:").unwrap();
            if spec.rpc_methods.is_empty() {
                writeln!(&mut out, "    - none_declared").unwrap();
            } else {
                for method in &spec.rpc_methods {
                    writeln!(&mut out, "    - name: {}", yaml_double_quoted(&method.name)).unwrap();
                    writeln!(
                        &mut out,
                        "      request: {}",
                        yaml_double_quoted(&method.request)
                    )
                    .unwrap();
                    writeln!(
                        &mut out,
                        "      response: {}",
                        yaml_double_quoted(&method.response)
                    )
                    .unwrap();
                }
            }
        }
    }
    writeln!(&mut out, "promotion_evidence:").unwrap();
    for item in [
        "ci_evidence_bundle",
        "24h_or_72h_soak_report",
        "failure_injection_report",
        "dashboard_and_alert_evidence",
        "rollback_or_rollforward_evidence",
        "security_readiness_signoff",
        "capacity_and_resource_trend",
    ] {
        writeln!(&mut out, "  - {item}").unwrap();
    }
    writeln!(&mut out, "policy:").unwrap();
    writeln!(&mut out, "  ci_success_is_precondition: true").unwrap();
    writeln!(
        &mut out,
        "  broad_production_requires_long_run_evidence: true"
    )
    .unwrap();
    writeln!(&mut out, "  missing_manifest_blocks_promotion: true").unwrap();

    out
}

fn ps_single_quoted(value: &str) -> String {
    value.replace('\'', "''")
}

fn sh_single_quoted(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn yaml_double_quoted(value: &str) -> String {
    format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
}

fn governance_baseline_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };

    format!(
        r#"# Generated by rozectl. Keep this file machine-readable for CI and platform checks.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
architecture:
  borrowed_from_go_zero:
    - simple_idl_first_boundaries
    - high_availability_under_concurrency
    - failure_oriented_resilience
    - developer_friendly_generated_ownership
    - easy_extension_points
  roze_extensions:
    - generated_production_evidence_runbook
    - generated_prometheus_alert_rules
    - generated_grafana_dashboard
    - generated_slo_error_budget
    - generated_failure_injection_plan
    - generated_release_rollout_gates
    - generated_incident_response_playbook
    - generated_capacity_plan
    - generated_security_readiness_plan
    - generated_production_gate
    - generated_regeneration_policy
    - generated_client_contract
    - generated_config_governance
    - generated_reliable_events_plan
    - generated_dependency_governance
    - generated_data_consistency_plan
    - generated_observability_contract
    - generated_runtime_hardening_contract
    - generated_error_contract
    - generated_deployment_topology_contract
    - generated_service_communication_contract
    - generated_cache_governance_contract
    - generated_data_access_governance_contract
    - lifecycle_snapshot_evidence
    - failure_timeline_required
    - resource_trend_required
governance_required:
  timeout:
    required: true
    evidence: p95_p99_latency_and_deadline_propagation
  rate_limit:
    required: true
    evidence: allowed_rejected_request_counters
  circuit_breaker:
    required: true
    evidence: open_half_open_closed_transition_metrics
  load_shedding:
    required: true
    evidence: shed_request_rate_and_recovery_window
  retry_budget:
    required: true
    evidence: retry_attempts_capped_by_budget
  deadline_propagation:
    required: true
    evidence: cancellation_reaches_logic_and_dependencies
  service_discovery:
    required: true
    evidence: registry_health_and_endpoint_change_events
  load_balancing:
    required: true
    evidence: upstream_distribution_and_outlier_behavior
  tracing:
    required: true
    evidence: end_to_end_trace_query
  metrics:
    required: true
    evidence: prometheus_dashboard_and_alerts
    generated_rules: ops/prometheus-rules.yaml
    generated_dashboard: ops/grafana-dashboard.json
  structured_logs:
    required: true
    evidence: correlation_id_query
evidence_required:
  generated_services_report: true
  lifecycle_report: true
  slo_error_budget_report: true
  failure_injection_plan: true
  release_rollout_plan: true
  incident_response_playbook: true
  capacity_plan: true
  security_readiness_plan: true
  production_gate: true
  regeneration_policy: true
  client_contract: true
  config_governance: true
  reliable_events_plan: true
  dependency_governance: true
  data_consistency_plan: true
  observability_contract: true
  runtime_hardening_contract: true
  error_contract: true
  deployment_topology_contract: true
  service_communication_contract: true
  cache_governance_contract: true
  data_access_governance_contract: true
  lifecycle_summary_consistency: true
  failure_injection_timeline: true
  rollback_notes: true
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
    )
}

fn prometheus_rules_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let latency_metric = match kind {
        ProjectKind::Rest => "roze_http_request_duration_seconds_bucket",
        ProjectKind::Rpc => "roze_rpc_method_duration_seconds_bucket",
    };
    let request_metric = match kind {
        ProjectKind::Rest => "roze_http_requests_total",
        ProjectKind::Rpc => "roze_rpc_requests_total",
    };

    format!(
        r#"# Generated by rozectl. Review metric names against your Prometheus registry before enabling.
groups:
  - name: {name}-{boundary}-production
    rules:
      - alert: RozeGeneratedServiceDown
        expr: up{{service="{name}"}} == 0
        for: 2m
        labels:
          severity: critical
          service: {name}
          boundary: {boundary}
        annotations:
          summary: "{name} is down"
          description: "No scrape target is up for generated service {name}."

      - alert: RozeGeneratedServiceHighErrorRate
        expr: |
          sum(rate({request_metric}{{service="{name}",status=~"5.."}}[5m]))
          /
          clamp_min(sum(rate({request_metric}{{service="{name}"}}[5m])), 1)
          > 0.01
        for: 10m
        labels:
          severity: warning
          service: {name}
          boundary: {boundary}
        annotations:
          summary: "{name} error rate is above 1%"
          description: "Generated service error budget is burning; inspect traces, logs, and failure timeline."

      - alert: RozeGeneratedServiceHighP99Latency
        expr: |
          histogram_quantile(
            0.99,
            sum(rate({latency_metric}{{service="{name}"}}[5m])) by (le)
          ) > 1
        for: 10m
        labels:
          severity: warning
          service: {name}
          boundary: {boundary}
        annotations:
          summary: "{name} p99 latency is above 1s"
          description: "Check timeout, load shedding, downstream latency, and retry budget evidence."

      - alert: RozeGeneratedServiceRateLimitRejecting
        expr: sum(rate(roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind="rate_limit",decision="rejected"}}[5m])) > 0
        for: 5m
        labels:
          severity: info
          service: {name}
          boundary: {boundary}
        annotations:
          summary: "{name} is rejecting requests by rate limit"
          description: "Verify client behavior, configured limits, and allowed/rejected counter evidence."

      - alert: RozeGeneratedServiceCircuitBreakerOpen
        expr: sum(rate(roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind="breaker",decision="open"}}[5m])) > 0
        for: 2m
        labels:
          severity: warning
          service: {name}
          boundary: {boundary}
        annotations:
          summary: "{name} circuit breaker is open"
          description: "Inspect downstream health, breaker transition metrics, and recovery objective."

      - alert: RozeGeneratedServiceLoadShedding
        expr: sum(rate(roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind="load_shedding",decision="shed"}}[5m])) > 0
        for: 2m
        labels:
          severity: warning
          service: {name}
          boundary: {boundary}
        annotations:
          summary: "{name} is shedding load"
          description: "Compare resource trends, p99 latency, and configured shedding thresholds."

      - alert: RozeGeneratedServiceRestarting
        expr: increase(process_start_time_seconds{{service="{name}"}}[15m]) > 0
        for: 1m
        labels:
          severity: warning
          service: {name}
          boundary: {boundary}
        annotations:
          summary: "{name} restarted"
          description: "Record restart count and attach logs to the production evidence report."
"#,
        name = spec.service,
        boundary = boundary,
        latency_metric = latency_metric,
        request_metric = request_metric,
    )
}

fn grafana_dashboard_json(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let latency_metric = match kind {
        ProjectKind::Rest => "roze_http_request_duration_seconds_bucket",
        ProjectKind::Rpc => "roze_rpc_method_duration_seconds_bucket",
    };
    let request_metric = match kind {
        ProjectKind::Rest => "roze_http_requests_total",
        ProjectKind::Rpc => "roze_rpc_requests_total",
    };

    format!(
        r#"{{
  "title": "Roze Generated Service - {name}",
  "tags": ["roze", "generated-service", "{boundary}", "production-evidence"],
  "timezone": "browser",
  "schemaVersion": 39,
  "version": 1,
  "refresh": "30s",
  "templating": {{
    "list": [
      {{
        "name": "service",
        "type": "constant",
        "query": "{name}",
        "current": {{
          "text": "{name}",
          "value": "{name}"
        }}
      }}
    ]
  }},
  "panels": [
    {{
      "id": 1,
      "title": "Request Rate",
      "type": "timeseries",
      "gridPos": {{"x": 0, "y": 0, "w": 12, "h": 8}},
      "targets": [
        {{"expr": "sum(rate({request_metric}{{service=\"$service\"}}[5m]))", "legendFormat": "rps"}}
      ]
    }},
    {{
      "id": 2,
      "title": "Error Rate",
      "type": "timeseries",
      "gridPos": {{"x": 12, "y": 0, "w": 12, "h": 8}},
      "targets": [
        {{"expr": "sum(rate({request_metric}{{service=\"$service\",status=~\"5..\"}}[5m])) / clamp_min(sum(rate({request_metric}{{service=\"$service\"}}[5m])), 1)", "legendFormat": "5xx ratio"}}
      ]
    }},
    {{
      "id": 3,
      "title": "P99 Latency",
      "type": "timeseries",
      "gridPos": {{"x": 0, "y": 8, "w": 12, "h": 8}},
      "targets": [
        {{"expr": "histogram_quantile(0.99, sum(rate({latency_metric}{{service=\"$service\"}}[5m])) by (le))", "legendFormat": "p99"}}
      ]
    }},
    {{
      "id": 4,
      "title": "Resilience Decisions",
      "type": "timeseries",
      "gridPos": {{"x": 12, "y": 8, "w": 12, "h": 8}},
      "targets": [
        {{"expr": "sum(rate(roze_resilience_decisions_total{{service=\"$service\",boundary=\"{boundary}\"}}[5m])) by (kind, decision)", "legendFormat": "{{{{kind}}}}/{{{{decision}}}}"}}
      ]
    }},
    {{
      "id": 5,
      "title": "Restarts",
      "type": "timeseries",
      "gridPos": {{"x": 0, "y": 16, "w": 12, "h": 8}},
      "targets": [
        {{"expr": "increase(process_start_time_seconds{{service=\"$service\"}}[15m])", "legendFormat": "restart"}}
      ]
    }}
  ]
}}
"#,
        name = spec.service,
        boundary = boundary,
        latency_metric = latency_metric,
        request_metric = request_metric,
    )
}

fn slo_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let latency_metric = match kind {
        ProjectKind::Rest => "roze_http_request_duration_seconds_bucket",
        ProjectKind::Rpc => "roze_rpc_method_duration_seconds_bucket",
    };
    let request_metric = match kind {
        ProjectKind::Rest => "roze_http_requests_total",
        ProjectKind::Rpc => "roze_rpc_requests_total",
    };

    format!(
        r#"# Generated by rozectl. Tune targets with the service owner before launch.
service: {name}
boundary: {boundary}
window: 30d
objectives:
  availability:
    target: 99.9
    unit: percent
    sli: up{{service="{name}"}} == 1
    evidence: uptime_ratio_and_restart_count
  success_rate:
    target: 99.0
    unit: percent
    sli: 1 - (5xx_requests / total_requests)
    prometheus: sum(rate({request_metric}{{service="{name}",status=~"5.."}}[5m])) / clamp_min(sum(rate({request_metric}{{service="{name}"}}[5m])), 1)
    evidence: error_rate_and_error_budget_burn
  latency_p99:
    target: 1
    unit: second
    sli: p99_request_latency
    prometheus: histogram_quantile(0.99, sum(rate({latency_metric}{{service="{name}"}}[5m])) by (le))
    evidence: p99_latency_trend_and_timeout_budget
  resilience_rejection_rate:
    target: 0.5
    unit: percent
    sli: rate_limit_breaker_and_shedding_rejections
    prometheus: sum(rate(roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",decision=~"rejected|open|shed"}}[5m])) / clamp_min(sum(rate({request_metric}{{service="{name}"}}[5m])), 1)
    evidence: governance_rejection_rate_and_recovery_window
burn_rate_alerts:
  fast:
    window: 5m
    threshold: 14.4
  slow:
    window: 1h
    threshold: 6
promotion_required:
  generated_services_report: true
  lifecycle_report: true
  alert_rules_attached: true
  dashboard_attached: true
  rollback_notes: true
"#,
        name = spec.service,
        boundary = boundary,
        latency_metric = latency_metric,
        request_metric = request_metric,
    )
}

fn failure_injection_plan_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let traffic_driver = match kind {
        ProjectKind::Rest => "representative_http_requests_and_probe_scrapes",
        ProjectKind::Rpc => "representative_rpc_calls_and_client_deadline_tests",
    };
    let shutdown_signal = match kind {
        ProjectKind::Rest => {
            "send_sigterm_or_ctrl_c_while_requests_and_probe_scrapes_are_in_flight"
        }
        ProjectKind::Rpc => "send_sigterm_or_ctrl_c_while_rpc_calls_are_in_flight",
    };
    let slow_dependency = match kind {
        ProjectKind::Rest => "delay_downstream_or_handler_path_beyond_configured_http_timeout",
        ProjectKind::Rpc => "delay_downstream_or_method_path_beyond_client_and_server_deadlines",
    };
    let dependency_5xx = match kind {
        ProjectKind::Rest => {
            "return_5xx_from_dependency_or_handler_path_until_error_rate_alert_fires"
        }
        ProjectKind::Rpc => {
            "return_unavailable_or_internal_from_dependency_until_error_rate_alert_fires"
        }
    };

    format!(
        r#"# Generated by rozectl. Run these drills in staging before broad production rollout.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
traffic_driver: {traffic_driver}
objective:
  verify:
    - timeout
    - rate_limit
    - circuit_breaker
    - load_shedding
    - retry_budget
    - deadline_propagation
    - graceful_shutdown
    - readiness_draining
    - restart_recovery
scenarios:
  - scenario: shutdown_signal
    inject: {shutdown_signal}
    expected:
      - readiness_false_before_process_exit
      - in_flight_work_drained_or_cancelled_by_deadline
      - lifecycle_snapshot_reaches_stopped
    evidence:
      metrics_query: up{{service="{name}"}}
      trace_query: shutdown_and_cancelled_request_traces
      log_query: service_group_shutdown_and_draining_logs
      recovery_time: required
      rollback_notes: required

  - scenario: slow_dependency
    inject: {slow_dependency}
    expected:
      - configured_timeout_observed
      - deadline_propagation_reaches_logic_and_dependencies
      - p99_latency_alert_or_budget_entry_created
    evidence:
      metrics_query: roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind=~"timeout|deadline"}}
      trace_query: slow_dependency_trace_with_deadline
      log_query: timeout_or_deadline_exceeded_logs
      recovery_time: required
      rollback_notes: required

  - scenario: dependency_5xx
    inject: {dependency_5xx}
    expected:
      - circuit_breaker_transitions_open_half_open_closed
      - error_rate_alert_fires
      - retry_budget_caps_amplification
    evidence:
      metrics_query: roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind="breaker"}}
      trace_query: failing_dependency_trace_with_breaker_state
      log_query: breaker_transition_logs
      recovery_time: required
      rollback_notes: required

  - scenario: rate_limit_pressure
    inject: drive_request_rate_above_configured_limit
    expected:
      - rate_limit_rejects_excess_traffic
      - allowed_and_rejected_counters_are_visible
      - accepted_requests_remain_within_latency_budget
    evidence:
      metrics_query: roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind="rate_limit"}}
      trace_query: rejected_request_trace_or_sampling_record
      log_query: rate_limit_decision_logs
      recovery_time: required
      rollback_notes: required

  - scenario: load_shedding_pressure
    inject: raise_concurrency_or_latency_until_shedding_threshold_is_crossed
    expected:
      - load_shedding_decisions_are_recorded
      - process_resource_trend_remains_bounded
      - service_recovers_without_restart_after_pressure_drops
    evidence:
      metrics_query: roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind="load_shedding"}}
      trace_query: shed_request_trace_or_sampling_record
      log_query: load_shedding_decision_logs
      recovery_time: required
      rollback_notes: required

  - scenario: invalid_config_reload
    inject: push_invalid_governance_or_dependency_config
    expected:
      - invalid_config_is_rejected
      - last_known_good_config_remains_active
      - operator_action_is_auditable
    evidence:
      metrics_query: roze_config_reload_total{{service="{name}",result=~"rejected|rollback"}}
      trace_query: config_reload_trace_if_available
      log_query: invalid_config_reload_logs
      recovery_time: required
      rollback_notes: required

  - scenario: restart_recovery
    inject: restart_one_service_instance_under_representative_traffic
    expected:
      - startup_probe_returns_ready_after_dependencies_pass
      - readiness_returns_after_recovery
      - restart_count_is_recorded_in_evidence_report
    evidence:
      metrics_query: increase(process_start_time_seconds{{service="{name}"}}[15m])
      trace_query: startup_and_first_successful_request_trace
      log_query: startup_readiness_and_dependency_check_logs
      recovery_time: required
      rollback_notes: required
promotion_required:
  all_scenarios_executed: true
  recovery_time_recorded: true
  metrics_traces_logs_attached: true
  rollback_notes_attached: true
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        traffic_driver = traffic_driver,
        shutdown_signal = shutdown_signal,
        slow_dependency = slow_dependency,
        dependency_5xx = dependency_5xx,
    )
}

fn release_rollout_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let request_metric = match kind {
        ProjectKind::Rest => "roze_http_requests_total",
        ProjectKind::Rpc => "roze_rpc_requests_total",
    };
    let latency_metric = match kind {
        ProjectKind::Rest => "roze_http_request_duration_seconds_bucket",
        ProjectKind::Rpc => "roze_rpc_method_duration_seconds_bucket",
    };
    let smoke_probe = match kind {
        ProjectKind::Rest => "healthz_readyz_startupz_metrics_and_representative_http_request",
        ProjectKind::Rpc => "startup_readiness_metric_scrape_and_representative_rpc_call",
    };

    format!(
        r#"# Generated by rozectl. Keep release evidence with the production report.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
strategy:
  default: canary_then_progressive
  alternatives:
    - blue_green
    - manual_rollback
preflight_required:
  generated_services_report: true
  lifecycle_report: true
  slo_error_budget_report: true
  failure_injection_plan_completed: true
  alert_rules_attached: true
  dashboard_attached: true
  rollback_owner_named: true
  config_diff_reviewed: true
  migration_plan_reviewed: true
gates:
  - gate: preflight
    action: run_compile_tests_smoke_and_config_diff
    smoke_probe: {smoke_probe}
    pass:
      - cargo_fmt_check_passed
      - cargo_test_passed
      - smoke_probe_passed
      - no_unreviewed_config_or_schema_diff
    evidence:
      metrics_query: up{{service="{name}"}}
      trace_query: representative_success_trace
      log_query: startup_and_config_load_logs

  - gate: canary_1_percent
    action: route_1_percent_or_single_instance_to_new_version
    hold: 15m
    pass:
      - availability_slo_not_burning_fast
      - error_rate_below_1_percent
      - p99_latency_within_slo
      - no_new_panic_or_unhandled_error_logs
    rollback:
      automatic_when:
        - error_rate_above_1_percent_for_5m
        - p99_latency_above_slo_for_5m
        - circuit_breaker_open_for_2m
      manual_when:
        - business_metric_regression_observed
        - operator_detects_unexpected_dependency_pressure
    evidence:
      metrics_query: sum(rate({request_metric}{{service="{name}"}}[5m]))
      latency_query: histogram_quantile(0.99, sum(rate({latency_metric}{{service="{name}"}}[5m])) by (le))
      trace_query: canary_success_and_error_trace_samples
      log_query: canary_version_logs_with_correlation_id

  - gate: canary_10_percent
    action: increase_new_version_traffic_to_10_percent
    hold: 30m
    pass:
      - burn_rate_within_slo_yaml_thresholds
      - resilience_rejection_rate_within_budget
      - resource_trends_stable
      - dependency_error_rate_not_amplified
    rollback:
      automatic_when:
        - slo_fast_burn_threshold_exceeded
        - load_shedding_sustained_for_5m
        - retry_budget_exhausted
    evidence:
      metrics_query: roze_resilience_decisions_total{{service="{name}",boundary="{boundary}"}}
      trace_query: dependency_and_retry_trace_samples
      log_query: rate_limit_breaker_shedding_logs

  - gate: progressive_50_percent
    action: increase_new_version_traffic_to_50_percent
    hold: 1h
    pass:
      - p95_and_p99_latency_trends_stable
      - process_memory_and_connection_trends_stable
      - no_restart_loop
      - readiness_remains_true
    rollback:
      automatic_when:
        - process_restarts_within_15m
        - readiness_false_for_2m
        - resource_trend_unbounded
    evidence:
      metrics_query: process_resident_memory_bytes{{service="{name}"}}
      trace_query: high_latency_trace_samples
      log_query: readiness_and_restart_logs

  - gate: full_rollout
    action: shift_100_percent_traffic_to_new_version
    hold: 2h
    pass:
      - availability_success_latency_and_resilience_slos_stable
      - alerts_clear_or_acknowledged
      - rollback_window_still_available
      - owner_signoff_recorded
    rollback:
      automatic_when:
        - critical_alert_fires
        - error_budget_fast_burn_detected
      manual_when:
        - product_or_customer_signal_regression
    evidence:
      metrics_query: up{{service="{name}"}}
      trace_query: full_rollout_trace_samples
      log_query: full_rollout_version_logs

  - gate: post_release_observation
    action: observe_new_version_after_full_rollout
    hold: 24h
    pass:
      - slow_burn_rate_within_budget
      - no_delayed_dependency_or_resource_regression
      - incident_and_rollback_notes_attached
    evidence:
      metrics_query: sum(rate({request_metric}{{service="{name}"}}[1h]))
      latency_query: histogram_quantile(0.99, sum(rate({latency_metric}{{service="{name}"}}[1h])) by (le))
      trace_query: post_release_trace_samples
      log_query: post_release_error_and_warning_logs
blue_green:
  required:
    - old_and_new_versions_registered_separately
    - readiness_checked_before_switch
    - instant_switch_command_recorded
    - rollback_switch_command_recorded
rollback_required:
  owner: required
  max_decision_time: 5m
  evidence:
    - rollback_reason
    - rollback_command_or_platform_event
    - recovery_time
    - customer_impact
    - followup_issue
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        request_metric = request_metric,
        latency_metric = latency_metric,
        smoke_probe = smoke_probe,
    )
}

fn incident_response_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let request_metric = match kind {
        ProjectKind::Rest => "roze_http_requests_total",
        ProjectKind::Rpc => "roze_rpc_requests_total",
    };
    let latency_metric = match kind {
        ProjectKind::Rest => "roze_http_request_duration_seconds_bucket",
        ProjectKind::Rpc => "roze_rpc_method_duration_seconds_bucket",
    };
    let user_probe = match kind {
        ProjectKind::Rest => "representative_http_request_and_health_probes",
        ProjectKind::Rpc => "representative_rpc_call_and_client_deadline_probe",
    };

    format!(
        r#"# Generated by rozectl. Fill owner and channel before broad production rollout.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
owner:
  primary: required
  secondary: required
  escalation_channel: required
  customer_comms_channel: required
linked_assets:
  evidence_runbook: ops/production-evidence.md
  governance_baseline: ops/governance-baseline.yaml
  alert_rules: ops/prometheus-rules.yaml
  dashboard: ops/grafana-dashboard.json
  slo: ops/slo.yaml
  failure_injection: ops/failure-injection-plan.yaml
  release_rollout: ops/release-rollout.yaml
severity:
  sev1:
    page: immediate
    examples:
      - service_down
      - broad_5xx_regression
      - failed_rollout_without_automatic_recovery
    decision_window: 5m
  sev2:
    page: immediate
    examples:
      - sustained_p99_latency_regression
      - circuit_breaker_open
      - load_shedding_sustained
    decision_window: 15m
  sev3:
    page: business_hours
    examples:
      - slow_error_budget_burn
      - isolated_dependency_degradation
      - config_reload_rejected
    decision_window: 1h
response_matrix:
  - alert: RozeGeneratedServiceDown
    severity: sev1
    confirm:
      metrics_query: up{{service="{name}"}}
      user_probe: {user_probe}
      log_query: startup_readiness_shutdown_and_panic_logs
      trace_query: first_failing_request_or_rpc_trace
    mitigate:
      - stop_current_rollout
      - check_readiness_and_registry_membership
      - rollback_to_last_known_good_version_if_new_release
      - fail_traffic_to_healthy_instances_or_region
    rollback_when:
      - outage_started_after_release_or_config_change
      - readiness_does_not_recover_within_5m
    evidence_required:
      - incident_start_time
      - detection_source
      - rollback_or_failover_action
      - recovery_time
      - affected_endpoints_or_methods

  - alert: RozeGeneratedServiceHighErrorRate
    severity: sev1
    confirm:
      metrics_query: sum(rate({request_metric}{{service="{name}",status=~"5.."}}[5m])) / clamp_min(sum(rate({request_metric}{{service="{name}"}}[5m])), 1)
      log_query: error_logs_grouped_by_code_and_dependency
      trace_query: top_error_traces_with_correlation_id
    mitigate:
      - identify_new_release_config_or_dependency_change
      - open_or_tighten_circuit_breaker_for_failing_dependency
      - reduce_canary_or_rollback_if_release_related
      - disable_optional_feature_or_route_if_available
    rollback_when:
      - error_rate_above_1_percent_for_5m
      - error_budget_fast_burn_detected
    evidence_required:
      - top_error_classes
      - dependency_status
      - breaker_state
      - retry_budget_usage
      - recovery_time

  - alert: RozeGeneratedServiceHighP99Latency
    severity: sev2
    confirm:
      metrics_query: histogram_quantile(0.99, sum(rate({latency_metric}{{service="{name}"}}[5m])) by (le))
      log_query: slow_request_or_rpc_logs
      trace_query: p99_trace_samples
    mitigate:
      - check_downstream_latency_and_connection_pools
      - verify_timeout_budget_and_deadline_propagation
      - enable_or_tighten_load_shedding_if_saturation_detected
      - rollback_if_latency_regression_started_after_release
    rollback_when:
      - p99_latency_above_slo_for_10m_after_release
      - saturation_continues_after_shedding
    evidence_required:
      - p95_p99_before_during_after
      - slowest_dependencies
      - timeout_configuration
      - resource_trend

  - alert: RozeGeneratedServiceCircuitBreakerOpen
    severity: sev2
    confirm:
      metrics_query: roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind="breaker"}}
      log_query: breaker_transition_logs
      trace_query: downstream_failure_trace_samples
    mitigate:
      - verify_downstream_health
      - keep_breaker_open_if_dependency_is_failing
      - reduce_retry_pressure
      - route_to_healthy_dependency_pool_if_available
    rollback_when:
      - breaker_open_started_after_release
      - fallback_path_is_missing_or_failing
    evidence_required:
      - breaker_open_half_open_closed_timeline
      - downstream_owner_contacted
      - fallback_result
      - recovery_time

  - alert: RozeGeneratedServiceLoadShedding
    severity: sev2
    confirm:
      metrics_query: roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind="load_shedding"}}
      log_query: load_shedding_decision_logs
      trace_query: shed_and_accepted_request_trace_samples
    mitigate:
      - inspect_cpu_memory_connections_and_queue_depth
      - reduce_traffic_or_canary_weight
      - shed_optional_work_before_core_paths
      - rollback_if_new_version_increased_resource_cost
    rollback_when:
      - shedding_sustained_for_5m_after_release
      - accepted_requests_miss_latency_slo
    evidence_required:
      - shed_rate
      - accepted_latency
      - resource_trend
      - traffic_level

  - alert: RozeGeneratedServiceRestarting
    severity: sev1
    confirm:
      metrics_query: increase(process_start_time_seconds{{service="{name}"}}[15m])
      log_query: panic_oom_startup_and_shutdown_logs
      trace_query: last_successful_trace_before_restart
    mitigate:
      - freeze_rollout
      - inspect_crash_or_oom_reason
      - rollback_release_or_config_if_restart_started_after_change
      - reduce_traffic_until_stable
    rollback_when:
      - more_than_one_restart_in_15m_after_release
      - startup_probe_fails_after_restart
    evidence_required:
      - restart_count
      - crash_reason
      - memory_trend
      - rollback_action

  - alert: ConfigReloadRejectedOrRolledBack
    severity: sev3
    confirm:
      metrics_query: roze_config_reload_total{{service="{name}",result=~"rejected|rollback"}}
      log_query: config_reload_validation_and_audit_logs
      trace_query: config_reload_trace_if_available
    mitigate:
      - keep_last_known_good_config
      - identify_invalid_field_and_operator
      - rerun_config_validation_before_retry
      - attach_config_diff_to_evidence
    rollback_when:
      - invalid_config_was_applied_to_any_instance
      - service_behavior_changed_after_config_push
    evidence_required:
      - config_version
      - rejected_fields
      - operator
      - last_known_good_version
postmortem_required:
  timeline: true
  customer_impact: true
  metrics_traces_logs: true
  rollback_or_mitigation_result: true
  followup_owner: true
  prevention_change: true
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        request_metric = request_metric,
        latency_metric = latency_metric,
        user_probe = user_probe,
    )
}

fn capacity_plan_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let request_metric = match kind {
        ProjectKind::Rest => "roze_http_requests_total",
        ProjectKind::Rpc => "roze_rpc_requests_total",
    };
    let latency_metric = match kind {
        ProjectKind::Rest => "roze_http_request_duration_seconds_bucket",
        ProjectKind::Rpc => "roze_rpc_method_duration_seconds_bucket",
    };
    let traffic_unit = match kind {
        ProjectKind::Rest => "requests_per_second",
        ProjectKind::Rpc => "rpc_calls_per_second",
    };
    let driver = match kind {
        ProjectKind::Rest => "representative_http_workload_with_health_and_metrics_scrapes",
        ProjectKind::Rpc => "representative_rpc_workload_with_client_deadlines",
    };

    format!(
        r#"# Generated by rozectl. Replace placeholder targets with service-owner approved values.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
traffic_unit: {traffic_unit}
traffic_driver: {driver}
objectives:
  prove_sustained_capacity: true
  prove_burst_tolerance: true
  prove_resource_trend_stability: true
  prove_scaling_behavior: true
  prove_governance_under_pressure: true
targets:
  baseline_rps: required
  peak_rps: required
  burst_multiplier: 2
  soak_duration_minimum: 24h
  extended_soak_duration: 72h
  max_error_rate_percent: 1
  max_p99_latency_seconds: 1
  max_resilience_rejection_rate_percent: 0.5
  cpu_saturation_threshold_percent: 75
  memory_growth_threshold_percent_per_hour: 2
  restart_tolerance: 0
measurements:
  request_rate: sum(rate({request_metric}{{service="{name}"}}[5m]))
  error_rate: sum(rate({request_metric}{{service="{name}",status=~"5.."}}[5m])) / clamp_min(sum(rate({request_metric}{{service="{name}"}}[5m])), 1)
  p99_latency: histogram_quantile(0.99, sum(rate({latency_metric}{{service="{name}"}}[5m])) by (le))
  resilience_decisions: sum(rate(roze_resilience_decisions_total{{service="{name}",boundary="{boundary}"}}[5m])) by (kind, decision)
  restarts: increase(process_start_time_seconds{{service="{name}"}}[15m])
  memory: process_resident_memory_bytes{{service="{name}"}}
  cpu: rate(process_cpu_seconds_total{{service="{name}"}}[5m])
plans:
  - phase: baseline_characterization
    duration: 30m
    load: baseline_rps
    pass:
      - p99_latency_within_target
      - error_rate_within_target
      - no_restarts
      - no_unexpected_governance_rejections
    evidence:
      - request_rate_graph
      - p95_p99_latency_graph
      - error_rate_graph
      - representative_traces

  - phase: step_load
    duration: 2h
    load_steps:
      - 25_percent_peak
      - 50_percent_peak
      - 75_percent_peak
      - 100_percent_peak
    hold_each: 30m
    pass:
      - latency_curve_has_no_cliff
      - resource_curve_is_bounded
      - retry_budget_not_exhausted
      - breaker_and_shedding_decisions_match_thresholds
    evidence:
      - per_step_capacity_table
      - resource_trend_graph
      - resilience_decision_graph
      - dependency_latency_graph

  - phase: burst
    duration: 30m
    load: peak_rps_times_burst_multiplier
    pass:
      - load_shedding_or_rate_limit_protects_core_paths
      - accepted_traffic_stays_within_latency_target
      - recovery_after_burst_within_5m
    evidence:
      - burst_start_and_end_time
      - shed_or_rejected_rate
      - recovery_time
      - accepted_request_latency

  - phase: soak_24h
    duration: 24h
    load: approved_sustained_peak
    pass:
      - no_memory_leak_trend
      - no_connection_or_file_descriptor_growth
      - no_restart
      - slow_burn_rate_within_slo
    evidence:
      - memory_growth_percent_per_hour
      - cpu_trend
      - connection_trend
      - error_budget_burn
      - lifecycle_summary

  - phase: soak_72h
    duration: 72h
    load: approved_sustained_peak
    required_for: broad_production_stable_claim
    pass:
      - all_24h_soak_gates_remain_true
      - resource_trends_stay_bounded_across_day_boundaries
      - dependency_error_rates_do_not_amplify
      - operational_alert_noise_is_acceptable
    evidence:
      - hourly_resource_table
      - daily_latency_summary
      - dependency_health_summary
      - alert_noise_summary

  - phase: scale_out
    duration: 1h
    action: add_instances_or_increase_worker_capacity_under_load
    pass:
      - traffic_distribution_rebalances
      - p99_latency_improves_or_stabilizes
      - no_registry_or_readiness_flapping
    evidence:
      - instance_count_timeline
      - per_instance_request_rate
      - registry_change_events

  - phase: scale_in
    duration: 1h
    action: remove_instances_or_reduce_worker_capacity_under_load
    pass:
      - draining_completes_before_capacity_removal
      - no_request_loss_beyond_slo
      - readiness_turns_false_before_instance_exit
    evidence:
      - drain_timeline
      - readiness_timeline
      - error_rate_during_scale_in
promotion_required:
  baseline_characterization_passed: true
  step_load_passed: true
  burst_passed: true
  soak_24h_passed: true
  scale_out_passed: true
  scale_in_passed: true
  soak_72h_passed_for_broad_stability_claim: true
  owner_signoff: required
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        traffic_unit = traffic_unit,
        driver = driver,
        request_metric = request_metric,
        latency_metric = latency_metric,
    )
}

fn security_readiness_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let auth_probe = match kind {
        ProjectKind::Rest => {
            "representative_http_request_with_valid_expired_missing_and_malformed_tokens"
        }
        ProjectKind::Rpc => {
            "representative_rpc_call_with_valid_expired_missing_and_malformed_credentials"
        }
    };
    let boundary_policy = match kind {
        ProjectKind::Rest => "route_method_path_and_openapi_security_projection",
        ProjectKind::Rpc => "rpc_method_and_proto_service_security_projection",
    };

    format!(
        r#"# Generated by rozectl. Fill concrete providers and owners before broad production rollout.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
security_model:
  identity_provider: required
  token_format: jwt_or_oidc_required
  transport_security: tls_required
  service_to_service_security: mtls_required_for_internal_production
  tenant_isolation: required_when_multi_tenant
  audit_log: required_for_authz_and_operator_actions
  secret_storage: external_secret_manager_required
  key_rotation: required
policy_projection:
  boundary_policy: {boundary_policy}
  generated_contracts_must_include:
    - authenticated_operations
    - public_operations
    - required_scopes_or_roles
    - tenant_context_requirement
    - error_response_shape
readiness_checks:
  - check: authentication
    probe: {auth_probe}
    pass:
      - valid_credential_is_accepted
      - missing_credential_is_rejected
      - expired_credential_is_rejected
      - malformed_credential_is_rejected
      - auth_failure_uses_stable_error_model
    evidence:
      metrics_query: roze_auth_decisions_total{{service="{name}"}}
      trace_query: auth_success_and_failure_trace_samples
      log_query: auth_decision_logs_without_sensitive_token_material

  - check: authorization
    probe: allowed_denied_scope_role_and_abac_cases
    pass:
      - allowed_principal_can_access_expected_operation
      - denied_principal_receives_forbidden
      - role_scope_and_abac_denials_are_distinguishable_in_audit
      - generated_sdk_or_openapi_metadata_reflects_required_policy
    evidence:
      metrics_query: roze_authz_decisions_total{{service="{name}"}}
      trace_query: authorization_denial_trace_samples
      log_query: authorization_audit_logs

  - check: tenant_isolation
    probe: cross_tenant_read_write_and_list_attempts
    pass:
      - tenant_context_is_required
      - cross_tenant_read_is_denied
      - cross_tenant_write_is_denied
      - list_queries_are_tenant_scoped
      - cache_keys_include_tenant_scope_when_needed
    evidence:
      metrics_query: roze_tenant_isolation_decisions_total{{service="{name}"}}
      trace_query: cross_tenant_denial_trace_samples
      log_query: tenant_isolation_audit_logs

  - check: key_rotation
    probe: old_new_and_revoked_signing_keys_during_rotation_window
    pass:
      - new_key_is_accepted
      - old_key_is_accepted_only_inside_grace_window
      - revoked_key_is_rejected
      - jwks_or_key_cache_refresh_is_observed
    evidence:
      metrics_query: roze_key_rotation_total{{service="{name}"}}
      trace_query: key_rotation_auth_trace_samples
      log_query: key_rotation_and_cache_refresh_logs

  - check: mtls
    probe: valid_client_certificate_missing_certificate_and_wrong_spiffe_identity
    pass:
      - valid_service_identity_is_accepted
      - missing_client_certificate_is_rejected
      - wrong_service_identity_is_rejected
      - certificate_expiry_alert_is_configured
    evidence:
      metrics_query: roze_mtls_handshake_total{{service="{name}"}}
      trace_query: mtls_denial_trace_samples
      log_query: mtls_identity_logs_without_private_key_material

  - check: audit_log
    probe: authz_denial_sensitive_read_sensitive_write_and_operator_action
    pass:
      - actor_subject_action_resource_tenant_and_result_are_recorded
      - correlation_id_is_present
      - sensitive_values_are_redacted
      - audit_log_sink_failure_is_reported
    evidence:
      metrics_query: roze_audit_events_total{{service="{name}"}}
      trace_query: audit_event_trace_correlation_samples
      log_query: audit_log_query_by_correlation_id

  - check: sensitive_data
    probe: validation_error_debug_log_trace_and_metric_label_paths
    pass:
      - secrets_tokens_and_passwords_never_appear_in_logs
      - sensitive_fields_are_redacted_in_debug_output
      - metric_labels_do_not_contain_pii_or_secret_material
      - error_responses_do_not_leak_internal_dependency_details
    evidence:
      metrics_query: roze_sensitive_data_scan_total{{service="{name}",result="pass"}}
      trace_query: redaction_validation_trace_samples
      log_query: redaction_scan_report

  - check: dependency_security
    probe: outbound_dependency_identity_timeout_and_scope_review
    pass:
      - dependency_credentials_are_not_in_config_yaml_plaintext
      - outbound_calls_have_deadline_and_identity
      - least_privilege_scope_is_documented
      - dependency_rotation_plan_exists
    evidence:
      metrics_query: roze_dependency_security_checks_total{{service="{name}"}}
      trace_query: outbound_dependency_trace_samples
      log_query: dependency_security_review_logs
promotion_required:
  authentication_passed: true
  authorization_passed: true
  tenant_isolation_passed: true
  key_rotation_passed: true
  mtls_plan_attached: true
  audit_log_passed: true
  sensitive_data_scan_passed: true
  dependency_security_review_passed: true
  security_owner_signoff: required
blocking_findings:
  - plaintext_secret_in_repo_or_config
  - missing_auth_on_non_public_operation
  - cross_tenant_access_allowed
  - revoked_key_accepted
  - sensitive_token_or_secret_in_logs
  - missing_audit_for_privileged_action
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        auth_probe = auth_probe,
        boundary_policy = boundary_policy,
    )
}

fn production_gate_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let compile_probe = match kind {
        ProjectKind::Rest => "cargo_check_generated_rest_service",
        ProjectKind::Rpc => "cargo_check_generated_rpc_service",
    };
    let runtime_probe = match kind {
        ProjectKind::Rest => "healthz_readyz_startupz_metrics_and_representative_http_request",
        ProjectKind::Rpc => "startup_readiness_metrics_and_representative_rpc_call",
    };

    format!(
        r#"# Generated by rozectl. Wire this file into CI or your deployment platform.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
mode: production_promotion_gate
assets:
  production_evidence: ops/production-evidence.md
  governance_baseline: ops/governance-baseline.yaml
  prometheus_rules: ops/prometheus-rules.yaml
  grafana_dashboard: ops/grafana-dashboard.json
  slo: ops/slo.yaml
  failure_injection: ops/failure-injection-plan.yaml
  release_rollout: ops/release-rollout.yaml
  incident_response: ops/incident-response.yaml
  capacity_plan: ops/capacity-plan.yaml
  security_readiness: ops/security-readiness.yaml
  regeneration_policy: ops/regeneration-policy.yaml
  client_contract: ops/client-contract.yaml
  config_governance: ops/config-governance.yaml
  reliable_events: ops/reliable-events.yaml
  dependency_governance: ops/dependency-governance.yaml
  data_consistency: ops/data-consistency.yaml
  observability_contract: ops/observability-contract.yaml
  runtime_hardening: ops/runtime-hardening.yaml
  error_contract: ops/error-contract.yaml
  deployment_topology: ops/deployment-topology.yaml
  service_communication: ops/service-communication.yaml
  cache_governance: ops/cache-governance.yaml
  data_access_governance: ops/data-access-governance.yaml
  interface_governance: ops/interface-governance.yaml
required_stages:
  - stage: generated_code_integrity
    required: true
    source: ops/regeneration-policy.yaml
    checks:
      - cargo_fmt_check
      - cargo_test
      - {compile_probe}
      - generated_owned_files_are_regenerated_from_idl
      - application_owned_files_are_preserved_on_update
      - idl_drift_classified
      - breaking_changes_have_owner_signoff
    evidence:
      - ci_run_url
      - generated_diff_summary
      - idl_commit

  - stage: runtime_smoke
    required: true
    checks:
      - {runtime_probe}
      - config_loads_from_expected_location
      - metrics_are_scrapeable
      - tracing_correlation_id_present
      - structured_logs_have_service_boundary_and_version
    evidence:
      - smoke_command
      - smoke_output
      - metrics_sample
      - trace_sample

  - stage: observability_contract
    required: true
    source: ops/observability-contract.yaml
    checks:
      - required_metrics_exported
      - structured_logs_have_required_fields
      - trace_propagation_verified
      - profile_or_runtime_diagnostics_defined
      - label_cardinality_budget_defined
      - debug_queries_documented
    evidence:
      - metrics_sample
      - log_query_sample
      - trace_query_sample
      - dashboard_link
      - profile_or_diagnostics_sample

  - stage: runtime_hardening
    required: true
    source: ops/runtime-hardening.yaml
    checks:
      - timeout_deadline_and_cancellation_verified
      - rate_limit_and_backpressure_verified
      - circuit_breaker_state_transitions_verified
      - load_shedding_threshold_verified
      - retry_budget_caps_amplification
      - graceful_shutdown_and_drain_verified
      - resource_guardrails_have_alerts
    evidence:
      - resilience_metric_sample
      - deadline_trace_sample
      - breaker_transition_sample
      - shedding_decision_sample
      - shutdown_timeline
      - resource_trend_sample

  - stage: error_contract
    required: true
    source: ops/error-contract.yaml
    checks:
      - typed_error_catalog_defined
      - transport_status_mapping_verified
      - retryability_and_idempotency_flags_defined
      - trace_id_and_request_id_returned_or_logged
      - sensitive_error_details_redacted
      - client_behavior_documented
      - failure_metrics_are_bounded
    evidence:
      - error_catalog_review
      - representative_error_response
      - grpc_status_or_http_status_sample
      - client_retry_behavior_report
      - redaction_scan_result
      - error_metric_sample

  - stage: deployment_topology
    required: true
    source: ops/deployment-topology.yaml
    checks:
      - startup_readiness_liveness_probes_defined
      - resource_requests_limits_and_alerts_defined
      - hpa_or_scale_policy_defined
      - disruption_budget_defined
      - config_and_secret_mounts_reviewed
      - registry_and_network_policy_defined
      - rollback_and_image_pinning_defined
    evidence:
      - rendered_manifest_or_platform_spec
      - probe_output
      - resource_limit_review
      - scaling_policy_review
      - disruption_test_result
      - rollback_result

  - stage: service_communication
    required: true
    source: ops/service-communication.yaml
    checks:
      - discovery_endpoint_change_verified
      - load_balancing_distribution_verified
      - client_deadline_and_cancellation_verified
      - retry_budget_and_backoff_verified
      - circuit_breaker_and_outlier_policy_verified
      - fallback_or_no_fallback_declared
      - trace_context_propagated_across_service_call
    evidence:
      - registry_change_test
      - load_balancing_sample
      - deadline_trace_sample
      - retry_budget_metric_sample
      - breaker_transition_sample
      - fallback_test_result

  - stage: cache_governance
    required: true
    source: ops/cache-governance.yaml
    checks:
      - cache_boundary_declared_or_no_cache_declared
      - cache_keys_ttl_and_ownership_reviewed
      - penetration_breakdown_avalanche_protection_defined
      - invalidation_and_consistency_policy_defined
      - singleflight_or_request_collapse_verified
      - cache_metrics_and_alerts_defined
    evidence:
      - cache_policy_review
      - key_ttl_table
      - miss_storm_test_result
      - invalidation_test_result
      - cache_metric_sample

  - stage: data_access_governance
    required: true
    source: ops/data-access-governance.yaml
    checks:
      - persistence_boundary_declared_or_no_persistence_declared
      - query_deadlines_and_pool_limits_defined
      - slow_query_budget_and_index_review_defined
      - pagination_and_result_size_limits_defined
      - n_plus_one_and_unbounded_scan_protection_defined
      - read_write_split_or_single_primary_policy_defined
      - data_access_metrics_and_alerts_defined
    evidence:
      - data_access_policy_review
      - query_budget_table
      - slow_query_report
      - pool_saturation_sample
      - index_review
      - data_access_metric_sample

  - stage: interface_governance
    required: true
    source: ops/interface-governance.yaml
    checks:
      - generated_framework_interfaces_documented
      - business_interfaces_projected_from_idl
      - openapi_or_proto_contains_declared_interfaces
      - framework_smoke_tests_cover_generated_interfaces
      - typed_error_and_auth_boundaries_reviewed
      - observability_labels_are_bounded
    evidence:
      - interface_governance_review
      - openapi_or_proto_artifact
      - contract_diff
      - framework_smoke_output
      - auth_and_error_mapping_review

  - stage: client_contract
    required: true
    source: ops/client-contract.yaml
    checks:
      - contract_projection_generated
      - typed_errors_documented
      - timeout_and_retry_budget_exposed_to_clients
      - auth_injection_defined
      - trace_and_correlation_propagation_defined
      - sdk_smoke_tests_passed
    evidence:
      - openapi_or_proto_artifact
      - sdk_generation_output
      - typed_error_table
      - client_smoke_report

  - stage: governance
    required: true
    source: ops/governance-baseline.yaml
    checks:
      - timeout_configured
      - rate_limit_configured
      - circuit_breaker_configured
      - load_shedding_configured
      - retry_budget_configured
      - deadline_propagation_verified
      - discovery_load_balancing_tracing_metrics_verified
    evidence:
      - governance_review
      - resilience_metric_sample
      - dashboard_link

  - stage: config_governance
    required: true
    source: ops/config-governance.yaml
    checks:
      - config_schema_validated
      - config_diff_reviewed
      - config_audit_recorded
      - canary_config_rollout_defined
      - invalid_config_rejected_or_rolled_back
      - config_snapshot_restore_tested
    evidence:
      - config_diff
      - config_version
      - audit_record
      - rollback_result
      - snapshot_restore_result

  - stage: reliable_events
    required: true
    source: ops/reliable-events.yaml
    checks:
      - event_envelope_defined_or_declared_not_used
      - idempotency_key_policy_defined
      - outbox_inbox_policy_defined
      - dlq_replay_and_purge_defined
      - retry_budget_and_storm_protection_defined
      - lag_metrics_and_alerts_defined
    evidence:
      - event_contract_review
      - idempotency_test_report
      - dlq_replay_test_result
      - retry_budget_metric_sample
      - lag_metric_sample

  - stage: dependency_governance
    required: true
    source: ops/dependency-governance.yaml
    checks:
      - downstream_inventory_declared
      - service_discovery_or_static_endpoint_policy_defined
      - load_balancing_policy_defined
      - timeout_deadline_and_cancellation_verified
      - circuit_breaker_and_bulkhead_verified
      - fallback_or_degradation_path_defined
    evidence:
      - dependency_inventory
      - registry_change_test
      - load_balancing_distribution_sample
      - breaker_transition_sample
      - fallback_test_result

  - stage: data_consistency
    required: true
    source: ops/data-consistency.yaml
    checks:
      - persistence_boundary_declared
      - migrations_have_forward_and_rollback_plan
      - idempotent_write_policy_defined
      - transaction_outbox_or_dtm_policy_defined
      - backup_restore_tested
      - data_reconciliation_defined
    evidence:
      - migration_plan
      - idempotency_test_report
      - consistency_failure_drill
      - backup_restore_result
      - reconciliation_report

  - stage: reliability_evidence
    required: true
    checks:
      - generated_services_report_complete
      - lifecycle_report_complete
      - failure_injection_plan_complete
      - incident_response_playbook_reviewed
      - rollback_notes_present
    evidence:
      - production_evidence_report
      - lifecycle_summary
      - failure_timeline
      - incident_tabletop_result

  - stage: release_control
    required: true
    source: ops/release-rollout.yaml
    checks:
      - preflight_passed
      - canary_gate_defined
      - progressive_rollout_gate_defined
      - blue_green_or_manual_rollback_defined
      - rollback_owner_named
    evidence:
      - rollout_plan
      - rollback_command_or_platform_action
      - owner_signoff

  - stage: capacity_and_soak
    required: true
    source: ops/capacity-plan.yaml
    checks:
      - baseline_characterization_passed
      - step_load_passed
      - burst_passed
      - soak_24h_passed
      - scale_out_passed
      - scale_in_passed
    broad_stability_claim_requires:
      - soak_72h_passed
    evidence:
      - load_test_report
      - resource_trend_report
      - capacity_table
      - scaling_timeline

  - stage: security_readiness
    required: true
    source: ops/security-readiness.yaml
    checks:
      - authentication_passed
      - authorization_passed
      - tenant_isolation_passed
      - key_rotation_passed
      - mtls_plan_attached
      - audit_log_passed
      - sensitive_data_scan_passed
      - dependency_security_review_passed
    evidence:
      - security_review
      - authz_test_report
      - tenant_isolation_report
      - audit_log_sample
blocking_rules:
  - missing_required_asset
  - missing_owner_signoff
  - missing_rollback_path
  - failing_or_unrun_required_stage
  - unresolved_sev1_or_sev2_incident_from_release
  - slo_fast_burn_detected
  - capacity_resource_trend_unbounded
  - security_blocking_finding_present
promotion_levels:
  controlled_production:
    requires:
      - generated_code_integrity
      - runtime_smoke
      - interface_governance
      - governance
      - reliability_evidence
      - release_control
      - security_readiness
  broad_production_stable:
    requires:
      - controlled_production
      - capacity_and_soak
      - soak_72h_passed
      - post_release_observation_complete
reporting:
  required_output:
    - promotion_level
    - passed_stages
    - failed_stages
    - blocking_rules_triggered
    - evidence_links
    - owner_signoff
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        compile_probe = compile_probe,
        runtime_probe = runtime_probe,
    )
}

fn regeneration_policy_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let generated_owned = match kind {
        ProjectKind::Rest => {
            r#"    - src/main.rs
    - src/openapi/mod.rs
    - src/route/**
    - src/handler/mod.rs
    - src/logic/mod.rs
    - src/logic/*/mod.rs
    - src/svc/mod.rs
    - src/types/mod.rs
    - README.md
    - ops/**"#
        }
        ProjectKind::Rpc => {
            r#"    - src/main.rs
    - src/pb/mod.rs
    - src/server/mod.rs
    - src/client/mod.rs
    - src/logic/mod.rs
    - src/svc/mod.rs
    - src/types/mod.rs
    - proto/service.proto
    - build.rs
    - README.md
    - ops/**"#
        }
    };
    let preserved = match kind {
        ProjectKind::Rest => {
            r#"    - config.yaml
    - src/config/mod.rs
    - src/application.rs
    - src/logic/prelude.rs
    - src/logic/<group>/prelude.rs
    - src/logic/<group>/<handler>.rs
    - src/middleware/app.rs
    - src/middleware/<custom>.rs
    - src/handler/*/*.rs
    - src/model/**"#
        }
        ProjectKind::Rpc => {
            r#"    - config.yaml
    - src/config/mod.rs
    - src/application.rs
    - src/logic/prelude.rs
    - src/logic/<method>.rs
    - src/model/**"#
        }
    };
    let contract_surface = match kind {
        ProjectKind::Rest => {
            "route_method_path_request_response_validation_openapi_security_projection"
        }
        ProjectKind::Rpc => "rpc_method_request_response_proto_service_security_projection",
    };

    format!(
        r#"# Generated by rozectl. Use this file to review update/regeneration safety.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
contract_surface: {contract_surface}
regeneration_modes:
  create:
    allowed_when: output_directory_is_empty_or_missing
    blocks_when:
      - output_directory_contains_untracked_service_files
  update:
    allowed_when: preserving_application_owned_extension_points
    blocks_when:
      - generated_owned_file_was_hand_edited_without_regeneration
      - idl_breaking_change_missing_owner_signoff
      - production_gate_evidence_not_refreshed
  force:
    allowed_when: explicit_full_rebuild_approved
    blocks_when:
      - app_owned_files_have_uncommitted_changes
      - rollback_plan_missing
ownership:
  generator_owned:
{generated_owned}
  application_owned_or_preserved:
{preserved}
  never_put_business_logic_in:
    - generated transport glue
    - generated DTO or protobuf modules
    - generated route or RPC registration
    - generated OpenAPI or SDK projection
drift_classification:
  non_breaking:
    - adding_optional_request_field_with_default
    - adding_response_field_that_clients_can_ignore
    - adding_new_rest_route_or_rpc_method
    - adding_new_error_variant_with_documented_mapping
  risky:
    - changing_timeout_rate_limit_breaker_or_shedding_defaults
    - changing_auth_or_tenant_policy
    - changing_dependency_or_config_schema
    - changing_generated_metrics_labels
  breaking:
    - removing_route_or_rpc_method
    - changing_path_method_or_rpc_name
    - removing_or_renaming_required_field
    - changing_field_type_or_semantics
    - changing_error_response_shape
    - weakening_auth_authorization_or_tenant_isolation
required_on_change:
  any_idl_change:
    - regenerate_service
    - cargo_fmt_check
    - cargo_test
    - runtime_smoke
    - update_openapi_or_proto_artifacts
  risky_change:
    - rerun_production_gate
    - refresh_governance_baseline_review
    - refresh_slo_and_alert_review
    - refresh_security_readiness_if_policy_related
    - refresh_capacity_plan_if_resource_related
  breaking_change:
    - owner_signoff
    - migration_or_client_rollout_plan
    - rollback_plan
    - release_rollout_refresh
    - incident_response_refresh
    - production_evidence_report_refresh
ci_checks:
  required_files_exist:
    - ops/production-evidence.md
    - ops/governance-baseline.yaml
    - ops/prometheus-rules.yaml
    - ops/grafana-dashboard.json
    - ops/slo.yaml
    - ops/failure-injection-plan.yaml
    - ops/release-rollout.yaml
    - ops/incident-response.yaml
    - ops/capacity-plan.yaml
    - ops/security-readiness.yaml
    - ops/production-gate.yaml
    - ops/regeneration-policy.yaml
  block_if:
    - generated_owned_file_changed_without_idl_or_generator_change
    - preserved_file_deleted_by_regeneration
    - breaking_change_without_migration_plan
    - risky_change_without_refreshed_evidence
evidence_required:
  regeneration_diff_summary: true
  ownership_boundary_review: true
  idl_drift_classification: true
  production_gate_result: true
  rollback_plan_for_breaking_or_force: true
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        contract_surface = contract_surface,
        generated_owned = generated_owned,
        preserved = preserved,
    )
}

fn client_contract_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let contract_artifact = match kind {
        ProjectKind::Rest => "src/openapi/mod.rs_and_generated_openapi_json",
        ProjectKind::Rpc => "proto/service.proto_and_generated_tonic_client",
    };
    let sdk_targets = match kind {
        ProjectKind::Rest => "typescript_javascript_and_openapi_consumers",
        ProjectKind::Rpc => "rust_tonic_clients_and_proto_consumers",
    };
    let smoke_probe = match kind {
        ProjectKind::Rest => "generated_client_calls_representative_http_route",
        ProjectKind::Rpc => "generated_client_calls_representative_rpc_method",
    };

    format!(
        r#"# Generated by rozectl. This is a production contract for generated clients and consumers.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
contract_artifact: {contract_artifact}
sdk_targets: {sdk_targets}
principles:
  idl_first: true
  no_silent_contract_drift: true
  typed_errors_required: true
  timeout_required: true
  retry_budget_required: true
  auth_injection_required: true
  trace_propagation_required: true
projection_required:
  request_types: true
  response_types: true
  error_model: true
  validation_constraints: true
  auth_policy: true
  timeout_policy: true
  retry_policy: true
  trace_headers_or_metadata: true
client_runtime_contract:
  timeout:
    required: true
    client_can_override_within_service_budget: true
    evidence: timeout_smoke_with_deadline_exceeded_result
  retry_budget:
    required: true
    must_not_retry_non_idempotent_operations_without_policy: true
    evidence: retry_attempts_capped_by_budget
  auth_injection:
    required: true
    supports_token_or_credential_provider: true
    evidence: valid_missing_expired_credentials_smoke
  trace_propagation:
    required: true
    correlation_id_required: true
    evidence: client_to_service_trace_sample
  typed_errors:
    required: true
    stable_fields:
      - code
      - message
      - trace_id
      - details
    evidence: typed_error_mapping_table
  cancellation:
    required: true
    evidence: client_cancel_reaches_service_deadline_or_cancel_path
smoke_tests:
  - test: contract_projection_generated
    probe: {contract_artifact}
    pass:
      - request_response_types_exist
      - validation_constraints_projected
      - auth_policy_projected
      - error_model_projected
    evidence:
      - generated_contract_artifact
      - projection_diff

  - test: generated_client_success_path
    probe: {smoke_probe}
    pass:
      - client_compiles
      - request_serialization_matches_contract
      - response_deserialization_matches_contract
      - trace_or_correlation_id_observed
    evidence:
      - client_smoke_output
      - trace_sample

  - test: generated_client_failure_path
    probe: invalid_request_auth_failure_timeout_and_server_error
    pass:
      - validation_error_maps_to_typed_error
      - auth_error_maps_to_typed_error
      - timeout_maps_to_typed_error
      - server_error_preserves_trace_id
    evidence:
      - typed_error_table
      - failure_smoke_output

  - test: generated_client_governance_path
    probe: retry_budget_timeout_cancellation_and_idempotency_policy
    pass:
      - retry_budget_caps_attempts
      - timeout_stops_waiting
      - cancellation_stops_inflight_call
      - non_idempotent_retry_requires_explicit_policy
    evidence:
      - retry_attempt_log
      - cancellation_trace
      - timeout_trace
promotion_required:
  contract_projection_generated: true
  generated_client_success_path_passed: true
  generated_client_failure_path_passed: true
  generated_client_governance_path_passed: true
  typed_error_table_attached: true
  client_owner_signoff: required
blocking_findings:
  - generated_client_does_not_compile
  - contract_projection_missing_error_model
  - auth_policy_not_projected
  - timeout_or_retry_budget_not_projected
  - trace_or_correlation_id_not_propagated
  - typed_error_missing_trace_id
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        contract_artifact = contract_artifact,
        sdk_targets = sdk_targets,
        smoke_probe = smoke_probe,
    )
}

fn config_governance_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let reload_probe = match kind {
        ProjectKind::Rest => "reload_timeout_rate_limit_cors_registry_and_dependency_config",
        ProjectKind::Rpc => "reload_timeout_registry_client_deadline_and_dependency_config",
    };

    format!(
        r#"# Generated by rozectl. Use this as the production contract for config changes.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
config_sources:
  local_file: config.yaml
  external_config_center: optional_required_for_broad_production
  secret_manager: required_for_secrets
principles:
  schema_validated: true
  no_plaintext_secrets: true
  versioned_changes: true
  audited_operator_actions: true
  canary_before_global: true
  rollback_ready: true
  listener_failure_isolated: true
schema:
  required:
    - service_name
    - bind_address_or_endpoint
    - timeout_budget
    - resilience_settings
    - tracing_metrics_settings
    - registry_or_discovery_settings
  validation:
    - reject_unknown_critical_fields
    - reject_negative_timeouts_or_limits
    - reject_plaintext_secret_values
    - reject_incomplete_dependency_endpoints
change_control:
  required_metadata:
    - config_version
    - operator
    - change_reason
    - linked_ticket
    - rollout_scope
    - rollback_version
  diff_required: true
  signature_or_approval_required: true
  audit_log_required: true
rollout:
  - phase: validate
    probe: parse_schema_validate_and_secret_scan
    pass:
      - schema_valid
      - no_plaintext_secret
      - rollback_version_exists
      - owner_approved
    evidence:
      - config_diff
      - validation_output
      - approval_record

  - phase: canary_reload
    probe: {reload_probe}
    pass:
      - only_canary_instance_receives_change
      - readiness_stays_true_or_drains_cleanly
      - invalid_config_is_rejected
      - listener_timeout_does_not_block_runtime
      - metrics_report_reload_result
    evidence:
      metrics_query: roze_config_reload_total{{service="{name}"}}
      log_query: config_reload_audit_logs
      trace_query: config_reload_trace_if_available

  - phase: global_rollout
    probe: roll_config_to_all_instances_after_canary_passes
    pass:
      - all_instances_report_same_config_version
      - no_restart_loop
      - no_slo_fast_burn
      - no_unexpected_resilience_decision_spike
    evidence:
      - config_version_per_instance
      - metrics_snapshot
      - alert_snapshot

  - phase: rollback
    probe: rollback_to_last_known_good_config
    pass:
      - previous_config_version_restored
      - service_recovers_within_rollback_window
      - rollback_action_is_audited
      - rejected_config_is_quarantined
    evidence:
      - rollback_command_or_event
      - recovery_time
      - audit_record

  - phase: snapshot_restore
    probe: restore_config_snapshot_in_staging
    pass:
      - snapshot_checksum_verified
      - restored_config_matches_expected_version
      - service_starts_and_reports_ready
    evidence:
      - snapshot_id
      - checksum
      - startup_smoke_output
failure_isolation:
  listener_timeout:
    max_duration: 5s
    required: true
  listener_panic:
    must_not_crash_service: true
  invalid_remote_event:
    must_keep_last_known_good: true
  config_center_unavailable:
    service_uses_cached_or_local_config: true
promotion_required:
  schema_validation_passed: true
  config_diff_reviewed: true
  audit_record_attached: true
  canary_reload_passed: true
  invalid_config_rejection_tested: true
  rollback_tested: true
  snapshot_restore_tested: true
  owner_signoff: required
blocking_findings:
  - plaintext_secret_in_config
  - missing_rollback_version
  - invalid_config_applied_globally
  - listener_failure_blocks_runtime
  - config_change_without_audit_record
  - config_center_unavailable_breaks_startup
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        reload_probe = reload_probe,
    )
}

fn reliable_events_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let producer_probe = match kind {
        ProjectKind::Rest => "representative_http_mutation_publishes_or_declares_no_event",
        ProjectKind::Rpc => "representative_rpc_mutation_publishes_or_declares_no_event",
    };

    format!(
        r#"# Generated by rozectl. Required before enabling asynchronous side effects.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
mode: reliable_event_readiness
async_boundary:
  enabled: service_owner_decision_required
  if_disabled:
    required_evidence: no_async_side_effects_or_external_event_contracts
  if_enabled:
    broker: kafka_nats_or_platform_supported_broker_required
    delivery_semantics: at_least_once
    exactly_once_claims_forbidden_without_evidence: true
event_contract:
  envelope_required: true
  required_fields:
    - event_id
    - event_type
    - schema_version
    - occurred_at
    - producer
    - trace_id
    - tenant_id_when_multi_tenant
    - idempotency_key
  schema_registry_or_contract_store_required: true
  compatibility_policy: no_implicit_compatibility_claims
producer:
  probe: {producer_probe}
  required:
    - idempotency_key_generated_before_publish
    - outbox_used_for_db_plus_event_atomicity
    - publish_timeout_defined
    - retry_budget_defined
    - trace_context_attached
  evidence:
    - outbox_insert_and_publish_trace
    - duplicate_publish_idempotency_test
    - publish_timeout_test
consumer:
  required:
    - inbox_or_dedup_store_used
    - handler_is_idempotent
    - poison_message_policy_defined
    - consumer_lag_metric_exported
    - graceful_shutdown_drains_or_commits_safely
  evidence:
    - duplicate_delivery_test
    - poison_message_test
    - lag_metric_sample
    - shutdown_commit_or_ack_trace
dlq:
  required: true
  policy:
    - max_attempts_defined
    - backoff_defined
    - dlq_topic_or_subject_defined
    - replay_requires_operator_and_reason
    - purge_requires_owner_signoff
  evidence:
    - dlq_routing_test
    - dlq_replay_test
    - dlq_purge_audit_record
retry_storm_protection:
  required: true
  controls:
    - retry_budget
    - exponential_backoff_with_jitter
    - max_inflight_limit
    - circuit_breaker_for_failing_dependency
    - load_shedding_when_lag_or_error_rate_grows
  metrics:
    - roze_event_retry_attempts_total
    - roze_event_dlq_total
    - roze_event_consumer_lag
    - roze_event_dedup_total
    - roze_event_publish_duration_seconds
tests:
  - test: outbox_inbox_idempotency
    pass:
      - duplicate_event_processed_once
      - duplicate_publish_does_not_duplicate_side_effect
      - trace_id_preserved_across_event
    evidence:
      - idempotency_key_samples
      - dedup_metric_sample
      - event_trace_sample

  - test: broker_failure
    pass:
      - publish_failure_does_not_lose_outbox_record
      - retry_budget_caps_attempts
      - service_recovers_after_broker_returns
    evidence:
      - outbox_backlog_timeline
      - retry_budget_metric_sample
      - recovery_time

  - test: dlq_replay
    pass:
      - poison_message_moves_to_dlq
      - replay_is_audited
      - replay_is_idempotent
      - purge_requires_signoff
    evidence:
      - dlq_message_id
      - replay_audit_log
      - replay_result

  - test: lag_and_shutdown
    pass:
      - lag_alert_fires_when_consumer_is_slow
      - graceful_shutdown_does_not_ack_unprocessed_work
      - restart_resumes_from_committed_position
    evidence:
      - lag_metric_sample
      - shutdown_trace
      - restart_resume_trace
promotion_required:
  async_boundary_decision_recorded: true
  envelope_contract_defined_or_disabled_evidence_attached: true
  idempotency_test_passed: true
  outbox_inbox_policy_passed: true
  dlq_replay_test_passed: true
  retry_storm_protection_passed: true
  lag_metric_attached: true
  owner_signoff: required
blocking_findings:
  - event_without_idempotency_key
  - db_write_and_event_publish_without_outbox_or_transactional_evidence
  - consumer_side_effect_not_idempotent
  - dlq_replay_without_audit
  - unbounded_retry_without_budget
  - lag_metric_missing_for_enabled_consumer
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        producer_probe = producer_probe,
    )
}

fn dependency_governance_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let representative_call = match kind {
        ProjectKind::Rest => {
            "representative_http_handler_calls_declared_downstream_or_declares_none"
        }
        ProjectKind::Rpc => "representative_rpc_method_calls_declared_downstream_or_declares_none",
    };

    format!(
        r#"# Generated by rozectl. Required for every downstream before broad production rollout.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
mode: dependency_governance_readiness
inventory:
  required: true
  if_no_downstream:
    evidence: no_runtime_dependency_clients_or_external_calls
  downstream_fields:
    - name
    - type
    - owner
    - endpoint_or_discovery_key
    - timeout_budget
    - retry_policy
    - breaker_policy
    - fallback_policy
    - data_classification
principles:
  deadline_propagation_required: true
  no_unbounded_retry: true
  no_downstream_without_owner: true
  no_dependency_without_metrics: true
  fallback_or_explicit_fail_closed_required: true
  plaintext_downgrade_forbidden: true
transport_security:
  required_for_network_downstreams: true
  trust:
    public_roots_allowed: true
    private_ca_files_supported: true
    hostname_or_server_name_validation_required: true
    certificate_validation_bypass_forbidden: true
  mutual_tls:
    required_for_internal_sensitive_or_privileged_dependencies: true
    client_certificate_and_private_key_must_be_paired: true
    private_key_must_come_from_secret_store_or_mounted_secret: true
    generated_config_must_not_contain_private_key_material: true
  lifecycle:
    parse_and_validate_before_runtime_snapshot_swap: true
    invalid_tls_update_keeps_last_valid_snapshot: true
    inflight_calls_keep_their_original_snapshot: true
    certificate_rotation_without_process_restart_required: true
  websocket_and_streaming:
    wss_uses_same_strict_tls_profile: true
    handshake_deadline_uses_remaining_request_budget: true
    plaintext_fallback_forbidden: true
  evidence:
    - private_ca_handshake
    - client_certificate_authentication
    - server_name_mismatch_rejection
    - expired_or_untrusted_certificate_rejection
    - certificate_rotation_snapshot_test
    - invalid_tls_reload_retains_last_valid_runtime
discovery:
  required_for_dynamic_downstreams: true
  checks:
    - registry_add_remove_event_observed
    - stale_endpoint_evicted
    - readiness_or_health_used_for_endpoint_selection
    - config_center_or_registry_failure_has_cached_behavior
  evidence:
    - registry_event_log
    - endpoint_set_before_after
    - stale_endpoint_request_sample
load_balancing:
  required: true
  policy: round_robin_weighted_or_platform_policy
  checks:
    - traffic_distribution_is_visible
    - unhealthy_endpoint_gets_less_or_no_traffic
    - outlier_endpoint_is_detected
    - per_endpoint_latency_is_visible
  metrics:
    - roze_dependency_requests_total
    - roze_dependency_latency_seconds
    - roze_dependency_endpoint_health
    - roze_dependency_outlier_total
timeouts_and_cancellation:
  probe: {representative_call}
  required:
    - client_timeout_less_than_request_deadline
    - deadline_propagates_to_logic_and_dependency
    - cancellation_stops_inflight_dependency_call
    - timeout_error_maps_to_typed_error
  evidence:
    - timeout_trace
    - cancellation_trace
    - typed_error_sample
resilience:
  retry_budget:
    required: true
    checks:
      - max_attempts_defined
      - backoff_with_jitter_defined
      - retry_only_idempotent_or_explicitly_allowed_operations
      - retry_budget_metric_exported
  circuit_breaker:
    required: true
    checks:
      - open_half_open_closed_transitions_observed
      - breaker_state_metric_exported
      - breaker_open_does_not_amplify_dependency_pressure
  bulkhead:
    required: true
    checks:
      - max_inflight_per_dependency_defined
      - saturation_does_not_block_unrelated_dependencies
      - queue_or_semaphore_wait_is_bounded
  fallback:
    required: explicit_policy
    allowed_modes:
      - cached_response
      - degraded_response
      - fail_closed
      - alternate_dependency
tests:
  - test: downstream_inventory
    pass:
      - every_dependency_has_owner
      - every_dependency_has_timeout_retry_breaker_policy
      - every_dependency_has_metrics_and_trace_labels
    evidence:
      - dependency_inventory_table

  - test: endpoint_change
    pass:
      - new_endpoint_receives_traffic
      - removed_endpoint_stops_receiving_traffic
      - stale_endpoint_error_does_not_cause_slo_fast_burn
    evidence:
      - registry_event_log
      - load_balancing_distribution_sample

  - test: slow_downstream
    pass:
      - timeout_fires_within_budget
      - breaker_or_shedding_protects_service
      - accepted_requests_keep_latency_budget
    evidence:
      - p99_latency_before_during_after
      - breaker_transition_metric
      - resource_trend

  - test: failing_downstream
    pass:
      - breaker_opens
      - retry_budget_caps_attempts
      - fallback_or_fail_closed_behavior_matches_policy
      - recovery_closes_breaker_after_dependency_recovers
    evidence:
      - breaker_timeline
      - retry_budget_metric
      - fallback_result

  - test: dependency_saturation
    pass:
      - bulkhead_limits_inflight_calls
      - unrelated_dependencies_remain_healthy
      - service_remains_ready_or_drains_intentionally
    evidence:
      - inflight_metric_sample
      - unrelated_dependency_latency_sample
      - readiness_timeline

  - test: transport_security
    pass:
      - every_network_dependency_declares_plaintext_or_tls_policy
      - sensitive_or_privileged_internal_dependency_uses_mutual_tls
      - server_identity_is_cryptographically_validated
      - invalid_certificate_or_key_fails_before_runtime_swap
      - invalid_reload_keeps_last_valid_runtime
      - certificate_rotation_does_not_interrupt_inflight_calls
      - wss_or_streaming_transport_never_downgrades_to_plaintext
    evidence:
      - tls_dependency_inventory
      - private_ca_mutual_tls_handshake_result
      - server_name_and_untrusted_ca_negative_tests
      - certificate_rotation_test_result
      - invalid_reload_snapshot_test_result
promotion_required:
  downstream_inventory_passed: true
  endpoint_change_test_passed: true
  slow_downstream_test_passed: true
  failing_downstream_test_passed: true
  dependency_saturation_test_passed: true
  transport_security_test_passed: true
  fallback_policy_reviewed: true
  owner_signoff: required
blocking_findings:
  - dependency_without_owner
  - dependency_without_timeout
  - dependency_without_retry_budget
  - dependency_without_circuit_breaker
  - dependency_without_metrics_or_traces
  - unbounded_connection_pool
  - network_dependency_without_transport_security_policy
  - private_key_material_in_generated_config
  - tls_server_identity_validation_disabled
  - sensitive_internal_dependency_without_mutual_tls
  - certificate_rotation_requires_unbounded_downtime
  - invalid_tls_reload_replaces_last_valid_runtime
  - wss_or_streaming_transport_allows_plaintext_downgrade
  - fallback_claim_without_test_evidence
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        representative_call = representative_call,
    )
}

fn data_consistency_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let write_probe = match kind {
        ProjectKind::Rest => "representative_http_mutation_declares_transaction_or_no_persistence",
        ProjectKind::Rpc => "representative_rpc_mutation_declares_transaction_or_no_persistence",
    };

    format!(
        r#"# Generated by rozectl. Required before enabling persistent writes or distributed transactions.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
mode: data_consistency_readiness
persistence_boundary:
  required: true
  if_no_persistence:
    evidence: no_database_cache_search_index_or_external_state_mutation
  if_persistent:
    stores:
      - sql
      - mongo
      - redis_or_cache
      - search_index
      - external_stateful_dependency
principles:
  transaction_boundary_required: true
  idempotent_writes_required: true
  migration_rollback_required: true
  no_dual_write_without_outbox_or_dtm_evidence: true
  reconciliation_required_for_eventual_consistency: true
  backup_restore_required_for_broad_production: true
write_paths:
  probe: {write_probe}
  required_for_each_mutation:
    - transaction_scope
    - idempotency_key_or_natural_unique_key
    - retry_safety_classification
    - rollback_or_compensation_strategy
    - audit_or_trace_correlation
  evidence:
    - mutation_inventory
    - duplicate_write_test
    - rollback_or_compensation_test
migrations:
  required: true
  checks:
    - forward_migration_script_reviewed
    - rollback_or_compensating_migration_reviewed
    - expand_migrate_contract_plan_for_breaking_schema_changes
    - migration_lock_or_serialization_policy_defined
    - migration_runtime_and_row_count_estimated
  evidence:
    - migration_plan
    - dry_run_output
    - rollback_dry_run_output
transactions:
  local_transaction:
    required_when_single_store_write: true
    evidence: commit_and_rollback_test
  outbox:
    required_when_db_write_publishes_event: true
    evidence: db_commit_outbox_publish_recovery_test
  dtm_or_saga:
    required_when_multiple_stateful_services_mutate: true
    ownership: external_coordinator
    recommended_project: https://github.com/roze-team/roze-dtm
    protocol: http_or_grpc
    endpoint_source: deployment_config_or_service_discovery
    bearer_token_source: secret_reference
    coordinator_revision_required: true
    revision_endpoint: /api/dtmsvr/version
    revision_response_field: release_revision
    startup_revision_match_required: true
    transport_security:
      allowed_branch_origins_required: true
      private_ca_source: readonly_secret_file
      https_and_grpcs_use_strict_certificate_and_hostname_validation: true
      insecure_skip_verify_forbidden: true
    recovery:
      durable_decision_before_branch_delivery_required: true
      worker_takeover_after_recovery_lease_expiry_required: true
      delayed_message_delivery_time_survives_restart_required: true
      branch_idempotency_required: true
    retention:
      explicit_active_and_finished_windows_required: true
      compare_and_delete_required: true
      persistent_audit_retention_independent: true
    evidence:
      - coordinator_revision_and_protocol_contract
      - saga_success_failure_compensation_test
      - restart_recovery_and_idempotency_test
      - delayed_message_restart_recovery_test
      - trusted_branch_tls_callback_test
      - cross_language_http_jsonrpc_grpc_acceptance
      - grpc_callback_recovery_matrix
      - official_dtm_labs_tcc_rollback_acceptance
      - retention_compare_and_delete_metrics_test
      - redis_cluster_failover_and_fault_injection_test
  inbox:
    required_when_consuming_events_mutates_state: true
    evidence: duplicate_event_mutates_once
read_write_consistency:
  required: true
  checks:
    - read_after_write_expectation_documented
    - cache_invalidation_or_refresh_policy_defined
    - search_index_lag_budget_defined_when_used
    - stale_read_behavior_documented
  evidence:
    - read_after_write_test
    - cache_invalidation_test
    - index_lag_metric_sample
reconciliation:
  required_for_eventual_consistency: true
  checks:
    - reconciliation_job_or_query_defined
    - drift_threshold_defined
    - repair_action_is_audited
    - reconciliation_does_not_overwrite_newer_state
  evidence:
    - reconciliation_report_sample
    - repair_audit_log
backup_restore:
  required_for_broad_production: true
  checks:
    - backup_schedule_defined
    - restore_test_passed
    - point_in_time_recovery_objective_defined
    - restore_runbook_attached
  evidence:
    - backup_snapshot_id
    - restore_duration
    - restored_row_or_document_count
    - consistency_check_after_restore
tests:
  - test: idempotent_write
    pass:
      - duplicate_request_does_not_duplicate_state
      - retry_after_timeout_is_safe_or_rejected
      - idempotency_key_conflict_is_observable
    evidence:
      - duplicate_request_trace
      - idempotency_metric_sample

  - test: transaction_failure
    pass:
      - partial_failure_rolls_back_or_compensates
      - no_orphan_outbox_or_inbox_state
      - typed_error_preserves_trace_id
    evidence:
      - rollback_trace
      - outbox_inbox_state_query

  - test: migration_rollback
    pass:
      - forward_migration_succeeds_in_staging
      - rollback_or_compensation_succeeds_in_staging
      - old_and_new_service_versions_are_accounted_for_without_compatibility_claim
    evidence:
      - forward_migration_output
      - rollback_output
      - owner_signoff

  - test: backup_restore
    pass:
      - backup_restores_to_isolated_environment
      - restored_data_passes_consistency_checks
      - restore_time_meets_recovery_objective
    evidence:
      - restore_log
      - consistency_query_output
      - recovery_time
promotion_required:
  persistence_boundary_declared: true
  idempotent_write_test_passed: true
  transaction_failure_test_passed: true
  migration_rollback_test_passed: true
  backup_restore_test_passed_for_broad_production: true
  reconciliation_plan_attached_when_eventual_consistency_used: true
  owner_signoff: required
blocking_findings:
  - persistent_write_without_transaction_boundary
  - non_idempotent_retryable_write
  - dual_write_without_outbox_or_dtm_evidence
  - migration_without_rollback_or_compensation
  - cache_or_search_index_without_staleness_policy
  - backup_restore_not_tested_for_broad_production
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        write_probe = write_probe,
    )
}

fn observability_contract_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let request_metric = match kind {
        ProjectKind::Rest => "roze_http_requests_total",
        ProjectKind::Rpc => "roze_rpc_requests_total",
    };
    let latency_metric = match kind {
        ProjectKind::Rest => "roze_http_request_duration_seconds_bucket",
        ProjectKind::Rpc => "roze_rpc_method_duration_seconds_bucket",
    };
    let operation_label = match kind {
        ProjectKind::Rest => "method_route_status",
        ProjectKind::Rpc => "service_method_status",
    };

    format!(
        r#"# Generated by rozectl. Required for production debugging and evidence retention.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
mode: observability_contract
signals:
  metrics:
    required: true
    request_metric: {request_metric}
    latency_metric: {latency_metric}
    resilience_metric: roze_resilience_decisions_total
    resilience_labels:
      - service
      - boundary
      - kind
      - decision
    resilience_query_schema_matches_runtime: true
    labels_required:
      - service
      - boundary
      - version
      - {operation_label}
      - result
    label_cardinality_budget:
      route_or_method: bounded_by_idl
      status: bounded
      error_code: bounded
      tenant: forbidden_unless_low_cardinality_or_sampled
      user_id: forbidden
  logs:
    required: true
    structured_fields:
      - timestamp
      - level
      - service
      - boundary
      - version
      - trace_id
      - request_id
      - operation
      - error_code
      - tenant_id_when_allowed
    forbidden_fields:
      - password
      - token
      - secret
      - private_key
      - raw_authorization_header
  traces:
    required: true
    propagation:
      - trace_id
      - span_id
      - request_id_or_correlation_id
      - deadline_or_timeout_budget
    spans_required:
      - transport_entry
      - validation
      - auth_when_enabled
      - logic
      - downstream_dependency
      - data_or_event_boundary_when_used
  profiles:
    required_for_broad_production: true
    types:
      - cpu
      - heap
      - task_or_thread_dump
      - allocation_or_contention_when_available
sampling:
  traces:
    normal: service_owner_defined
    errors: always_sample_or_high_rate
    slow_requests: always_sample
  logs:
    info_sampling_allowed: true
    warn_error_sampling_forbidden: true
  profiles:
    on_demand: true
    incident_capture: required
debug_queries:
  request_rate: sum(rate({request_metric}{{service="{name}"}}[5m]))
  error_rate: sum(rate({request_metric}{{service="{name}",status=~"5.."}}[5m])) / clamp_min(sum(rate({request_metric}{{service="{name}"}}[5m])), 1)
  p99_latency: histogram_quantile(0.99, sum(rate({latency_metric}{{service="{name}"}}[5m])) by (le))
  resilience_decisions: sum(rate(roze_resilience_decisions_total{{service="{name}",boundary="{boundary}"}}[5m])) by (kind, decision)
  restarts: increase(process_start_time_seconds{{service="{name}"}}[15m])
retention:
  metrics: service_owner_defined_minimum_30d
  logs: service_owner_defined_minimum_14d
  traces: service_owner_defined_minimum_7d
  incident_evidence: retain_with_production_evidence_report
tests:
  - test: metrics_export
    pass:
      - request_count_increments
      - latency_histogram_records
      - error_status_or_code_is_bounded
      - resilience_decision_metric_available
    evidence:
      - metrics_scrape_sample
      - cardinality_report

  - test: log_correlation
    pass:
      - request_id_present
      - trace_id_present
      - error_code_present_for_failures
      - forbidden_sensitive_fields_absent
    evidence:
      - log_query_sample
      - redaction_scan_result

  - test: trace_propagation
    pass:
      - entry_span_created
      - downstream_span_links_to_entry_span
      - deadline_or_timeout_budget_visible
      - error_trace_contains_typed_error_code
    evidence:
      - trace_query_sample
      - slow_trace_sample

  - test: incident_diagnostics
    pass:
      - dashboard_links_required_queries
      - profile_or_runtime_diagnostics_capture_available
      - evidence_report_can_link_metrics_logs_traces
    evidence:
      - dashboard_link
      - profile_or_diagnostics_sample
      - evidence_report_links
promotion_required:
  metrics_export_passed: true
  log_correlation_passed: true
  trace_propagation_passed: true
  incident_diagnostics_passed: true
  cardinality_budget_reviewed: true
  retention_policy_attached: true
  owner_signoff: required
blocking_findings:
  - missing_request_or_latency_metric
  - unbounded_metric_label
  - logs_missing_trace_id
  - traces_missing_downstream_span
  - sensitive_data_in_logs_or_labels
  - no_debug_query_for_primary_slo
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        request_metric = request_metric,
        latency_metric = latency_metric,
        operation_label = operation_label,
    )
}

fn runtime_hardening_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let entry_probe = match kind {
        ProjectKind::Rest => "representative_http_request_with_server_timeout_and_client_cancel",
        ProjectKind::Rpc => "representative_rpc_call_with_client_deadline_and_cancel",
    };
    let request_metric = match kind {
        ProjectKind::Rest => "roze_http_requests_total",
        ProjectKind::Rpc => "roze_rpc_requests_total",
    };
    let latency_metric = match kind {
        ProjectKind::Rest => "roze_http_request_duration_seconds_bucket",
        ProjectKind::Rpc => "roze_rpc_method_duration_seconds_bucket",
    };

    format!(
        r#"# Generated by rozectl. Required for runtime governance before production promotion.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
mode: runtime_hardening
entry_probe: {entry_probe}
policy:
  timeout:
    required: true
    source: generated_config_and_platform_defaults
    enforce_at:
      - transport_entry
      - logic_boundary
      - downstream_dependency
    evidence:
      - timeout_metric
      - deadline_trace
      - cancellation_log
  rate_limit:
    required: true
    source: generated_config_or_gateway_policy
    modes:
      - per_service
      - per_operation_when_needed
      - tenant_or_principal_when_low_cardinality
    evidence:
      - allowed_rejected_metric_sample
      - limit_config_snapshot
  circuit_breaker:
    required: true
    source: dependency_governance_and_runtime_policy
    states:
      - closed
      - open
      - half_open
    half_open_policy:
      probe_concurrency: 1
      concurrent_probe_requests: rejected
      successful_probe: close
      failed_probe: reopen
      cancelled_probe: reopen_without_incrementing_failure_count
    invariants:
      - stale_closed_request_completion_cannot_close_newer_open_state
      - only_the_active_probe_can_transition_half_open_state
    evidence:
      - breaker_transition_metric
      - dependency_failure_trace
      - single_half_open_probe_test
      - cancelled_probe_recovery_test
  load_shedding:
    required: true
    source: generated_config_or_platform_policy
    signals:
      - concurrency
      - queue_depth
      - latency_budget
      - cpu_or_memory_pressure
    statistics:
      rolling_buckets: 50
      hot_path_memory: bounded_independent_of_request_rate
      hard_concurrency_rejection_starts_cool_down: false
    completion_paths:
      - success
      - failure
      - cancellation_or_guard_drop
    invariants:
      - accepted_operation_releases_inflight_exactly_once
      - cancellation_does_not_open_circuit_breaker
      - statistics_memory_is_bounded_independent_of_rps
    evidence:
      - shedding_decision_metric
      - protected_latency_sample
      - cancellation_release_test
      - bounded_rolling_window_test
  retry_budget:
    required: true
    max_attempts: service_owner_defined
    backoff_algorithm: exponential_full_jitter
    backoff_cap: max_backoff_ms
    deadline_aware: true
    cancellation_checked_before_retry: true
    attempt_metric_counts_actual_retry_calls_only: true
    amplification_cap: required
    evidence:
      - retry_attempt_metric
      - jitter_bounds_test
      - deadline_exhaustion_test
      - cancellation_before_retry_test
      - amplification_review
  deadline_propagation:
    required: true
    propagate_to:
      - auth
      - validation
      - logic
      - database
      - cache
      - rpc_or_http_downstream
      - mq_or_outbox_when_used
    evidence:
      - deadline_trace_sample
      - cancelled_work_does_not_continue
  graceful_shutdown:
    required: true
    phases:
      - mark_not_ready
      - stop_accepting_new_work
      - drain_in_flight_until_deadline
      - cancel_remaining_work
      - flush_metrics_logs_traces
    evidence:
      - shutdown_timeline
      - readyz_or_readiness_transition
      - no_lost_in_flight_work_without_explicit_cancellation
  resource_guards:
    required: true
    guards:
      - bounded_request_body_or_message_size
      - bounded_concurrency
      - bounded_connection_or_stream_lifetime
      - bounded_queue_depth
      - memory_and_cpu_alerts
    evidence:
      - resource_trend_sample
      - guard_rejection_sample
metrics:
  request_metric: {request_metric}
  latency_metric: {latency_metric}
  resilience_metric: roze_resilience_decisions_total
  resilience_labels:
    - service
    - boundary
    - kind
    - decision
  resilience_query_schema_matches_runtime: true
  resource_metrics:
    - process_cpu_seconds_total
    - process_resident_memory_bytes
    - tokio_tasks_or_runtime_diagnostics_when_available
tests:
  - test: timeout_and_deadline
    probe: {entry_probe}
    pass:
      - request_or_call_times_out_with_typed_error
      - downstream_work_receives_deadline
      - cancellation_is_observed_before_business_side_effect
    evidence:
      - metrics_query: sum(rate(roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind=~"timeout|deadline"}}[5m]))
      - trace_query: deadline_propagates_to_logic_and_dependency
      - log_query: timeout_or_cancellation_log_with_trace_id

  - test: rate_limit_and_backpressure
    pass:
      - excess_work_rejected_or_queued_with_bound
      - accepted_work_stays_inside_latency_budget
      - retry_after_or_typed_limit_error_defined
    evidence:
      - metrics_query: sum(rate(roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind="rate_limit"}}[5m])) by (decision)
      - load_profile
      - rejection_sample

  - test: breaker_and_retry_budget
    pass:
      - dependency_5xx_opens_breaker
      - half_open_probe_is_bounded
      - retries_do_not_exceed_budget
      - fallback_or_degraded_response_is_documented
    evidence:
      - metrics_query: sum(rate(roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind=~"breaker|retry"}}[5m])) by (decision)
      - breaker_transition_timeline
      - retry_amplification_report

  - test: load_shedding_and_resource_guards
    pass:
      - shedding_starts_before_resource_exhaustion
      - memory_and_cpu_trend_remain_bounded
      - queue_or_concurrency_limit_is_visible
    evidence:
      - metrics_query: sum(rate(roze_resilience_decisions_total{{service="{name}",boundary="{boundary}",kind="load_shedding"}}[5m])) by (decision)
      - resource_trend_report
      - protected_latency_report

  - test: shutdown_and_drain
    pass:
      - readiness_turns_false_before_stop
      - in_flight_work_drains_or_is_cancelled_by_deadline
      - final_metrics_logs_and_traces_are_flushed
    evidence:
      - shutdown_timeline
      - readiness_probe_output
      - lifecycle_summary
promotion_required:
  timeout_deadline_test_passed: true
  rate_limit_backpressure_test_passed: true
  breaker_retry_budget_test_passed: true
  load_shedding_resource_guard_test_passed: true
  shutdown_drain_test_passed: true
  resource_alerts_attached: true
  owner_signoff: required
blocking_findings:
  - missing_timeout_or_deadline_policy
  - unbounded_retry_amplification
  - breaker_without_state_transition_evidence
  - load_shedding_without_resource_trend
  - graceful_shutdown_without_readiness_drain_timeline
  - unbounded_queue_body_message_or_concurrency
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        entry_probe = entry_probe,
        request_metric = request_metric,
        latency_metric = latency_metric,
    )
}

fn error_contract_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let transport_mapping = match kind {
        ProjectKind::Rest => {
            "http_status_mapping:
      validation: 400
      unauthenticated: 401
      permission_denied: 403
      not_found: 404
      conflict: 409
      rate_limited: 429
      timeout: 504
      dependency_unavailable: 503
      internal: 500"
        }
        ProjectKind::Rpc => {
            "grpc_status_mapping:
      validation: INVALID_ARGUMENT
      unauthenticated: UNAUTHENTICATED
      permission_denied: PERMISSION_DENIED
      not_found: NOT_FOUND
      conflict: ABORTED
      rate_limited: RESOURCE_EXHAUSTED
      timeout: DEADLINE_EXCEEDED
      dependency_unavailable: UNAVAILABLE
      internal: INTERNAL"
        }
    };
    let representative_probe = match kind {
        ProjectKind::Rest => "representative_http_error_response",
        ProjectKind::Rpc => "representative_rpc_status_and_metadata",
    };
    let status_sample = match kind {
        ProjectKind::Rest => "http_status_body_headers_and_trace_id",
        ProjectKind::Rpc => "grpc_status_code_metadata_and_trace_id",
    };
    let request_metric = match kind {
        ProjectKind::Rest => "roze_http_requests_total",
        ProjectKind::Rpc => "roze_rpc_requests_total",
    };

    format!(
        r#"# Generated by rozectl. Required for stable client behavior and incident triage.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
mode: error_contract
catalog:
  typed_errors_required: true
  fields:
    - code
    - message
    - retryable
    - idempotency_required
    - trace_id
    - request_id_or_correlation_id
    - details_when_safe
  categories:
    validation:
      retryable: false
      client_action: fix_request
    unauthenticated:
      retryable: false
      client_action: refresh_or_supply_credentials
    permission_denied:
      retryable: false
      client_action: request_access
    not_found:
      retryable: false
      client_action: check_identifier_or_treat_as_absent
    conflict:
      retryable: conditional
      idempotency_required: true
      client_action: reload_state_or_use_idempotency_key
    rate_limited:
      retryable: true
      client_action: honor_retry_after_and_retry_budget
    timeout:
      retryable: conditional
      idempotency_required: true
      client_action: retry_only_when_operation_is_idempotent
    dependency_unavailable:
      retryable: true
      client_action: retry_with_backoff_inside_budget
    internal:
      retryable: false
      client_action: surface_trace_id_and_stop_retry_storm
transport:
  {transport_mapping}
response_contract:
  trace_id_required: true
  request_id_or_correlation_id_required: true
  raw_internal_error_forbidden: true
  stack_trace_forbidden_in_client_response: true
  sensitive_fields_forbidden:
    - password
    - token
    - secret
    - private_key
    - authorization
  representative_probe: {representative_probe}
client_behavior:
  typed_error_projection_required: true
  retry_budget_required: true
  retry_after_supported_for_rate_limit: true
  idempotency_key_required_for_retryable_mutations: true
  cancellation_and_timeout_errors_distinguishable: true
  no_implicit_compatibility_claim: true
observability:
  metric: {request_metric}
  labels:
    - service
    - boundary
    - operation
    - status_or_code
    - error_code
  error_code_cardinality: bounded_by_catalog
  log_fields:
    - trace_id
    - request_id
    - error_code
    - retryable
    - redaction_applied
tests:
  - test: typed_error_catalog
    pass:
      - every_generated_operation_has_declared_error_projection_or_default_catalog
      - typed_error_fields_are_available_to_clients
      - error_code_cardinality_is_bounded
    evidence:
      - catalog_review
      - generated_client_error_type_sample

  - test: transport_status_mapping
    probe: {representative_probe}
    pass:
      - validation_error_maps_to_expected_transport_status
      - timeout_error_maps_to_expected_transport_status
      - dependency_error_maps_to_expected_transport_status
      - trace_id_available_for_each_failure
    evidence:
      - {status_sample}
      - trace_query_sample

  - test: retryability_and_idempotency
    pass:
      - retryable_errors_are_explicit
      - non_retryable_errors_are_explicit
      - retryable_mutation_requires_idempotency_key_or_owner_exception
      - retry_after_or_backoff_policy_is_documented
    evidence:
      - client_retry_behavior_report
      - idempotency_review

  - test: redaction
    pass:
      - internal_error_details_are_not_returned_to_clients
      - forbidden_sensitive_fields_absent_from_response_and_logs
      - public_message_is_actionable_without_leaking_secret
    evidence:
      - redaction_scan_result
      - representative_error_response

  - test: failure_metrics
    pass:
      - error_code_label_is_bounded_by_catalog
      - failure_rate_query_uses_status_or_error_code
      - retry_storm_can_be_detected
    evidence:
      - metrics_query: sum(rate({request_metric}{{service="{name}",error_code!=""}}[5m])) by (error_code)
      - retry_metric_sample
promotion_required:
  typed_error_catalog_passed: true
  transport_status_mapping_passed: true
  retryability_idempotency_passed: true
  redaction_passed: true
  failure_metrics_passed: true
  owner_signoff: required
blocking_findings:
  - raw_internal_error_returned_to_client
  - retryable_error_without_retry_budget
  - retryable_mutation_without_idempotency_policy
  - unbounded_error_code_label
  - missing_trace_id_on_error
  - transport_status_mapping_missing
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        transport_mapping = transport_mapping,
        representative_probe = representative_probe,
        status_sample = status_sample,
        request_metric = request_metric,
    )
}

fn deployment_topology_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let port = match kind {
        ProjectKind::Rest => 8080,
        ProjectKind::Rpc => 50051,
    };
    let startup_probe = match kind {
        ProjectKind::Rest => "GET /startupz",
        ProjectKind::Rpc => "grpc_health_probe_startup_or_generated_startup_probe",
    };
    let readiness_probe = match kind {
        ProjectKind::Rest => "GET /readyz",
        ProjectKind::Rpc => "grpc_health_probe_readiness_or_generated_readiness_probe",
    };
    let liveness_probe = match kind {
        ProjectKind::Rest => "GET /healthz",
        ProjectKind::Rpc => "grpc_health_probe_liveness_or_generated_liveness_probe",
    };
    let workload_probe = match kind {
        ProjectKind::Rest => "representative_http_route_probe",
        ProjectKind::Rpc => "representative_rpc_method_probe",
    };

    format!(
        r#"# Generated by rozectl. Required for deployable production topology review.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
mode: deployment_topology
container:
  port: {port}
  image:
    pin_by_digest: required
    mutable_tags_forbidden_in_production: true
    roze_git_revision_label_required: true
  command:
    generated_binary: true
    config_path_required: true
probes:
  startup:
    probe: {startup_probe}
    failure_threshold: platform_owner_defined
    evidence: startup_probe_output
  readiness:
    probe: {readiness_probe}
    must_turn_false_during_draining: true
    evidence: readiness_transition_output
  liveness:
    probe: {liveness_probe}
    must_not_replace_readiness: true
    evidence: liveness_probe_output
  workload:
    probe: {workload_probe}
    required_before_canary: true
resources:
  requests:
    cpu: owner_defined_after_capacity_plan
    memory: owner_defined_after_capacity_plan
  limits:
    cpu: owner_defined_or_platform_policy
    memory: required
  alerts:
    - cpu_saturation
    - memory_pressure
    - restart_loop
    - oom_killed
scaling:
  min_replicas: owner_defined_minimum_2_for_broad_production
  max_replicas: owner_defined
  hpa_or_platform_autoscaler_required: true
  signals:
    - request_or_call_rate
    - p99_latency
    - cpu
    - memory
    - queue_or_concurrency_when_available
  scale_down_stabilization_required: true
disruption_budget:
  required: true
  min_available_or_max_unavailable: owner_defined
  validates_drain_before_termination: true
termination:
  graceful_shutdown_required: true
  pre_stop_or_platform_drain_hook_required: true
  termination_grace_period: owner_defined_from_shutdown_soak
  readiness_false_before_signal: required
configuration:
  config_source:
    - generated_config_yaml
    - environment_overlay
    - config_center_when_enabled
  secrets:
    plain_text_secret_in_config_forbidden: true
    mounted_or_platform_secret_required: true
    rotation_plan_required: true
  config_reload:
    invalid_reload_rejected_or_rolled_back: true
    listener_failure_isolated: true
network:
  service_discovery:
    registry_or_platform_service_required: true
    endpoint_change_test_required: true
  ingress:
    rest_gateway_or_ingress_for_rest: required_when_public
    rpc_internal_lb_or_mesh_for_rpc: required_when_remote
  network_policy:
    default_deny_recommended: true
    declared_downstream_allowlist_required: true
  tls:
    external_tls_required: true
    mtls_required_for_internal_sensitive_paths: owner_defined
rollout:
  canary_required: true
  blue_green_or_rollback_required: true
  image_digest_pinned: true
  generated_assets_reviewed_before_rollout:
    - ops/production-gate.yaml
    - ops/release-rollout.yaml
    - ops/runtime-hardening.yaml
    - ops/observability-contract.yaml
    - ops/error-contract.yaml
tests:
  - test: probe_contract
    pass:
      - startup_probe_passes_after_boot
      - readiness_probe_fails_during_draining
      - liveness_probe_does_not_mask_dependency_failure
      - workload_probe_passes_before_canary
    evidence:
      - startup_probe_output
      - readiness_transition_output
      - workload_probe_output

  - test: resource_and_scaling
    pass:
      - resource_requests_and_limits_reviewed_against_capacity_plan
      - autoscaler_signal_is_bound_to_generated_metrics
      - scale_out_and_scale_in_have_timeline_evidence
    evidence:
      - capacity_plan_link
      - hpa_or_platform_policy
      - scaling_timeline

  - test: disruption_and_shutdown
    pass:
      - disruption_budget_prevents_total_outage
      - termination_grace_allows_drain_or_cancellation
      - final_metrics_logs_traces_are_flushed
    evidence:
      - disruption_test_result
      - shutdown_timeline
      - lifecycle_summary

  - test: config_secret_network
    pass:
      - secret_not_present_in_plain_config
      - config_reload_or_snapshot_restore_tested
      - network_policy_matches_dependency_inventory
      - registry_or_service_discovery_endpoint_change_tested
    evidence:
      - secret_scan_result
      - config_reload_result
      - network_policy_review
      - registry_change_test
promotion_required:
  probe_contract_passed: true
  resource_scaling_passed: true
  disruption_shutdown_passed: true
  config_secret_network_passed: true
  image_digest_pinned: true
  rollback_action_tested: true
  owner_signoff: required
blocking_findings:
  - production_image_not_pinned_by_digest
  - missing_readiness_or_startup_probe
  - liveness_used_as_readiness
  - no_resource_limit_or_memory_alert
  - no_disruption_budget_for_multi_replica_service
  - secret_in_plain_text_config
  - network_policy_missing_for_declared_downstream
  - rollback_action_not_tested
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        port = port,
        startup_probe = startup_probe,
        readiness_probe = readiness_probe,
        liveness_probe = liveness_probe,
        workload_probe = workload_probe,
    )
}

fn service_communication_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let representative_call = match kind {
        ProjectKind::Rest => {
            "representative_http_handler_calls_declared_downstream_or_declares_none"
        }
        ProjectKind::Rpc => "representative_rpc_method_calls_declared_downstream_or_declares_none",
    };
    let client_stack = match kind {
        ProjectKind::Rest => "generated_rest_service_context_http_clients_or_gateway_clients",
        ProjectKind::Rpc => "generated_tonic_client_and_service_context_rpc_clients",
    };
    let latency_metric = match kind {
        ProjectKind::Rest => "roze_http_request_duration_seconds_bucket",
        ProjectKind::Rpc => "roze_rpc_method_duration_seconds_bucket",
    };

    format!(
        r#"# Generated by rozectl. Required for governed service-to-service calls.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
mode: service_communication
client_stack: {client_stack}
downstream_inventory:
  required: true
  source:
    - service_context
    - generated_config
    - dependency_governance
  undeclared_downstream_forbidden: true
discovery:
  registry_required_when_dynamic: true
  static_endpoint_allowed_only_for_controlled_internal_or_local: true
  endpoint_change_test_required: true
  stale_endpoint_ttl_required: true
  evidence:
    - registry_change_test
    - endpoint_snapshot
load_balancing:
  required_for_multi_endpoint_dependency: true
  policy: owner_defined
  distribution_sample_required: true
  unhealthy_endpoint_excluded: true
  evidence:
    - load_balancing_distribution_sample
    - unhealthy_endpoint_ejection_result
client_deadlines:
  required: true
  configured_from_inbound_deadline_or_service_budget: true
  cancellation_propagates_to_downstream: true
  timeout_error_maps_to_error_contract: true
  evidence:
    - deadline_trace_sample
    - cancellation_log_sample
retries:
  retry_budget_required: true
  exponential_backoff_with_jitter_required: true
  generated_rpc_client_algorithm: exponential_full_jitter
  generated_rpc_client_backoff_cap: max_backoff_ms
  generated_rpc_client_deadline_aware: true
  generated_rpc_client_cancellation_aware: true
  retry_attempt_metric_counts_actual_calls_only: true
  retryable_errors_from_error_contract_only: true
  retryable_mutation_requires_idempotency_policy: true
  retry_storm_protection_required: true
  evidence:
    - retry_budget_metric_sample
    - retry_jitter_bounds_test
    - retry_deadline_exhaustion_test
    - retry_cancellation_test
    - retry_amplification_report
circuit_breaker:
  required_for_remote_dependency: true
  states:
    - closed
    - open
    - half_open
  half_open_probe_limit_required: true
  state_transition_metrics_required: true
  evidence:
    - breaker_transition_sample
    - dependency_failure_drill
outlier_handling:
  required_for_multi_endpoint_dependency: true
  eject_slow_or_failing_endpoint: owner_defined_policy
  reintroduce_after_probe_success: required
  evidence:
    - outlier_ejection_timeline
fallback:
  explicit_policy_required: true
  allowed:
    - fail_fast_with_typed_error
    - cached_or_stale_response_with_staleness_header
    - degraded_response_with_audit
    - queued_or_outbox_when_async_boundary
  forbidden:
    - silent_success
    - hidden_partial_write
    - fallback_without_metric
trace_context:
  propagate:
    - trace_id
    - span_id
    - request_id_or_correlation_id
    - deadline_or_timeout_budget
    - tenant_or_principal_when_allowed
  downstream_span_required: true
  logs_join_on_trace_id: true
metrics:
  service_latency_metric: {latency_metric}
  downstream_metric: roze_downstream_requests_total
  resilience_metric: roze_resilience_decisions_total
  required_labels:
    - service
    - dependency
    - operation
    - decision
    - error_code
tests:
  - test: downstream_inventory
    probe: {representative_call}
    pass:
      - every_downstream_is_declared_or_no_downstream_is_declared
      - config_contains_endpoint_or_registry_policy
      - undeclared_downstream_scan_passes
    evidence:
      - inventory_review
      - generated_config_snapshot

  - test: discovery_and_load_balancing
    pass:
      - endpoint_change_is_observed_without_restart_or_with_declared_restart
      - unhealthy_endpoint_is_not_selected
      - traffic_distribution_is_recorded
    evidence:
      - registry_change_test
      - load_balancing_distribution_sample
      - unhealthy_endpoint_test

  - test: deadline_retry_breaker
    pass:
      - downstream_timeout_observes_deadline
      - retries_stop_at_budget
      - breaker_opens_and_half_open_probe_is_bounded
      - typed_error_matches_error_contract
    evidence:
      - deadline_trace_sample
      - retry_budget_metric_sample
      - breaker_transition_sample

  - test: fallback_and_trace_context
    pass:
      - fallback_policy_is_explicit_or_declared_absent
      - degraded_response_is_visible_in_metrics
      - downstream_span_carries_trace_and_deadline
      - no_silent_success_for_failed_dependency
    evidence:
      - fallback_test_result
      - trace_query_sample
      - resilience_metric_sample
promotion_required:
  downstream_inventory_passed: true
  discovery_load_balancing_passed: true
  deadline_retry_breaker_passed: true
  fallback_trace_context_passed: true
  owner_signoff: required
blocking_findings:
  - undeclared_remote_downstream
  - dependency_without_deadline
  - retry_without_budget_or_jitter
  - breaker_without_transition_evidence
  - fallback_without_metric_or_trace
  - silent_success_on_dependency_failure
  - missing_trace_context_on_downstream_call
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        representative_call = representative_call,
        client_stack = client_stack,
        latency_metric = latency_metric,
    )
}

fn cache_governance_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let read_probe = match kind {
        ProjectKind::Rest => "representative_http_query_declares_cache_policy_or_no_cache",
        ProjectKind::Rpc => "representative_rpc_query_declares_cache_policy_or_no_cache",
    };
    let mutation_probe = match kind {
        ProjectKind::Rest => "representative_http_mutation_declares_invalidation_or_no_cache",
        ProjectKind::Rpc => "representative_rpc_mutation_declares_invalidation_or_no_cache",
    };

    format!(
        r#"# Generated by rozectl. Required when generated services use local or remote caches.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
mode: cache_governance
policy:
  cache_boundary_required: true
  no_cache_allowed_when_declared: true
  key_ownership:
    required: true
    owner: service_owner
    key_prefix: "{name}:{boundary}:"
    key_contains_raw_secret_or_token: forbidden
    key_contains_unbounded_user_input: forbidden
  layers:
    local_cache:
      allowed: true
      max_entries_required: true
      ttl_required: true
      stale_read_policy_required: true
    remote_cache:
      allowed: true
      timeout_required: true
      circuit_breaker_required: true
      fallback_policy_required: true
  ttl:
    required: true
    jitter_required: true
    zero_or_infinite_ttl_forbidden_without_owner_exception: true
    negative_cache_ttl_required_when_cache_miss_is_expensive: true
  consistency:
    owner_defined: true
    modes:
      - strong_read_through_after_write_when_required
      - eventual_with_staleness_bound
      - no_cache_for_mutation_sensitive_path
    stale_read_header_or_trace_attribute_required_when_serving_stale: true
  invalidation:
    mutation_invalidation_required: true
    event_driven_invalidation_allowed: true
    manual_purge_runbook_required: true
    bulk_purge_rate_limit_required: true
protection:
  penetration:
    negative_cache_required_for_repeated_absent_keys: true
    bloom_or_guard_filter_required_for_large_keyspace: owner_defined
    evidence: penetration_test_result
  breakdown:
    singleflight_or_request_collapse_required: true
    early_refresh_or_lock_required_for_hot_keys: owner_defined
    evidence: hot_key_test_result
  avalanche:
    ttl_jitter_required: true
    bulk_expiry_forbidden_without_refresh_plan: true
    evidence: expiry_spread_report
  stampede:
    concurrency_limit_required: true
    remote_cache_timeout_required: true
    fallback_must_not_hide_stale_or_partial_data: true
observability:
  metrics_required:
    - roze_cache_requests_total
    - roze_cache_hit_ratio
    - roze_cache_latency_seconds
    - roze_cache_errors_total
    - roze_singleflight_collapses_total
  labels:
    - service
    - boundary
    - cache_name
    - operation
    - result
  unbounded_key_label_forbidden: true
  alerts:
    - cache_hit_ratio_drop
    - cache_error_rate_high
    - remote_cache_latency_high
    - hot_key_collapse_spike
tests:
  - test: cache_boundary
    probes:
      - {read_probe}
      - {mutation_probe}
    pass:
      - every_cached_path_declares_key_ttl_owner_and_consistency
      - every_mutation_declares_invalidation_or_no_cache_impact
      - raw_secret_or_unbounded_input_is_not_used_as_key
    evidence:
      - cache_policy_review
      - key_ttl_table

  - test: penetration_breakdown_avalanche
    pass:
      - repeated_absent_key_does_not_hit_backend_unbounded
      - hot_key_collapse_or_singleflight_is_observed
      - ttl_jitter_spreads_expiry
      - remote_cache_timeout_does_not_exhaust_request_budget
    evidence:
      - penetration_test_result
      - hot_key_test_result
      - expiry_spread_report
      - timeout_trace_sample

  - test: invalidation_consistency
    pass:
      - write_updates_or_invalidates_affected_keys
      - stale_read_policy_is_visible_to_client_or_trace
      - manual_purge_runbook_is_tested
      - event_invalidation_is_idempotent_when_used
    evidence:
      - invalidation_test_result
      - stale_read_sample
      - purge_runbook_output

  - test: cache_observability
    pass:
      - hit_miss_error_latency_metrics_exported
      - cache_key_not_used_as_metric_label
      - singleflight_collapse_metric_available_when_used
      - alerts_attached_to_dashboard_or_runbook
    evidence:
      - cache_metric_sample
      - cardinality_report
      - alert_review
promotion_required:
  cache_boundary_passed: true
  penetration_breakdown_avalanche_passed: true
  invalidation_consistency_passed: true
  cache_observability_passed: true
  owner_signoff: required
blocking_findings:
  - cached_path_without_ttl_or_owner
  - cache_key_contains_secret_or_unbounded_input
  - mutation_without_cache_invalidation_policy
  - hot_key_without_singleflight_or_collapse
  - ttl_without_jitter_for_large_keyset
  - cache_metric_uses_raw_key_label
  - stale_data_served_without_declared_policy
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        read_probe = read_probe,
        mutation_probe = mutation_probe,
    )
}

fn data_access_governance_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };
    let read_probe = match kind {
        ProjectKind::Rest => {
            "representative_http_query_declares_data_access_policy_or_no_persistence"
        }
        ProjectKind::Rpc => {
            "representative_rpc_query_declares_data_access_policy_or_no_persistence"
        }
    };
    let mutation_probe = match kind {
        ProjectKind::Rest => "representative_http_mutation_declares_write_policy_or_no_persistence",
        ProjectKind::Rpc => "representative_rpc_mutation_declares_write_policy_or_no_persistence",
    };

    format!(
        r#"# Generated by rozectl. Required when generated services access databases or search stores.
service: {name}
boundary: {boundary}
endpoint_count: {endpoint_count}
mode: data_access_governance
persistence_boundary:
  declared_or_no_persistence_required: true
  allowed_stores:
    - sql
    - mongo
    - search
    - cache_as_read_model
  app_owned_queries_live_outside_generated_transport: true
query_policy:
  deadlines:
    required: true
    derived_from_request_or_call_deadline: true
    database_timeout_must_be_less_than_transport_timeout: true
  connection_pool:
    max_connections_required: true
    acquire_timeout_required: true
    idle_timeout_required: true
    pool_saturation_alert_required: true
  result_size:
    pagination_required_for_lists: true
    max_page_size_required: true
    unbounded_select_forbidden: true
    streaming_or_cursor_required_for_large_exports: true
  slow_query_budget:
    required: true
    p95_budget_owner_defined: true
    p99_budget_owner_defined: true
    explain_plan_required_for_hot_queries: true
  index_review:
    required_for_filters_sorts_and_joins: true
    missing_index_exception_requires_owner_signoff: true
    index_bloat_review_required_for_broad_production: true
write_policy:
  transaction_boundary_required_for_multi_statement_write: true
  idempotency_required_for_retryable_write: true
  optimistic_or_pessimistic_locking_policy_required_when_conflict_possible: true
  outbox_or_dtm_required_for_write_plus_event: true
  write_timeout_required: true
read_write_split:
  single_primary_allowed: true
  read_replica_allowed: true
  stale_read_policy_required_when_replica_used: true
  read_after_write_policy_required: true
n_plus_one_protection:
  required: true
  batching_or_join_plan_required_for_collection_expansion: true
  per_request_query_count_budget_required: true
  query_count_trace_attribute_required: true
security:
  tenant_filter_required_when_multi_tenant: true
  row_level_policy_or_repository_guard_required: owner_defined
  raw_sql_review_required: true
  pii_projection_review_required: true
observability:
  metrics_required:
    - roze_data_queries_total
    - roze_data_query_duration_seconds
    - roze_data_pool_acquire_seconds
    - roze_data_pool_in_use
    - roze_data_slow_queries_total
  labels:
    - service
    - boundary
    - store
    - operation
    - result
  raw_sql_or_bind_values_as_labels_forbidden: true
  traces:
    db_span_required: true
    query_name_required: true
    row_count_or_page_size_attribute_required: true
tests:
  - test: persistence_boundary
    probes:
      - {read_probe}
      - {mutation_probe}
    pass:
      - every_data_access_path_declares_store_or_no_persistence
      - generated_transport_does_not_hide_application_owned_query
      - tenant_or_permission_guard_is_declared_when_required
    evidence:
      - data_access_policy_review
      - repository_or_query_inventory

  - test: query_deadline_pool
    pass:
      - database_timeout_fires_before_transport_timeout
      - pool_acquire_timeout_is_observed
      - pool_saturation_alert_query_is_defined
      - cancellation_stops_expensive_query_or_marks_owner_exception
    evidence:
      - timeout_trace_sample
      - pool_saturation_sample
      - cancellation_test_result

  - test: slow_query_index_pagination
    pass:
      - hot_query_has_explain_plan_or_owner_exception
      - list_endpoint_or_method_has_page_limit
      - sort_filter_fields_have_index_review
      - unbounded_scan_is_absent_or_blocked
    evidence:
      - slow_query_report
      - explain_plan_sample
      - index_review
      - pagination_test_result

  - test: n_plus_one_and_write_policy
    pass:
      - collection_expansion_has_query_count_budget
      - multi_statement_write_has_transaction_boundary
      - retryable_write_has_idempotency_policy
      - write_plus_event_uses_outbox_or_dtm_or_declares_no_event
    evidence:
      - query_count_trace
      - transaction_test_result
      - idempotency_test_report
promotion_required:
  persistence_boundary_passed: true
  query_deadline_pool_passed: true
  slow_query_index_pagination_passed: true
  n_plus_one_write_policy_passed: true
  owner_signoff: required
blocking_findings:
  - data_access_without_timeout_or_deadline
  - unbounded_query_result
  - list_without_page_limit
  - hot_query_without_index_or_explain_review
  - n_plus_one_without_query_count_budget
  - pool_without_saturation_alert
  - multi_statement_write_without_transaction
  - raw_sql_without_review
"#,
        name = spec.service,
        boundary = boundary,
        endpoint_count = endpoint_count,
        read_probe = read_probe,
        mutation_probe = mutation_probe,
    )
}

fn interface_governance_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    use std::fmt::Write as _;

    let boundary = match kind {
        ProjectKind::Rest => "rest",
        ProjectKind::Rpc => "rpc",
    };
    let endpoint_count = match kind {
        ProjectKind::Rest => spec.rest_routes.len(),
        ProjectKind::Rpc => spec.rpc_methods.len(),
    };

    let mut out = String::new();
    writeln!(
        &mut out,
        "# Generated by rozectl. Required when generated service interfaces are exposed."
    )
    .unwrap();
    writeln!(&mut out, "service: {}", spec.service).unwrap();
    writeln!(&mut out, "boundary: {boundary}").unwrap();
    writeln!(&mut out, "endpoint_count: {endpoint_count}").unwrap();
    writeln!(&mut out, "mode: interface_governance").unwrap();
    writeln!(&mut out, "source_contract: generated_from_idl").unwrap();

    match kind {
        ProjectKind::Rest => {
            writeln!(&mut out, "framework_endpoints:").unwrap();
            for (name, method, path, evidence) in [
                (
                    "liveness",
                    "GET",
                    rest::full_route_path(spec, "/healthz"),
                    "probe_returns_probe_report",
                ),
                (
                    "readiness",
                    "GET",
                    rest::full_route_path(spec, "/readyz"),
                    "drain_changes_readiness",
                ),
                (
                    "startup",
                    "GET",
                    rest::full_route_path(spec, "/startupz"),
                    "startup_state_reported",
                ),
                (
                    "metrics",
                    "GET",
                    rest::full_route_path(spec, "/metrics"),
                    "prometheus_scrapeable",
                ),
                (
                    "openapi",
                    "GET",
                    rest::full_route_path(spec, "/openapi.json"),
                    "openapi_contains_business_and_framework_interfaces",
                ),
                (
                    "report_export",
                    "POST",
                    rest::full_route_path(spec, "/reports/exports"),
                    "smoke_export_request_returns_typed_response",
                ),
                (
                    "chart_query",
                    "POST",
                    rest::full_route_path(spec, "/charts/query"),
                    "smoke_chart_query_returns_typed_series_response",
                ),
            ] {
                writeln!(&mut out, "  - name: {name}").unwrap();
                writeln!(&mut out, "    method: {method}").unwrap();
                writeln!(&mut out, "    path: {path}").unwrap();
                writeln!(&mut out, "    owner: framework").unwrap();
                writeln!(&mut out, "    evidence: {evidence}").unwrap();
            }

            writeln!(&mut out, "business_endpoints:").unwrap();
            for route in &spec.rest_routes {
                writeln!(&mut out, "  - method: {}", http_method_name(&route.method)).unwrap();
                writeln!(
                    &mut out,
                    "    path: {}",
                    rest::full_route_path_for_route(spec, route)
                )
                .unwrap();
                writeln!(&mut out, "    request: {}", route.request).unwrap();
                writeln!(&mut out, "    response: {}", route.response).unwrap();
                writeln!(
                    &mut out,
                    "    handler: {}",
                    route
                        .handler
                        .as_deref()
                        .unwrap_or("generated_from_method_path")
                )
                .unwrap();
                writeln!(&mut out, "    owner: application_logic").unwrap();
                writeln!(&mut out, "    generated_boundary: route_handler_logic").unwrap();
            }

            writeln!(&mut out, "required_smoke:").unwrap();
            writeln!(&mut out, "  framework:").unwrap();
            for test in [
                "smoke_framework_healthz",
                "smoke_framework_readyz",
                "smoke_framework_startupz",
                "smoke_framework_metrics",
                "smoke_framework_openapi",
                "smoke_framework_report_export",
                "smoke_framework_chart_query",
            ] {
                writeln!(&mut out, "    - {test}").unwrap();
            }
            writeln!(&mut out, "  business_routes: generated_from_api_contract").unwrap();
        }
        ProjectKind::Rpc => {
            writeln!(&mut out, "rpc_methods:").unwrap();
            for method in &spec.rpc_methods {
                writeln!(&mut out, "  - name: {}", method.name).unwrap();
                writeln!(&mut out, "    request: {}", method.request).unwrap();
                writeln!(&mut out, "    response: {}", method.response).unwrap();
                writeln!(&mut out, "    owner: application_logic").unwrap();
                writeln!(
                    &mut out,
                    "    generated_boundary: tonic_server_client_adapter"
                )
                .unwrap();
            }
            writeln!(&mut out, "required_smoke:").unwrap();
            writeln!(&mut out, "  lifecycle: startup_readiness_metrics").unwrap();
            writeln!(&mut out, "  representative_rpc_call: required").unwrap();
            writeln!(&mut out, "  client_deadline_and_cancel: required").unwrap();
        }
    }

    writeln!(&mut out, "policy:").unwrap();
    writeln!(&mut out, "  compatibility_required: true").unwrap();
    writeln!(&mut out, "  versioning_required: true").unwrap();
    writeln!(
        &mut out,
        "  request_response_contract_review_required: true"
    )
    .unwrap();
    writeln!(&mut out, "  breaking_change_requires_owner_approval: true").unwrap();
    writeln!(
        &mut out,
        "  generated_openapi_or_proto_source_of_truth: true"
    )
    .unwrap();
    writeln!(&mut out, "  public_error_contract_required: true").unwrap();
    writeln!(&mut out, "  authn_authz_boundary_required: true").unwrap();
    writeln!(
        &mut out,
        "  idempotency_review_required_for_mutations: true"
    )
    .unwrap();
    writeln!(&mut out, "  pagination_required_for_list_endpoints: true").unwrap();
    writeln!(&mut out, "  deprecation_window_required: true").unwrap();
    writeln!(&mut out, "governance_requirements:").unwrap();
    writeln!(&mut out, "  timeout: required").unwrap();
    writeln!(&mut out, "  rate_limit: required").unwrap();
    writeln!(&mut out, "  circuit_breaker: required").unwrap();
    writeln!(&mut out, "  load_shedding: required").unwrap();
    writeln!(&mut out, "  retry_budget: required").unwrap();
    writeln!(&mut out, "  deadline_propagation: required").unwrap();
    writeln!(&mut out, "  auth_projection: required_or_declared_not_used").unwrap();
    writeln!(&mut out, "  typed_error_projection: required").unwrap();
    writeln!(
        &mut out,
        "  observability_labels: bounded_method_route_status"
    )
    .unwrap();
    writeln!(&mut out, "  trace_context: propagated").unwrap();
    writeln!(&mut out, "evidence_required:").unwrap();
    writeln!(&mut out, "  contract_diff: true").unwrap();
    writeln!(&mut out, "  compatibility_test: true").unwrap();
    writeln!(&mut out, "  framework_smoke: true").unwrap();
    writeln!(&mut out, "  auth_boundary_review: true").unwrap();
    writeln!(&mut out, "  error_mapping_review: true").unwrap();
    writeln!(&mut out, "  owner_signoff: required").unwrap();
    writeln!(&mut out, "blocking_findings:").unwrap();
    writeln!(&mut out, "  - undocumented_interface_change").unwrap();
    writeln!(&mut out, "  - breaking_change_without_version_or_exception").unwrap();
    writeln!(&mut out, "  - missing_auth_boundary").unwrap();
    writeln!(&mut out, "  - mutation_without_idempotency_review").unwrap();
    writeln!(&mut out, "  - list_endpoint_without_pagination_or_limit").unwrap();
    writeln!(&mut out, "  - endpoint_missing_smoke_test").unwrap();
    writeln!(&mut out, "  - openapi_or_proto_missing_interface").unwrap();
    writeln!(&mut out, "  - handler_bypasses_timeout_or_deadline").unwrap();
    writeln!(&mut out, "  - unbounded_label_cardinality").unwrap();
    writeln!(&mut out, "  - error_contract_mismatch").unwrap();
    out
}

const LEGACY_RPC_BUILD: &str = r#"fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    std::env::set_var("PROTOC", protoc);

    roze_grpc::build::compile(&["proto/service.proto"], &["proto"])?;

    println!("cargo:rerun-if-changed=proto/service.proto");
    Ok(())
}
"#;

fn build_rs() -> String {
    r#"fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    std::env::set_var("PROTOC", protoc);

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&["proto/service.proto"], &["proto"])?;

    println!("cargo:rerun-if-changed=proto/service.proto");
    Ok(())
}
"#
    .to_string()
}

fn config_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    let governance_routes = governance_routes_yaml(spec, kind);
    let auth_public_routes = auth_public_routes_yaml(spec);
    match kind {
        ProjectKind::Rest => format!(
            r#"name: {}
profile: development # development, test, production
logging:
  enabled: true
  level: info
  format: text # use json for container deployments
  stdout: true
  ansi: true # disable for non-interactive runtimes
  target: true
rest:
  addr: 127.0.0.1:3000
  register: false
  # Inject ConnectInfo<SocketAddr>; required for trusted proxy client IP policy.
  connect_info: true
  middlewares:
    recover: true
    trace: true
    stat: true
    prometheus: true
    cors: true
    # cors_config:
    #   allow_origins: ["*"]
    #   allow_methods: ["GET", "POST", "PUT", "PATCH", "DELETE"]
    #   allow_headers: ["authorization", "content-type", "x-request-id", "x-trace-id"]
    #   expose_headers: ["x-request-id", "x-trace-id"]
    #   allow_credentials: false
    #   max_age_seconds: 3600
    timeout: true
    # max_conns: 1000
    # shedding:
    #   concurrency: 1000
    #   window_ms: 1000
    #   min_samples: 100
    #   max_avg_latency_ms: 500
    #   max_failure_ratio_per_mille: 500
    #   cool_down_ms: 1000
    # gunzip: true
    # request_body_limit_bytes: 2097152
    # Routes may be written as "/path", "GET /path", or "/prefix/*".
    auth_public_routes: {}
    # Enable only when direct client access is blocked by a trusted proxy.
    trust_forwarded_identity_headers: false
    # Forwarding headers are ignored unless the TCP peer matches one of these CIDRs.
    trusted_proxy_cidrs: []
registry:
  kind: memory
  endpoints: []
  # prefix: /roze/services
  # ttl_seconds: 10
  # renew_interval_secs: 3
  # user: roze
  # pass: env://ROZE_REGISTRY_PASSWORD
  # ca_cert_file: certs/etcd-ca.pem
  # cert_file: certs/etcd-client.pem
  # cert_key_file: certs/etcd-client.key
  # insecure_skip_verify: false
governance:
  timeout_ms: 5000
  rate_limiter:
    store: auto # explicit redis_url, then cache.url, otherwise development memory
    # redis_url: env://REDIS_URL # overrides cache.url
    key_prefix: roze:rate-limit:v1
    # namespace defaults to the service profile; override for shared Redis deployments
    timeout_ms: 100
    unavailable_policy: fail-closed # fail-open or fail-closed
  rate_limit:
    burst: 100
    refill_ms: 10
    key:
      dimensions: [route]
      # dimensions may include route, client_ip, subject, tenant
      # headers: [x-api-key]
      missing: reject
  breaker:
    failure_threshold: 5
    reset_timeout_ms: 30000
  shedding:
    concurrency: 1000
    window_ms: 1000
    min_samples: 100
    max_avg_latency_ms: 500
    max_failure_ratio_per_mille: 500
    cool_down_ms: 1000
  fallback:
    enabled: false
    status: 503
    body:
      code: 503
      message: degraded
    headers:
      x-roze-fallback: governance
  routes:
{}
# rpc_client:
#   endpoints: ["127.0.0.1:4000"]
#   # target: dns:///user.rpc
#   # app: app-name
#   # token: env://ROZE_RPC_TOKEN
#   # non_block: false
#   timeout_ms: 2000
#   keepalive_time_secs: 20
#   balancer: power_of_two_choices # first_available, round_robin, weighted_round_robin, power_of_two_choices, health_aware
#   middlewares:
#     trace: true
#     recover: true
#     stat: true
#     prometheus: true
#     breaker: true
# database:
#   mode: direct # direct, proxy, or sharded
#   url: env://DATABASE_URL
# cache:
#   url: env://REDIS_URL
#   namespace: {}
# idempotency:
#   store: auto # auto, memory, redis
#   key_prefix: roze:idempotency:v1
#   record_ttl_millis: 86400000
#   unavailable_policy: fail_fast # fail_fast, fail_closed
# nats:
#   servers: ["127.0.0.1:4222"]
#   client_name: {}
#   subject_prefix: {}
#   jetstream:
#     stream: ROZE
#     subjects: ["{}.*"]
#     durable: {}
# outbox:
#   enabled: true
#   store: auto # auto, memory, sql
#   table: roze_outbox
#   max_attempts: 16
#   migrate: true
#   batch_size: 100
#   interval_ms: 1000
#   max_idle_interval_ms: 5000
# auth:
#   jwt_keys:
#     - id: "2026-07"
#       secret: env://ROZE_JWT_SECRET
#   jwt_active_key_id: "2026-07"
#   jwt_issuer: {}
#   jwt_audience: {}
#   jwt_expiration_secs: 86400
#   jwt_clock_skew_secs: 30
# telemetry:
#   name: {}
#   endpoint: http://127.0.0.1:4317
#   sampler: 1.0
#   batcher: otlpgrpc # otlpgrpc or otlphttp
"#,
            spec.service,
            auth_public_routes,
            governance_routes,
            spec.service,
            spec.service,
            spec.service,
            spec.service,
            spec.service,
            spec.service,
            spec.service,
            spec.service
        ),
        ProjectKind::Rpc => format!(
            r#"name: {}
profile: development # development, test, production
logging:
  enabled: true
  level: info
  format: text # use json for container deployments
  stdout: true
  ansi: true # disable for non-interactive runtimes
  target: true
rpc:
  addr: 127.0.0.1:4000
  # advertise_addr: 127.0.0.1:4000
registry:
  kind: memory
  endpoints: []
  # prefix: /roze/services
  # ttl_seconds: 10
  # renew_interval_secs: 3
  # user: roze
  # pass: env://ROZE_REGISTRY_PASSWORD
  # ca_cert_file: certs/etcd-ca.pem
  # cert_file: certs/etcd-client.pem
  # cert_key_file: certs/etcd-client.key
  # insecure_skip_verify: false
governance:
  timeout_ms: 5000
  rate_limiter:
    store: auto # explicit redis_url, then cache.url, otherwise development memory
    # redis_url: env://REDIS_URL # overrides cache.url
    key_prefix: roze:rate-limit:v1
    # namespace defaults to the service profile; override for shared Redis deployments
    timeout_ms: 100
    unavailable_policy: fail-closed # fail-open or fail-closed
  rate_limit:
    burst: 100
    refill_ms: 10
    key:
      dimensions: [route]
      # dimensions may include route, subject, tenant
      # headers names resolve from propagated RPC metadata
      missing: reject
  breaker:
    failure_threshold: 5
    reset_timeout_ms: 30000
  shedding:
    concurrency: 1000
    window_ms: 1000
    min_samples: 100
    max_avg_latency_ms: 500
    max_failure_ratio_per_mille: 500
    cool_down_ms: 1000
  fallback:
    enabled: false
    status: 503
    body:
      code: 503
      message: degraded
    headers:
      x-roze-fallback: governance
  routes:
{}
# database:
#   mode: direct # direct, proxy, or sharded
#   url: env://DATABASE_URL
#   # policy: round-robin # round-robin or random
#   # replicas:
#   #   - env://DATABASE_REPLICA_URL
# mongo:
#   url: mongodb://127.0.0.1:27017
#   database: {}
# rpc_client:
#   endpoints: ["127.0.0.1:4000"]
#   # target: dns:///user.rpc
#   # app: app-name
#   # token: env://ROZE_RPC_TOKEN
#   # non_block: false
#   timeout_ms: 2000
#   keepalive_time_secs: 20
#   balancer: power_of_two_choices # first_available, round_robin, weighted_round_robin, power_of_two_choices, health_aware
#   middlewares:
#     trace: true
#     recover: true
#     stat: true
#     prometheus: true
#     breaker: true
# cache:
#   url: env://REDIS_URL
#   namespace: {}
# idempotency:
#   store: auto # auto, memory, redis
#   key_prefix: roze:idempotency:v1
#   record_ttl_millis: 86400000
#   unavailable_policy: fail_fast # fail_fast, fail_closed
# nats:
#   servers: ["127.0.0.1:4222"]
#   client_name: {}
#   subject_prefix: {}
#   jetstream:
#     stream: ROZE
#     subjects: ["{}.*"]
#     durable: {}
# outbox:
#   enabled: true
#   store: auto # auto, memory, sql
#   table: roze_outbox
#   max_attempts: 16
#   migrate: true
#   batch_size: 100
#   interval_ms: 1000
#   max_idle_interval_ms: 5000
# auth:
#   jwt_keys:
#     - id: "2026-07"
#       secret: env://ROZE_JWT_SECRET
#   jwt_active_key_id: "2026-07"
#   jwt_issuer: {}
#   jwt_audience: {}
#   jwt_expiration_secs: 86400
#   jwt_clock_skew_secs: 30
# telemetry:
#   name: {}
#   endpoint: http://127.0.0.1:4317
#   sampler: 1.0
#   batcher: otlpgrpc # otlpgrpc or otlphttp
"#,
            spec.service,
            governance_routes,
            spec.service,
            spec.service,
            spec.service,
            spec.service,
            spec.service,
            spec.service,
            spec.service,
            spec.service,
            spec.service
        ),
    }
}

fn auth_public_routes_yaml(spec: &ApiSpec) -> String {
    let mut routes = ["/healthz", "/readyz", "/startupz", "/metrics"]
        .into_iter()
        .map(|path| rest::full_route_path(spec, path))
        .collect::<BTreeSet<_>>();
    for (path, _) in rest::PROBES {
        if !routes.contains(path) {
            routes.insert(format!("GET {path}"));
        }
    }
    routes.extend(
        spec.rest_routes
            .iter()
            .filter(|route| route.websocket)
            .map(|route| format!("GET {}", rest::full_route_path_for_route(spec, route))),
    );
    format!(
        "[{}]",
        routes
            .into_iter()
            .map(|route| format!("{route:?}"))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

fn governance_routes_yaml(spec: &ApiSpec, kind: ProjectKind) -> String {
    use std::fmt::Write as _;

    let mut out = String::new();
    match kind {
        ProjectKind::Rest => {
            for route in &spec.rest_routes {
                let key = rest_governance_key(route);
                let retry_attempts = match route.method {
                    HttpMethod::Get | HttpMethod::Head => 2,
                    HttpMethod::Post | HttpMethod::Put | HttpMethod::Patch | HttpMethod::Delete => {
                        1
                    }
                };
                writeln!(&mut out, "    {key}:").unwrap();
                writeln!(&mut out, "      timeout_ms: 5000").unwrap();
                writeln!(&mut out, "      retry:").unwrap();
                writeln!(&mut out, "        max_attempts: {retry_attempts}").unwrap();
                writeln!(&mut out, "        backoff_ms: 50").unwrap();
                writeln!(&mut out, "        max_backoff_ms: 500").unwrap();
                writeln!(&mut out, "        budget_percent: 10").unwrap();
                writeln!(&mut out, "      rate_limit:").unwrap();
                writeln!(&mut out, "        burst: 100").unwrap();
                writeln!(&mut out, "        refill_ms: 10").unwrap();
                writeln!(&mut out, "      breaker:").unwrap();
                writeln!(&mut out, "        failure_threshold: 5").unwrap();
                writeln!(&mut out, "        reset_timeout_ms: 30000").unwrap();
                writeln!(&mut out, "      shedding:").unwrap();
                writeln!(&mut out, "        concurrency: 100").unwrap();
                writeln!(&mut out, "        window_ms: 1000").unwrap();
                writeln!(&mut out, "        min_samples: 100").unwrap();
                writeln!(&mut out, "        max_avg_latency_ms: 500").unwrap();
                writeln!(&mut out, "        max_failure_ratio_per_mille: 500").unwrap();
                writeln!(&mut out, "        cool_down_ms: 1000").unwrap();
                writeln!(&mut out, "      fallback:").unwrap();
                writeln!(&mut out, "        enabled: false").unwrap();
                writeln!(&mut out, "        status: 503").unwrap();
                writeln!(&mut out, "        body:").unwrap();
                writeln!(&mut out, "          code: 503").unwrap();
                writeln!(&mut out, "          message: degraded").unwrap();
                writeln!(&mut out, "        headers:").unwrap();
                writeln!(&mut out, "          x-roze-fallback: route").unwrap();
            }
        }
        ProjectKind::Rpc => {
            for method in &spec.rpc_methods {
                writeln!(&mut out, "    {}:", method.name).unwrap();
                writeln!(&mut out, "      timeout_ms: 5000").unwrap();
                writeln!(&mut out, "      retry:").unwrap();
                writeln!(&mut out, "        max_attempts: 2").unwrap();
                writeln!(&mut out, "        backoff_ms: 50").unwrap();
                writeln!(&mut out, "        max_backoff_ms: 500").unwrap();
                writeln!(&mut out, "        budget_percent: 10").unwrap();
                writeln!(&mut out, "      rate_limit:").unwrap();
                writeln!(&mut out, "        burst: 100").unwrap();
                writeln!(&mut out, "        refill_ms: 10").unwrap();
                writeln!(&mut out, "      breaker:").unwrap();
                writeln!(&mut out, "        failure_threshold: 5").unwrap();
                writeln!(&mut out, "        reset_timeout_ms: 30000").unwrap();
                writeln!(&mut out, "      shedding:").unwrap();
                writeln!(&mut out, "        concurrency: 100").unwrap();
                writeln!(&mut out, "        window_ms: 1000").unwrap();
                writeln!(&mut out, "        min_samples: 100").unwrap();
                writeln!(&mut out, "        max_avg_latency_ms: 500").unwrap();
                writeln!(&mut out, "        max_failure_ratio_per_mille: 500").unwrap();
                writeln!(&mut out, "        cool_down_ms: 1000").unwrap();
                writeln!(&mut out, "      fallback:").unwrap();
                writeln!(&mut out, "        enabled: false").unwrap();
                writeln!(&mut out, "        status: 503").unwrap();
                writeln!(&mut out, "        body:").unwrap();
                writeln!(&mut out, "          code: 503").unwrap();
                writeln!(&mut out, "          message: degraded").unwrap();
                writeln!(&mut out, "        headers:").unwrap();
                writeln!(&mut out, "          x-roze-fallback: method").unwrap();
            }
        }
    }
    if out.is_empty() {
        "    {}".to_string()
    } else {
        out.trim_end().to_string()
    }
}

fn rest_governance_key(route: &crate::parser::RestRoute) -> String {
    route
        .handler
        .as_deref()
        .map(to_snake_case)
        .unwrap_or_else(|| {
            to_snake_case(&rest::handler_name_for_openapi(&route.method, &route.path))
        })
}

fn api_template(service: &str) -> String {
    format!(
        r#"service {service} {{
    @server (
        prefix: /api
        group: {group}
    )
    post /{group}/login (LoginReq) returns (LoginResp)
}}

type LoginReq {{
    username: string `json:"username"`
    password: string `json:"password"`
}}

type LoginResp {{
    token: string
    expiresAt: u64
}}
"#,
        service = service,
        group = sanitize_group(service),
    )
}

fn rpc_template(service: &str) -> String {
    format!(
        r#"service {service} {{
    @server (
        group: {group}
    )
    rpc Get{pascal} (Get{pascal}Req) returns (Get{pascal}Resp)
}}

type Get{pascal}Req {{
    id: u64
}}

type Get{pascal}Resp {{
    id: u64
    name: string
}}
"#,
        service = service,
        group = sanitize_group(service),
        pascal = to_pascal_case(service),
    )
}

fn sanitize_group(service: &str) -> String {
    to_snake_case(service)
}

fn method_name(method: &crate::parser::HttpMethod) -> &'static str {
    match method {
        crate::parser::HttpMethod::Get => "GET",
        crate::parser::HttpMethod::Head => "HEAD",
        crate::parser::HttpMethod::Post => "POST",
        crate::parser::HttpMethod::Put => "PUT",
        crate::parser::HttpMethod::Patch => "PATCH",
        crate::parser::HttpMethod::Delete => "DELETE",
    }
}

fn register_workspace_member(out: &Path) -> anyhow::Result<()> {
    let Some(workspace_root) = find_parent_workspace_root(out)? else {
        return Ok(());
    };
    if workspace_excludes_path(&workspace_root, out)? {
        return Ok(());
    }
    let relative = out
        .strip_prefix(&workspace_root)
        .map(Path::to_path_buf)
        .unwrap_or_else(|_| out.to_path_buf());

    let relative = relative.to_string_lossy().replace('\\', "/");
    if relative.starts_with("../") || relative.starts_with('/') || relative.contains(":") {
        return Ok(());
    }

    let cargo_toml = workspace_root.join("Cargo.toml");
    let mut content = fs::read_to_string(&cargo_toml)
        .with_context(|| format!("failed to read {}", cargo_toml.display()))?;
    if content.contains(&format!(r#""{}""#, relative)) {
        return Ok(());
    }

    let marker = "members = [";
    let start = content
        .find(marker)
        .ok_or_else(|| anyhow::anyhow!("workspace members block not found"))?;
    let after = start + marker.len();
    let rest = &content[after..];
    let end = rest
        .find("]")
        .ok_or_else(|| anyhow::anyhow!("workspace members block not closed"))?;
    let insert_at = after + end;
    content.insert_str(insert_at, &format!("    \"{}\",\n", relative));
    fs::write(&cargo_toml, content)
        .with_context(|| format!("failed to update {}", cargo_toml.display()))?;
    Ok(())
}

fn workspace_excludes_path(workspace_root: &Path, out: &Path) -> anyhow::Result<bool> {
    let absolute_out = if out.is_absolute() {
        out.to_path_buf()
    } else {
        std::env::current_dir()?.join(out)
    };
    let relative = absolute_out
        .strip_prefix(workspace_root)
        .with_context(|| {
            format!(
                "{} is not inside Cargo workspace {}",
                absolute_out.display(),
                workspace_root.display()
            )
        })?
        .to_string_lossy()
        .replace('\\', "/");
    let manifest = workspace_root.join("Cargo.toml");
    let content = fs::read_to_string(&manifest)
        .with_context(|| format!("failed to read {}", manifest.display()))?;
    let document = content
        .parse::<toml_edit::DocumentMut>()
        .with_context(|| format!("failed to parse {}", manifest.display()))?;
    let excluded = document
        .get("workspace")
        .and_then(toml_edit::Item::as_table)
        .and_then(|workspace| workspace.get("exclude"))
        .and_then(toml_edit::Item::as_array)
        .is_some_and(|patterns| {
            patterns
                .iter()
                .filter_map(toml_edit::Value::as_str)
                .map(|path| {
                    path.trim()
                        .trim_start_matches("./")
                        .trim_end_matches(['/', '\\'])
                        .replace('\\', "/")
                })
                .any(|path| path == relative)
        });
    Ok(excluded)
}

pub(super) fn find_workspace_root(out: &Path) -> anyhow::Result<Option<PathBuf>> {
    let absolute_out = if out.is_absolute() {
        out.to_path_buf()
    } else {
        std::env::current_dir()?.join(out)
    };

    for directory in absolute_out.ancestors() {
        let manifest = directory.join("Cargo.toml");
        if !manifest.is_file() {
            continue;
        }
        let content = fs::read_to_string(&manifest)
            .with_context(|| format!("failed to read {}", manifest.display()))?;
        if content.lines().any(|line| line.trim() == "[workspace]") {
            return Ok(Some(directory.to_path_buf()));
        }
    }

    Ok(None)
}

fn find_parent_workspace_root(out: &Path) -> anyhow::Result<Option<PathBuf>> {
    let absolute_out = if out.is_absolute() {
        out.to_path_buf()
    } else {
        std::env::current_dir()?.join(out)
    };
    let Some(parent) = absolute_out.parent() else {
        return Ok(None);
    };
    find_workspace_root(parent)
}

fn config_rs() -> String {
    r#"#[path = "../application_config.rs"]
pub mod application_config;

pub type Config = roze_config::ServiceConfigWithApplication<application_config::ApplicationConfig>;

pub fn load(path: impl AsRef<std::path::Path>) -> Result<Config, config::ConfigError> {
    roze_config::load_service_with_application(path)
}
"#
    .to_string()
}

fn legacy_config_rs(loader: &str) -> String {
    format!(
        r#"pub type Config = roze_config::ServiceConfig;

pub fn load(path: impl AsRef<std::path::Path>) -> Result<Config, config::ConfigError> {{
    roze_config::{loader}(path)
}}
"#
    )
}

fn root_application_config_rs() -> String {
    r#"pub type Config = roze_config::ServiceConfigWithApplication<crate::application_config::ApplicationConfig>;

pub fn load(path: impl AsRef<std::path::Path>) -> Result<Config, config::ConfigError> {
    roze_config::load_service_with_application(path)
}
"#
    .to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConfigMigration {
    NotApplicable,
    Migrated,
    AlreadyCurrent,
    PreservedCustom,
}

fn migrate_legacy_config_module(out: &Path, mode: GenerateMode) -> anyhow::Result<ConfigMigration> {
    if mode != GenerateMode::Update {
        return Ok(ConfigMigration::NotApplicable);
    }
    let path = out.join("src/config/mod.rs");
    if !path.is_file() {
        return Ok(ConfigMigration::NotApplicable);
    }

    let source = fs::read_to_string(&path)
        .with_context(|| format!("failed to read legacy config module {}", path.display()))?;
    let normalized = source.replace("\r\n", "\n");
    let current = config_rs();
    if normalized == current {
        return Ok(ConfigMigration::AlreadyCurrent);
    }

    let recognized = [
        legacy_config_rs("load"),
        legacy_config_rs("load_service"),
        root_application_config_rs(),
    ];
    if recognized.contains(&normalized) {
        fs::write(&path, current)
            .with_context(|| format!("failed to migrate config module {}", path.display()))?;
        return Ok(ConfigMigration::Migrated);
    }

    eprintln!(
        "warning: preserving custom config module {}; migrate it to \
         roze_config::ServiceConfigWithApplication<application_config::ApplicationConfig> and \
         roze_config::load_service_with_application manually",
        path.display()
    );
    Ok(ConfigMigration::PreservedCustom)
}

fn application_config_rs() -> String {
    r#"use serde::Deserialize;

/// Application-owned typed configuration loaded from the top-level `application` section.
/// Secret references are resolved before deserialization and every field is redacted from Debug.
/// This file is preserved by `rozectl ... generate --update`.
#[derive(Clone, Default, Deserialize, veil::Redact)]
#[redact(all, fixed = 12)]
pub struct ApplicationConfig {
    /// Keeps always-on redaction valid before application fields are added.
    #[doc(hidden)]
    #[serde(skip)]
    pub _roze_redaction_marker: std::marker::PhantomData<()>,
}
"#
    .to_string()
}

fn migrate_legacy_application_hook(out: &Path, mode: GenerateMode) -> anyhow::Result<()> {
    if mode != GenerateMode::Update {
        return Ok(());
    }
    let path = out.join("src/application.rs");
    if !path.is_file() {
        return Ok(());
    }
    let mut source = fs::read_to_string(&path)
        .with_context(|| format!("failed to read legacy application hook {}", path.display()))?;
    let register_services =
        regex::Regex::new(r"(?m)^\s*(?:pub(?:\([^)]*\))?\s+)?fn\s+register_services\s*\(")
            .expect("valid register_services function pattern");
    if register_services.is_match(&source) {
        return Ok(());
    }

    if !source.ends_with('\n') {
        source.push('\n');
    }
    source.push_str(
        r#"
/// Registers application-owned workers and background services.
///
/// Every registered service shares Roze's shutdown signal and failure propagation.
pub fn register_services(
    group: &mut roze_service::ServiceGroup,
    ctx: &ServiceContext,
) -> anyhow::Result<()> {
    let _ = group;
    let _ = ctx;
    Ok(())
}
"#,
    );
    fs::write(&path, source)
        .with_context(|| format!("failed to migrate application hook {}", path.display()))
}

fn migrate_legacy_logic_prelude(
    module_path: &Path,
    prelude_path: &Path,
    generated_modules: &HashSet<String>,
    mode: GenerateMode,
) -> anyhow::Result<()> {
    if mode != GenerateMode::Update || prelude_path.exists() || !module_path.is_file() {
        return Ok(());
    }
    let source = fs::read_to_string(module_path).with_context(|| {
        format!(
            "failed to read legacy logic module {}",
            module_path.display()
        )
    })?;
    let module_dir = module_path
        .parent()
        .context("legacy logic module has no parent directory")?;
    let mut inside_generated_region = false;
    let mut custom_modules = HashSet::new();

    for line in source.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("// <roze:generated-") {
            inside_generated_region = true;
            continue;
        }
        if trimmed.starts_with("// </roze:generated-") {
            inside_generated_region = false;
            continue;
        }
        if inside_generated_region {
            continue;
        }
        let Some(module) = module_declaration_name(trimmed) else {
            continue;
        };
        if generated_modules.contains(module) {
            continue;
        }
        if module_dir.join(format!("{module}.rs")).is_file()
            || module_dir.join(module).join("mod.rs").is_file()
        {
            custom_modules.insert(module.to_string());
        }
    }

    if custom_modules.is_empty() {
        return Ok(());
    }

    let mut migrated = String::from(
        "// Application-owned logic declarations migrated by `rozectl ... generate --update`.\n",
    );
    inside_generated_region = false;
    for line in source.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("// <roze:generated-") {
            inside_generated_region = true;
            continue;
        }
        if trimmed.starts_with("// </roze:generated-") {
            inside_generated_region = false;
            continue;
        }
        if inside_generated_region {
            continue;
        }
        let is_custom_module =
            module_declaration_name(trimmed).is_some_and(|module| custom_modules.contains(module));
        let is_related_use = use_declaration(trimmed).is_some_and(|declaration| {
            custom_modules
                .iter()
                .any(|module| contains_rust_identifier(declaration, module))
        });
        if is_custom_module || is_related_use {
            migrated.push_str(line);
            migrated.push('\n');
        }
    }

    fs::write(prelude_path, migrated).with_context(|| {
        format!(
            "failed to migrate legacy logic declarations from {} to {}",
            module_path.display(),
            prelude_path.display()
        )
    })
}

fn module_declaration_name(line: &str) -> Option<&str> {
    let declaration = line.strip_suffix(';')?.trim();
    let mut tokens = declaration.split_whitespace();
    let first = tokens.next()?;
    let module = match first {
        "mod" => tokens.next()?,
        visibility if visibility == "pub" || visibility.starts_with("pub(") => {
            if tokens.next()? != "mod" {
                return None;
            }
            tokens.next()?
        }
        _ => return None,
    };
    if tokens.next().is_none()
        && !module.is_empty()
        && module
            .chars()
            .all(|character| character == '_' || character.is_ascii_alphanumeric())
    {
        Some(module)
    } else {
        None
    }
}

fn use_declaration(line: &str) -> Option<&str> {
    let declaration = line.strip_suffix(';')?.trim();
    declaration
        .strip_prefix("use ")
        .or_else(|| declaration.strip_prefix("pub use "))
        .or_else(|| {
            declaration
                .strip_prefix("pub(")?
                .split_once(") use ")
                .map(|(_, declaration)| declaration)
        })
}

fn contains_rust_identifier(source: &str, identifier: &str) -> bool {
    source.match_indices(identifier).any(|(index, _)| {
        let before = source[..index].chars().next_back();
        let after = source[index + identifier.len()..].chars().next();
        !before.is_some_and(|character| character == '_' || character.is_ascii_alphanumeric())
            && !after.is_some_and(|character| character == '_' || character.is_ascii_alphanumeric())
    })
}

fn application_context_rs() -> String {
    r#"use crate::svc::ServiceContext;

/// Stable application-owned hook for attaching data sources and other resources.
///
/// This file is preserved by `rozectl ... generate --update`.
pub async fn configure_context(ctx: ServiceContext) -> anyhow::Result<ServiceContext> {
    Ok(ctx)
}

/// Registers application-owned workers and background services.
///
/// Every registered service shares Roze's shutdown signal and failure propagation.
/// This file and the hook body are preserved by `rozectl ... generate --update`.
pub fn register_services(
    group: &mut roze_service::ServiceGroup,
    ctx: &ServiceContext,
) -> anyhow::Result<()> {
    let _ = group;
    let _ = ctx;
    Ok(())
}
"#
    .to_string()
}

fn logic_prelude_rs() -> String {
    r#"// Application-owned logic prelude.
//
// Declare shared helper modules, imports, and re-exports in this file.
// Its contents are included at the `logic` module level.
// `rozectl ... generate --update` preserves it while rebuilding `logic/mod.rs`.
"#
    .to_string()
}

fn logic_group_prelude_rs(group: &str) -> String {
    format!(
        "// Application-owned `{group}` logic prelude.\n\
         //\n\
         // Declare group-local helper modules, imports, and re-exports in this file.\n\
         // Its contents are included at the `{group}` module level.\n\
         // `rozectl api generate --update` preserves it while rebuilding this group's `mod.rs`.\n"
    )
}

pub(super) fn field_is_optional(field: &crate::parser::Field) -> bool {
    field.wire_option("optional").is_some()
        || field.validate.as_deref().is_some_and(|rules| {
            rules
                .split(',')
                .map(str::trim)
                .any(|rule| matches!(rule, "optional" | "omitempty"))
        })
}

fn spec_uses_idempotency(spec: &ApiSpec) -> bool {
    let is_idempotency = |middleware: &String| {
        roze_middleware::BuiltInMiddleware::parse(middleware)
            == Some(roze_middleware::BuiltInMiddleware::Idempotency)
    };
    spec.server
        .iter()
        .flat_map(|server| &server.middlewares)
        .any(is_idempotency)
        || spec.rest_routes.iter().any(|route| {
            route.middlewares.iter().any(is_idempotency)
                || route
                    .server
                    .iter()
                    .flat_map(|server| &server.middlewares)
                    .any(is_idempotency)
        })
        || spec
            .rpc_methods
            .iter()
            .flat_map(|method| &method.middlewares)
            .any(is_idempotency)
}

fn rest_service_context_rs(rpc_clients: &[RpcClientBinding], uses_idempotency: bool) -> String {
    let mut out = r#"#![allow(dead_code)]

use std::sync::Arc;

use crate::config::Config;

const USES_IDEMPOTENCY: bool = __USES_IDEMPOTENCY__;

#[derive(Clone, Debug)]
pub struct ServiceContext {
    pub config: Config,
    pub health: roze_health::HealthRegistry,
    pub extensions: roze_service::ApplicationExtensions,
    pub db_connections: Option<roze_db::DatabaseConnections>,
    pub db_shards: Option<roze_db::ShardedDatabase>,
    pub cache: Option<roze_cache::RedisCache>,
    pub mq: Option<Arc<roze_nats::NatsJetStream>>,
    pub storage: Option<Arc<dyn roze_storage::ObjectStorage>>,
    pub report_source: Option<Arc<dyn roze_report::ReportDataSource>>,
    pub outbox: Arc<dyn roze_transaction::OutboxStore>,
    pub sql_outbox: Option<Arc<roze_transaction_sql::SqlOutboxStore>>,
    pub idempotency: Arc<dyn roze_middleware::IdempotencyStore>,
    pub rate_limiter: Arc<roze_rate_limit::RateLimiter>,
}

impl ServiceContext {
    pub async fn new(config: Config) -> anyhow::Result<Self> {
        let health = roze_health::HealthRegistry::new();
        let database_runtime = roze_db::connect_runtime_optional(config.database.as_ref()).await?;
        let db_connections = database_runtime
            .as_ref()
            .and_then(roze_db::DatabaseRuntime::direct)
            .cloned();
        let db_shards = database_runtime
            .as_ref()
            .and_then(roze_db::DatabaseRuntime::sharded)
            .cloned();
        let cache = match config.cache.as_ref() {
            Some(cache) => Some(
                roze_cache::RedisCache::connect(&roze_cache::CacheConfig {
                    url: cache.url.clone(),
                    cluster_urls: cache.cluster_urls.clone(),
                    namespace: cache.namespace.clone(),
                    default_ttl_secs: cache.default_ttl_secs,
                })
                .await?,
            ),
            None => None,
        };
        let mq = match config.nats.as_ref() {
            Some(nats) => Some(Arc::new(roze_nats::NatsJetStream::connect(nats.clone()).await?)),
            None => None,
        };
        let storage = match config.storage.clone() {
            Some(storage) => Some(Arc::from(roze_storage::build_storage(storage)?)),
            None => None,
        };
        if let Some(database_runtime) = database_runtime.clone() {
            health.register_dependency("database", move || {
                let database_runtime = database_runtime.clone();
                async move { database_runtime.health_check().await.map_err(Into::into) }
            });
        }
        if let Some(cache) = cache.clone() {
            health.register_dependency("redis", move || {
                let cache = cache.clone();
                async move { cache.health_check().await }
            });
        }
        if let Some(mq) = mq.clone() {
            health.register_dependency("nats", move || {
                let mq = mq.clone();
                async move { mq.health_check().await }
            });
        }
        let (outbox, sql_outbox): (
            Arc<dyn roze_transaction::OutboxStore>,
            Option<Arc<roze_transaction_sql::SqlOutboxStore>>,
        ) = match config.outbox.as_ref().filter(|settings| settings.enabled) {
            Some(settings) => {
                let use_sql = match settings.store {
                    roze_config::OutboxStoreKind::Auto => db_connections.is_some(),
                    roze_config::OutboxStoreKind::Memory => false,
                    roze_config::OutboxStoreKind::Sql => true,
                };
                if use_sql {
                    let database = db_connections
                        .as_ref()
                        .map(|connections| connections.write().clone())
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "SQL outbox requires a direct/proxy database; sharded services \
                                 must install an application-routed OutboxStore explicitly"
                            )
                        })?;
                    let store = Arc::new(roze_transaction_sql::SqlOutboxStore::with_config(
                        database,
                        roze_transaction_sql::SqlOutboxConfig {
                            table: settings.table.clone(),
                            max_attempts: settings.max_attempts,
                        },
                    )?);
                    if settings.migrate {
                        store.migrate().await?;
                    }
                    (store.clone(), Some(store))
                } else {
                    if config.profile.is_production() {
                        anyhow::bail!(
                            "production services with outbox.enabled require a SQL outbox store"
                        );
                    }
                    tracing::warn!(
                        "in-memory outbox is process-local and intended only for development"
                    );
                    (Arc::new(roze_transaction::InMemoryOutbox::new()), None)
                }
            }
            None => (Arc::new(roze_transaction::InMemoryOutbox::new()), None),
        };
        let idempotency: Arc<dyn roze_middleware::IdempotencyStore> = {
            let settings = config.idempotency.clone().unwrap_or_default();
            let use_redis = match settings.store {
                roze_config::IdempotencyStoreKind::Auto => config.cache.is_some(),
                roze_config::IdempotencyStoreKind::Memory => false,
                roze_config::IdempotencyStoreKind::Redis => true,
            };
            if use_redis {
                let cache = config.cache.as_ref().ok_or_else(|| {
                    anyhow::anyhow!("Redis idempotency requires cache Redis topology configuration")
                })?;
                let mut store_config =
                    roze_middleware::RedisIdempotencyConfig::new(cache.url.clone());
                store_config.cluster_urls = cache.cluster_urls.clone();
                store_config.key_prefix = settings.key_prefix;
                store_config.record_ttl_millis = settings.record_ttl_millis;
                let store = roze_middleware::RedisIdempotencyStore::connect(store_config)?;
                if settings.unavailable_policy
                    == roze_config::IdempotencyUnavailablePolicy::FailFast
                {
                    store.health_check().await?;
                }
                let health_store = store.clone();
                health.register_dependency("idempotency:redis", move || {
                    let store = health_store.clone();
                    async move { store.health_check().await }
                });
                Arc::new(store)
            } else {
                if USES_IDEMPOTENCY && config.profile.is_production() {
                    anyhow::bail!(
                        "production services with idempotent routes require Redis idempotency"
                    );
                }
                if USES_IDEMPOTENCY {
                    tracing::warn!(
                        "in-memory idempotency is process-local and intended only for development"
                    );
                }
                Arc::new(roze_middleware::InMemoryIdempotencyStore::default())
            }
        };
        let rate_limiter_config = config.resolved_rate_limiter_config();
        let rate_limiter = Arc::new(roze_rate_limit::RateLimiter::from_config(
            &rate_limiter_config,
        )?);
        if config.profile.is_production()
            && config.governance.uses_rate_limit()
            && rate_limiter.store_kind() == roze_rate_limit::RateLimitStoreKind::Memory
        {
            anyhow::bail!(
                "production services with rate limiting require governance.rate_limiter.redis_url or cache.url"
            );
        }
        if rate_limiter.store_kind() == roze_rate_limit::RateLimitStoreKind::Redis {
            let health_limiter = rate_limiter.clone();
            health.register_dependency("rate-limit:redis", move || {
                let limiter = health_limiter.clone();
                async move { limiter.health_check().await }
            });
        }
        health.mark_ready();
        Ok(Self {
            config,
            health,
            extensions: roze_service::ApplicationExtensions::new(),
            db_connections,
            db_shards,
            cache,
            mq,
            storage,
            report_source: None,
            outbox,
            sql_outbox,
            idempotency,
            rate_limiter,
        })
    }

    pub fn read_db(&self) -> anyhow::Result<&roze_db::DatabaseConnection> {
        self.db_connections
            .as_ref()
            .map(|connections| connections.read())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "direct database connection is not configured; route sharded models explicitly"
                )
            })
    }

    pub fn write_db(&self) -> anyhow::Result<&roze_db::DatabaseConnection> {
        self.db_connections
            .as_ref()
            .map(|connections| connections.write())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "direct database connection is not configured; route sharded models explicitly"
                )
            })
    }

    pub fn sharded_db(&self) -> anyhow::Result<&roze_db::ShardedDatabase> {
        self.db_shards
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("sharded database topology is not configured"))
    }

    pub fn with_outbox_store(
        mut self,
        outbox: Arc<dyn roze_transaction::OutboxStore>,
    ) -> Self {
        self.outbox = outbox;
        self.sql_outbox = None;
        self
    }

    pub fn sql_outbox(
        &self,
    ) -> anyhow::Result<Arc<roze_transaction_sql::SqlOutboxStore>> {
        self.sql_outbox
            .clone()
            .ok_or_else(|| anyhow::anyhow!("SQL outbox is not configured"))
    }

    pub fn with_idempotency_store(
        mut self,
        idempotency: Arc<dyn roze_middleware::IdempotencyStore>,
    ) -> Self {
        self.idempotency = idempotency;
        self
    }

    pub fn with_rate_limiter(mut self, rate_limiter: Arc<roze_rate_limit::RateLimiter>) -> Self {
        self.rate_limiter = rate_limiter;
        self
    }

    pub fn with_storage(
        mut self,
        storage: Arc<dyn roze_storage::ObjectStorage>,
    ) -> Self {
        self.storage = Some(storage);
        self
    }

    pub fn storage(&self) -> anyhow::Result<Arc<dyn roze_storage::ObjectStorage>> {
        self.storage
            .clone()
            .ok_or_else(|| anyhow::anyhow!("object storage is not configured"))
    }

    pub fn with_report_source(
        mut self,
        report_source: Arc<dyn roze_report::ReportDataSource>,
    ) -> Self {
        self.report_source = Some(report_source);
        self
    }

    pub fn report_source(&self) -> anyhow::Result<Arc<dyn roze_report::ReportDataSource>> {
        self.report_source
            .clone()
            .ok_or_else(|| anyhow::anyhow!("report data source is not configured"))
    }

    pub async fn media_url(
        &self,
        key: &str,
        expires: std::time::Duration,
    ) -> anyhow::Result<roze_storage::MediaUrl> {
        roze_storage::resolve_media_url(self.storage()?.as_ref(), key, expires).await
    }

    pub fn jwt_config(&self) -> Option<roze_jwt::JwtConfig> {
        self.config.auth.as_ref().map(Into::into)
    }

    pub fn mq(&self) -> anyhow::Result<Arc<roze_nats::NatsJetStream>> {
        self.mq
            .clone()
            .ok_or_else(|| anyhow::anyhow!("nats jetstream is not configured"))
    }

    pub fn with_extension<T>(self, value: T) -> Self
    where
        T: Send + Sync + 'static,
    {
        self.extensions.insert(value);
        self
    }

    pub fn insert_extension<T>(&self, value: T) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.extensions.insert(value)
    }

    pub fn extension<T>(&self) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.extensions.get::<T>()
    }

    pub fn require_extension<T>(&self) -> anyhow::Result<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.extensions.require::<T>()
    }
"#
    .replace("__USES_IDEMPOTENCY__", &uses_idempotency.to_string());
    out.push_str("}\n");
    inject_rpc_clients_into_service_context(out, rpc_clients)
}

fn rpc_manifest_options(out: &Path) -> anyhow::Result<(bool, Option<String>)> {
    let manifest = fs::read_to_string(out.join("Cargo.toml"))?.parse::<toml_edit::DocumentMut>()?;
    let optional_mongo = manifest["dependencies"]["roze-mongo"]
        .get("optional")
        .and_then(toml_edit::Item::as_bool)
        == Some(true);
    let package = &manifest["package"];
    let shared = package
        .get("metadata")
        .and_then(|metadata| metadata.get("roze"))
        .and_then(|roze| roze.get("shared-rpc-modules"))
        .and_then(toml_edit::Item::as_bool)
        .unwrap_or(false);
    if !shared {
        return Ok((optional_mongo, None));
    }
    let name = manifest
        .get("lib")
        .and_then(|lib| lib.get("name"))
        .or_else(|| package.get("name"))
        .and_then(toml_edit::Item::as_str)
        .context("missing RPC library name")?
        .replace('-', "_");
    let ident = if is_rust_keyword(&name) {
        format!("r#{name}")
    } else {
        name
    };
    Ok((optional_mongo, Some(ident)))
}

fn rpc_service_context_rs(
    rpc_clients: &[RpcClientBinding],
    uses_idempotency: bool,
    optional_mongo: bool,
) -> String {
    let out = r#"#![allow(dead_code)]

use std::sync::Arc;

use crate::config::Config;

const USES_IDEMPOTENCY: bool = __USES_IDEMPOTENCY__;

#[derive(Clone, Debug)]
pub struct ServiceContext {
    pub config: Config,
    pub health: roze_health::HealthRegistry,
    pub extensions: roze_service::ApplicationExtensions,
    pub db_connections: Option<roze_db::DatabaseConnections>,
    pub db_shards: Option<roze_db::ShardedDatabase>,
    __MONGO_CFG__
    pub mongo: Option<roze_mongo::MongoDatabase>,
    pub cache: Option<roze_cache::RedisCache>,
    pub mq: Option<Arc<roze_nats::NatsJetStream>>,
    pub storage: Option<Arc<dyn roze_storage::ObjectStorage>>,
    pub report_source: Option<Arc<dyn roze_report::ReportDataSource>>,
    pub outbox: Arc<dyn roze_transaction::OutboxStore>,
    pub sql_outbox: Option<Arc<roze_transaction_sql::SqlOutboxStore>>,
    pub idempotency: Arc<dyn roze_middleware::IdempotencyStore>,
    pub rate_limiter: Arc<roze_rate_limit::RateLimiter>,
}

impl ServiceContext {
    pub async fn new(config: Config) -> anyhow::Result<Self> {
        let health = roze_health::HealthRegistry::new();
        let database_runtime = roze_db::connect_runtime_optional(config.database.as_ref()).await?;
        let db_connections = database_runtime
            .as_ref()
            .and_then(roze_db::DatabaseRuntime::direct)
            .cloned();
        let db_shards = database_runtime
            .as_ref()
            .and_then(roze_db::DatabaseRuntime::sharded)
            .cloned();
        __MONGO_GUARD__
        __MONGO_CFG__
        let mongo = roze_mongo::connect_optional(config.mongo.as_ref()).await?;
        let cache = match config.cache.as_ref() {
            Some(cache) => Some(
                roze_cache::RedisCache::connect(&roze_cache::CacheConfig {
                    url: cache.url.clone(),
                    cluster_urls: cache.cluster_urls.clone(),
                    namespace: cache.namespace.clone(),
                    default_ttl_secs: cache.default_ttl_secs,
                })
                .await?,
            ),
            None => None,
        };
        let mq = match config.nats.as_ref() {
            Some(nats) => Some(Arc::new(roze_nats::NatsJetStream::connect(nats.clone()).await?)),
            None => None,
        };
        let storage = match config.storage.clone() {
            Some(storage) => Some(Arc::from(roze_storage::build_storage(storage)?)),
            None => None,
        };
        if let Some(database_runtime) = database_runtime.clone() {
            health.register_dependency("database", move || {
                let database_runtime = database_runtime.clone();
                async move { database_runtime.health_check().await.map_err(Into::into) }
            });
        }
        __MONGO_CFG__
        if let Some(mongo) = mongo.clone() {
            health.register_dependency("mongo", move || {
                let mongo = mongo.clone();
                async move { mongo.health_check().await }
            });
        }
        if let Some(cache) = cache.clone() {
            health.register_dependency("redis", move || {
                let cache = cache.clone();
                async move { cache.health_check().await }
            });
        }
        if let Some(mq) = mq.clone() {
            health.register_dependency("nats", move || {
                let mq = mq.clone();
                async move { mq.health_check().await }
            });
        }
        let (outbox, sql_outbox): (
            Arc<dyn roze_transaction::OutboxStore>,
            Option<Arc<roze_transaction_sql::SqlOutboxStore>>,
        ) = match config.outbox.as_ref().filter(|settings| settings.enabled) {
            Some(settings) => {
                let use_sql = match settings.store {
                    roze_config::OutboxStoreKind::Auto => db_connections.is_some(),
                    roze_config::OutboxStoreKind::Memory => false,
                    roze_config::OutboxStoreKind::Sql => true,
                };
                if use_sql {
                    let database = db_connections
                        .as_ref()
                        .map(|connections| connections.write().clone())
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "SQL outbox requires a direct/proxy database; sharded services \
                                 must install an application-routed OutboxStore explicitly"
                            )
                        })?;
                    let store = Arc::new(roze_transaction_sql::SqlOutboxStore::with_config(
                        database,
                        roze_transaction_sql::SqlOutboxConfig {
                            table: settings.table.clone(),
                            max_attempts: settings.max_attempts,
                        },
                    )?);
                    if settings.migrate {
                        store.migrate().await?;
                    }
                    (store.clone(), Some(store))
                } else {
                    if config.profile.is_production() {
                        anyhow::bail!(
                            "production services with outbox.enabled require a SQL outbox store"
                        );
                    }
                    tracing::warn!(
                        "in-memory outbox is process-local and intended only for development"
                    );
                    (Arc::new(roze_transaction::InMemoryOutbox::new()), None)
                }
            }
            None => (Arc::new(roze_transaction::InMemoryOutbox::new()), None),
        };
        let idempotency: Arc<dyn roze_middleware::IdempotencyStore> = {
            let settings = config.idempotency.clone().unwrap_or_default();
            let use_redis = match settings.store {
                roze_config::IdempotencyStoreKind::Auto => config.cache.is_some(),
                roze_config::IdempotencyStoreKind::Memory => false,
                roze_config::IdempotencyStoreKind::Redis => true,
            };
            if use_redis {
                let cache = config.cache.as_ref().ok_or_else(|| {
                    anyhow::anyhow!("Redis idempotency requires cache Redis topology configuration")
                })?;
                let mut store_config =
                    roze_middleware::RedisIdempotencyConfig::new(cache.url.clone());
                store_config.cluster_urls = cache.cluster_urls.clone();
                store_config.key_prefix = settings.key_prefix;
                store_config.record_ttl_millis = settings.record_ttl_millis;
                let store = roze_middleware::RedisIdempotencyStore::connect(store_config)?;
                if settings.unavailable_policy
                    == roze_config::IdempotencyUnavailablePolicy::FailFast
                {
                    store.health_check().await?;
                }
                let health_store = store.clone();
                health.register_dependency("idempotency:redis", move || {
                    let store = health_store.clone();
                    async move { store.health_check().await }
                });
                Arc::new(store)
            } else {
                if USES_IDEMPOTENCY && config.profile.is_production() {
                    anyhow::bail!(
                        "production services with idempotent routes require Redis idempotency"
                    );
                }
                if USES_IDEMPOTENCY {
                    tracing::warn!(
                        "in-memory idempotency is process-local and intended only for development"
                    );
                }
                Arc::new(roze_middleware::InMemoryIdempotencyStore::default())
            }
        };
        let rate_limiter_config = config.resolved_rate_limiter_config();
        let rate_limiter = Arc::new(roze_rate_limit::RateLimiter::from_config(
            &rate_limiter_config,
        )?);
        if config.profile.is_production()
            && config.governance.uses_rate_limit()
            && rate_limiter.store_kind() == roze_rate_limit::RateLimitStoreKind::Memory
        {
            anyhow::bail!(
                "production services with rate limiting require governance.rate_limiter.redis_url or cache.url"
            );
        }
        if rate_limiter.store_kind() == roze_rate_limit::RateLimitStoreKind::Redis {
            let health_limiter = rate_limiter.clone();
            health.register_dependency("rate-limit:redis", move || {
                let limiter = health_limiter.clone();
                async move { limiter.health_check().await }
            });
        }
        health.mark_ready();
        Ok(Self {
            config,
            health,
            extensions: roze_service::ApplicationExtensions::new(),
            db_connections,
            db_shards,
            __MONGO_CFG__
            mongo,
            cache,
            mq,
            storage,
            report_source: None,
            outbox,
            sql_outbox,
            idempotency,
            rate_limiter,
        })
    }

    pub fn with_outbox_store(
        mut self,
        outbox: Arc<dyn roze_transaction::OutboxStore>,
    ) -> Self {
        self.outbox = outbox;
        self.sql_outbox = None;
        self
    }

    pub fn sql_outbox(
        &self,
    ) -> anyhow::Result<Arc<roze_transaction_sql::SqlOutboxStore>> {
        self.sql_outbox
            .clone()
            .ok_or_else(|| anyhow::anyhow!("SQL outbox is not configured"))
    }

    pub fn with_idempotency_store(
        mut self,
        idempotency: Arc<dyn roze_middleware::IdempotencyStore>,
    ) -> Self {
        self.idempotency = idempotency;
        self
    }

    pub fn with_rate_limiter(mut self, rate_limiter: Arc<roze_rate_limit::RateLimiter>) -> Self {
        self.rate_limiter = rate_limiter;
        self
    }

    pub fn with_storage(
        mut self,
        storage: Arc<dyn roze_storage::ObjectStorage>,
    ) -> Self {
        self.storage = Some(storage);
        self
    }

    pub fn storage(&self) -> anyhow::Result<Arc<dyn roze_storage::ObjectStorage>> {
        self.storage
            .clone()
            .ok_or_else(|| anyhow::anyhow!("object storage is not configured"))
    }

    pub fn with_report_source(
        mut self,
        report_source: Arc<dyn roze_report::ReportDataSource>,
    ) -> Self {
        self.report_source = Some(report_source);
        self
    }

    pub fn report_source(&self) -> anyhow::Result<Arc<dyn roze_report::ReportDataSource>> {
        self.report_source
            .clone()
            .ok_or_else(|| anyhow::anyhow!("report data source is not configured"))
    }

    pub async fn media_url(
        &self,
        key: &str,
        expires: std::time::Duration,
    ) -> anyhow::Result<roze_storage::MediaUrl> {
        roze_storage::resolve_media_url(self.storage()?.as_ref(), key, expires).await
    }

    pub fn read_db(&self) -> anyhow::Result<&roze_db::DatabaseConnection> {
        self.db_connections
            .as_ref()
            .map(|connections| connections.read())
            .ok_or_else(|| anyhow::anyhow!("database connection is not configured"))
    }

    pub fn write_db(&self) -> anyhow::Result<&roze_db::DatabaseConnection> {
        self.db_connections
            .as_ref()
            .map(|connections| connections.write())
            .ok_or_else(|| anyhow::anyhow!("database connection is not configured"))
    }

    pub fn sharded_db(&self) -> anyhow::Result<&roze_db::ShardedDatabase> {
        self.db_shards
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("sharded database topology is not configured"))
    }

    pub fn jwt_config(&self) -> Option<roze_jwt::JwtConfig> {
        self.config.auth.as_ref().map(Into::into)
    }

    pub fn mq(&self) -> anyhow::Result<Arc<roze_nats::NatsJetStream>> {
        self.mq
            .clone()
            .ok_or_else(|| anyhow::anyhow!("nats jetstream is not configured"))
    }

    pub fn with_extension<T>(self, value: T) -> Self
    where
        T: Send + Sync + 'static,
    {
        self.extensions.insert(value);
        self
    }

    pub fn insert_extension<T>(&self, value: T) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.extensions.insert(value)
    }

    pub fn extension<T>(&self) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.extensions.get::<T>()
    }

    pub fn require_extension<T>(&self) -> anyhow::Result<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.extensions.require::<T>()
    }
}
"#
    .replace("__USES_IDEMPOTENCY__", &uses_idempotency.to_string());
    let out = if optional_mongo {
        out.replace("__MONGO_CFG__", r#"#[cfg(feature = "roze-mongo")]"#)
            .replace(
                "__MONGO_GUARD__",
                r#"#[cfg(not(feature = "roze-mongo"))]
        anyhow::ensure!(config.mongo.is_none(), "MongoDB configuration requires the roze-mongo feature");"#,
            )
    } else {
        out.replace("            __MONGO_CFG__\n", "")
            .replace("        __MONGO_CFG__\n", "")
            .replace("    __MONGO_CFG__\n", "")
            .replace("        __MONGO_GUARD__\n", "")
    };
    inject_rpc_clients_into_service_context(out, rpc_clients)
}

fn inject_rpc_clients_into_service_context(
    mut content: String,
    rpc_clients: &[RpcClientBinding],
) -> String {
    let fields = rpc_clients
        .iter()
        .map(|client| {
            format!(
                "    pub {}_client: {}::client::RpcClient,",
                rust_identifier(&client.name),
                client.crate_name
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let startup = rpc_clients
        .iter()
        .map(|client| {
            let name = rust_identifier(&client.name);
            format!(
                r#"        let {name}_client = {{
            let client_config = config
                .rpc_client_config("{config_name}")
                .ok_or_else(|| anyhow::anyhow!("rpc client `{config_name}` is not configured"))?;
            let client = {crate_name}::client::RpcClient::connect_from_config(client_config).await?;
            let health_client = client.clone();
            health.register_dependency("rpc:{config_name}", move || {{
                let client = health_client.clone();
                async move {{ client.health_check().await }}
            }});
            client
        }};"#,
                config_name = client.name,
                crate_name = client.crate_name
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let values = rpc_clients
        .iter()
        .map(|client| format!("            {}_client,", rust_identifier(&client.name)))
        .collect::<Vec<_>>()
        .join("\n");
    let accessors = rpc_clients
        .iter()
        .map(|client| {
            let name = rust_identifier(&client.name);
            format!(
                r#"    pub fn {name}(&self) -> {crate_name}::client::RpcClient {{
        self.{name}_client.clone()
    }}"#,
                crate_name = client.crate_name
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n");

    content = upsert_generated_section(
        content,
        "rpc-client-fields",
        &fields,
        "}\n\nimpl ServiceContext {",
        true,
    );
    content = upsert_generated_section(
        content,
        "rpc-client-startup",
        &startup,
        "        health.mark_ready();",
        true,
    );
    content = upsert_generated_section(
        content,
        "rpc-client-values",
        &values,
        "        })\n    }",
        true,
    );
    let accessor_anchor = content.rfind("\n}").unwrap_or(content.len());
    upsert_generated_section_at(content, "rpc-client-accessors", &accessors, accessor_anchor)
}

fn upsert_generated_section(
    content: String,
    name: &str,
    body: &str,
    anchor: &str,
    before: bool,
) -> String {
    let Some(anchor_index) = content.find(anchor) else {
        return content;
    };
    let insert_at = if before {
        anchor_index
    } else {
        anchor_index + anchor.len()
    };
    upsert_generated_section_at(content, name, body, insert_at)
}

fn upsert_generated_section_at(
    mut content: String,
    name: &str,
    body: &str,
    insert_at: usize,
) -> String {
    let start = format!("// <roze:generated-{name}>");
    let end = format!("// </roze:generated-{name}>");
    if let Some(start_index) = content.find(&start) {
        if let Some(relative_end) = content[start_index..].find(&end) {
            let end_index = start_index + relative_end + end.len();
            let end_index = end_index + content[end_index..].strip_prefix('\n').map_or(0, |_| 1);
            content.replace_range(start_index..end_index, "");
            if body.is_empty() {
                return content;
            }
            return upsert_generated_section_at(content, name, body, start_index);
        }
    }
    if body.is_empty() {
        return content;
    }
    let indent = content[..insert_at]
        .rsplit_once('\n')
        .map(|(_, line)| {
            line.chars()
                .take_while(|ch| ch.is_whitespace())
                .collect::<String>()
        })
        .unwrap_or_default();
    let section = format!(
        "{indent}{start}\n{body}\n{indent}{end}\n",
        start = start,
        end = end
    );
    content.insert_str(insert_at, &section);
    content
}

fn render_pb(spec: &ApiSpec) -> String {
    let package = rpc_proto_package(spec);
    let module = rpc_proto_module(spec);
    format!(
        r#"pub mod {module} {{
    roze_grpc::include_proto!("{package}");
}}
"#
    )
}

pub fn to_pascal_case(input: &str) -> String {
    input
        .split(['_', '-', ' '])
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut chars = part.chars();
            match chars.next() {
                Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
                None => String::new(),
            }
        })
        .collect()
}

pub fn to_snake_case(input: &str) -> String {
    let mut out = String::new();
    for (idx, ch) in input.chars().enumerate() {
        if ch.is_uppercase() && idx > 0 {
            out.push('_');
        } else if ch == '-' || ch == ' ' {
            out.push('_');
            continue;
        }
        out.push(ch.to_ascii_lowercase());
    }
    out
}

pub fn rust_identifier(input: &str) -> String {
    let ident = to_snake_case(input);
    if is_rust_keyword(&ident) {
        format!("r#{ident}")
    } else {
        ident
    }
}

fn is_rust_keyword(ident: &str) -> bool {
    matches!(
        ident,
        "as" | "break"
            | "const"
            | "continue"
            | "crate"
            | "else"
            | "enum"
            | "extern"
            | "false"
            | "fn"
            | "for"
            | "if"
            | "impl"
            | "in"
            | "let"
            | "loop"
            | "match"
            | "mod"
            | "move"
            | "mut"
            | "pub"
            | "ref"
            | "return"
            | "self"
            | "Self"
            | "static"
            | "struct"
            | "super"
            | "trait"
            | "true"
            | "type"
            | "unsafe"
            | "use"
            | "where"
            | "while"
            | "async"
            | "await"
            | "dyn"
            | "abstract"
            | "become"
            | "box"
            | "do"
            | "final"
            | "macro"
            | "override"
            | "priv"
            | "try"
            | "typeof"
            | "unsized"
            | "virtual"
            | "yield"
    )
}

fn render_proto(spec: &ApiSpec) -> anyhow::Result<String> {
    let package = rpc_proto_package(spec);
    let known_types = spec
        .types
        .iter()
        .map(|ty| ty.name.as_str())
        .collect::<HashSet<_>>();
    let mut out = format!("syntax = \"proto3\";\n\npackage {};\n\n", package);

    out.push_str(&format!("service {} {{\n", to_pascal_case(&spec.service)));
    for route in &spec.rest_routes {
        let rpc_name = route.handler.clone().unwrap_or_else(|| {
            let method = match route.method {
                crate::parser::HttpMethod::Get => "get",
                crate::parser::HttpMethod::Head => "head",
                crate::parser::HttpMethod::Post => "post",
                crate::parser::HttpMethod::Put => "put",
                crate::parser::HttpMethod::Patch => "patch",
                crate::parser::HttpMethod::Delete => "delete",
            };
            format!("{}_{}", method, route_name_from_path(&route.path))
        });
        out.push_str(&format!(
            "  rpc {} ({}) returns ({});\n",
            to_pascal_case(&rpc_name),
            route.request,
            route.response
        ));
    }
    for method in &spec.rpc_methods {
        out.push_str(&format!(
            "  rpc {} ({}) returns ({});\n",
            to_pascal_case(&method.name),
            method.request,
            method.response
        ));
    }
    out.push_str("}\n\n");

    for ty in &spec.types {
        out.push_str(&format!("message {} {{\n", ty.name));
        for (idx, field) in ty.fields.iter().enumerate() {
            let name = field
                .json_name
                .clone()
                .unwrap_or_else(|| to_snake_case(&field.name));
            out.push_str(&format!(
                "  {} {} = {};\n",
                proto_type(&field.ty, &known_types)?,
                name,
                idx + 1
            ));
        }
        out.push_str("}\n\n");
    }

    Ok(out)
}

pub(crate) fn rpc_proto_package(spec: &ApiSpec) -> String {
    spec.rpc_package
        .clone()
        .unwrap_or_else(|| to_snake_case(&spec.service))
}

pub(crate) fn rpc_proto_module(spec: &ApiSpec) -> String {
    to_snake_case(&rpc_proto_package(spec).replace('.', "_"))
}

fn route_name_from_path(path: &str) -> String {
    path.trim_matches('/')
        .replace(':', "")
        .replace(['{', '}'], "")
        .replace(['/', '-'], "_")
}

fn proto_type(ty: &str, known_types: &HashSet<&str>) -> anyhow::Result<String> {
    if let Some(inner) = collection_element_type(ty) {
        return Ok(format!("repeated {}", proto_type(&inner, known_types)?));
    }
    if let Some((key, value)) = map_key_value_types(ty) {
        return Ok(format!(
            "map<{}, {}>",
            proto_type(&key, known_types)?,
            proto_type(&value, known_types)?
        ));
    }
    let proto = match ty {
        "String" | "string" => "string",
        "bool" => "bool",
        "bytes" => "bytes",
        "i32" | "int32" => "int32",
        "i64" | "int" | "int64" => "int64",
        "u32" | "uint32" => "uint32",
        "u64" | "uint" | "uint64" => "uint64",
        "f32" | "float" => "float",
        "f64" | "double" => "double",
        "json" | "any" | "serde_json::Value" => anyhow::bail!(
            "free-form JSON type `{ty}` is REST-only in `.api`; use an explicit `.proto` contract with `google.protobuf.Value` or `google.protobuf.Struct` for RPC"
        ),
        known if known_types.contains(known) => known,
        other => anyhow::bail!("unsupported proto field type `{other}`"),
    };
    Ok(proto.to_string())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Mutex, OnceLock};

    use crate::parser::{parse_api, HttpMethod};

    use super::*;

    static EXTENSION_EVENTS: OnceLock<Mutex<Vec<String>>> = OnceLock::new();

    fn extension_test_handler(command: GeneratorCommand) -> anyhow::Result<()> {
        assert_eq!(command.key(), "model.generate");
        EXTENSION_EVENTS
            .get_or_init(Default::default)
            .lock()
            .expect("events")
            .push("handler".to_string());
        Ok(())
    }

    struct RecordingExtension(&'static str);

    impl GeneratorExtension for RecordingExtension {
        fn name(&self) -> &'static str {
            self.0
        }

        fn before_generate(&self, context: &GeneratorExtensionContext<'_>) -> anyhow::Result<()> {
            assert_eq!(context.api_version, GENERATOR_EXTENSION_API_VERSION);
            assert_eq!(context.command.key(), "model.generate");
            EXTENSION_EVENTS
                .get_or_init(Default::default)
                .lock()
                .expect("events")
                .push(format!("before:{}", self.0));
            Ok(())
        }

        fn after_generate(
            &self,
            context: &GeneratorExtensionContext<'_>,
            succeeded: bool,
        ) -> anyhow::Result<()> {
            assert_eq!(context.command.output_dir(), Path::new("extension-out"));
            assert!(succeeded);
            EXTENSION_EVENTS
                .get_or_init(Default::default)
                .lock()
                .expect("events")
                .push(format!("after:{}", self.0));
            Ok(())
        }
    }

    #[test]
    fn generator_extensions_wrap_handlers_in_deterministic_order() {
        EXTENSION_EVENTS
            .get_or_init(Default::default)
            .lock()
            .expect("events")
            .clear();
        let mut registry = GeneratorRegistry::default();
        registry.register("model.generate", extension_test_handler);
        registry.register_extension(RecordingExtension("first"));
        registry.register_extension(RecordingExtension("second"));
        registry
            .dispatch(GeneratorCommand::ModelGenerate {
                schema: PathBuf::from("schema.ent"),
                out: PathBuf::from("extension-out"),
                options: GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
                format: model::ModelFormat::Ent,
                orm: model::ModelOrm::RozeEnt,
            })
            .expect("dispatch");
        assert_eq!(
            *EXTENSION_EVENTS
                .get_or_init(Default::default)
                .lock()
                .expect("events"),
            [
                "before:first",
                "before:second",
                "handler",
                "after:second",
                "after:first",
            ]
        );
    }

    #[test]
    fn generated_service_context_accepts_persistent_outbox_store() {
        for rendered in [
            rest_service_context_rs(&[], true),
            rpc_service_context_rs(&[], true, false),
        ] {
            assert!(rendered.contains("Arc<dyn roze_transaction::OutboxStore>"));
            assert!(rendered.contains("pub fn with_outbox_store"));
            assert!(rendered.contains("Arc::new(roze_transaction::InMemoryOutbox::new())"));
            assert!(rendered.contains("roze_transaction_sql::SqlOutboxStore::with_config"));
            assert!(rendered.contains("pub fn sql_outbox"));
            assert!(rendered.contains("Arc<dyn roze_middleware::IdempotencyStore>"));
            assert!(rendered.contains("pub fn with_idempotency_store"));
            assert!(rendered.contains("RedisIdempotencyStore::connect"));
            assert!(rendered.contains("const USES_IDEMPOTENCY: bool = true;"));
            assert!(rendered
                .contains("production services with idempotent routes require Redis idempotency"));
            assert!(rendered.contains("Arc<dyn roze_storage::ObjectStorage>"));
            assert!(rendered.contains("pub fn with_storage"));
            assert!(rendered.contains("pub async fn media_url"));
            assert!(rendered.contains("Arc<dyn roze_report::ReportDataSource>"));
            assert!(rendered.contains("pub fn with_report_source"));
            assert!(rendered.contains("pub fn report_source"));
            assert!(rendered.contains("pub extensions: roze_service::ApplicationExtensions"));
            assert!(rendered.contains("pub fn with_extension<T>"));
            assert!(rendered.contains("pub fn insert_extension<T>"));
            assert!(rendered.contains("pub fn extension<T>"));
            assert!(rendered.contains("pub fn require_extension<T>"));
            assert!(rendered.contains("pub rate_limiter: Arc<roze_rate_limit::RateLimiter>"));
            assert!(rendered.contains("config.resolved_rate_limiter_config()"));
            assert!(rendered.contains("RateLimiter::from_config"));
            assert!(rendered.contains("rate-limit:redis"));
            assert!(rendered.contains("cluster_urls: cache.cluster_urls.clone(),"));
            assert!(rendered.contains("store_config.cluster_urls = cache.cluster_urls.clone();"));
        }
    }

    #[test]
    fn managed_rpc_clients_sync_into_api_and_rpc_service_contexts() {
        let clients = [ManagedRpcClient {
            name: "order".to_string(),
            dependency_name: "shop-order-rpc".to_string(),
            path: "../shop-order-rpc".to_string(),
        }];

        for (kind, rendered) in [
            ("api", rest_service_context_rs(&[], false)),
            ("rpc", rpc_service_context_rs(&[], false, false)),
        ] {
            let out = temp_test_root(&format!("rozectl-{kind}-managed-rpc"));
            fs::create_dir_all(out.join("src/svc")).expect("create service context directory");
            fs::write(out.join("src/svc/mod.rs"), rendered).expect("write service context");

            assert!(sync_project_rpc_clients(&out, &clients, false).expect("initial sync"));
            assert!(!sync_project_rpc_clients(&out, &clients, true).expect("idempotent check"));
            let service_context =
                fs::read_to_string(out.join("src/svc/mod.rs")).expect("read service context");
            assert!(service_context.contains("pub order_client: shop_order_rpc::client::RpcClient"));
            assert!(service_context.contains("pub fn order(&self)"));

            fs::remove_dir_all(out).expect("remove generated service context");
        }
    }

    fn temp_test_root(prefix: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "{}-{}-{}",
            prefix,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ))
    }

    #[test]
    fn default_logic_preludes_compile_when_included_after_existing_items() {
        let out = temp_test_root("rozectl-logic-prelude");
        fs::create_dir_all(&out).expect("create logic prelude fixture");
        fs::write(out.join("prelude.rs"), logic_prelude_rs()).expect("write root prelude");
        fs::write(
            out.join("group_prelude.rs"),
            logic_group_prelude_rs("payments"),
        )
        .expect("write group prelude");
        fs::write(
            out.join("main.rs"),
            r#"
mod logic {
    pub fn existing_item() {}
    include!("prelude.rs");

    pub mod payments {
        pub fn existing_item() {}
        include!("group_prelude.rs");
    }
}

fn main() {
    logic::existing_item();
    logic::payments::existing_item();
}
"#,
        )
        .expect("write compile fixture");

        let rustc = std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
        let output = std::process::Command::new(rustc)
            .arg("--edition=2021")
            .arg(out.join("main.rs"))
            .arg("--out-dir")
            .arg(&out)
            .output()
            .expect("run rustc");

        if !output.status.success() {
            panic!(
                "default logic preludes must be valid after existing module items:\nstdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }

        fs::remove_dir_all(out).expect("remove logic prelude fixture");
    }

    #[test]
    fn failed_api_and_rpc_generation_leave_existing_projects_unchanged() {
        let api = parse_api(
            r#"
            service payment-api {
                get /payments (ListPaymentsReq) returns (ListPaymentsResp)
            }
            type ListPaymentsReq {
                page: u64
            }
            type ListPaymentsResp {
                total: u64
            }
            "#,
        )
        .expect("valid api");
        let rpc = parse_api(
            r#"
            service payment-rpc {
                rpc GetPayment (GetPaymentReq) returns (GetPaymentResp)
            }
            type GetPaymentReq {
                id: u64
            }
            type GetPaymentResp {
                id: u64
            }
            "#,
        )
        .expect("valid rpc");

        for (kind, spec) in [("api", api), ("rpc", rpc)] {
            let out = temp_test_root(&format!("rozectl-transaction-{kind}"));
            fs::create_dir_all(&out).expect("create existing project");
            fs::write(out.join("application.txt"), "unchanged").expect("write sentinel");

            let options = GenerateOptions::new(GenerateMode::Update, DependencySource::Path);
            let error = match kind {
                "api" => generate_rest_project(&spec, &out, options),
                "rpc" => generate_rpc_project(&spec, &out, options),
                _ => unreachable!(),
            }
            .expect_err("path dependencies without a Roze workspace must fail");

            let message = error.to_string();
            assert!(
                message.contains("--roze-source path requires")
                    && message.contains("Cargo workspace"),
                "{error:#}"
            );
            assert_eq!(
                fs::read_to_string(out.join("application.txt")).expect("read sentinel"),
                "unchanged"
            );
            assert!(!out.join("src").exists());
            assert!(!out.join("Cargo.toml").exists());
            fs::remove_dir_all(out).expect("remove project");
        }
    }

    #[test]
    fn failed_model_and_search_generation_leave_existing_projects_unchanged() {
        let model_source = r#"
        CREATE TABLE products (
            id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
            name VARCHAR(255) NOT NULL
        );
        "#;
        let search_source = r#"
        index products
        primary id
        field id keyword primary filterable sortable
        field name text searchable
        "#;

        for kind in ["model", "search"] {
            let out = temp_test_root(&format!("rozectl-component-transaction-{kind}"));
            fs::create_dir_all(out.join("src")).expect("create existing project");
            fs::write(
                out.join("Cargo.toml"),
                "[package]\nname = \"existing-service\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\n",
            )
            .expect("write cargo manifest");
            fs::write(out.join("src/main.rs"), "fn main() {}\n").expect("write main");
            fs::write(out.join("application.txt"), "unchanged").expect("write sentinel");

            let options = GenerateOptions::new(GenerateMode::Create, DependencySource::Path);
            let error = match kind {
                "model" => model::generate_model_project(
                    model_source,
                    &out,
                    options,
                    model::ModelFormat::Sql,
                    model::ModelOrm::RozeEnt,
                ),
                "search" => {
                    let schema = out.join("products.search");
                    fs::write(&schema, search_source).expect("write search schema");
                    search::generate_search_project(
                        &schema,
                        search::SearchEngine::Elasticsearch,
                        &out,
                        options,
                    )
                }
                _ => unreachable!(),
            }
            .expect_err("path dependencies without a Roze workspace must fail");

            let message = error.to_string();
            assert!(
                message.contains("--roze-source path requires")
                    && message.contains("Cargo workspace"),
                "{error:#}"
            );
            assert_eq!(
                fs::read_to_string(out.join("application.txt")).expect("read sentinel"),
                "unchanged"
            );
            assert_eq!(
                fs::read_to_string(out.join("src/main.rs")).expect("read main"),
                "fn main() {}\n"
            );
            assert_eq!(
                fs::read_to_string(out.join("Cargo.toml")).expect("read cargo manifest"),
                "[package]\nname = \"existing-service\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\n"
            );
            assert!(!out.join("src/model").exists());
            assert!(!out.join("src/search").exists());
            fs::remove_dir_all(out).expect("remove project");
        }
    }

    #[test]
    fn update_formats_framework_owned_rust_without_touching_business_files() {
        let out = temp_test_root("rozectl-update-rustfmt");
        let client = out.join("src/client/mod.rs");
        let service_context = out.join("src/svc/mod.rs");
        let logic = out.join("src/logic/custom.rs");
        let model = out.join("src/model/large.rs");
        fs::create_dir_all(client.parent().expect("client parent")).expect("client dir");
        fs::create_dir_all(service_context.parent().expect("service context parent"))
            .expect("service context dir");
        fs::create_dir_all(logic.parent().expect("logic parent")).expect("logic dir");
        fs::create_dir_all(model.parent().expect("model parent")).expect("model dir");
        fs::write(&client, "pub fn generated( )->u64{1}\n").expect("generated source");
        fs::write(
            &service_context,
            "pub struct ServiceContext;\nimpl ServiceContext{pub fn generated( &self)->u64{1}}\n",
        )
        .expect("service context source");
        let business_source = "pub fn custom( )->u64{2}\n";
        fs::write(&logic, business_source).expect("business source");
        let stale_model_source =
            "// @generated by rozectl. DO NOT EDIT.\npub fn stale_model( )->u64{3}\n";
        fs::write(&model, stale_model_source).expect("stale model source");

        format_new_project_rust(&out, GenerateMode::Update).expect("format update output");

        assert_eq!(
            fs::read_to_string(&client).expect("formatted client"),
            "pub fn generated() -> u64 {\n    1\n}\n"
        );
        assert_eq!(
            fs::read_to_string(&service_context).expect("formatted service context"),
            "pub struct ServiceContext;\nimpl ServiceContext {\n    pub fn generated(&self) -> u64 {\n        1\n    }\n}\n"
        );
        assert_eq!(
            fs::read_to_string(&logic).expect("preserved business source"),
            business_source
        );
        assert_eq!(
            fs::read_to_string(&model).expect("deferred stale model source"),
            stale_model_source
        );
        let status = Command::new("rustfmt")
            .args(["--edition", "2021", "--check"])
            .arg(&client)
            .status()
            .expect("check formatted client");
        assert!(status.success());
    }

    #[test]
    fn api_update_logic_module_passes_cargo_fmt_check() {
        let spec = parse_api(
            r#"
            service app-api {
                @handler health
                get /app/health returns (HealthResp)
            }

            type HealthResp {
                healthy: bool
            }
            "#,
        )
        .expect("valid api");
        let out = temp_test_root("rozectl-api-update-logic-rustfmt");

        generate_rest_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("initial generation");
        generate_rest_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("update generation");

        let logic_mod =
            fs::read_to_string(out.join("src/logic/mod.rs")).expect("read updated logic module");
        assert!(logic_mod.ends_with("pub mod app;\npub use app::*;\n"));
        assert!(!logic_mod.ends_with("\n\n"));

        let status = Command::new("cargo")
            .args(["fmt", "--all", "--", "--check"])
            .current_dir(&out)
            .status()
            .expect("run cargo fmt check");
        assert!(status.success(), "updated API project must pass cargo fmt");

        fs::remove_dir_all(out).expect("remove test output");
    }

    fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        fn visit(root: &Path, dir: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
            let mut entries = fs::read_dir(dir)
                .expect("read generated directory")
                .map(|entry| entry.expect("read generated entry"))
                .collect::<Vec<_>>();
            entries.sort_by_key(|entry| entry.file_name());

            for entry in entries {
                let path = entry.path();
                if path.is_dir() {
                    visit(root, &path, files);
                } else {
                    let relative = path
                        .strip_prefix(root)
                        .expect("generated path is below root")
                        .to_path_buf();
                    files.insert(relative, fs::read(path).expect("read generated file"));
                }
            }
        }

        let mut files = BTreeMap::new();
        visit(root, root, &mut files);
        files
    }

    fn assert_snapshot_eq(
        label: &str,
        expected: &BTreeMap<PathBuf, Vec<u8>>,
        actual: &BTreeMap<PathBuf, Vec<u8>>,
    ) {
        let mut differences = expected
            .keys()
            .filter_map(|path| {
                let (Some(expected), Some(actual)) = (expected.get(path), actual.get(path)) else {
                    return None;
                };
                if expected == actual {
                    return None;
                }
                let detail = match (str::from_utf8(expected), str::from_utf8(actual)) {
                    (Ok(expected), Ok(actual)) => {
                        let expected_lines = expected.lines().collect::<Vec<_>>();
                        let actual_lines = actual.lines().collect::<Vec<_>>();
                        let index = expected_lines
                            .iter()
                            .zip(&actual_lines)
                            .position(|(expected, actual)| expected != actual)
                            .unwrap_or(expected_lines.len().min(actual_lines.len()));
                        format!(
                            " at line {}: {:?} -> {:?}",
                            index + 1,
                            expected_lines.get(index),
                            actual_lines.get(index)
                        )
                    }
                    _ => String::new(),
                };
                Some(format!("changed: {}{detail}", path.display()))
            })
            .collect::<Vec<_>>();
        differences.extend(
            actual
                .keys()
                .filter(|path| !expected.contains_key(*path))
                .map(|path| format!("added: {}", path.display())),
        );
        differences.extend(
            expected
                .keys()
                .filter(|path| !actual.contains_key(*path))
                .map(|path| format!("removed: {}", path.display())),
        );
        assert!(
            differences.is_empty(),
            "{label} output drifted:\n{}",
            differences.join("\n")
        );
    }

    #[test]
    fn repeated_rest_and_rpc_updates_are_byte_deterministic() {
        let root = temp_test_root("rozectl-deterministic-update-test");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        let rest = parse_api(
            r#"
            service user-api {
                @handler getUser
                get /users/:id (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                id: u64
            }

            type UserResp {
                name: string
            }
            "#,
        )
        .expect("valid rest api");
        let rest_out = root.join("user-api");
        generate_rest_project(
            &rest,
            &rest_out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("create rest project");
        fs::write(
            rest_out.join("src/logic/users/get_user.rs"),
            "// application-owned rest logic\n",
        )
        .expect("customize rest logic");
        generate_rest_project(
            &rest,
            &rest_out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("first rest update");
        let rest_first = snapshot_tree(&rest_out);
        generate_rest_project(
            &rest,
            &rest_out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("second rest update");
        assert_eq!(rest_first, snapshot_tree(&rest_out));

        let rpc = parse_api(
            r#"
            service catalog-rpc {
                rpc GetProduct (GetProductReq) returns (ProductResp)
            }

            type GetProductReq {
                id: u64
            }

            type ProductResp {
                name: string
            }
            "#,
        )
        .expect("valid rpc api");
        let rpc_out = root.join("catalog-rpc");
        generate_rpc_project(
            &rpc,
            &rpc_out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("create rpc project");
        fs::write(
            rpc_out.join("src/logic/get_product.rs"),
            "// application-owned rpc logic\n",
        )
        .expect("customize rpc logic");
        generate_rpc_project(
            &rpc,
            &rpc_out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("first rpc update");
        let rpc_first = snapshot_tree(&rpc_out);
        generate_rpc_project(
            &rpc,
            &rpc_out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("second rpc update");
        assert_eq!(rpc_first, snapshot_tree(&rpc_out));

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn supported_generation_matrix_is_deterministic_and_complete() {
        let root = temp_test_root("rozectl-supported-generation-matrix");
        fs::create_dir_all(&root).expect("create matrix workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        let rest = parse_api(
            r#"
            service analytics-api {
                @handler queryChart
                post /charts/query (ChartQueryReq) returns (ChartQueryResp)
            }

            type ChartQueryReq {
                tenant_id: string `json:"tenantId" validate:"required"`
                metric: string `json:"metric" validate:"oneof=revenue orders"`
            }

            type ChartQueryResp {
                values: []f64 `json:"values"`
            }
            "#,
        )
        .expect("valid rest api");
        let rest_out = root.join("analytics-api");
        let model_source = r#"
            model ReportPoint {
                table: report_points
                primary: id
                field id u64
                field tenant_id string
                field metric string
                field value f64
                field created_at datetime
                index: tenant_id,metric,created_at
            }
        "#;
        let search_path = root.join("report.search");
        fs::write(
            &search_path,
            r#"
            index reports
            primary id
            field id u64 primary filterable sortable
            field tenant_id keyword filterable
            field metric keyword filterable
            field value f64 sortable
            field created_at datetime sortable
            "#,
        )
        .expect("write search schema");

        generate_rest_project(
            &rest,
            &rest_out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("create rest target");
        model::generate_model_project(
            model_source,
            &rest_out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
            model::ModelFormat::Dsl,
            model::ModelOrm::Toasty,
        )
        .expect("compose initial model target");
        search::generate_search_project(
            &search_path,
            search::SearchEngine::Elasticsearch,
            &rest_out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("compose initial search target");
        let mut rest_first = None;
        for _ in 0..2 {
            generate_rest_project(
                &rest,
                &rest_out,
                GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
            )
            .expect("update rest target");
            model::generate_model_project(
                model_source,
                &rest_out,
                GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
                model::ModelFormat::Dsl,
                model::ModelOrm::Toasty,
            )
            .expect("update model target");
            search::generate_search_project(
                &search_path,
                search::SearchEngine::Elasticsearch,
                &rest_out,
                GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
            )
            .expect("update search target");
            let snapshot = snapshot_tree(&rest_out);
            if let Some(first) = &rest_first {
                assert_snapshot_eq("REST/model/search", first, &snapshot);
            } else {
                rest_first = Some(snapshot);
            }
        }

        let rpc = parse_api(
            r#"
            service analytics-rpc {
                rpc Aggregate (AggregateReq) returns (AggregateResp)
            }
            type AggregateReq {
                tenant_id: string
            }
            type AggregateResp {
                total: f64
            }
            "#,
        )
        .expect("valid rpc api");
        let rpc_out = root.join("analytics-rpc");
        generate_rpc_project(
            &rpc,
            &rpc_out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("create rpc target");
        generate_rpc_project(
            &rpc,
            &rpc_out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("first rpc update");
        let rpc_first = snapshot_tree(&rpc_out);
        generate_rpc_project(
            &rpc,
            &rpc_out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("second rpc update");
        assert_snapshot_eq("RPC", &rpc_first, &snapshot_tree(&rpc_out));

        let stream_api = root.join("analytics-stream.api");
        fs::write(
            &stream_api,
            r#"
            service analytics-stream {
                rpc ReportRequested (ReportRequestedReq) returns (ReportRequestedResp)
            }
            type ReportRequestedReq {
                report_id: string
            }
            type ReportRequestedResp {
                accepted: bool
            }
            "#,
        )
        .expect("write stream api");
        let stream_out = root.join("analytics-stream");
        write_stream_worker_project(
            &stream_api,
            &stream_out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("create stream target");
        write_stream_worker_project(
            &stream_api,
            &stream_out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("first stream update");
        let stream_first = snapshot_tree(&stream_out);
        write_stream_worker_project(
            &stream_api,
            &stream_out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("second stream update");
        assert_snapshot_eq("stream", &stream_first, &snapshot_tree(&stream_out));

        let openapi_first = openapi_document(&rest);
        assert_eq!(openapi_first, openapi_document(&rest));
        assert_eq!(openapi_first["openapi"], "3.0.0");
        assert!(openapi_first["paths"]["/charts/query"].is_object());

        let ts_first = client::render_ts_client(&rest);
        let js_first = client::render_js_client(&rest);
        assert_eq!(ts_first, client::render_ts_client(&rest));
        assert_eq!(js_first, client::render_js_client(&rest));
        for rendered in [&ts_first, &js_first] {
            assert!(rendered.contains("RozeApiError"));
            assert!(rendered.contains("authToken"));
            assert!(rendered.contains("timeoutMs"));
            assert!(rendered.contains("maxAttempts"));
        }

        fs::remove_dir_all(root).expect("remove matrix workspace");
    }

    fn repo_root() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("apps directory")
            .parent()
            .expect("repo root")
            .to_path_buf()
    }

    fn generated_compile_workspace(prefix: &str) -> PathBuf {
        let root = temp_test_root(prefix);
        fs::create_dir_all(root.join("apps")).expect("create apps dir");
        let repo_manifest =
            fs::read_to_string(repo_root().join("Cargo.toml")).expect("read repo manifest");
        let workspace_tail = repo_manifest
            .find("[workspace.package]")
            .map(|idx| &repo_manifest[idx..])
            .expect("workspace package section");
        fs::write(
            root.join("Cargo.toml"),
            format!("[workspace]\nmembers = [\n]\nresolver = \"2\"\n\n{workspace_tail}"),
        )
        .expect("write temp workspace manifest");
        link_or_copy_crates(&repo_root().join("crates"), &root.join("crates"));
        root
    }

    #[cfg(unix)]
    fn link_or_copy_crates(src: &Path, dst: &Path) {
        std::os::unix::fs::symlink(src, dst).expect("symlink crates");
    }

    #[cfg(not(unix))]
    fn link_or_copy_crates(src: &Path, dst: &Path) {
        copy_dir_recursive(src, dst).expect("copy crates");
    }

    fn cargo_check_generated(manifest: &Path) {
        cargo_generated(manifest, "check", &["--quiet"]);
    }

    fn cargo_clippy_generated(manifest: &Path) {
        cargo_generated(
            manifest,
            "clippy",
            &["--all-targets", "--", "-D", "warnings"],
        );
    }

    fn cargo_fmt_generated(manifest: &Path) {
        cargo_generated(manifest, "fmt", &["--all", "--", "--check"]);
    }

    fn cargo_generated(manifest: &Path, command: &str, args: &[&str]) {
        let output = std::process::Command::new("cargo")
            .arg(command)
            .arg("--manifest-path")
            .arg(manifest)
            .args(args)
            .output()
            .unwrap_or_else(|err| panic!("run cargo {command}: {err}"));
        assert!(
            output.status.success(),
            "cargo {command} failed for {}\nstdout:\n{}\nstderr:\n{}",
            manifest.display(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn read_api_source_expands_import_blocks() {
        let root = temp_test_root("roze-import-block");
        std::fs::create_dir_all(&root).expect("create temp root");
        std::fs::write(
            root.join("types.api"),
            r#"
            type GetUserReq {
                id u64 `path:"id"`
            }

            type UserResp {
                id u64 `json:"id"`
            }
            "#,
        )
        .expect("write imported api");
        std::fs::write(
            root.join("main.api"),
            r#"
            import (
                "types.api"
            )

            service user-api {
                get /users/:id (GetUserReq) returns (UserResp)
            }
            "#,
        )
        .expect("write main api");

        let source = read_api_source(&root.join("main.api")).expect("read api source");
        let spec = parse_api(&source).expect("parse expanded api");

        assert_eq!(spec.types.len(), 2);
        assert_eq!(spec.rest_routes.len(), 1);

        std::fs::remove_dir_all(root).expect("cleanup temp root");
    }

    #[test]
    fn api_generation_turns_rpc_imports_into_named_clients() {
        let root = temp_test_root("roze-api-rpc-client-imports");
        let admin = root.join("shop-admin-api");
        let order = root.join("shop-order-rpc");
        let payment = root.join("shop-payment-rpc");
        std::fs::create_dir_all(&admin).expect("create admin dir");
        std::fs::create_dir_all(&order).expect("create order dir");
        std::fs::create_dir_all(&payment).expect("create payment dir");
        std::fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");
        std::fs::write(
            order.join("order.api"),
            r#"
            service order-rpc {
                rpc GetOrder (GetOrderReq) returns (GetOrderResp)
            }

            type GetOrderReq {
                id: u64
            }

            type GetOrderResp {
                id: u64
            }
            "#,
        )
        .expect("write order api");
        std::fs::write(
            payment.join("payment.api"),
            r#"
            service payment-rpc {
                rpc GetPayment (GetPaymentReq) returns (GetPaymentResp)
            }

            type GetPaymentReq {
                id: u64
            }

            type GetPaymentResp {
                id: u64
            }
            "#,
        )
        .expect("write payment api");
        let api = admin.join("admin.api");
        std::fs::write(
            &api,
            r#"
            import (
                "../shop-order-rpc/order.api"
                "../shop-payment-rpc/payment.api"
            )

            service shop-admin-api {
                get /health returns (HealthResp)
            }

            type HealthResp {
                ok: bool
            }
            "#,
        )
        .expect("write admin api");

        let source = read_api_source(&api).expect("read api source");
        let spec = parse_api(&source).expect("parse api");
        validate_project_kind(&spec, ProjectKind::Rest).expect("pure REST api");
        let clients = read_api_rpc_client_bindings(&api).expect("rpc client imports");

        assert_eq!(
            clients
                .iter()
                .map(|client| client.name.as_str())
                .collect::<Vec<_>>(),
            vec!["order", "payment"]
        );

        generate_rest_project_with_rpc_clients(
            &spec,
            &admin,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
            &clients,
        )
        .expect("generate admin api");

        let svc = std::fs::read_to_string(admin.join("src/svc/mod.rs")).expect("read svc");
        assert!(svc.contains("pub order_client: shop_order_rpc::client::RpcClient"));
        assert!(svc.contains("pub fn order(&self)"));
        assert!(svc.contains("rpc_client_config(\"order\")"));
        assert!(
            svc.contains("shop_order_rpc::client::RpcClient::connect_from_config(client_config)")
        );
        assert!(svc.contains("health.register_dependency(\"rpc:order\""));
        assert!(svc.contains("client.health_check().await"));
        assert!(svc.contains("pub fn payment(&self)"));
        assert!(svc.contains("rpc_client_config(\"payment\")"));
        assert!(!svc.trim_end().ends_with("}\n}\n}"));

        let cargo = std::fs::read_to_string(admin.join("Cargo.toml")).expect("read cargo");
        assert!(cargo.contains(r#"shop-order-rpc = { path = "../shop-order-rpc" }"#));
        assert!(cargo.contains(r#"shop-payment-rpc = { path = "../shop-payment-rpc" }"#));

        std::fs::remove_dir_all(root).expect("cleanup temp root");
    }

    #[test]
    fn renders_valid_rpc_name_for_route_without_handler() {
        let spec = parse_api(
            r#"
            service user-api {
                get /users/:id (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                id: u64
            }

            type UserResp {
                name: string
            }
            "#,
        )
        .expect("valid api");

        let proto = render_proto(&spec).expect("valid proto");

        assert!(proto.contains("rpc GetUsersId (GetUserReq) returns (UserResp);"));
        assert!(!proto.contains('/'));
        assert!(!proto.contains(':'));
    }

    #[test]
    fn documents_goctl_response_annotations_in_both_openapi_outputs() {
        let spec = crate::parser::parse_api(
            r#"
/* A block comment before the service. */
service orders {
    @doc (
        summary: "Create at https://example.com/orders"
        respCode: "201" /* comment after a value */
        responses: "201-Order created<br>409-Already exists"
    )
    post /orders returns (Order)
    @doc (
        respCode: "204"
    )
    delete /orders
}
type Order {
    id: u64
}
"#,
        )
        .unwrap();
        let document = openapi_document(&spec);
        let create = &document["paths"]["/orders"]["post"];
        assert_eq!(create["summary"], "Create at https://example.com/orders");
        assert_eq!(create["responses"]["201"]["description"], "Order created");
        assert!(create["responses"]["201"]["content"].is_object());
        assert!(create["responses"]["200"].is_null());
        assert_eq!(create["responses"]["409"]["description"], "Already exists");
        assert!(document["paths"]["/orders"]["delete"]["responses"]["204"]["content"].is_null());
        let rendered = rest::render_openapi(&spec);
        assert!(rendered.contains(".response_with_schema(\"201\", \"Order created\""));
        assert!(rendered.contains(".empty_response(\"409\", \"Already exists\")"));
        assert!(rendered.contains(".empty_response(\"204\", \"Response\")"));
    }

    #[test]
    fn openapi_document_contains_parameters_bodies_and_schemas() {
        let spec = parse_api(
            r#"
            @server (
                prefix: /api/v1
                jwt: Auth
            )
            service user-api {
                @handler getUser
                get /users/:id (GetUserReq) returns (UserResp)
                @handler login
                post /login (LoginReq) returns (LoginResp)
            }
            type (
                GetUserReq {
                    id u64 `path:"id"`
                    token string `header:"Authorization"`
                    q string `query:"q"`
                }
                UserResp {
                    id u64 `json:"id"`
                    name string `json:"name"`
                }
                LoginReq {
                    username string `json:"username"`
                    password string `json:"password"`
                    metadata json `json:"metadata"`
                }
                LoginResp {
                    token string `json:"token"`
                }
            )
            "#,
        )
        .expect("valid api");

        let document = openapi_document(&spec);
        assert_eq!(
            document["paths"]["/api/v1/users/{id}"]["get"]["parameters"][0]["in"],
            "path"
        );
        assert_eq!(
            document["paths"]["/api/v1/users/{id}"]["get"]["parameters"][1]["in"],
            "header"
        );
        assert_eq!(
            document["paths"]["/api/v1/login"]["post"]["requestBody"]["content"]
                ["application/json"]["schema"]["properties"]["username"]["type"],
            "string"
        );
        assert_eq!(
            document["components"]["schemas"]["UserResp"]["properties"]["id"]["format"],
            "uint64"
        );
        assert_eq!(
            document["components"]["schemas"]["LoginReq"]["properties"]["metadata"],
            serde_json::json!({})
        );
        assert_eq!(
            mock_json_for_field_type(&spec, "json"),
            serde_json::json!({ "example": true })
        );
        assert_eq!(http_smoke_sample_string("json"), "{}");
        assert!(document["components"]["securitySchemes"]["bearerAuth"].is_object());
        assert_eq!(
            document["paths"]["/api/v1/users/{id}"]["get"]["responses"]["200"]["content"]
                ["application/json"]["schema"]["properties"]["code"]["enum"][0],
            0
        );
    }

    #[test]
    fn openapi_document_flattens_embedded_request_fields() {
        let spec = parse_api(
            r#"
            service user-api {
                @handler createUser
                post /users (CreateUserReq) returns (UserResp)
            }
            type (
                BaseReq {
                    traceId string `json:"traceId"`
                }
                CreateUserReq {
                    BaseReq
                    name string `json:"name"`
                }
                UserResp {
                    id u64 `json:"id"`
                }
            )
            "#,
        )
        .expect("valid api");

        let document = openapi_document(&spec);

        assert_eq!(
            document["components"]["schemas"]["CreateUserReq"]["properties"]["traceId"]["type"],
            "string"
        );
        assert_eq!(
            document["paths"]["/users"]["post"]["requestBody"]["content"]["application/json"]
                ["schema"]["properties"]["traceId"]["type"],
            "string"
        );
        assert!(
            document["components"]["schemas"]["CreateUserReq"]["properties"]["baseReq"].is_null()
        );
    }

    #[test]
    fn openapi_document_projects_validator_constraints() {
        let spec = parse_api(
            r#"
            service user-api {
                @handler searchUsers
                post /users/search (SearchReq) returns (SearchResp)
            }
            type (
                SearchReq {
                    query string `json:"query" validate:"required,min=2,max=64"`
                    status string `json:"status" validate:"oneof=active disabled"`
                    page int `json:"page" validate:"gte=1,lte=500"`
                    score double `json:"score" validate:"gt=0,lt=100"`
                    requestId string `json:"requestId" validate:"uuid"`
                    email string `json:"email,optional" validate:"omitempty,email"`
                    codes []string `json:"codes" validate:"min_items=1,max_items=3,dive,min=2,max=8"`
                    weights map[string]int `json:"weights" validate:"min=1,dive,gte=1,lte=10"`
                    labels map[string]string `json:"labels" validate:"min=1,dive,keys,min=2,max=8,endkeys,required,min=1"`
                    resourceCode string `json:"resourceCode" validate:"required_if=status active,code"`
                }
                SearchResp {
                    ok bool `json:"ok"`
                }
            )
            "#,
        )
        .expect("valid api");

        let document = openapi_document(&spec);
        let schema = &document["components"]["schemas"]["SearchReq"];
        assert_eq!(schema["properties"]["query"]["minLength"], 2);
        assert_eq!(schema["properties"]["query"]["maxLength"], 64);
        assert_eq!(
            schema["properties"]["status"]["enum"],
            serde_json::json!(["active", "disabled"])
        );
        assert_eq!(schema["properties"]["page"]["minimum"], 1);
        assert_eq!(schema["properties"]["page"]["maximum"], 500);
        assert_eq!(schema["properties"]["score"]["minimum"], 0);
        assert_eq!(schema["properties"]["score"]["exclusiveMinimum"], true);
        assert_eq!(schema["properties"]["score"]["maximum"], 100);
        assert_eq!(schema["properties"]["score"]["exclusiveMaximum"], true);
        assert_eq!(schema["properties"]["requestId"]["format"], "uuid");
        assert_eq!(schema["properties"]["email"]["format"], "email");
        assert_eq!(schema["properties"]["codes"]["minItems"], 1);
        assert_eq!(schema["properties"]["codes"]["maxItems"], 3);
        assert_eq!(schema["properties"]["codes"]["items"]["minLength"], 2);
        assert_eq!(schema["properties"]["codes"]["items"]["maxLength"], 8);
        assert_eq!(schema["properties"]["weights"]["minProperties"], 1);
        assert_eq!(
            schema["properties"]["weights"]["additionalProperties"]["minimum"],
            1
        );
        assert_eq!(
            schema["properties"]["weights"]["additionalProperties"]["maximum"],
            10
        );
        assert_eq!(
            schema["properties"]["labels"]["x-roze-map-key-schema"]["minLength"],
            2
        );
        assert_eq!(
            schema["properties"]["labels"]["x-roze-map-key-schema"]["maxLength"],
            8
        );
        assert_eq!(
            schema["properties"]["labels"]["additionalProperties"]["minLength"],
            1
        );
        assert!(schema["properties"]["labels"]["propertyNames"].is_null());
        assert_eq!(
            schema["properties"]["resourceCode"]["x-roze-validator"],
            "required_if=status active,code"
        );
        assert!(schema["required"]
            .as_array()
            .is_some_and(|required| !required.contains(&serde_json::json!("email"))));

        let body = &document["paths"]["/users/search"]["post"]["requestBody"]["content"]
            ["application/json"]["schema"];
        assert_eq!(body["properties"]["requestId"]["format"], "uuid");
        assert!(body["required"]
            .as_array()
            .is_some_and(|required| !required.contains(&serde_json::json!("email"))));
    }

    #[test]
    fn writes_openapi_yaml_document() {
        let root = temp_test_root("rozectl-openapi-yaml");
        fs::create_dir_all(&root).expect("create root");
        let api = root.join("user.api");
        let out = root.join("docs/swagger.yaml");
        fs::write(
            &api,
            r#"
            service user-api {
                @handler getUser
                get /users/:id (GetUserReq) returns (UserResp)
            }
            type (
                GetUserReq {
                    id u64 `path:"id"`
                }
                UserResp {
                    name string `json:"name"`
                }
            )
            "#,
        )
        .expect("write api");

        write_openapi_yaml(&api, &out).expect("write yaml");

        let yaml = fs::read_to_string(&out).expect("read yaml");
        assert!(yaml.contains("openapi: \"3.0.0\""));
        assert!(yaml.contains("\"/users/{id}\":"));
        assert!(yaml.contains("operationId: \"getUser\""));
        assert!(yaml.contains("components:"));

        fs::remove_dir_all(root).expect("remove root");
    }

    #[test]
    fn rest_update_preserves_mongo_model_project_wiring() {
        let root = temp_test_root("rozectl-rest-mongo-wiring");
        let out = root.join("user-api");
        let spec = parse_api(
            r#"
service user-api {
    @handler getUser
    get /users/:id (GetUserReq) returns (UserResp)
}
type GetUserReq {
    id i64 `path:"id"`
}
type UserResp {
    name string `json:"name"`
}
"#,
        )
        .expect("parse REST contract");

        generate_rest_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("generate REST project");
        model::generate_model_project(
            r#"
model User {
    table: users
    primary: id
    field id object_id
    field name String
}
"#,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
            model::ModelFormat::Mongo,
            model::ModelOrm::RozeEnt,
        )
        .expect("generate Mongo model");
        generate_rest_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("regenerate REST project");

        let manifest = fs::read_to_string(out.join("Cargo.toml")).expect("read manifest");
        assert!(manifest.contains("roze-mongo"));
        let service_context =
            fs::read_to_string(out.join("src/svc/mod.rs")).expect("read service context");
        assert!(service_context.contains("pub mongo: Option<roze_mongo::MongoDatabase>"));
        assert!(
            service_context.contains("roze_mongo::connect_optional(config.mongo.as_ref()).await?")
        );
        let model_mod = fs::read_to_string(out.join("src/model/mod.rs")).expect("read model mod");
        assert!(model_mod.contains("pub async fn configure_context("));

        fs::remove_dir_all(root).expect("remove temporary project");
    }

    #[test]
    fn generated_cargo_uses_git_dependencies_for_roze_crates() {
        let cargo = cargo_toml(
            "user-api",
            DependencySource::Git,
            None,
            true,
            ProjectKind::Rest,
            Path::new("user-api"),
            CargoTemplateOptions {
                rpc_clients: &[],
                with_maud: false,
            },
        );

        let expected = format!(r#"git = "{ROZE_GIT_URL}", rev = "{ROZE_GIT_REV}""#);
        assert!(cargo.contains(&format!("roze-config = {{ {expected} }}")));
        assert!(cargo.contains(&format!("roze-rpc = {{ {expected} }}")));
        assert!(cargo.contains("veil.workspace = true"));
        assert!(cargo.contains(&format!("roze-db = {{ {expected} }}")));
        assert!(cargo.contains(&format!("roze-transaction-sql = {{ {expected} }}")));
        assert!(!cargo.contains("roze-mongo"));
        assert!(!cargo.contains("toasty"));
        assert!(!cargo.contains(r#"path = "../../crates/roze-"#));
        assert!(!cargo.contains("[build-dependencies]"));
    }

    #[test]
    fn update_merges_new_generated_dependencies_without_replacing_application_choices() {
        let mut target = r#"
[dependencies]
tokio = { version = "1", features = ["full"] }
application-events = { path = "../application-events" }
"#
        .parse::<toml_edit::DocumentMut>()
        .expect("target manifest");
        let generated = r#"
[dependencies]
tokio = "1"
veil = { version = "0.3.0", default-features = false }
"#
        .parse::<toml_edit::DocumentMut>()
        .expect("generated manifest");

        merge_missing_dependencies(
            target["dependencies"].as_table_mut().unwrap(),
            generated["dependencies"].as_table().unwrap(),
        );

        let dependencies = target["dependencies"].as_table().unwrap();
        assert!(dependencies["tokio"].to_string().contains("full"));
        assert!(dependencies.contains_key("application-events"));
        assert!(dependencies.contains_key("veil"));
    }

    #[test]
    fn update_propagates_one_existing_roze_git_pin_to_floating_dependencies() {
        let mut document = r#"
[dependencies]
roze-config = { git = "https://github.com/roze-team/roze.git" }
roze-rpc = { git = "https://github.com/roze-team/roze.git", features = ["client"] }
roze-sms = { git = "https://github.com/roze-team/roze.git", rev = "12c63307" }
"#
        .parse::<toml_edit::DocumentMut>()
        .expect("manifest");
        let dependencies = document["dependencies"]
            .as_table_mut()
            .expect("dependencies");

        validate_roze_dependency_sources(dependencies).expect("normalize dependencies");

        for name in ["roze-config", "roze-rpc", "roze-sms"] {
            let dependency = dependencies[name]
                .as_inline_table()
                .expect("inline dependency");
            assert_eq!(
                dependency.get("rev").and_then(toml_edit::Value::as_str),
                Some("12c63307")
            );
        }
        assert_eq!(
            dependencies["roze-rpc"]
                .as_inline_table()
                .and_then(|dependency| dependency.get("features"))
                .and_then(toml_edit::Value::as_array)
                .map(toml_edit::Array::len),
            Some(1)
        );
    }

    #[test]
    fn update_normalizes_legacy_dependency_sections_and_validator() {
        let mut document = r#"
[dependencies]
roze-config = { git = "https://github.com/roze-team/roze.git" }
validator = { version = "0.20", features = ["derive"] }

[dev-dependencies]
roze-test = { git = "https://github.com/roze-team/roze.git" }

[build-dependencies]
roze-grpc = { git = "https://github.com/roze-team/roze.git" }

[target.'cfg(windows)'.dependencies]
roze-context = { git = "https://github.com/roze-team/roze.git" }

[target.'cfg(unix)'.build-dependencies]
roze-grpc = { git = "https://github.com/roze-team/roze.git" }
"#
        .parse::<toml_edit::DocumentMut>()
        .expect("manifest");
        let fallback = format!(r#"{{ git = "{ROZE_GIT_URL}", rev = "{ROZE_GIT_REV}" }}"#)
            .parse::<toml_edit::Item>()
            .expect("fallback dependency");
        let canonical = canonical_roze_dependency(&document, Some(&fallback))
            .expect("resolve canonical dependency");
        normalize_roze_dependency_document(&mut document, canonical.as_ref());
        let validator = r#"{ version = "0.21", features = ["derive"] }"#
            .parse::<toml_edit::Item>()
            .expect("validator dependency");
        migrate_legacy_generated_validator(&mut document, &validator);

        visit_dependency_tables(&document, |dependencies| {
            for (name, dependency) in dependencies {
                if name.starts_with("roze-") {
                    assert_eq!(
                        dependency
                            .as_inline_table()
                            .and_then(|dependency| dependency.get("rev"))
                            .and_then(toml_edit::Value::as_str),
                        Some(ROZE_GIT_REV),
                        "{name} was not normalized"
                    );
                }
            }
        });
        assert_eq!(
            document["dependencies"]["validator"]
                .as_inline_table()
                .and_then(|dependency| dependency.get("version"))
                .and_then(toml_edit::Value::as_str),
            Some("0.21")
        );
    }

    #[test]
    fn rpc_update_migrates_all_floating_legacy_manifest_idempotently() {
        let spec = parse_api(
            r#"
            service legacy-rpc {
                rpc GetUser (GetUserReq) returns (GetUserResp)
            }
            type GetUserReq {
                id: u64
            }
            type GetUserResp {
                name: string
            }
            "#,
        )
        .expect("valid rpc api");
        let root = temp_test_root("rozectl-rpc-floating-dependencies");
        let out = root.join("legacy-rpc");
        fs::create_dir_all(&root).expect("create test root");
        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("create rpc project");

        let manifest_path = out.join("Cargo.toml");
        let mut manifest = fs::read_to_string(&manifest_path)
            .expect("read manifest")
            .parse::<toml_edit::DocumentMut>()
            .expect("parse manifest");
        visit_dependency_tables_mut(&mut manifest, |dependencies| {
            for (name, dependency) in dependencies.iter_mut() {
                if name.starts_with("roze-") {
                    dependency
                        .as_inline_table_mut()
                        .expect("generated inline Roze dependency")
                        .remove("rev");
                }
            }
        });
        manifest["dependencies"]["validator"] = r#"{ version = "0.20", features = ["derive"] }"#
            .parse::<toml_edit::Item>()
            .expect("legacy validator");
        manifest["dev-dependencies"]["roze-context"] =
            r#"{ git = "https://github.com/roze-team/roze.git" }"#
                .parse::<toml_edit::Item>()
                .expect("dev dependency");
        manifest["target"]["cfg(windows)"]["dependencies"]["roze-config"] =
            r#"{ git = "https://github.com/roze-team/roze.git" }"#
                .parse::<toml_edit::Item>()
                .expect("target dependency");
        fs::write(&manifest_path, manifest.to_string()).expect("write legacy manifest");

        let update = GenerateOptions::new(GenerateMode::Update, DependencySource::Git);
        generate_rpc_project(&spec, &out, update).expect("update legacy rpc project");
        let first = fs::read_to_string(&manifest_path).expect("read updated manifest");
        let updated = first
            .parse::<toml_edit::DocumentMut>()
            .expect("parse updated manifest");
        visit_dependency_tables(&updated, |dependencies| {
            for (name, dependency) in dependencies {
                if name.starts_with("roze-") {
                    assert_eq!(
                        dependency
                            .as_inline_table()
                            .and_then(|dependency| dependency.get("rev"))
                            .and_then(toml_edit::Value::as_str),
                        Some(ROZE_GIT_REV),
                        "{name} was not pinned"
                    );
                }
            }
        });
        assert_eq!(
            updated["dependencies"]["validator"]
                .as_inline_table()
                .and_then(|dependency| dependency.get("version"))
                .and_then(toml_edit::Value::as_str),
            Some("0.21")
        );
        assert!(updated["build-dependencies"]
            .as_table()
            .is_some_and(|dependencies| dependencies.contains_key("tonic-prost-build")));

        generate_rpc_project(&spec, &out, update).expect("repeat rpc update");
        assert_eq!(
            fs::read_to_string(&manifest_path).expect("read repeated manifest"),
            first
        );
        fs::remove_dir_all(root).expect("remove test root");
    }

    #[test]
    fn rpc_update_inherits_floating_roze_source_from_workspace() {
        let spec = parse_api(
            r#"
            service catalog-rpc {
                rpc GetProduct (GetProductReq) returns (GetProductResp)
            }
            type GetProductReq {
                id: u64
            }
            type GetProductResp {
                name: string
            }
            "#,
        )
        .expect("valid rpc api");
        let root = temp_test_root("rozectl-rpc-workspace-floating-dependencies");
        let out = root.join("services/catalog-rpc");
        fs::create_dir_all(&out).expect("create RPC project");
        fs::write(
            root.join("Cargo.toml"),
            format!(
                r#"[workspace]
members = ["services/catalog-rpc"]
resolver = "2"

[workspace.package]
edition = "2021"
license = "MIT"
version = "0.1.0"

[workspace.dependencies]
roze-config = {{ git = "{ROZE_GIT_URL}" }}
"#,
            ),
        )
        .expect("write workspace manifest");
        fs::write(
            out.join("Cargo.toml"),
            r#"[package]
name = "catalog-rpc"
edition.workspace = true
license.workspace = true
version.workspace = true

[dependencies]
roze-config.workspace = true
"#,
        )
        .expect("write RPC manifest");

        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("update RPC project");

        let manifest = fs::read_to_string(out.join("Cargo.toml"))
            .expect("read updated manifest")
            .parse::<toml_edit::DocumentMut>()
            .expect("parse updated manifest");
        visit_dependency_tables(&manifest, |dependencies| {
            for (name, dependency) in dependencies {
                if !name.starts_with("roze-") || dependency_uses_workspace(dependency) {
                    continue;
                }
                assert_eq!(git_url(dependency), Some(ROZE_GIT_URL), "{name} source");
                assert_eq!(git_pin(dependency), None, "{name} unexpectedly pinned");
            }
        });
        assert!(dependency_uses_workspace(
            &manifest["dependencies"]["roze-config"]
        ));

        fs::remove_dir_all(root).expect("remove test root");
    }

    #[test]
    fn generated_cargo_can_use_local_roze_dependencies() {
        let cargo = cargo_toml(
            "user-api",
            DependencySource::Path,
            Some("../../crates"),
            true,
            ProjectKind::Rest,
            Path::new("user-api"),
            CargoTemplateOptions {
                rpc_clients: &[],
                with_maud: false,
            },
        );

        assert!(cargo.contains(r#"roze-config = { path = "../../crates/roze-config" }"#));
        assert!(cargo.contains(r#"roze-rpc = { path = "../../crates/roze-rpc" }"#));
        assert!(cargo.contains(r#"roze-db = { path = "../../crates/roze-db" }"#));
        assert!(cargo
            .contains(r#"roze-transaction-sql = { path = "../../crates/roze-transaction-sql" }"#));
        assert!(!cargo.contains("roze-mongo"));
        assert!(!cargo.contains("toasty"));
        assert!(!cargo.contains(ROZE_GIT_URL));
    }

    #[test]
    fn generated_cargo_is_standalone_outside_workspace() {
        let cargo = cargo_toml(
            "user",
            DependencySource::Git,
            None,
            false,
            ProjectKind::Rpc,
            Path::new("user"),
            CargoTemplateOptions {
                rpc_clients: &[],
                with_maud: false,
            },
        );

        assert!(cargo.contains(r#"edition = "2021""#));
        assert!(cargo.contains(r#"version = "0.1.0""#));
        assert!(cargo.contains(r#"anyhow = "1""#));
        assert!(cargo.contains(r#"tokio = { version = "1""#));
        assert!(cargo.contains(r#"veil = { version = "0.3.0", default-features = false }"#));
        let expected =
            format!(r#"roze-grpc = {{ git = "{ROZE_GIT_URL}", rev = "{ROZE_GIT_REV}" }}"#);
        assert!(cargo.contains(&expected));
        assert_eq!(cargo.matches(&expected).count(), 1);
        assert!(cargo.contains("tonic-prost-build = \"0.14.6\""));
        assert!(!cargo
            .split_once("[build-dependencies]")
            .unwrap()
            .1
            .contains("roze-grpc"));
        assert!(cargo.contains("rev ="));
        assert!(!cargo.contains(".workspace = true"));
    }

    #[test]
    fn rpc_build_migration_preserves_custom_dependencies_and_runtime() {
        let root = temp_test_root("rpc-build-migration");
        fs::create_dir_all(&root).unwrap();
        for (line, managed) in [
            ("roze-grpc.workspace = true", true),
            ("roze-grpc = { path = \"../../crates/roze-grpc\" }", true),
            (
                "roze-grpc = { git = \"https://github.com/roze-team/roze.git\", rev = \"abc\" }",
                true,
            ),
            (
                "roze-grpc = { workspace = true, features = [\"custom\"] }",
                false,
            ),
            ("roze-grpc = { path = \"../custom\" }", false),
        ] {
            let mut doc = format!(
                "[dependencies]\nroze-grpc.workspace = true\n[build-dependencies]\n{line}\n"
            )
            .parse::<toml_edit::DocumentMut>()
            .unwrap();
            fs::write(root.join("build.rs"), "// custom").unwrap();
            remove_legacy_grpc_build_dependency(&mut doc, &root);
            assert!(doc["build-dependencies"].get("roze-grpc").is_some());
            fs::write(
                root.join("build.rs"),
                LEGACY_RPC_BUILD.replace('\n', "\r\n"),
            )
            .unwrap();
            remove_legacy_grpc_build_dependency(&mut doc, &root);
            assert_eq!(
                doc["build-dependencies"].get("roze-grpc").is_none(),
                managed,
                "{line}"
            );
            assert!(doc["dependencies"].get("roze-grpc").is_some());
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn generated_standalone_rest_cargo_uses_only_valid_roze_http_dependency() {
        let cargo = cargo_toml(
            "user-api",
            DependencySource::Git,
            None,
            false,
            ProjectKind::Rest,
            Path::new("user-api"),
            CargoTemplateOptions {
                rpc_clients: &[],
                with_maud: false,
            },
        );
        let document = cargo
            .parse::<toml_edit::DocumentMut>()
            .expect("valid generated cargo manifest");
        let dependencies = document["dependencies"]
            .as_table()
            .expect("dependencies table");

        assert!(dependencies.contains_key("roze-http"));
        assert!(!dependencies.contains_key("roze_http"));
    }

    #[test]
    fn generated_maud_rest_cargo_adds_the_template_dependency() {
        let workspace_cargo = cargo_toml(
            "web",
            DependencySource::Path,
            Some("../../crates"),
            true,
            ProjectKind::Rest,
            Path::new("web"),
            CargoTemplateOptions {
                rpc_clients: &[],
                with_maud: true,
            },
        );
        assert!(workspace_cargo.contains("maud.workspace = true"));

        let standalone_cargo = cargo_toml(
            "web",
            DependencySource::Git,
            None,
            false,
            ProjectKind::Rest,
            Path::new("web"),
            CargoTemplateOptions {
                rpc_clients: &[],
                with_maud: true,
            },
        );
        assert!(standalone_cargo.contains("maud = \"0.27\""));
    }

    #[test]
    fn maud_routes_generate_html_openapi_mock_and_contract_tests() {
        let spec = parse_api(
            r#"
            service web {
                @maud
                @handler home
                get / (EmptyReq)
            }
            "#,
        )
        .expect("valid Maud API");

        let openapi = openapi_document(&spec);
        assert_eq!(
            openapi["paths"]["/"]["get"]["responses"]["200"]["content"]["text/html"]["schema"]
                ["type"],
            "string"
        );

        let mock = render_mock_main(&spec);
        assert!(mock.contains("Html<&'static str>"));
        assert!(mock.contains("Roze + Maud"));

        let tests = render_http_smoke_tests(&spec, "http://127.0.0.1:3000");
        assert!(tests.contains("expected HTML response"));
        assert!(tests.contains("generated Maud route returned an empty document"));
    }

    #[test]
    fn generated_maud_stub_is_refreshable_until_application_code_changes() {
        let spec = parse_api(
            r#"
            service web {
                @maud
                @handler home
                get / (EmptyReq)
            }
            "#,
        )
        .expect("valid Maud API");
        let generated = rest::render_logic_files(&spec)[0].2.clone();

        assert!(is_generated_default_logic_stub(&generated));
        assert!(!is_generated_default_logic_stub(
            &generated.replace("Roze + Maud", "Application home")
        ));
    }

    #[test]
    fn generated_package_name_uses_output_directory() {
        let spec = parse_api(
            r#"
            service HulaAuth {
                rpc Login (LoginReq) returns (LoginResp)
            }

            type LoginReq {
                token: string
            }

            type LoginResp {
                ok: bool
            }
            "#,
        )
        .expect("valid api");
        let root = temp_test_root("rozectl-package-name-test");
        let out = root.join("services/hula-auth");
        fs::create_dir_all(&root).expect("create test root");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("generate rpc project");

        let cargo = fs::read_to_string(out.join("Cargo.toml")).expect("read cargo");
        assert!(cargo.contains(r#"name = "hula-auth""#));
        assert!(!cargo.contains(r#"name = "HulaAuth-service""#));

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn generated_cargo_config_uses_git_cli() {
        assert_eq!(cargo_config(), "[net]\ngit-fetch-with-cli = true\n");
    }

    #[test]
    fn api_generate_outputs_rest_project_only() {
        let root = temp_test_root("rozectl-api-generate-test");
        let api = root.join("user.api");
        let out = root.join("user");
        fs::create_dir_all(&root).expect("create test root");
        fs::write(
            &api,
            r#"
            service user-api {
                get /users/:id (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                id: u64
            }

            type UserResp {
                name: string
            }
            "#,
        )
        .expect("write api");

        registry()
            .dispatch(GeneratorCommand::ApiGenerate {
                api,
                out: out.clone(),
                options: GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
            })
            .expect("generate api project");

        assert!(out.join("src/handler/mod.rs").is_file());
        assert!(out.join("src/handler/users/get_users_id.rs").is_file());
        assert!(out.join("src/middleware/mod.rs").is_file());
        assert!(out.join("src/openapi/mod.rs").is_file());
        let routes = fs::read_to_string(out.join("src/route/mod.rs")).expect("read routes");
        assert!(routes.contains("/healthz"));
        assert!(routes.contains("/readyz"));
        assert!(routes.contains("/startupz"));
        assert!(routes.contains("/metrics"));
        assert!(out.join("src/logic/mod.rs").is_file());
        assert!(out.join("src/logic/users/get_users_id.rs").is_file());
        assert!(out.join("src/config/mod.rs").is_file());
        assert!(out.join("src/types/mod.rs").is_file());
        assert!(!out.join("src/rpc.rs").exists());
        assert!(!out.join("src/client.rs").exists());
        assert!(!out.join("src/pb.rs").exists());
        assert!(!out.join("build.rs").exists());
        assert!(!out.join("proto").exists());
        assert!(fs::read_to_string(out.join("Cargo.toml"))
            .expect("read cargo")
            .contains("roze-rpc"));
        let cargo = fs::read_to_string(out.join("Cargo.toml")).expect("read cargo");
        assert!(cargo.contains("roze-db"));
        assert!(cargo.contains("roze-rate-limit"));
        assert!(cargo.contains("roze-transaction-sql"));
        assert!(!cargo.contains("roze-mongo"));
        assert!(!cargo.contains("toasty"));
        let svc = fs::read_to_string(out.join("src/svc/mod.rs")).expect("read svc");
        assert!(svc.contains("DatabaseConnections"));
        assert!(svc.contains("connect_runtime_optional"));
        assert!(svc.contains("db_shards"));
        assert!(svc.contains("sql_outbox"));
        assert!(svc.contains("pub rate_limiter: Arc<roze_rate_limit::RateLimiter>"));
        assert!(svc.contains("production services with rate limiting require"));
        let config = fs::read_to_string(out.join("config.yaml")).expect("read config");
        assert!(config.contains("profile: development"));
        assert!(config.contains("logging:\n  enabled: true"));
        assert!(config.contains("database:"));
        assert!(config.contains("rate_limiter:"));
        assert!(config.contains("store: auto"));
        assert!(config.contains("dimensions: [route]"));
        assert!(!config.contains("mongo:"));
        assert!(!config.contains("sqlite://"));
        assert!(fs::read_to_string(out.join("src/config/mod.rs"))
            .expect("read config loader")
            .contains("roze_config::load_service_with_application(path)"));
        let handler = fs::read_to_string(out.join("src/handler/users/get_users_id.rs"))
            .expect("read handler");
        assert!(handler.contains("Option<roze_http::client_ip::ClientIp>"));
        assert!(handler.contains("request_ctx.with_metadata(\"client_ip\", client_ip.to_string())"));
        assert!(handler.contains("enforce_route_rate_limit"));

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn diff_project_preserves_business_logic_during_update_preview() {
        let root = temp_test_root("rozectl-diff-update-test");
        let api = root.join("user.api");
        let out = root.join("user");
        fs::create_dir_all(&root).expect("create test root");
        fs::write(
            &api,
            r#"
            service user-api {
                get /users/:id (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                id: u64
            }

            type UserResp {
                name: string
            }
            "#,
        )
        .expect("write api");

        let registry = registry();
        registry
            .dispatch(GeneratorCommand::ApiGenerate {
                api: api.clone(),
                out: out.clone(),
                options: GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
            })
            .expect("generate api project");

        let logic = out.join("src/logic/users/get_users_id.rs");
        fs::write(&logic, "// custom business logic\n").expect("customize logic");
        fs::write(
            &api,
            r#"
            service user-api {
                get /users/:id (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                id: u64
            }

            type UserResp {
                name: string
                email: string
            }
            "#,
        )
        .expect("update api");

        let report = diff_project(
            &out,
            GeneratorCommand::ApiGenerate {
                api,
                out: PathBuf::new(),
                options: GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
            },
            &registry,
        )
        .expect("diff project");

        let normalized_report = report.replace('\\', "/");
        assert!(normalized_report.contains("M src/types/mod.rs"), "{report}");
        assert!(
            !normalized_report.contains("src/logic/users/get_users_id.rs"),
            "{report}"
        );
        assert_eq!(
            fs::read_to_string(logic).expect("read logic"),
            "// custom business logic\n"
        );

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn rpc_driver_selection_survives_updates_and_legacy_manifests() {
        let root = temp_test_root("rozectl-rpc-drivers");
        let out = root.join("orders");
        create_rpc_project(
            "orders",
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .unwrap();
        let path = out.join("Cargo.toml");
        let load = || {
            fs::read_to_string(&path)
                .unwrap()
                .parse::<toml_edit::DocumentMut>()
                .unwrap()
        };
        let update = || {
            registry()
                .dispatch(GeneratorCommand::RpcGenerate {
                    api: out.join("orders.api"),
                    out: out.clone(),
                    options: GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
                })
                .unwrap();
        };
        let mut manifest = load();
        assert_eq!(
            manifest["features"]["default"]
                .as_array()
                .unwrap()
                .get(0)
                .unwrap()
                .as_str(),
            Some("roze-mongo")
        );
        manifest["features"]["default"] = toml_edit::value(toml_edit::Array::new());
        fs::write(&path, manifest.to_string()).unwrap();
        update();
        update();
        assert!(rpc_manifest_options(&out).unwrap().0);
        let main = fs::read_to_string(out.join("src/main.rs")).unwrap();
        assert!(main.contains("orders::{client, pb}"));
        assert!(!main.contains("mod pb;"));
        assert!(load()["features"]["default"].as_array().unwrap().is_empty());
        let svc = fs::read_to_string(out.join("src/svc/mod.rs")).unwrap();
        assert_eq!(svc.matches(r#"#[cfg(feature = "roze-mongo")]"#).count(), 4);
        assert!(svc.contains("config.mongo.is_none()"));
        assert!(!svc.contains("__MONGO_"));

        let mut legacy = load();
        legacy.remove("features");
        legacy["package"].as_table_mut().unwrap().remove("metadata");
        legacy["dependencies"]["roze-mongo"]
            .as_inline_table_mut()
            .unwrap()
            .remove("optional");
        fs::write(&path, legacy.to_string()).unwrap();
        update();
        assert_eq!(rpc_manifest_options(&out).unwrap(), (false, None));
        let main = fs::read_to_string(out.join("src/main.rs")).unwrap();
        assert!(main.contains("mod pb;"));
        assert!(main.contains("mod client;"));
        let svc = fs::read_to_string(out.join("src/svc/mod.rs")).unwrap();
        assert!(svc.contains("roze_mongo::connect_optional"));
        assert!(!svc.contains("feature = \"roze-mongo\""));
        assert!(!svc.contains("__MONGO_"));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn rpc_generate_outputs_rpc_project_only() {
        let root = temp_test_root("rozectl-rpc-generate-test");
        let api = root.join("user.api");
        let out = root.join("user");
        fs::create_dir_all(&root).expect("create test root");
        fs::write(
            &api,
            r#"
            service user {
                rpc GetUser (GetUserReq) returns (GetUserResp)
            }

            type GetUserReq {
                id: u64
            }

            type GetUserResp {
                id: u64
            }
            "#,
        )
        .expect("write api");

        registry()
            .dispatch(GeneratorCommand::RpcGenerate {
                api,
                out: out.clone(),
                options: GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
            })
            .expect("generate rpc project");

        assert!(out.join("src/server/mod.rs").is_file());
        assert!(out.join("src/lib.rs").is_file());
        assert!(out.join("src/client/mod.rs").is_file());
        assert!(out.join("src/config/mod.rs").is_file());
        assert!(out.join("src/pb/mod.rs").is_file());
        assert!(out.join("src/types/mod.rs").is_file());
        assert!(out.join("src/logic/get_user.rs").is_file());
        assert!(out.join("build.rs").is_file());
        assert!(out.join("proto/service.proto").is_file());
        assert!(!out.join("src/handler").exists());
        assert!(!out.join("src/openapi.rs").exists());
        assert!(!out.join("src/config.rs").exists());
        assert!(!out.join("src/types.rs").exists());
        assert!(!fs::read_to_string(out.join("Cargo.toml"))
            .expect("read cargo")
            .contains("roze-http"));
        let cargo = fs::read_to_string(out.join("Cargo.toml")).expect("read cargo");
        assert!(!cargo.contains("toasty"));
        assert!(cargo.contains("roze-rate-limit"));
        let lib = fs::read_to_string(out.join("src/lib.rs")).expect("read lib");
        assert!(lib.contains("pub mod client;"));
        assert!(lib.contains("pub mod pb;"));
        let config = fs::read_to_string(out.join("config.yaml")).expect("read config");
        assert!(config.contains("profile: development"));
        assert!(config.contains("logging:\n  enabled: true"));
        assert!(config.contains("url: env://DATABASE_URL"));
        assert!(config.contains("rate_limiter:"));
        assert!(config.contains("store: auto"));
        assert!(config.contains("dimensions: [route]"));
        assert!(!config.contains("sqlite://"));
        assert!(fs::read_to_string(out.join("src/config/mod.rs"))
            .expect("read config loader")
            .contains("roze_config::load_service_with_application(path)"));
        let service_context =
            fs::read_to_string(out.join("src/svc/mod.rs")).expect("read service context");
        assert!(service_context.contains("pub rate_limiter: Arc<roze_rate_limit::RateLimiter>"));
        let server = fs::read_to_string(out.join("src/server/mod.rs")).expect("read server");
        assert!(server.contains("roze_rpc::rpc::run_method("));

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn probes_keep_root_and_prefixed_paths() {
        let mut spec = parse_api("service probe-api {\n @handler ping\n get /ping\n}").unwrap();
        for prefix in ["", "/api/v1"] {
            spec.server.get_or_insert_with(Default::default).prefix = Some(prefix.to_owned());
            let routes = rest::render_route_mod(&spec);
            let public = auth_public_routes_yaml(&spec);
            for (path, handler) in rest::PROBES {
                assert_eq!(
                    routes
                        .matches(&format!(".route(\"{path}\", get({handler}))"))
                        .count(),
                    1
                );
                assert!(routes.contains(&format!(".route(\"{prefix}{path}\", get({handler}))")));
                assert!(public.contains(&format!("\"{prefix}{path}\"")));
                if !prefix.is_empty() {
                    assert!(public.contains(&format!("\"GET {path}\"")));
                }
            }
            assert!(routes.contains("ProbeKind::Liveness => report.alive"));
            assert!(routes.contains("ProbeKind::Readiness | ProbeKind::Startup => report.ready"));
            assert!(routes.contains("StatusCode::SERVICE_UNAVAILABLE"));
        }
    }

    #[test]
    fn websocket_route_and_logic_survive_two_updates() {
        let spec = parse_api(
            r#"
            @server (
                prefix: /api/v1
            )
            service realtime-api {
                @websocket
                @handler realtime
                get /ws
            }
            "#,
        )
        .expect("valid WebSocket API");
        let root = temp_test_root("rozectl-websocket-update");
        let out = root.join("realtime-api");
        fs::create_dir_all(&root).expect("create test root");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        generate_rest_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("initial generation");
        let logic = out.join("src/logic/ws/realtime.rs");
        fs::write(&logic, "// application-owned WebSocket logic\n")
            .expect("customize WebSocket logic");

        for _ in 0..2 {
            generate_rest_project(
                &spec,
                &out,
                GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
            )
            .expect("update generation");
        }

        assert_eq!(
            fs::read_to_string(&logic).expect("read preserved logic"),
            "// application-owned WebSocket logic\n"
        );
        assert!(fs::read_to_string(out.join("src/route/ws.rs"))
            .expect("read route")
            .contains(".route(\"/api/v1/ws\", get(handler::ws::realtime))"));
        let route_mod =
            fs::read_to_string(out.join("src/route/mod.rs")).expect("read route metadata");
        assert!(route_mod.contains("pub const WEBSOCKET_PUBLIC_ROUTES"));
        assert!(route_mod.contains("\"GET /api/v1/ws\""));
        let config = fs::read_to_string(out.join("config.yaml")).expect("read config");
        assert!(config.contains("\"GET /api/v1/ws\""));
        assert!(config.contains("\"/api/v1/healthz\""));
        let main = fs::read_to_string(out.join("src/main.rs")).expect("read main");
        assert!(main.contains("for route in route::WEBSOCKET_PUBLIC_ROUTES"));
        assert!(main.contains("roze_config::service_config_path(env!(\"CARGO_MANIFEST_DIR\"))"));
        let handler =
            fs::read_to_string(out.join("src/handler/ws/realtime.rs")).expect("read handler");
        assert!(handler.contains("request_ctx.with_metadata(\"client_ip\", client_ip.to_string())"));
        assert!(!openapi_document(&spec)["paths"]
            .as_object()
            .expect("OpenAPI paths")
            .contains_key("/api/v1/ws"));
        assert!(!client::render_ts_client(&spec).contains("/ws"));
        assert!(!client::render_js_client(&spec).contains("/ws"));
        assert!(!render_mock_main(&spec).contains("/ws"));
        assert!(!render_http_smoke_tests(&spec, "http://127.0.0.1:3000").contains("/ws"));

        fs::remove_dir_all(root).expect("remove test root");
    }

    #[test]
    #[ignore = "compile-smoke: generates a REST project and runs cargo check/clippy"]
    fn generated_rest_project_compiles_with_model_and_search() {
        let root = generated_compile_workspace("rozectl-rest-compile-smoke");
        let api = root.join("user.api");
        let model = root.join("user.model");
        let search = root.join("user.search");
        let out = root.join("apps/user-api");
        fs::write(
            &api,
            r#"
            @server (
                prefix: /api
            )
            service user-api {
                @handler getUser
                get /users/:id (GetUserReq) returns (UserResp)
                @handler createUser
                post /users (CreateUserReq) returns (UserResp)
                @websocket
                @handler realtime
                get /ws
            }

            type (
                GetUserReq {
                    id u64 `path:"id"`
                }

                CreateUserReq {
                    name string `json:"name"`
                    email string `json:"email"`
                    code string `json:"code" validate:"code"`
                    config string `json:"config" validate:"json"`
                    offset int `json:"offset" validate:"nonnegative"`
                    page int `json:"page" validate:"page"`
                    limit int `json:"limit" validate:"limit"`
                    codes []string `json:"codes" validate:"min_items=1,max_items=3,dive,code"`
                }

                UserResp {
                    id u64 `json:"id"`
                    name string `json:"name"`
                    email string `json:"email"`
                }
            )
            "#,
        )
        .expect("write api");
        fs::write(
            &model,
            r#"
            model User {
                table: users
                primary: id
                cache: true
                field id u64
                field name string
                field email string
                field created_at datetime
                unique_index: email
            }
            "#,
        )
        .expect("write model");
        fs::write(
            &search,
            r#"
            index users
            primary id
            field id u64 primary filterable sortable
            field name text searchable
            field email keyword filterable
            field created_at datetime sortable
            "#,
        )
        .expect("write search");

        registry()
            .dispatch(GeneratorCommand::ApiGenerate {
                api: api.clone(),
                out: out.clone(),
                options: GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
            })
            .expect("generate rest project");
        register_workspace_member(&out).expect("register rest smoke workspace member");
        fs::write(
            out.join("src/logic/support.rs"),
            "pub fn shared_value() -> u64 { 1 }\n",
        )
        .expect("write REST logic support");
        fs::remove_file(out.join("src/logic/prelude.rs")).expect("remove REST logic prelude");
        let mut legacy_logic =
            fs::read_to_string(out.join("src/logic/mod.rs")).expect("read REST logic index");
        legacy_logic = legacy_logic.replace("include!(\"prelude.rs\");\n\n", "");
        legacy_logic.push_str("\nmod support;\npub use support::shared_value;\n");
        fs::write(out.join("src/logic/mod.rs"), legacy_logic)
            .expect("write legacy REST logic index");
        fs::write(
            out.join("src/logic/users/admin_map.rs"),
            "pub fn mapped_value() -> u64 { 2 }\n",
        )
        .expect("write REST group logic support");
        fs::remove_file(out.join("src/logic/users/prelude.rs"))
            .expect("remove REST group logic prelude");
        let mut legacy_group_logic = fs::read_to_string(out.join("src/logic/users/mod.rs"))
            .expect("read REST group logic index");
        legacy_group_logic = legacy_group_logic.replace("include!(\"prelude.rs\");\n\n", "");
        legacy_group_logic.push_str("\npub mod admin_map;\npub use admin_map::mapped_value;\n");
        fs::write(out.join("src/logic/users/mod.rs"), legacy_group_logic)
            .expect("write legacy REST group logic index");
        fs::write(
            out.join("src/application.rs"),
            "use crate::svc::ServiceContext;\n\npub async fn configure_context(ctx: ServiceContext) -> anyhow::Result<ServiceContext> {\n    Ok(ctx)\n}\n",
        )
        .expect("write legacy REST application hook");
        for _ in 0..2 {
            registry()
                .dispatch(GeneratorCommand::ApiGenerate {
                    api: api.clone(),
                    out: out.clone(),
                    options: GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
                })
                .expect("update REST project");
        }
        let prelude =
            fs::read_to_string(out.join("src/logic/prelude.rs")).expect("read REST logic prelude");
        assert!(prelude.contains("mod support;"));
        assert!(prelude.contains("pub use support::shared_value;"));
        let group_prelude = fs::read_to_string(out.join("src/logic/users/prelude.rs"))
            .expect("read REST group logic prelude");
        assert!(group_prelude.contains("pub mod admin_map;"));
        assert!(group_prelude.contains("pub use admin_map::mapped_value;"));
        assert!(fs::read_to_string(out.join("src/application.rs"))
            .expect("read migrated REST application hook")
            .contains("pub fn register_services("));
        fs::create_dir_all(out.join("src/bin")).expect("create extra binary directory");
        fs::write(
            out.join("src/bin/scheduler-worker.rs"),
            "#[path = \"../config/mod.rs\"]\nmod config;\n\nfn main() {\n    let _ = config::load(\"config.yaml\");\n}\n",
        )
        .expect("write extra generated-project binary");
        model::generate_model_project(
            &fs::read_to_string(&model).expect("read model"),
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
            model::ModelFormat::Dsl,
            model::ModelOrm::Toasty,
        )
        .expect("generate model");
        search::generate_search_project(
            &search,
            search::SearchEngine::Elasticsearch,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
        )
        .expect("generate search");

        cargo_check_generated(&out.join("Cargo.toml"));
        cargo_clippy_generated(&out.join("Cargo.toml"));
        fs::remove_dir_all(root).expect("remove compile workspace");
    }

    #[test]
    #[ignore = "compile-smoke: generates a Maud REST project and runs cargo check"]
    fn generated_maud_rest_project_compiles_and_updates() {
        let root = generated_compile_workspace("rozectl-maud-rest-compile-smoke");
        let api = root.join("web.api");
        let out = root.join("apps/web");
        fs::write(
            &api,
            r#"
            service web {
                @maud
                @handler home
                get / (HomeReq)
            }

            type HomeReq {
                name string `query:"name" validate:"optional"`
            }
            "#,
        )
        .expect("write Maud API");

        registry()
            .dispatch(GeneratorCommand::ApiGenerate {
                api: api.clone(),
                out: out.clone(),
                options: GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
            })
            .expect("generate Maud REST project");
        register_workspace_member(&out).expect("register Maud REST workspace member");
        registry()
            .dispatch(GeneratorCommand::ApiGenerate {
                api,
                out: out.clone(),
                options: GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
            })
            .expect("update Maud REST project");

        let manifest = fs::read_to_string(out.join("Cargo.toml")).expect("read manifest");
        assert!(manifest.contains("maud"));
        cargo_check_generated(&out.join("Cargo.toml"));
        fs::remove_dir_all(root).expect("remove Maud compile workspace");
    }

    #[test]
    #[ignore = "compile-smoke: generates an RPC project and runs cargo check/clippy"]
    fn generated_rpc_project_compiles() {
        let root = generated_compile_workspace("rozectl-rpc-compile-smoke");
        let api = root.join("user-rpc.api");
        let out = root.join("apps/user-rpc");
        fs::write(
            &api,
            r#"
            service user {
                rpc GetUser (GetUserReq) returns (GetUserResp)
                rpc CreateUser (CreateUserReq) returns (CreateUserResp)
            }

            type (
                GetUserReq {
                    id: u64
                }

                GetUserResp {
                    id: u64
                    name: string
                }

                CreateUserReq {
                    name: string
                    email: string
                    code: string `validate:"code"`
                    config: string `validate:"json"`
                    offset: int `validate:"nonnegative"`
                    page: int `validate:"page"`
                    limit: int `validate:"limit"`
                    codes: []string `validate:"min_items=1,max_items=3,dive,code"`
                }

                CreateUserResp {
                    id: u64
                }
            )
            "#,
        )
        .expect("write rpc api");

        registry()
            .dispatch(GeneratorCommand::RpcGenerate {
                api: api.clone(),
                out: out.clone(),
                options: GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
            })
            .expect("generate rpc project");
        register_workspace_member(&out).expect("register rpc smoke workspace member");
        fs::write(
            out.join("src/logic/support.rs"),
            "pub fn shared_value() -> u64 { 1 }\n",
        )
        .expect("write RPC logic support");
        fs::remove_file(out.join("src/logic/prelude.rs")).expect("remove RPC logic prelude");
        let mut legacy_logic =
            fs::read_to_string(out.join("src/logic/mod.rs")).expect("read RPC logic index");
        legacy_logic = legacy_logic.replace("include!(\"prelude.rs\");\n\n", "");
        legacy_logic.push_str("\nmod support;\npub use support::shared_value;\n");
        fs::write(out.join("src/logic/mod.rs"), legacy_logic)
            .expect("write legacy RPC logic index");
        fs::write(
            out.join("src/application.rs"),
            "use crate::svc::ServiceContext;\n\npub async fn configure_context(ctx: ServiceContext) -> anyhow::Result<ServiceContext> {\n    Ok(ctx)\n}\n",
        )
        .expect("write legacy RPC application hook");
        for _ in 0..2 {
            registry()
                .dispatch(GeneratorCommand::RpcGenerate {
                    api: api.clone(),
                    out: out.clone(),
                    options: GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
                })
                .expect("update RPC project");
        }
        let prelude =
            fs::read_to_string(out.join("src/logic/prelude.rs")).expect("read RPC logic prelude");
        assert!(prelude.contains("mod support;"));
        assert!(prelude.contains("pub use support::shared_value;"));
        assert!(fs::read_to_string(out.join("src/application.rs"))
            .expect("read migrated RPC application hook")
            .contains("pub fn register_services("));
        let model_source = r#"
            CREATE TABLE users (
                id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            );
            "#;
        model::generate_model_project(
            model_source,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
            model::ModelFormat::Sql,
            model::ModelOrm::Toasty,
        )
        .expect("generate Toasty model in RPC project");
        registry()
            .dispatch(GeneratorCommand::RpcGenerate {
                api: api.clone(),
                out: out.clone(),
                options: GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
            })
            .expect("update RPC project after model generation");
        model::generate_model_project(
            model_source,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
            model::ModelFormat::Sql,
            model::ModelOrm::Toasty,
        )
        .expect("repeat Toasty model generation after RPC update");

        cargo_check_generated(&out.join("Cargo.toml"));
        cargo_generated(&out.join("Cargo.toml"), "check", &["--no-default-features"]);
        cargo_clippy_generated(&out.join("Cargo.toml"));
        fs::remove_dir_all(root).expect("remove compile workspace");
    }

    #[test]
    #[ignore = "compile-smoke: generates a stream worker project and runs cargo check/clippy"]
    fn generated_stream_project_compiles() {
        let root = generated_compile_workspace("rozectl-stream-compile-smoke");
        let workspace_manifest = root.join("Cargo.toml");
        let workspace = fs::read_to_string(&workspace_manifest).expect("read compile workspace");
        fs::write(
            &workspace_manifest,
            workspace.replacen(
                "[workspace]\n",
                "[workspace]\nexclude = [\"services/user-stream-standalone\"]\n",
                1,
            ),
        )
        .expect("exclude standalone services");
        let api = root.join("user-stream.api");
        fs::write(
            &api,
            r#"
            service user {
                rpc UserCreated (UserCreatedReq) returns (UserCreatedResp)
                rpc UserDeleted (UserDeletedReq) returns (UserDeletedResp)
            }

            type (
                UserCreatedReq {
                    id: u64
                    email: string
                }

                UserCreatedResp {
                    ok: bool
                }

                UserDeletedReq {
                    id: u64
                }

                UserDeletedResp {
                    ok: bool
                }
            )
            "#,
        )
        .expect("write stream api");

        let application_events = root.join("apps/application-events");
        fs::create_dir_all(application_events.join("src"))
            .expect("create application dependency crate");
        fs::write(
            application_events.join("Cargo.toml"),
            "[package]\nname = \"application-events\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\n",
        )
        .expect("write application dependency manifest");
        fs::write(
            application_events.join("src/lib.rs"),
            "pub fn marker() -> &'static str { \"application-events\" }\n",
        )
        .expect("write application dependency library");
        register_workspace_member(&application_events)
            .expect("register application dependency crate");

        for (name, broker) in [
            ("user-stream-memory", StreamBroker::Memory),
            ("user-stream-rust-native", StreamBroker::RustNative),
        ] {
            let out = root.join("apps").join(name);
            write_stream_worker_project_with_broker(
                &api,
                &out,
                GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
                broker,
            )
            .expect("generate stream project");

            let manifest_path = out.join("Cargo.toml");
            let mut manifest = fs::read_to_string(&manifest_path)
                .expect("read generated stream manifest")
                .parse::<toml_edit::DocumentMut>()
                .expect("parse generated stream manifest");
            let dependencies = manifest["dependencies"]
                .as_table_mut()
                .expect("stream dependencies");
            dependencies.insert(
                "application-events",
                r#"{ path = "../application-events" }"#
                    .parse::<toml_edit::Item>()
                    .expect("application dependency"),
            );
            dependencies.insert(
                "roze-context",
                r#"{ path = "../../crates/roze-context" }"#
                    .parse::<toml_edit::Item>()
                    .expect("application Roze dependency"),
            );
            fs::write(&manifest_path, manifest.to_string())
                .expect("write application Stream dependencies");
            let consumer_path = out.join("src/stream/consumer.rs");
            let custom_consumer = fs::read_to_string(&consumer_path)
                .expect("read generated consumer")
                + "\n#[allow(dead_code)]\nfn application_dependency_compile_check() {\n    let _ = application_events::marker();\n    let _: Option<roze_context::Context> = None;\n}\n";
            fs::write(&consumer_path, &custom_consumer)
                .expect("write application consumer behavior");

            for _ in 0..2 {
                write_stream_worker_project_with_broker(
                    &api,
                    &out,
                    GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
                    broker,
                )
                .expect("update Stream project with application dependencies");
            }
            let updated_manifest =
                fs::read_to_string(&manifest_path).expect("read updated Stream manifest");
            assert!(updated_manifest.contains("application-events"));
            assert!(updated_manifest.contains("roze-context"));
            assert_eq!(
                fs::read_to_string(&consumer_path).expect("read preserved consumer"),
                custom_consumer
            );

            cargo_check_generated(&manifest_path);
            cargo_clippy_generated(&manifest_path);
        }

        let standalone = root.join("services/user-stream-standalone");
        for mode in [
            GenerateMode::Create,
            GenerateMode::Update,
            GenerateMode::Update,
        ] {
            write_stream_worker_project_with_broker(
                &api,
                &standalone,
                GenerateOptions::new(mode, DependencySource::Path),
                StreamBroker::Memory,
            )
            .expect("generate excluded standalone stream project");
        }
        let manifest =
            fs::read_to_string(standalone.join("Cargo.toml")).expect("read standalone manifest");
        assert!(manifest.contains("version = \"0.1.0\""));
        assert!(!manifest.contains(".workspace = true"));
        cargo_check_generated(&standalone.join("Cargo.toml"));
        cargo_clippy_generated(&standalone.join("Cargo.toml"));

        fs::remove_dir_all(root).expect("remove compile workspace");
    }

    #[test]
    #[ignore = "compile-smoke: generates and compiles the three production reference systems"]
    fn generated_production_reference_systems_compile() {
        let root = generated_compile_workspace("rozectl-production-reference-systems");
        let fixtures = repo_root().join("example/production-systems");
        let options = GenerateOptions::new(GenerateMode::Create, DependencySource::Path);
        let update = GenerateOptions::new(GenerateMode::Update, DependencySource::Path);

        let inventory_api = fixtures.join("rest-crud/inventory.api");
        let inventory_out = root.join("apps/inventory-api");
        registry()
            .dispatch(GeneratorCommand::ApiGenerate {
                api: inventory_api.clone(),
                out: inventory_out.clone(),
                options,
            })
            .expect("generate inventory API");
        register_workspace_member(&inventory_out).expect("register inventory API");
        model::generate_model_project(
            &fs::read_to_string(fixtures.join("rest-crud/inventory.sql"))
                .expect("read inventory schema"),
            &inventory_out,
            update,
            model::ModelFormat::Sql,
            model::ModelOrm::Toasty,
        )
        .expect("generate inventory model");
        search::generate_search_project(
            &fixtures.join("rest-crud/inventory.search"),
            search::SearchEngine::Elasticsearch,
            &inventory_out,
            update,
        )
        .expect("generate inventory search");
        registry()
            .dispatch(GeneratorCommand::ApiGenerate {
                api: inventory_api,
                out: inventory_out.clone(),
                options: update,
            })
            .expect("update inventory API");
        assert_generated_operations_assets(&inventory_out);

        let catalog_api = fixtures.join("service-mesh/catalog-rpc.api");
        let catalog_out = root.join("apps/catalog-rpc");
        registry()
            .dispatch(GeneratorCommand::RpcGenerate {
                api: catalog_api.clone(),
                out: catalog_out.clone(),
                options,
            })
            .expect("generate catalog RPC");
        register_workspace_member(&catalog_out).expect("register catalog RPC");

        let checkout_api = fixtures.join("service-mesh/checkout.api");
        let checkout_out = root.join("apps/checkout-api");
        registry()
            .dispatch(GeneratorCommand::ApiGenerate {
                api: checkout_api.clone(),
                out: checkout_out.clone(),
                options,
            })
            .expect("generate checkout API");
        register_workspace_member(&checkout_out).expect("register checkout API");
        crate::service::add_dependency(
            &checkout_out,
            crate::service::AddDependency {
                name: "catalog".to_string(),
                crate_name: "catalog-rpc".to_string(),
                path: PathBuf::from("../catalog-rpc"),
                contract: Some(catalog_api.clone()),
                target: None,
                endpoints: vec!["127.0.0.1:18100".to_string()],
                etcd_hosts: Vec::new(),
                etcd_key: None,
                timeout_ms: 1500,
            },
        )
        .expect("add managed catalog dependency");
        model::generate_model_project(
            &fs::read_to_string(fixtures.join("service-mesh/checkout.sql"))
                .expect("read checkout schema"),
            &checkout_out,
            update,
            model::ModelFormat::Sql,
            model::ModelOrm::Toasty,
        )
        .expect("generate checkout model");
        registry()
            .dispatch(GeneratorCommand::RpcGenerate {
                api: catalog_api,
                out: catalog_out.clone(),
                options: update,
            })
            .expect("update catalog RPC");
        registry()
            .dispatch(GeneratorCommand::ApiGenerate {
                api: checkout_api,
                out: checkout_out.clone(),
                options: update,
            })
            .expect("update checkout API");
        crate::service::sync(&checkout_out, true).expect("check managed dependency sync");
        assert_generated_operations_assets(&catalog_out);
        assert_generated_operations_assets(&checkout_out);

        let order_api = fixtures.join("event-commerce/order.api");
        let order_out = root.join("apps/order-api");
        registry()
            .dispatch(GeneratorCommand::ApiGenerate {
                api: order_api.clone(),
                out: order_out.clone(),
                options,
            })
            .expect("generate order API");
        register_workspace_member(&order_out).expect("register order API");
        model::generate_model_project(
            &fs::read_to_string(fixtures.join("event-commerce/order.sql"))
                .expect("read order schema"),
            &order_out,
            update,
            model::ModelFormat::Sql,
            model::ModelOrm::Toasty,
        )
        .expect("generate order model");
        registry()
            .dispatch(GeneratorCommand::ApiGenerate {
                api: order_api,
                out: order_out.clone(),
                options: update,
            })
            .expect("update order API");
        assert_generated_operations_assets(&order_out);

        let events_api = fixtures.join("event-commerce/order-events.api");
        let events_out = root.join("apps/order-events");
        write_stream_worker_project(&events_api, &events_out, options)
            .expect("generate order event worker");
        write_stream_worker_project(&events_api, &events_out, update)
            .expect("update order event worker");

        for project in [
            &inventory_out,
            &catalog_out,
            &checkout_out,
            &order_out,
            &events_out,
        ] {
            cargo_check_generated(&project.join("Cargo.toml"));
        }

        fs::remove_dir_all(root).expect("remove reference systems workspace");
    }

    fn assert_generated_operations_assets(project: &Path) {
        for asset in [
            "ops/production-evidence.md",
            "ops/prometheus-rules.yaml",
            "ops/grafana-dashboard.json",
            "ops/slo.yaml",
            "ops/incident-response.yaml",
            "ops/release-rollout.yaml",
        ] {
            assert!(
                project.join(asset).is_file(),
                "missing generated operations asset {}",
                project.join(asset).display()
            );
        }
    }

    #[test]
    #[ignore = "compile-smoke: generates HTTP and multi-service smoke tests and runs cargo check"]
    fn generated_http_smoke_project_compiles() {
        let root = generated_compile_workspace("rozectl-http-smoke-compile");
        let api = root.join("smoke.api");
        let out = root.join("apps/smoke-tests");
        fs::write(
            &api,
            r#"
            service smoke-api {
                @handler createItem
                post /items (CreateItemReq) returns (ItemResp)
            }
            type CreateItemReq {
                name string `json:"name"`
            }
            type ItemResp {
                id u64 `json:"id"`
            }
            "#,
        )
        .expect("write smoke api");

        write_http_smoke_test_project(&api, &out, "http://127.0.0.1:3000", false)
            .expect("generate smoke tests");
        register_workspace_member(&out).expect("register smoke workspace member");
        cargo_check_generated(&out.join("Cargo.toml"));
        fs::remove_dir_all(root).expect("remove compile workspace");
    }

    #[test]
    fn writes_stream_worker_project() {
        let root = temp_test_root("rozectl-stream-gen");
        fs::create_dir_all(&root).expect("create stream root");
        let api = root.join("user.api");
        let out = root.join("stream");
        fs::write(
            &api,
            r#"
            service user {
                rpc UserCreated (UserCreatedReq) returns (UserCreatedResp)
            }

            type (
                UserCreatedReq {
                    id: u64
                    email: string
                }

                UserCreatedResp {
                    ok: bool
                }
            )
            "#,
        )
        .expect("write api");

        write_stream_worker_project(
            &api,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("write stream project");

        let envelope =
            fs::read_to_string(out.join("src/stream/envelope.rs")).expect("read envelope");
        assert!(envelope.contains("TOPIC_USER_CREATED"));
        assert!(envelope.contains("\"user.user_created\""));
        let producer =
            fs::read_to_string(out.join("src/stream/producer.rs")).expect("read producer");
        assert!(producer.contains("publish_user_created"));
        let consumer =
            fs::read_to_string(out.join("src/stream/consumer.rs")).expect("read consumer");
        let main = fs::read_to_string(out.join("src/main.rs")).expect("read main");
        let manifest = fs::read_to_string(out.join("Cargo.toml")).expect("read manifest");
        assert!(main.contains("use roze_service::ServiceGroup;"));
        assert!(main.contains("let _tracing_guard = roze_log::init_tracing_with_logging"));
        assert!(main.contains("roze_kafka::build_runtime(&config.kafka).await?"));
        assert!(main.contains(
            "stream::consumer::run(subscriber.as_ref(), &stream_config, shutdown).await"
        ));
        assert!(main.contains("\"service configuration loaded\""));
        assert!(main.contains("event = roze_log::events::SERVICE_CONFIG_LOADED"));
        assert!(main.contains("event = roze_log::events::SERVICE_STOPPED"));
        assert!(main.contains("\"service starting\""));
        assert!(main.contains("\"service stopped\""));
        assert!(main.contains("\"service failed\""));
        assert!(consumer.contains("ShutdownListener"));
        assert!(consumer.contains("tokio::select!"));
        assert!(consumer.contains("\"stream subscription ready\""));
        assert!(consumer.contains("\"stream topic binding resolved\""));
        assert!(consumer.contains("message_id = %delivery.message().debug_id()"));
        assert!(consumer.contains("\"stream message received\""));
        assert!(consumer.contains("event = \"stream.message.received\""));
        assert!(consumer.contains("event = \"stream.message.completed\""));
        assert!(consumer.contains("event = \"stream.message.nacked\""));
        assert!(consumer.contains("request_id = %request_id"));
        assert!(consumer.contains("trace_id = %trace_id"));
        assert!(consumer.contains("elapsed_ms = dispatch_started.elapsed().as_millis()"));
        assert!(!consumer.contains("?error"));
        assert!(consumer.contains("event = \"application.logic.started\""));
        assert!(consumer.contains("event = \"application.logic.completed\""));
        assert!(consumer.contains("\"stream shutdown requested\""));
        assert!(consumer.contains("\"stream workers stopped\""));
        assert!(consumer.contains("handle_user_created"));
        assert!(manifest.contains("roze-service"));
        assert!(manifest.contains("roze-shutdown"));
        assert!(manifest.contains("roze-config"));
        assert!(manifest.contains("roze-log"));
        assert!(manifest.contains(r#"features = ["memory"]"#));
        assert!(fs::read_to_string(out.join("README.md"))
            .expect("read readme")
            .contains("`user.user_created.dlq`"));

        for (broker, feature, provider) in [
            (StreamBroker::Rdkafka, "rdkafka", "rdkafka"),
            (StreamBroker::RdkafkaCmake, "rdkafka-cmake", "rdkafka"),
            (StreamBroker::RustNative, "rskafka", "rust-native"),
        ] {
            let provider_out = root.join(broker.provider_name());
            write_stream_worker_project_with_broker(
                &api,
                &provider_out,
                GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
                broker,
            )
            .expect("write provider stream project");
            let first_main =
                fs::read_to_string(provider_out.join("src/main.rs")).expect("read provider main");
            let first_manifest = fs::read_to_string(provider_out.join("Cargo.toml"))
                .expect("read provider manifest");
            for _ in 0..2 {
                write_stream_worker_project_with_broker(
                    &api,
                    &provider_out,
                    GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
                    broker,
                )
                .expect("update provider stream project");
            }
            let manifest = fs::read_to_string(provider_out.join("Cargo.toml"))
                .expect("read provider manifest");
            let config =
                fs::read_to_string(provider_out.join("config.yaml")).expect("read provider config");
            assert!(config.contains("profile: development"));
            assert!(config.contains("logging:\n  enabled: true"));
            assert_eq!(
                fs::read_to_string(provider_out.join("src/main.rs")).expect("reread provider main"),
                first_main
            );
            assert_eq!(manifest, first_manifest);
            assert!(manifest.contains(&format!(r#"features = ["{feature}"]"#)));
            assert!(config.contains(&format!("provider: {provider}")));
        }
        let native_readme =
            fs::read_to_string(root.join("rust-native/README.md")).expect("read native readme");
        assert!(native_readme.contains("experimental and publish-only"));

        fs::remove_dir_all(root).expect("remove stream root");
    }

    #[test]
    fn stream_generation_is_rustfmt_clean_in_every_mode_and_preserves_business_code() {
        let root = temp_test_root("rozectl-stream-rustfmt-matrix");
        fs::create_dir_all(&root).expect("create stream root");
        let api = root.join("events.api");
        fs::write(
            &api,
            r#"
            service events {
                rpc EventCreated (EventCreatedReq) returns (EventCreatedResp)
            }
            type (
                EventCreatedReq {
                    id: u64
                    labels: []string
                }
                EventCreatedResp {
                    accepted: bool
                }
            )
            "#,
        )
        .expect("write stream api");

        for broker in [
            StreamBroker::Memory,
            StreamBroker::Rdkafka,
            StreamBroker::RdkafkaCmake,
            StreamBroker::RustNative,
        ] {
            let out = root.join(broker.provider_name());
            write_stream_worker_project_with_broker(
                &api,
                &out,
                GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
                broker,
            )
            .expect("create stream project");
            cargo_fmt_generated(&out.join("Cargo.toml"));

            let consumer = out.join("src/stream/consumer.rs");
            let custom_consumer = fs::read_to_string(&consumer)
                .expect("read generated stream consumer")
                + "\n// Application-owned stream behavior.\n";
            fs::write(&consumer, &custom_consumer).expect("customize stream consumer");
            write_stream_worker_project_with_broker(
                &api,
                &out,
                GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
                broker,
            )
            .expect("update stream project");
            assert_eq!(
                fs::read_to_string(&consumer).expect("read preserved stream consumer"),
                custom_consumer
            );
            cargo_fmt_generated(&out.join("Cargo.toml"));

            write_stream_worker_project_with_broker(
                &api,
                &out,
                GenerateOptions::new(GenerateMode::Force, DependencySource::Git),
                broker,
            )
            .expect("force stream project");
            assert_ne!(
                fs::read_to_string(&consumer).expect("read replaced stream consumer"),
                custom_consumer
            );
            cargo_fmt_generated(&out.join("Cargo.toml"));
        }

        fs::remove_dir_all(root).expect("remove stream root");
    }

    #[test]
    fn stream_update_preserves_application_manifest_dependencies() {
        let root = temp_test_root("rozectl-stream-application-dependencies");
        fs::create_dir_all(&root).expect("create stream root");
        let api = root.join("events.api");
        let out = root.join("events-worker");
        fs::write(
            &api,
            r#"
            service events {
                rpc EventCreated (EventCreatedReq) returns (EventCreatedResp)
            }
            type EventCreatedReq {
                id: u64
            }
            type EventCreatedResp {
                accepted: bool
            }
            "#,
        )
        .expect("write stream api");

        write_stream_worker_project_with_broker(
            &api,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
            StreamBroker::RdkafkaCmake,
        )
        .expect("create stream project");

        let manifest_path = out.join("Cargo.toml");
        let mut manifest = fs::read_to_string(&manifest_path)
            .expect("read stream manifest")
            .parse::<toml_edit::DocumentMut>()
            .expect("parse stream manifest");
        let dependencies = manifest["dependencies"]
            .as_table_mut()
            .expect("dependencies table");
        dependencies.insert(
            "allocation-rpc",
            r#"{ path = "../allocation-rpc", features = ["client"] }"#
                .parse::<toml_edit::Item>()
                .expect("application RPC dependency"),
        );
        dependencies.insert(
            "roze-context",
            r#"{ git = "https://github.com/roze-team/roze.git" }"#
                .parse::<toml_edit::Item>()
                .expect("application Roze dependency"),
        );
        manifest["dev-dependencies"]["application-test-support"] = toml_edit::value("1.0");
        fs::write(&manifest_path, manifest.to_string()).expect("customize stream manifest");
        let customized = fs::read_to_string(&manifest_path).expect("read customized manifest");

        for _ in 0..2 {
            write_stream_worker_project_with_broker(
                &api,
                &out,
                GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
                StreamBroker::RdkafkaCmake,
            )
            .expect("update stream project");
        }

        let updated = fs::read_to_string(&manifest_path).expect("read updated manifest");
        assert_ne!(updated, customized);
        assert!(updated.contains("allocation-rpc"));
        assert!(updated.contains("roze-context"));
        assert!(updated.contains(&format!(r#"rev = "{ROZE_GIT_REV}""#)));
        assert!(updated.contains("application-test-support"));
        assert!(updated.contains(r#"features = ["rdkafka-cmake"]"#));

        let consumer_path = out.join("src/stream/consumer.rs");
        let consumer = fs::read_to_string(&consumer_path).expect("read consumer before failure");
        let invalid_manifest = "[package]\nname = \"broken\"\n[dependencies]\nbroken = {\n";
        fs::write(&manifest_path, invalid_manifest).expect("write invalid manifest");
        let error = write_stream_worker_project_with_broker(
            &api,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
            StreamBroker::RdkafkaCmake,
        )
        .expect_err("invalid application manifest must fail transactionally");
        assert!(error.to_string().contains("Stream Cargo.toml"));
        assert_eq!(
            fs::read_to_string(&manifest_path).expect("read preserved invalid manifest"),
            invalid_manifest
        );
        assert_eq!(
            fs::read_to_string(&consumer_path).expect("read preserved consumer"),
            consumer
        );

        fs::remove_dir_all(root).expect("remove stream root");
    }

    #[test]
    fn project_kind_validation_rejects_mixed_or_wrong_idl() {
        let rest_spec = parse_api(
            r#"
            service user-api {
                get /users/:id (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                id: u64
            }

            type UserResp {
                id: u64
            }
            "#,
        )
        .expect("valid rest api");
        let rpc_spec = parse_api(
            r#"
            service user {
                rpc GetUser (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                id: u64
            }

            type UserResp {
                id: u64
            }
            "#,
        )
        .expect("valid rpc api");
        let mixed_spec = parse_api(
            r#"
            service user {
                get /users/:id (GetUserReq) returns (UserResp)
                rpc GetUser (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                id: u64
            }

            type UserResp {
                id: u64
            }
            "#,
        )
        .expect("valid mixed api");

        assert!(validate_project_kind(&rest_spec, ProjectKind::Rest).is_ok());
        assert!(validate_project_kind(&rpc_spec, ProjectKind::Rpc).is_ok());
        assert!(validate_project_kind(&rest_spec, ProjectKind::Rpc)
            .expect_err("rest spec is not rpc")
            .to_string()
            .contains("rpc projects require"));
        assert!(validate_project_kind(&rpc_spec, ProjectKind::Rest)
            .expect_err("rpc spec is not api")
            .to_string()
            .contains("api projects require"));
        assert!(validate_project_kind(&mixed_spec, ProjectKind::Rest)
            .expect_err("mixed spec is not rest-only")
            .to_string()
            .contains("cannot contain `rpc` methods"));
        assert!(validate_project_kind(&mixed_spec, ProjectKind::Rpc)
            .expect_err("mixed spec is not rpc-only")
            .to_string()
            .contains("cannot contain REST routes"));
    }

    #[test]
    fn generated_projects_include_production_evidence_runbooks() {
        let rest_spec = parse_api(
            r#"
            service user-api {
                @handler getUser
                get /users/:id (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                id: u64
            }

            type UserResp {
                name: string
            }
            "#,
        )
        .expect("valid rest api");
        let rpc_spec = parse_api(
            r#"
            service user {
                rpc GetUser (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                id: u64
            }

            type UserResp {
                name: string
            }
            "#,
        )
        .expect("valid rpc api");
        let root = temp_test_root("rozectl-production-evidence-runbooks");
        let rest_out = root.join("rest");
        let rpc_out = root.join("rpc");

        generate_rest_project(
            &rest_spec,
            &rest_out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("generate rest project");
        generate_rpc_project(
            &rpc_spec,
            &rpc_out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("generate rpc project");

        let rest_readme = fs::read_to_string(rest_out.join("README.md")).expect("read rest readme");
        let rest_config =
            fs::read_to_string(rest_out.join("config.yaml")).expect("read rest config");
        let rest_runbook = fs::read_to_string(rest_out.join("ops/production-evidence.md"))
            .expect("read rest runbook");
        let rest_governance = fs::read_to_string(rest_out.join("ops/governance-baseline.yaml"))
            .expect("read rest governance baseline");
        let rest_rules = fs::read_to_string(rest_out.join("ops/prometheus-rules.yaml"))
            .expect("read rest prometheus rules");
        let rest_dashboard = fs::read_to_string(rest_out.join("ops/grafana-dashboard.json"))
            .expect("read rest grafana dashboard");
        let rest_slo = fs::read_to_string(rest_out.join("ops/slo.yaml")).expect("read rest slo");
        let rest_failure_plan =
            fs::read_to_string(rest_out.join("ops/failure-injection-plan.yaml"))
                .expect("read rest failure injection plan");
        let rest_release_rollout = fs::read_to_string(rest_out.join("ops/release-rollout.yaml"))
            .expect("read rest release rollout plan");
        let rest_incident_response =
            fs::read_to_string(rest_out.join("ops/incident-response.yaml"))
                .expect("read rest incident response playbook");
        let rest_capacity_plan = fs::read_to_string(rest_out.join("ops/capacity-plan.yaml"))
            .expect("read rest capacity plan");
        let rest_security_readiness =
            fs::read_to_string(rest_out.join("ops/security-readiness.yaml"))
                .expect("read rest security readiness plan");
        let rest_production_gate = fs::read_to_string(rest_out.join("ops/production-gate.yaml"))
            .expect("read rest production gate");
        let rest_regeneration_policy =
            fs::read_to_string(rest_out.join("ops/regeneration-policy.yaml"))
                .expect("read rest regeneration policy");
        let rest_client_contract = fs::read_to_string(rest_out.join("ops/client-contract.yaml"))
            .expect("read rest client contract");
        let rest_config_governance =
            fs::read_to_string(rest_out.join("ops/config-governance.yaml"))
                .expect("read rest config governance");
        let rest_reliable_events = fs::read_to_string(rest_out.join("ops/reliable-events.yaml"))
            .expect("read rest reliable events");
        let rest_dependency_governance =
            fs::read_to_string(rest_out.join("ops/dependency-governance.yaml"))
                .expect("read rest dependency governance");
        let rest_data_consistency = fs::read_to_string(rest_out.join("ops/data-consistency.yaml"))
            .expect("read rest data consistency");
        let rest_observability =
            fs::read_to_string(rest_out.join("ops/observability-contract.yaml"))
                .expect("read rest observability contract");
        let rest_runtime_hardening =
            fs::read_to_string(rest_out.join("ops/runtime-hardening.yaml"))
                .expect("read rest runtime hardening contract");
        let rest_error_contract = fs::read_to_string(rest_out.join("ops/error-contract.yaml"))
            .expect("read rest error contract");
        let rest_deployment_topology =
            fs::read_to_string(rest_out.join("ops/deployment-topology.yaml"))
                .expect("read rest deployment topology");
        let rest_service_communication =
            fs::read_to_string(rest_out.join("ops/service-communication.yaml"))
                .expect("read rest service communication");
        let rest_cache_governance = fs::read_to_string(rest_out.join("ops/cache-governance.yaml"))
            .expect("read rest cache governance");
        let rest_data_access_governance =
            fs::read_to_string(rest_out.join("ops/data-access-governance.yaml"))
                .expect("read rest data access governance");
        let rest_interface_governance =
            fs::read_to_string(rest_out.join("ops/interface-governance.yaml"))
                .expect("read rest interface governance");
        let rest_production_verify = fs::read_to_string(rest_out.join("ops/production-verify.ps1"))
            .expect("read rest production verify script");
        let rest_production_verify_sh =
            fs::read_to_string(rest_out.join("ops/production-verify.sh"))
                .expect("read rest production verify shell script");
        let rest_ci_evidence_policy =
            fs::read_to_string(rest_out.join("ops/ci-evidence-policy.yaml"))
                .expect("read rest ci evidence policy");
        let rest_evidence_manifest =
            fs::read_to_string(rest_out.join("ops/evidence-manifest.yaml"))
                .expect("read rest evidence manifest");
        let rest_production_workflow =
            fs::read_to_string(rest_out.join(".github/workflows/roze-production-verify.yml"))
                .expect("read rest production verify workflow");
        let rpc_readme = fs::read_to_string(rpc_out.join("README.md")).expect("read rpc readme");
        let rpc_config = fs::read_to_string(rpc_out.join("config.yaml")).expect("read rpc config");
        let rpc_runbook = fs::read_to_string(rpc_out.join("ops/production-evidence.md"))
            .expect("read rpc runbook");
        let rpc_governance = fs::read_to_string(rpc_out.join("ops/governance-baseline.yaml"))
            .expect("read rpc governance baseline");
        let rpc_rules = fs::read_to_string(rpc_out.join("ops/prometheus-rules.yaml"))
            .expect("read rpc prometheus rules");
        let rpc_dashboard = fs::read_to_string(rpc_out.join("ops/grafana-dashboard.json"))
            .expect("read rpc grafana dashboard");
        let rpc_slo = fs::read_to_string(rpc_out.join("ops/slo.yaml")).expect("read rpc slo");
        let rpc_failure_plan = fs::read_to_string(rpc_out.join("ops/failure-injection-plan.yaml"))
            .expect("read rpc failure injection plan");
        let rpc_release_rollout = fs::read_to_string(rpc_out.join("ops/release-rollout.yaml"))
            .expect("read rpc release rollout plan");
        let rpc_incident_response = fs::read_to_string(rpc_out.join("ops/incident-response.yaml"))
            .expect("read rpc incident response playbook");
        let rpc_capacity_plan = fs::read_to_string(rpc_out.join("ops/capacity-plan.yaml"))
            .expect("read rpc capacity plan");
        let rpc_security_readiness =
            fs::read_to_string(rpc_out.join("ops/security-readiness.yaml"))
                .expect("read rpc security readiness plan");
        let rpc_production_gate = fs::read_to_string(rpc_out.join("ops/production-gate.yaml"))
            .expect("read rpc production gate");
        let rpc_regeneration_policy =
            fs::read_to_string(rpc_out.join("ops/regeneration-policy.yaml"))
                .expect("read rpc regeneration policy");
        let rpc_client_contract = fs::read_to_string(rpc_out.join("ops/client-contract.yaml"))
            .expect("read rpc client contract");
        let rpc_config_governance = fs::read_to_string(rpc_out.join("ops/config-governance.yaml"))
            .expect("read rpc config governance");
        let rpc_reliable_events = fs::read_to_string(rpc_out.join("ops/reliable-events.yaml"))
            .expect("read rpc reliable events");
        let rpc_dependency_governance =
            fs::read_to_string(rpc_out.join("ops/dependency-governance.yaml"))
                .expect("read rpc dependency governance");
        let rpc_data_consistency = fs::read_to_string(rpc_out.join("ops/data-consistency.yaml"))
            .expect("read rpc data consistency");
        let rpc_observability = fs::read_to_string(rpc_out.join("ops/observability-contract.yaml"))
            .expect("read rpc observability contract");
        let rpc_runtime_hardening = fs::read_to_string(rpc_out.join("ops/runtime-hardening.yaml"))
            .expect("read rpc runtime hardening contract");
        let rpc_error_contract = fs::read_to_string(rpc_out.join("ops/error-contract.yaml"))
            .expect("read rpc error contract");
        let rpc_deployment_topology =
            fs::read_to_string(rpc_out.join("ops/deployment-topology.yaml"))
                .expect("read rpc deployment topology");
        let rpc_service_communication =
            fs::read_to_string(rpc_out.join("ops/service-communication.yaml"))
                .expect("read rpc service communication");
        let rpc_cache_governance = fs::read_to_string(rpc_out.join("ops/cache-governance.yaml"))
            .expect("read rpc cache governance");
        let rpc_data_access_governance =
            fs::read_to_string(rpc_out.join("ops/data-access-governance.yaml"))
                .expect("read rpc data access governance");
        let rpc_interface_governance =
            fs::read_to_string(rpc_out.join("ops/interface-governance.yaml"))
                .expect("read rpc interface governance");
        let rpc_production_verify = fs::read_to_string(rpc_out.join("ops/production-verify.ps1"))
            .expect("read rpc production verify script");
        let rpc_production_verify_sh = fs::read_to_string(rpc_out.join("ops/production-verify.sh"))
            .expect("read rpc production verify shell script");
        let rpc_ci_evidence_policy =
            fs::read_to_string(rpc_out.join("ops/ci-evidence-policy.yaml"))
                .expect("read rpc ci evidence policy");
        let rpc_evidence_manifest = fs::read_to_string(rpc_out.join("ops/evidence-manifest.yaml"))
            .expect("read rpc evidence manifest");
        let rpc_production_workflow =
            fs::read_to_string(rpc_out.join(".github/workflows/roze-production-verify.yml"))
                .expect("read rpc production verify workflow");

        assert!(rest_readme.contains("ops/production-evidence.md"));
        assert!(rpc_readme.contains("ops/production-evidence.md"));
        assert!(rest_readme.contains("ops\\production-verify.ps1"));
        assert!(rpc_readme.contains("ops\\production-verify.ps1"));
        assert!(rest_readme.contains("ops/production-verify.sh"));
        assert!(rpc_readme.contains("ops/production-verify.sh"));
        assert!(rest_readme.contains("ops/ci-evidence-policy.yaml"));
        assert!(rpc_readme.contains("ops/ci-evidence-policy.yaml"));
        assert!(rest_readme.contains("ops/evidence-manifest.yaml"));
        assert!(rpc_readme.contains("ops/evidence-manifest.yaml"));
        assert!(rest_readme.contains(".github/workflows/roze-production-verify.yml"));
        assert!(rpc_readme.contains(".github/workflows/roze-production-verify.yml"));
        assert!(rest_config.contains("routes:\n    get_user:"));
        assert!(rest_config.contains("max_attempts: 2"));
        assert!(rest_config.contains("rate_limit:\n        burst: 100"));
        assert!(rest_config.contains("breaker:\n        failure_threshold: 5"));
        assert!(rest_config.contains("shedding:\n        concurrency: 100"));
        assert!(rest_config.contains("max_failure_ratio_per_mille: 500"));
        assert!(rpc_config.contains("routes:\n    GetUser:"));
        assert!(rpc_config.contains("timeout_ms: 5000"));
        assert!(rpc_config.contains("budget_percent: 10"));
        assert!(rpc_config.contains("shedding:\n        concurrency: 100"));
        assert!(rest_config.contains("fallback:\n    enabled: false"));
        assert!(rest_config.contains("x-roze-fallback: route"));
        assert!(rpc_config.contains("fallback:\n    enabled: false"));
        assert!(rpc_config.contains("x-roze-fallback: method"));
        assert!(rpc_config.contains("balancer: power_of_two_choices"));
        assert!(rest_runbook.contains("Generated by `rozectl` for the REST boundary."));
        assert!(rpc_runbook.contains("Generated by `rozectl` for the RPC boundary."));
        assert!(rest_runbook.contains("## Architecture Borrowed And Extended"));
        assert!(rest_runbook.contains("timeout, rate limit, circuit breaker, load shedding"));
        assert!(rest_runbook.contains("generated evidence gates"));
        assert!(rest_runbook.contains("--area generated-services"));
        assert!(rest_runbook.contains("--lifecycle-summary"));
        assert!(rest_runbook.contains("The lifecycle summary is rejected"));
        assert!(rest_runbook.contains("ops/governance-baseline.yaml"));
        assert!(rest_runbook.contains("ops/prometheus-rules.yaml"));
        assert!(rest_runbook.contains("ops/grafana-dashboard.json"));
        assert!(rest_runbook.contains("ops/slo.yaml"));
        assert!(rest_runbook.contains("ops/failure-injection-plan.yaml"));
        assert!(rest_runbook.contains("ops/release-rollout.yaml"));
        assert!(rest_runbook.contains("ops/incident-response.yaml"));
        assert!(rest_runbook.contains("ops/capacity-plan.yaml"));
        assert!(rest_runbook.contains("ops/security-readiness.yaml"));
        assert!(rest_runbook.contains("ops/production-gate.yaml"));
        assert!(rest_runbook.contains("ops/regeneration-policy.yaml"));
        assert!(rest_runbook.contains("ops/client-contract.yaml"));
        assert!(rest_runbook.contains("ops/config-governance.yaml"));
        assert!(rest_runbook.contains("ops/reliable-events.yaml"));
        assert!(rest_runbook.contains("ops/dependency-governance.yaml"));
        assert!(rest_runbook.contains("ops/data-consistency.yaml"));
        assert!(rest_runbook.contains("ops/observability-contract.yaml"));
        assert!(rest_runbook.contains("ops/runtime-hardening.yaml"));
        assert!(rest_runbook.contains("ops/error-contract.yaml"));
        assert!(rest_runbook.contains("ops/deployment-topology.yaml"));
        assert!(rest_runbook.contains("ops/service-communication.yaml"));
        assert!(rest_runbook.contains("ops/cache-governance.yaml"));
        assert!(rest_runbook.contains("ops/data-access-governance.yaml"));
        assert!(rest_runbook.contains("ops/interface-governance.yaml"));
        assert!(rest_runbook.contains("ops/production-verify.ps1"));
        assert!(rest_runbook.contains("ops/production-verify.sh"));
        assert!(rest_runbook.contains("ops/ci-evidence-policy.yaml"));
        assert!(rest_runbook.contains("ops/evidence-manifest.yaml"));
        assert!(rest_runbook.contains(".github/workflows/roze-production-verify.yml"));
        assert!(rest_production_verify.contains("function Invoke-Step"));
        assert!(rest_production_verify.contains("$requiredOpsFiles"));
        assert!(rest_production_verify.contains("$EvidenceManifestPath"));
        assert!(rest_production_verify.contains("$CiEvidencePolicyPath"));
        assert!(rest_production_verify.contains("$VerifyReportPath"));
        assert!(rest_production_verify.contains("evidence manifest coverage"));
        assert!(rest_production_verify.contains("$manifestEntry = \"path: $relativePath\""));
        assert!(rest_production_verify
            .contains("Evidence manifest does not index generated asset entry"));
        assert!(rest_production_verify.contains("ci evidence policy coverage"));
        assert!(rest_production_verify.contains("$policyEntry = \"    - $relativePath\""));
        assert!(rest_production_verify
            .contains("CI evidence policy does not require generated asset path"));
        assert!(rest_production_verify.contains("ops/production-gate.yaml"));
        assert!(rest_production_verify.contains("ops/production-verify.sh"));
        assert!(rest_production_verify.contains("ops/ci-evidence-policy.yaml"));
        assert!(rest_production_verify.contains("ops/evidence-manifest.yaml"));
        assert!(rest_production_verify.contains(".github/workflows/roze-production-verify.yml"));
        assert!(rest_production_verify.contains("cargo fmt --manifest-path"));
        assert!(rest_production_verify.contains("cargo check --manifest-path"));
        assert!(rest_production_verify.contains("cargo test --manifest-path"));
        assert!(rest_production_verify.contains("production-verify-report.json"));
        assert!(rest_production_verify.contains("pass_ci_precondition"));
        assert!(rest_production_verify.contains("requires_long_run_evidence"));
        assert!(rest_production_verify.contains("required_followup_evidence"));
        assert!(rest_production_verify.contains("production verification report schema"));
        assert!(rest_production_verify.contains("dependency transport security contract"));
        assert!(rest_production_verify.contains("$DependencyGovernancePath"));
        assert!(
            rest_production_verify.contains("invalid_tls_update_keeps_last_valid_snapshot: true")
        );
        assert!(rest_production_verify.contains("dependency_transport_security_contract"));
        assert!(rest_production_verify.contains("ConvertFrom-Json"));
        assert!(rest_production_verify.contains("production_verification_report_schema"));
        assert!(rest_production_verify.contains("Production verification report"));
        assert!(rest_production_verify.contains("POST /reports/exports"));
        assert!(rest_production_verify.contains("POST /charts/query"));
        assert!(rest_production_verify.contains("GET /users/:id"));
        assert!(rest_production_verify_sh.starts_with("#!/usr/bin/env bash"));
        assert!(rest_production_verify_sh.contains("set -euo pipefail"));
        assert!(rest_production_verify_sh.contains("run_step()"));
        assert!(rest_production_verify_sh.contains("required_ops_files=("));
        assert!(rest_production_verify_sh.contains("EVIDENCE_MANIFEST_PATH"));
        assert!(rest_production_verify_sh.contains("CI_EVIDENCE_POLICY_PATH"));
        assert!(rest_production_verify_sh.contains("VERIFY_REPORT_PATH"));
        assert!(rest_production_verify_sh.contains("check_evidence_manifest_coverage()"));
        assert!(rest_production_verify_sh.contains("evidence manifest coverage"));
        assert!(rest_production_verify_sh.contains("manifest_entry=\"path: $relative_path\""));
        assert!(rest_production_verify_sh.contains("check_ci_evidence_policy_coverage()"));
        assert!(rest_production_verify_sh.contains("ci evidence policy coverage"));
        assert!(rest_production_verify_sh.contains("policy_entry=\"    - $relative_path\""));
        assert!(rest_production_verify_sh
            .contains("CI evidence policy does not require generated asset path"));
        assert!(rest_production_verify_sh.contains("ops/production-verify.ps1"));
        assert!(rest_production_verify_sh.contains("ops/production-verify.sh"));
        assert!(rest_production_verify_sh.contains("ops/ci-evidence-policy.yaml"));
        assert!(rest_production_verify_sh.contains("ops/evidence-manifest.yaml"));
        assert!(rest_production_verify_sh.contains(".github/workflows/roze-production-verify.yml"));
        assert!(rest_production_verify_sh.contains("cargo fmt --manifest-path"));
        assert!(rest_production_verify_sh.contains("cargo check --manifest-path"));
        assert!(rest_production_verify_sh.contains("cargo test --manifest-path"));
        assert!(rest_production_verify_sh.contains("production-verify-report.json"));
        assert!(rest_production_verify_sh.contains("pass_ci_precondition"));
        assert!(rest_production_verify_sh.contains("requires_long_run_evidence"));
        assert!(rest_production_verify_sh.contains("required_followup_evidence"));
        assert!(rest_production_verify_sh.contains("check_verify_report_schema()"));
        assert!(rest_production_verify_sh.contains("production verification report schema"));
        assert!(rest_production_verify_sh.contains("check_dependency_transport_security()"));
        assert!(rest_production_verify_sh.contains("DEPENDENCY_GOVERNANCE_PATH"));
        assert!(rest_production_verify_sh.contains("dependency transport security contract"));
        assert!(rest_production_verify_sh.contains("dependency_transport_security_contract"));
        assert!(rest_production_verify_sh.contains("production_verification_report_schema"));
        assert!(rest_production_verify_sh.contains("Production verification report"));
        assert!(rest_production_verify_sh.contains("POST /reports/exports"));
        assert!(rest_production_verify_sh.contains("POST /charts/query"));
        assert!(rest_production_verify_sh.contains("GET /users/:id"));
        assert!(rest_production_workflow.contains("name: Roze Production Verify"));
        assert!(rest_production_workflow.contains("ROZE_SERVICE_NAME: user-api"));
        assert!(rest_production_workflow.contains("ROZE_BOUNDARY: rest"));
        assert!(rest_production_workflow.contains("ubuntu-latest"));
        assert!(rest_production_workflow.contains("windows-latest"));
        assert!(rest_production_workflow.contains("bash ops/production-verify.sh"));
        assert!(rest_production_workflow.contains("ops\\production-verify.ps1"));
        assert!(rest_production_workflow.contains("actions/upload-artifact@v4"));
        assert!(rest_production_workflow.contains("roze-production-evidence-${{ matrix.os }}"));
        assert!(rest_production_workflow.contains("retention-days: 30"));
        assert!(rest_production_workflow.contains("ops/**"));
        assert!(rest_ci_evidence_policy.contains("service: user-api"));
        assert!(rest_ci_evidence_policy.contains("boundary: rest"));
        assert!(rest_ci_evidence_policy.contains("policy: ci_evidence"));
        assert!(rest_ci_evidence_policy.contains("retention_days: 30"));
        assert!(rest_ci_evidence_policy.contains("artifact_upload_missing"));
        assert!(rest_ci_evidence_policy.contains("missing_ci_evidence_policy"));
        assert!(rest_ci_evidence_policy.contains("missing_evidence_manifest"));
        assert!(rest_ci_evidence_policy.contains("    - ops/production-gate.yaml"));
        assert!(rest_ci_evidence_policy.contains("    - ops/production-verify.ps1"));
        assert!(rest_ci_evidence_policy.contains("    - ops/production-verify.sh"));
        assert!(rest_ci_evidence_policy.contains("    - ops/ci-evidence-policy.yaml"));
        assert!(rest_ci_evidence_policy.contains("ops/evidence-manifest.yaml"));
        assert!(
            rest_ci_evidence_policy.contains("    - .github/workflows/roze-production-verify.yml")
        );
        assert!(rest_ci_evidence_policy.contains("produced_paths:"));
        assert!(rest_ci_evidence_policy.contains("    - ops/production-verify-report.json"));
        assert!(rest_ci_evidence_policy.contains("  - evidence_manifest_coverage"));
        assert!(rest_ci_evidence_policy.contains("  - ci_evidence_policy_coverage"));
        assert!(rest_ci_evidence_policy.contains("  - dependency_transport_security_contract"));
        assert!(rest_ci_evidence_policy.contains("  - production_verification_report_schema"));
        assert!(rest_ci_evidence_policy.contains("invalid_dependency_transport_security_contract"));
        assert!(rest_ci_evidence_policy.contains("invalid_production_verification_report"));
        assert!(rest_ci_evidence_policy
            .contains("framework_probes_report_export_chart_query_and_business_routes"));
        assert!(rest_ci_evidence_policy.contains("ci_success_is: precondition"));
        assert!(rest_evidence_manifest.contains("service: user-api"));
        assert!(rest_evidence_manifest.contains("boundary: rest"));
        assert!(rest_evidence_manifest.contains("manifest: production_evidence"));
        assert!(rest_evidence_manifest.contains("path: ops/evidence-manifest.yaml"));
        assert!(rest_evidence_manifest.contains("kind: manifest"));
        assert!(rest_evidence_manifest.contains("runtime_artifacts:"));
        assert!(rest_evidence_manifest.contains("path: ops/production-verify-report.json"));
        assert!(rest_evidence_manifest.contains("kind: verification_report"));
        assert!(rest_evidence_manifest.contains("POST /reports/exports"));
        assert!(rest_evidence_manifest.contains("POST /charts/query"));
        assert!(rest_evidence_manifest.contains("path: \"/users/:id\""));
        assert!(rest_evidence_manifest.contains("ci_evidence_bundle"));
        assert!(rest_evidence_manifest.contains("missing_manifest_blocks_promotion: true"));
        assert!(rest_governance.contains("boundary: rest"));
        assert!(rest_governance.contains("endpoint_count: 1"));
        assert!(rest_governance.contains("failure_oriented_resilience"));
        assert!(rest_governance.contains("generated_prometheus_alert_rules"));
        assert!(rest_governance.contains("generated_grafana_dashboard"));
        assert!(rest_governance.contains("generated_slo_error_budget"));
        assert!(rest_governance.contains("generated_failure_injection_plan"));
        assert!(rest_governance.contains("generated_release_rollout_gates"));
        assert!(rest_governance.contains("generated_incident_response_playbook"));
        assert!(rest_governance.contains("generated_capacity_plan"));
        assert!(rest_governance.contains("generated_security_readiness_plan"));
        assert!(rest_governance.contains("generated_production_gate"));
        assert!(rest_governance.contains("generated_regeneration_policy"));
        assert!(rest_governance.contains("generated_client_contract"));
        assert!(rest_governance.contains("generated_config_governance"));
        assert!(rest_governance.contains("generated_reliable_events_plan"));
        assert!(rest_governance.contains("generated_dependency_governance"));
        assert!(rest_governance.contains("generated_data_consistency_plan"));
        assert!(rest_governance.contains("generated_observability_contract"));
        assert!(rest_governance.contains("generated_runtime_hardening_contract"));
        assert!(rest_governance.contains("generated_error_contract"));
        assert!(rest_governance.contains("generated_deployment_topology_contract"));
        assert!(rest_governance.contains("generated_service_communication_contract"));
        assert!(rest_governance.contains("generated_cache_governance_contract"));
        assert!(rest_governance.contains("generated_data_access_governance_contract"));
        assert!(rest_governance.contains("circuit_breaker:"));
        assert!(rest_governance.contains("generated_rules: ops/prometheus-rules.yaml"));
        assert!(rest_governance.contains("generated_dashboard: ops/grafana-dashboard.json"));
        assert!(rest_governance.contains("lifecycle_summary_consistency: true"));
        assert!(rest_governance.contains("slo_error_budget_report: true"));
        assert!(rest_governance.contains("failure_injection_plan: true"));
        assert!(rest_governance.contains("release_rollout_plan: true"));
        assert!(rest_governance.contains("incident_response_playbook: true"));
        assert!(rest_governance.contains("capacity_plan: true"));
        assert!(rest_governance.contains("security_readiness_plan: true"));
        assert!(rest_governance.contains("production_gate: true"));
        assert!(rest_governance.contains("regeneration_policy: true"));
        assert!(rest_governance.contains("client_contract: true"));
        assert!(rest_governance.contains("config_governance: true"));
        assert!(rest_governance.contains("reliable_events_plan: true"));
        assert!(rest_governance.contains("dependency_governance: true"));
        assert!(rest_governance.contains("data_consistency_plan: true"));
        assert!(rest_governance.contains("observability_contract: true"));
        assert!(rest_governance.contains("runtime_hardening_contract: true"));
        assert!(rest_governance.contains("error_contract: true"));
        assert!(rest_governance.contains("deployment_topology_contract: true"));
        assert!(rest_governance.contains("service_communication_contract: true"));
        assert!(rest_governance.contains("cache_governance_contract: true"));
        assert!(rest_governance.contains("data_access_governance_contract: true"));
        assert!(rest_rules.contains("RozeGeneratedServiceHighErrorRate"));
        assert!(rest_rules.contains("RozeGeneratedServiceHighP99Latency"));
        assert!(rest_rules.contains("RozeGeneratedServiceCircuitBreakerOpen"));
        assert!(rest_rules.contains("RozeGeneratedServiceLoadShedding"));
        assert!(rest_rules.contains("roze_http_request_duration_seconds_bucket"));
        assert!(rest_dashboard.contains("\"title\": \"Roze Generated Service - user-api\""));
        assert!(rest_dashboard.contains("\"Request Rate\""));
        assert!(rest_dashboard.contains("\"P99 Latency\""));
        assert!(rest_dashboard.contains("roze_resilience_decisions_total"));
        assert!(rest_slo.contains("target: 99.9"));
        assert!(rest_slo.contains("latency_p99:"));
        assert!(rest_slo.contains("error_budget_burn"));
        assert!(rest_slo.contains("dashboard_attached: true"));
        assert!(rest_failure_plan.contains("boundary: rest"));
        assert!(rest_failure_plan.contains("scenario: shutdown_signal"));
        assert!(rest_failure_plan.contains("scenario: dependency_5xx"));
        assert!(rest_failure_plan.contains("circuit_breaker"));
        assert!(rest_failure_plan.contains("load_shedding"));
        assert!(rest_failure_plan.contains("recovery_time: required"));
        assert!(rest_release_rollout.contains("boundary: rest"));
        assert!(rest_release_rollout.contains("gate: canary_1_percent"));
        assert!(rest_release_rollout.contains("gate: progressive_50_percent"));
        assert!(rest_release_rollout.contains("blue_green:"));
        assert!(rest_release_rollout.contains("rollback_required:"));
        assert!(rest_release_rollout.contains("roze_http_requests_total"));
        assert!(rest_incident_response.contains("boundary: rest"));
        assert!(rest_incident_response.contains("alert: RozeGeneratedServiceDown"));
        assert!(rest_incident_response.contains("alert: RozeGeneratedServiceHighErrorRate"));
        assert!(rest_incident_response.contains("alert: RozeGeneratedServiceLoadShedding"));
        assert!(rest_incident_response.contains("rollback_when:"));
        assert!(rest_incident_response.contains("postmortem_required:"));
        assert!(rest_incident_response.contains("roze_http_requests_total"));
        assert!(rest_capacity_plan.contains("boundary: rest"));
        assert!(rest_capacity_plan.contains("phase: soak_24h"));
        assert!(rest_capacity_plan.contains("phase: soak_72h"));
        assert!(rest_capacity_plan.contains("phase: burst"));
        assert!(rest_capacity_plan.contains("phase: scale_out"));
        assert!(rest_capacity_plan.contains("phase: scale_in"));
        assert!(rest_capacity_plan.contains("roze_http_request_duration_seconds_bucket"));
        assert!(rest_security_readiness.contains("boundary: rest"));
        assert!(rest_security_readiness.contains("check: authentication"));
        assert!(rest_security_readiness.contains("check: tenant_isolation"));
        assert!(rest_security_readiness.contains("check: key_rotation"));
        assert!(rest_security_readiness.contains("check: mtls"));
        assert!(rest_security_readiness.contains("check: audit_log"));
        assert!(rest_security_readiness.contains("blocking_findings:"));
        assert!(
            rest_security_readiness.contains("route_method_path_and_openapi_security_projection")
        );
        assert!(rest_production_gate.contains("boundary: rest"));
        assert!(rest_production_gate.contains("ops/security-readiness.yaml"));
        assert!(rest_production_gate.contains("ops/regeneration-policy.yaml"));
        assert!(rest_production_gate.contains("ops/client-contract.yaml"));
        assert!(rest_production_gate.contains("ops/config-governance.yaml"));
        assert!(rest_production_gate.contains("ops/reliable-events.yaml"));
        assert!(rest_production_gate.contains("ops/dependency-governance.yaml"));
        assert!(rest_production_gate.contains("ops/data-consistency.yaml"));
        assert!(rest_production_gate.contains("ops/observability-contract.yaml"));
        assert!(rest_production_gate.contains("ops/runtime-hardening.yaml"));
        assert!(rest_production_gate.contains("ops/error-contract.yaml"));
        assert!(rest_production_gate.contains("ops/deployment-topology.yaml"));
        assert!(rest_production_gate.contains("ops/service-communication.yaml"));
        assert!(rest_production_gate.contains("ops/cache-governance.yaml"));
        assert!(rest_production_gate.contains("ops/data-access-governance.yaml"));
        assert!(rest_production_gate.contains("ops/interface-governance.yaml"));
        assert!(rest_production_gate.contains("stage: client_contract"));
        assert!(rest_production_gate.contains("stage: config_governance"));
        assert!(rest_production_gate.contains("stage: reliable_events"));
        assert!(rest_production_gate.contains("stage: dependency_governance"));
        assert!(rest_production_gate.contains("stage: data_consistency"));
        assert!(rest_production_gate.contains("stage: observability_contract"));
        assert!(rest_production_gate.contains("stage: runtime_hardening"));
        assert!(rest_production_gate.contains("stage: error_contract"));
        assert!(rest_production_gate.contains("stage: deployment_topology"));
        assert!(rest_production_gate.contains("stage: service_communication"));
        assert!(rest_production_gate.contains("stage: cache_governance"));
        assert!(rest_production_gate.contains("stage: data_access_governance"));
        assert!(rest_production_gate.contains("stage: interface_governance"));
        assert!(rest_production_gate.contains("framework_smoke_output"));
        assert!(rest_production_gate.contains("stage: capacity_and_soak"));
        assert!(rest_production_gate.contains("stage: security_readiness"));
        assert!(rest_production_gate.contains("idl_drift_classified"));
        assert!(rest_production_gate.contains("blocking_rules:"));
        assert!(rest_production_gate.contains("broad_production_stable:"));
        assert!(rest_regeneration_policy.contains("boundary: rest"));
        assert!(rest_regeneration_policy.contains("src/openapi/mod.rs"));
        assert!(rest_regeneration_policy.contains("src/logic/prelude.rs"));
        assert!(rest_regeneration_policy.contains("src/logic/<group>/prelude.rs"));
        assert!(rest_regeneration_policy.contains("src/logic/*/mod.rs"));
        assert!(rest_regeneration_policy.contains("drift_classification:"));
        assert!(rest_regeneration_policy.contains("breaking_change_without_migration_plan"));
        assert!(rest_client_contract.contains("boundary: rest"));
        assert!(rest_client_contract.contains("src/openapi/mod.rs_and_generated_openapi_json"));
        assert!(rest_client_contract.contains("typed_errors_required: true"));
        assert!(rest_client_contract.contains("auth_injection_required: true"));
        assert!(rest_client_contract.contains("generated_client_governance_path"));
        assert!(rest_config_governance.contains("boundary: rest"));
        assert!(rest_config_governance
            .contains("reload_timeout_rate_limit_cors_registry_and_dependency_config"));
        assert!(rest_config_governance.contains("phase: canary_reload"));
        assert!(rest_config_governance.contains("phase: snapshot_restore"));
        assert!(rest_config_governance.contains("listener_failure_isolated: true"));
        assert!(rest_reliable_events.contains("boundary: rest"));
        assert!(rest_reliable_events
            .contains("representative_http_mutation_publishes_or_declares_no_event"));
        assert!(rest_reliable_events.contains("outbox_inbox_idempotency"));
        assert!(rest_reliable_events.contains("dlq_replay"));
        assert!(rest_reliable_events.contains("retry_storm_protection"));
        assert!(rest_dependency_governance.contains("boundary: rest"));
        assert!(rest_dependency_governance
            .contains("representative_http_handler_calls_declared_downstream_or_declares_none"));
        assert!(rest_dependency_governance.contains("load_balancing:"));
        assert!(rest_dependency_governance.contains("circuit_breaker:"));
        assert!(rest_dependency_governance.contains("transport_security:"));
        assert!(rest_dependency_governance.contains("private_ca_files_supported: true"));
        assert!(rest_dependency_governance
            .contains("invalid_tls_update_keeps_last_valid_snapshot: true"));
        assert!(rest_dependency_governance.contains("test: transport_security"));
        assert!(rest_dependency_governance.contains("transport_security_test_passed: true"));
        assert!(rest_dependency_governance
            .contains("wss_or_streaming_transport_allows_plaintext_downgrade"));
        assert!(rest_dependency_governance.contains("dependency_without_timeout"));
        assert!(rest_data_consistency.contains("boundary: rest"));
        assert!(rest_data_consistency
            .contains("representative_http_mutation_declares_transaction_or_no_persistence"));
        assert!(rest_data_consistency.contains("outbox:"));
        assert!(rest_data_consistency
            .contains("delayed_message_delivery_time_survives_restart_required: true"));
        assert!(rest_data_consistency.contains("delayed_message_restart_recovery_test"));
        assert!(rest_data_consistency.contains("test: migration_rollback"));
        assert!(rest_data_consistency.contains("dual_write_without_outbox_or_dtm_evidence"));
        assert!(rest_observability.contains("boundary: rest"));
        assert!(rest_observability.contains("roze_http_requests_total"));
        assert!(rest_observability.contains("method_route_status"));
        assert!(rest_observability.contains("label_cardinality_budget:"));
        assert!(rest_observability.contains(
            "resilience_labels:\n      - service\n      - boundary\n      - kind\n      - decision"
        ));
        assert!(rest_observability.contains("service=\"user-api\",boundary=\"rest\""));
        assert!(rest_observability.contains("resilience_query_schema_matches_runtime: true"));
        assert!(rest_observability.contains("sensitive_data_in_logs_or_labels"));
        assert!(rest_runtime_hardening.contains("boundary: rest"));
        assert!(rest_runtime_hardening
            .contains("representative_http_request_with_server_timeout_and_client_cancel"));
        assert!(rest_runtime_hardening.contains("load_shedding:"));
        assert!(rest_runtime_hardening.contains("probe_concurrency: 1"));
        assert!(rest_runtime_hardening
            .contains("stale_closed_request_completion_cannot_close_newer_open_state"));
        assert!(rest_runtime_hardening.contains("cancelled_probe_recovery_test"));
        assert!(
            rest_runtime_hardening.contains("accepted_operation_releases_inflight_exactly_once")
        );
        assert!(rest_runtime_hardening.contains("cancellation_does_not_open_circuit_breaker"));
        assert!(rest_runtime_hardening.contains("cancellation_release_test"));
        assert!(rest_runtime_hardening.contains("rolling_buckets: 50"));
        assert!(rest_runtime_hardening.contains("statistics_memory_is_bounded_independent_of_rps"));
        assert!(rest_runtime_hardening.contains(
            "resilience_labels:\n    - service\n    - boundary\n    - kind\n    - decision"
        ));
        assert!(rest_runtime_hardening.contains("kind=\"load_shedding\""));
        assert!(rest_runtime_hardening.contains("retry_budget:"));
        assert!(rest_runtime_hardening.contains("backoff_algorithm: exponential_full_jitter"));
        assert!(rest_runtime_hardening.contains("attempt_metric_counts_actual_retry_calls_only"));
        assert!(
            rest_runtime_hardening.contains("graceful_shutdown_without_readiness_drain_timeline")
        );
        assert!(rest_error_contract.contains("boundary: rest"));
        assert!(rest_error_contract.contains("http_status_mapping:"));
        assert!(rest_error_contract.contains("typed_errors_required: true"));
        assert!(rest_error_contract.contains("no_implicit_compatibility_claim: true"));
        assert!(rest_error_contract.contains("raw_internal_error_returned_to_client"));
        assert!(rest_deployment_topology.contains("boundary: rest"));
        assert!(rest_deployment_topology.contains("port: 8080"));
        assert!(rest_deployment_topology.contains("GET /readyz"));
        assert!(rest_deployment_topology.contains("image_digest_pinned: true"));
        assert!(rest_deployment_topology.contains("secret_in_plain_text_config"));
        assert!(rest_service_communication.contains("boundary: rest"));
        assert!(rest_service_communication
            .contains("generated_rest_service_context_http_clients_or_gateway_clients"));
        assert!(rest_service_communication
            .contains("representative_http_handler_calls_declared_downstream_or_declares_none"));
        assert!(rest_service_communication.contains("discovery_and_load_balancing"));
        assert!(rest_service_communication.contains("silent_success_on_dependency_failure"));
        assert!(rest_cache_governance.contains("boundary: rest"));
        assert!(rest_cache_governance
            .contains("representative_http_query_declares_cache_policy_or_no_cache"));
        assert!(rest_cache_governance.contains("singleflight_or_request_collapse_required"));
        assert!(rest_cache_governance.contains("ttl_without_jitter_for_large_keyset"));
        assert!(rest_cache_governance.contains("cache_metric_uses_raw_key_label"));
        assert!(rest_data_access_governance.contains("boundary: rest"));
        assert!(rest_data_access_governance
            .contains("representative_http_query_declares_data_access_policy_or_no_persistence"));
        assert!(rest_data_access_governance.contains("slow_query_index_pagination"));
        assert!(rest_data_access_governance.contains("n_plus_one_without_query_count_budget"));
        assert!(rest_data_access_governance.contains("raw_sql_without_review"));
        assert!(rest_interface_governance.contains("boundary: rest"));
        assert!(rest_interface_governance.contains("framework_endpoints:"));
        assert!(rest_interface_governance.contains("path: /reports/exports"));
        assert!(rest_interface_governance.contains("path: /charts/query"));
        assert!(rest_interface_governance.contains("business_endpoints:"));
        assert!(rest_interface_governance.contains("path: /users/:id"));
        assert!(rest_interface_governance.contains("smoke_framework_report_export"));
        assert!(rest_interface_governance.contains("endpoint_missing_smoke_test"));
        assert!(rpc_runbook.contains("client RPC calls for 1 method(s)"));
        assert!(rpc_governance.contains("boundary: rpc"));
        assert!(rpc_governance.contains("endpoint_count: 1"));
        assert!(rpc_governance.contains("deadline_propagation:"));
        assert!(rpc_rules.contains("roze_rpc_method_duration_seconds_bucket"));
        assert!(rpc_dashboard.contains("roze_rpc_method_duration_seconds_bucket"));
        assert!(rpc_slo.contains("boundary: rpc"));
        assert!(rpc_slo.contains("roze_rpc_method_duration_seconds_bucket"));
        assert!(rpc_failure_plan.contains("boundary: rpc"));
        assert!(rpc_failure_plan.contains("representative_rpc_calls_and_client_deadline_tests"));
        assert!(rpc_failure_plan.contains("scenario: slow_dependency"));
        assert!(rpc_failure_plan.contains("deadline_propagation"));
        assert!(rpc_failure_plan.contains("rollback_notes: required"));
        assert!(rpc_release_rollout.contains("boundary: rpc"));
        assert!(rpc_release_rollout.contains("representative_rpc_call"));
        assert!(rpc_release_rollout.contains("gate: full_rollout"));
        assert!(rpc_release_rollout.contains("roze_rpc_requests_total"));
        assert!(rpc_release_rollout.contains("max_decision_time: 5m"));
        assert!(rpc_incident_response.contains("boundary: rpc"));
        assert!(rpc_incident_response.contains("representative_rpc_call_and_client_deadline_probe"));
        assert!(rpc_incident_response.contains("alert: RozeGeneratedServiceHighP99Latency"));
        assert!(rpc_incident_response.contains("ConfigReloadRejectedOrRolledBack"));
        assert!(rpc_incident_response.contains("roze_rpc_requests_total"));
        assert!(rpc_capacity_plan.contains("boundary: rpc"));
        assert!(rpc_capacity_plan.contains("rpc_calls_per_second"));
        assert!(rpc_capacity_plan.contains("representative_rpc_workload_with_client_deadlines"));
        assert!(rpc_capacity_plan.contains("soak_72h_passed_for_broad_stability_claim"));
        assert!(rpc_capacity_plan.contains("roze_rpc_method_duration_seconds_bucket"));
        assert!(rpc_security_readiness.contains("boundary: rpc"));
        assert!(rpc_security_readiness.contains(
            "representative_rpc_call_with_valid_expired_missing_and_malformed_credentials"
        ));
        assert!(rpc_security_readiness.contains("rpc_method_and_proto_service_security_projection"));
        assert!(rpc_security_readiness.contains("security_owner_signoff: required"));
        assert!(rpc_security_readiness.contains("revoked_key_accepted"));
        assert!(rpc_production_gate.contains("boundary: rpc"));
        assert!(rpc_production_gate.contains("ops/interface-governance.yaml"));
        assert!(rpc_production_gate.contains("cargo_check_generated_rpc_service"));
        assert!(rpc_production_gate.contains("stage: interface_governance"));
        assert!(rpc_production_verify.contains("function Invoke-Step"));
        assert!(rpc_production_verify.contains("$requiredOpsFiles"));
        assert!(rpc_production_verify.contains("$EvidenceManifestPath"));
        assert!(rpc_production_verify.contains("$CiEvidencePolicyPath"));
        assert!(rpc_production_verify.contains("$VerifyReportPath"));
        assert!(rpc_production_verify.contains("evidence manifest coverage"));
        assert!(rpc_production_verify.contains("$manifestEntry = \"path: $relativePath\""));
        assert!(rpc_production_verify.contains("ci evidence policy coverage"));
        assert!(rpc_production_verify.contains("$policyEntry = \"    - $relativePath\""));
        assert!(rpc_production_verify
            .contains("CI evidence policy does not require generated asset path"));
        assert!(rpc_production_verify.contains("ops/production-verify.ps1"));
        assert!(rpc_production_verify.contains("ops/production-verify.sh"));
        assert!(rpc_production_verify.contains("ops/ci-evidence-policy.yaml"));
        assert!(rpc_production_verify.contains("ops/evidence-manifest.yaml"));
        assert!(rpc_production_verify.contains(".github/workflows/roze-production-verify.yml"));
        assert!(rpc_production_verify.contains("cargo check --manifest-path"));
        assert!(rpc_production_verify.contains("production-verify-report.json"));
        assert!(rpc_production_verify.contains("pass_ci_precondition"));
        assert!(rpc_production_verify.contains("requires_long_run_evidence"));
        assert!(rpc_production_verify.contains("required_followup_evidence"));
        assert!(rpc_production_verify.contains("production verification report schema"));
        assert!(rpc_production_verify.contains("ConvertFrom-Json"));
        assert!(rpc_production_verify.contains("production_verification_report_schema"));
        assert!(rpc_production_verify.contains("Production verification report"));
        assert!(rpc_production_verify.contains("RPC smoke methods required"));
        assert!(rpc_production_verify.contains("GetUser -> GetUserReq"));
        assert!(rpc_production_verify_sh.starts_with("#!/usr/bin/env bash"));
        assert!(rpc_production_verify_sh.contains("set -euo pipefail"));
        assert!(rpc_production_verify_sh.contains("run_step()"));
        assert!(rpc_production_verify_sh.contains("CI_EVIDENCE_POLICY_PATH"));
        assert!(rpc_production_verify_sh.contains("VERIFY_REPORT_PATH"));
        assert!(rpc_production_verify_sh.contains("check_evidence_manifest_coverage()"));
        assert!(rpc_production_verify_sh.contains("manifest_entry=\"path: $relative_path\""));
        assert!(rpc_production_verify_sh.contains("check_ci_evidence_policy_coverage()"));
        assert!(rpc_production_verify_sh.contains("ci evidence policy coverage"));
        assert!(rpc_production_verify_sh.contains("policy_entry=\"    - $relative_path\""));
        assert!(rpc_production_verify_sh
            .contains("CI evidence policy does not require generated asset path"));
        assert!(rpc_production_verify_sh.contains("ops/production-verify.ps1"));
        assert!(rpc_production_verify_sh.contains("ops/production-verify.sh"));
        assert!(rpc_production_verify_sh.contains("ops/ci-evidence-policy.yaml"));
        assert!(rpc_production_verify_sh.contains("ops/evidence-manifest.yaml"));
        assert!(rpc_production_verify_sh.contains(".github/workflows/roze-production-verify.yml"));
        assert!(rpc_production_verify_sh.contains("cargo check --manifest-path"));
        assert!(rpc_production_verify_sh.contains("production-verify-report.json"));
        assert!(rpc_production_verify_sh.contains("pass_ci_precondition"));
        assert!(rpc_production_verify_sh.contains("requires_long_run_evidence"));
        assert!(rpc_production_verify_sh.contains("required_followup_evidence"));
        assert!(rpc_production_verify_sh.contains("check_verify_report_schema()"));
        assert!(rpc_production_verify_sh.contains("production verification report schema"));
        assert!(rpc_production_verify.contains("dependency transport security contract"));
        assert!(rpc_production_verify.contains("dependency_transport_security_contract"));
        assert!(rpc_production_verify_sh.contains("check_dependency_transport_security()"));
        assert!(rpc_production_verify_sh.contains("dependency_transport_security_contract"));
        assert!(rpc_production_verify_sh.contains("production_verification_report_schema"));
        assert!(rpc_production_verify_sh.contains("Production verification report"));
        assert!(rpc_production_verify_sh.contains("RPC smoke methods required"));
        assert!(rpc_production_verify_sh.contains("GetUser -> GetUserReq"));
        assert!(rpc_production_workflow.contains("ROZE_SERVICE_NAME: user"));
        assert!(rpc_production_workflow.contains("ROZE_BOUNDARY: rpc"));
        assert!(rpc_production_workflow.contains("ubuntu-latest"));
        assert!(rpc_production_workflow.contains("windows-latest"));
        assert!(rpc_production_workflow.contains("bash ops/production-verify.sh"));
        assert!(rpc_production_workflow.contains("ops\\production-verify.ps1"));
        assert!(rpc_production_workflow.contains("actions/upload-artifact@v4"));
        assert!(rpc_production_workflow.contains("roze-production-evidence-${{ matrix.os }}"));
        assert!(rpc_production_workflow.contains("ops/**"));
        assert!(rpc_ci_evidence_policy.contains("service: user"));
        assert!(rpc_ci_evidence_policy.contains("boundary: rpc"));
        assert!(rpc_ci_evidence_policy
            .contains("startup_readiness_metrics_and_representative_rpc_methods"));
        assert!(rpc_ci_evidence_policy.contains("test_failure_without_approved_skip"));
        assert!(rpc_ci_evidence_policy.contains("failure_injection_report"));
        assert!(rpc_ci_evidence_policy.contains("    - ops/production-gate.yaml"));
        assert!(rpc_ci_evidence_policy.contains("    - ops/production-verify.ps1"));
        assert!(rpc_ci_evidence_policy.contains("    - ops/production-verify.sh"));
        assert!(rpc_ci_evidence_policy.contains("    - ops/ci-evidence-policy.yaml"));
        assert!(rpc_ci_evidence_policy.contains("ops/evidence-manifest.yaml"));
        assert!(
            rpc_ci_evidence_policy.contains("    - .github/workflows/roze-production-verify.yml")
        );
        assert!(rpc_ci_evidence_policy.contains("produced_paths:"));
        assert!(rpc_ci_evidence_policy.contains("    - ops/production-verify-report.json"));
        assert!(rpc_ci_evidence_policy.contains("  - evidence_manifest_coverage"));
        assert!(rpc_ci_evidence_policy.contains("  - ci_evidence_policy_coverage"));
        assert!(rpc_ci_evidence_policy.contains("  - dependency_transport_security_contract"));
        assert!(rpc_ci_evidence_policy.contains("  - production_verification_report_schema"));
        assert!(rpc_ci_evidence_policy.contains("invalid_dependency_transport_security_contract"));
        assert!(rpc_ci_evidence_policy.contains("invalid_production_verification_report"));
        assert!(rpc_evidence_manifest.contains("service: user"));
        assert!(rpc_evidence_manifest.contains("boundary: rpc"));
        assert!(rpc_evidence_manifest.contains("path: ops/production-verify.ps1"));
        assert!(rpc_evidence_manifest.contains("path: ops/evidence-manifest.yaml"));
        assert!(rpc_evidence_manifest.contains("runtime_artifacts:"));
        assert!(rpc_evidence_manifest.contains("path: ops/production-verify-report.json"));
        assert!(rpc_evidence_manifest.contains("kind: verification_report"));
        assert!(rpc_evidence_manifest.contains("startup_readiness_metrics"));
        assert!(rpc_evidence_manifest.contains("client_deadline_and_cancel"));
        assert!(rpc_evidence_manifest.contains("name: \"GetUser\""));
        assert!(rpc_evidence_manifest.contains("request: \"GetUserReq\""));
        assert!(rpc_evidence_manifest.contains("broad_production_requires_long_run_evidence: true"));
        assert!(
            rpc_production_gate.contains("startup_readiness_metrics_and_representative_rpc_call")
        );
        assert!(rpc_production_gate.contains("controlled_production:"));
        assert!(rpc_production_gate.contains("security_blocking_finding_present"));
        assert!(rpc_regeneration_policy.contains("boundary: rpc"));
        assert!(rpc_regeneration_policy.contains("proto/service.proto"));
        assert!(rpc_regeneration_policy
            .contains("rpc_method_request_response_proto_service_security_projection"));
        assert!(rpc_regeneration_policy
            .contains("generated_owned_file_changed_without_idl_or_generator_change"));
        assert!(rpc_client_contract.contains("boundary: rpc"));
        assert!(rpc_client_contract.contains("proto/service.proto_and_generated_tonic_client"));
        assert!(rpc_client_contract.contains("rust_tonic_clients_and_proto_consumers"));
        assert!(rpc_client_contract.contains("generated_client_calls_representative_rpc_method"));
        assert!(rpc_client_contract.contains("typed_error_missing_trace_id"));
        assert!(rpc_config_governance.contains("boundary: rpc"));
        assert!(rpc_config_governance
            .contains("reload_timeout_registry_client_deadline_and_dependency_config"));
        assert!(rpc_config_governance.contains("config_center_unavailable_breaks_startup"));
        assert!(rpc_config_governance.contains("snapshot_restore_tested: true"));
        assert!(rpc_reliable_events.contains("boundary: rpc"));
        assert!(rpc_reliable_events
            .contains("representative_rpc_mutation_publishes_or_declares_no_event"));
        assert!(rpc_reliable_events.contains("roze_event_consumer_lag"));
        assert!(rpc_reliable_events.contains("event_without_idempotency_key"));
        assert!(rpc_dependency_governance.contains("boundary: rpc"));
        assert!(rpc_dependency_governance
            .contains("representative_rpc_method_calls_declared_downstream_or_declares_none"));
        assert!(rpc_dependency_governance.contains("endpoint_change_test_passed: true"));
        assert!(rpc_dependency_governance.contains("transport_security:"));
        assert!(rpc_dependency_governance
            .contains("client_certificate_and_private_key_must_be_paired: true"));
        assert!(rpc_dependency_governance
            .contains("certificate_rotation_without_process_restart_required: true"));
        assert!(rpc_dependency_governance.contains("private_ca_mutual_tls_handshake_result"));
        assert!(
            rpc_dependency_governance.contains("invalid_tls_reload_replaces_last_valid_runtime")
        );
        assert!(rpc_dependency_governance.contains("fallback_claim_without_test_evidence"));
        assert!(rpc_data_consistency.contains("boundary: rpc"));
        assert!(rpc_data_consistency
            .contains("representative_rpc_mutation_declares_transaction_or_no_persistence"));
        assert!(rpc_data_consistency.contains("dtm_or_saga:"));
        assert!(rpc_data_consistency.contains("ownership: external_coordinator"));
        assert!(rpc_data_consistency.contains("coordinator_revision_required: true"));
        assert!(rpc_data_consistency.contains("revision_endpoint: /api/dtmsvr/version"));
        assert!(rpc_data_consistency.contains("startup_revision_match_required: true"));
        assert!(rpc_data_consistency
            .contains("worker_takeover_after_recovery_lease_expiry_required: true"));
        assert!(rpc_data_consistency.contains("restart_recovery_and_idempotency_test"));
        assert!(rpc_data_consistency.contains("delayed_message_restart_recovery_test"));
        assert!(rpc_data_consistency.contains("insecure_skip_verify_forbidden: true"));
        assert!(rpc_data_consistency.contains("retention_compare_and_delete_metrics_test"));
        assert!(rpc_data_consistency.contains("cross_language_http_jsonrpc_grpc_acceptance"));
        assert!(rpc_data_consistency.contains("official_dtm_labs_tcc_rollback_acceptance"));
        assert!(rpc_data_consistency.contains("redis_cluster_failover_and_fault_injection_test"));
        assert!(rpc_data_consistency.contains("backup_restore_test_passed_for_broad_production"));
        assert!(rpc_observability.contains("boundary: rpc"));
        assert!(rpc_observability.contains("roze_rpc_requests_total"));
        assert!(rpc_observability.contains("service_method_status"));
        assert!(rpc_observability.contains(
            "resilience_labels:\n      - service\n      - boundary\n      - kind\n      - decision"
        ));
        assert!(rpc_observability.contains("service=\"user\",boundary=\"rpc\""));
        assert!(rpc_observability.contains("resilience_query_schema_matches_runtime: true"));
        assert!(rpc_observability.contains("trace_propagation"));
        assert!(rpc_observability.contains("no_debug_query_for_primary_slo"));
        assert!(rpc_runtime_hardening.contains("boundary: rpc"));
        assert!(rpc_runtime_hardening
            .contains("representative_rpc_call_with_client_deadline_and_cancel"));
        assert!(rpc_runtime_hardening.contains("timeout_and_deadline"));
        assert!(rpc_runtime_hardening.contains("probe_concurrency: 1"));
        assert!(rpc_runtime_hardening
            .contains("stale_closed_request_completion_cannot_close_newer_open_state"));
        assert!(rpc_runtime_hardening.contains("cancelled_probe_recovery_test"));
        assert!(rpc_runtime_hardening.contains("accepted_operation_releases_inflight_exactly_once"));
        assert!(rpc_runtime_hardening.contains("cancellation_does_not_open_circuit_breaker"));
        assert!(rpc_runtime_hardening.contains("cancellation_release_test"));
        assert!(rpc_runtime_hardening.contains("rolling_buckets: 50"));
        assert!(rpc_runtime_hardening.contains("statistics_memory_is_bounded_independent_of_rps"));
        assert!(rpc_runtime_hardening.contains(
            "resilience_labels:\n    - service\n    - boundary\n    - kind\n    - decision"
        ));
        assert!(rpc_runtime_hardening.contains("kind=\"load_shedding\""));
        assert!(rpc_runtime_hardening.contains("breaker_and_retry_budget"));
        assert!(rpc_runtime_hardening.contains("backoff_algorithm: exponential_full_jitter"));
        assert!(rpc_runtime_hardening.contains("deadline_exhaustion_test"));
        assert!(rpc_runtime_hardening.contains("unbounded_retry_amplification"));
        assert!(rpc_error_contract.contains("boundary: rpc"));
        assert!(rpc_error_contract.contains("grpc_status_mapping:"));
        assert!(rpc_error_contract.contains("representative_rpc_status_and_metadata"));
        assert!(rpc_error_contract.contains("retryable_mutation_without_idempotency_policy"));
        assert!(rpc_error_contract.contains("transport_status_mapping_missing"));
        assert!(rpc_deployment_topology.contains("boundary: rpc"));
        assert!(rpc_deployment_topology.contains("port: 50051"));
        assert!(rpc_deployment_topology.contains("grpc_health_probe_readiness"));
        assert!(rpc_deployment_topology.contains("representative_rpc_method_probe"));
        assert!(rpc_deployment_topology.contains("rollback_action_not_tested"));
        assert!(rpc_service_communication.contains("boundary: rpc"));
        assert!(rpc_service_communication
            .contains("generated_tonic_client_and_service_context_rpc_clients"));
        assert!(rpc_service_communication
            .contains("representative_rpc_method_calls_declared_downstream_or_declares_none"));
        assert!(rpc_service_communication.contains("retry_without_budget_or_jitter"));
        assert!(rpc_service_communication
            .contains("generated_rpc_client_algorithm: exponential_full_jitter"));
        assert!(rpc_service_communication.contains("retry_attempt_metric_counts_actual_calls_only"));
        assert!(rpc_service_communication.contains("missing_trace_context_on_downstream_call"));
        assert!(rpc_cache_governance.contains("boundary: rpc"));
        assert!(rpc_cache_governance
            .contains("representative_rpc_query_declares_cache_policy_or_no_cache"));
        assert!(rpc_cache_governance.contains("roze_singleflight_collapses_total"));
        assert!(rpc_cache_governance.contains("mutation_without_cache_invalidation_policy"));
        assert!(rpc_cache_governance.contains("stale_data_served_without_declared_policy"));
        assert!(rpc_data_access_governance.contains("boundary: rpc"));
        assert!(rpc_data_access_governance
            .contains("representative_rpc_query_declares_data_access_policy_or_no_persistence"));
        assert!(rpc_data_access_governance.contains("roze_data_pool_acquire_seconds"));
        assert!(rpc_data_access_governance.contains("data_access_without_timeout_or_deadline"));
        assert!(rpc_data_access_governance.contains("multi_statement_write_without_transaction"));
        assert!(rpc_interface_governance.contains("boundary: rpc"));
        assert!(rpc_interface_governance.contains("rpc_methods:"));
        assert!(rpc_interface_governance.contains("name: GetUser"));
        assert!(rpc_interface_governance.contains("representative_rpc_call: required"));
        assert!(rpc_interface_governance.contains("client_deadline_and_cancel: required"));
        assert!(rpc_interface_governance.contains("openapi_or_proto_missing_interface"));

        fs::remove_dir_all(root).expect("remove runbook test root");
    }

    #[test]
    fn update_preserves_business_files_and_refreshes_generated_files() {
        let spec = parse_api(
            r#"
            service user-api {
                @server (
                    middleware: tenantGuard
                )
                @handler getUser
                get /users/:id (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                id: u64
            }

            type UserResp {
                name: string
            }
            "#,
        )
        .expect("valid api");
        let root = std::env::temp_dir().join(format!(
            "rozectl-update-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ));
        let out = root.join("user");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        generate_rest_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
        )
        .expect("initial generation");
        fs::write(out.join("src/logic/users/get_user.rs"), "// custom logic\n")
            .expect("write custom logic");
        fs::write(
            out.join("src/middleware/tenant_guard.rs"),
            "// custom middleware\n",
        )
        .expect("write custom middleware");
        fs::write(
            out.join("src/middleware/app.rs"),
            "use roze_http::Router;\n\nuse crate::svc::ServiceContext;\n\npub fn apply(router: Router, ctx: ServiceContext) -> Router {\n    // application context/session layer\n    let _ = ctx;\n    router\n}\n",
        )
        .expect("write application middleware hook");
        fs::write(
            out.join("src/application.rs"),
            "use crate::svc::ServiceContext;\n\npub async fn configure_context(ctx: ServiceContext) -> anyhow::Result<ServiceContext> {\n    // attach application report source\n    Ok(ctx)\n}\n\npub fn register_services(\n    group: &mut roze_service::ServiceGroup,\n    ctx: &ServiceContext,\n) -> anyhow::Result<()> {\n    let _ = group;\n    let _ = ctx;\n    Ok(())\n}\n",
        )
        .expect("write application context hook");
        let application_config = "use serde::Deserialize;\n\n#[derive(Clone, Default, Deserialize)]\npub struct ApplicationConfig {\n    pub provider: String,\n}\n";
        fs::write(out.join("src/application_config.rs"), application_config)
            .expect("write application config declaration");
        fs::write(
            out.join("src/logic/support.rs"),
            "pub struct SupportMarker;\n",
        )
        .expect("write custom logic support module");
        let logic_prelude = r#"mod support;
#[allow(unused_imports)]
use support::*;
pub use support::SupportMarker;
"#;
        fs::write(out.join("src/logic/prelude.rs"), logic_prelude)
            .expect("write custom logic prelude");
        fs::write(
            out.join("src/logic/users/admin_map.rs"),
            "pub struct AdminMap;\n",
        )
        .expect("write group-local custom logic module");
        let group_logic_prelude = r#"pub mod admin_map;
pub use admin_map::AdminMap;
"#;
        fs::write(out.join("src/logic/users/prelude.rs"), group_logic_prelude)
            .expect("write group-local logic prelude");
        let svc_path = out.join("src/svc/mod.rs");
        fs::write(
            &svc_path,
            "pub struct ServiceContext;\n\nimpl ServiceContext {\n    pub fn obsolete_customization(&self) {}\n}\n",
        )
        .expect("write legacy service context");
        fs::write(out.join("config.yaml"), "name: custom\n").expect("write custom config");
        fs::write(out.join("src/handler/mod.rs"), "// stale handler\n")
            .expect("write stale handler");
        let cargo_path = out.join("Cargo.toml");
        let cargo = fs::read_to_string(&cargo_path)
            .expect("read initial cargo")
            .replace("name = \"user\"", "name = \"custom-service\"")
            .replace(
                "[dependencies]\n",
                "[dependencies]\ncustom.workspace = true\n",
            );
        fs::write(&cargo_path, cargo).expect("write custom cargo");

        generate_rest_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("update generation");

        assert_eq!(
            fs::read_to_string(out.join("src/logic/users/get_user.rs")).expect("read logic"),
            "// custom logic\n"
        );
        assert_eq!(
            fs::read_to_string(out.join("src/middleware/tenant_guard.rs"))
                .expect("read middleware"),
            "// custom middleware\n"
        );
        assert!(fs::read_to_string(out.join("src/middleware/app.rs"))
            .expect("read application middleware hook")
            .contains("application context/session layer"));
        assert!(fs::read_to_string(out.join("src/application.rs"))
            .expect("read application context hook")
            .contains("attach application report source"));
        assert!(fs::read_to_string(out.join("src/application.rs"))
            .expect("read preserved application lifecycle hook")
            .contains("pub fn register_services("));
        assert_eq!(
            fs::read_to_string(out.join("src/application_config.rs"))
                .expect("read application config declaration"),
            application_config
        );
        assert!(fs::read_to_string(out.join("src/main.rs"))
            .expect("read generated main")
            .contains("middleware::app::apply(app, ctx)"));
        assert!(fs::read_to_string(out.join("src/main.rs"))
            .expect("read generated main")
            .contains("application::configure_context"));
        assert!(fs::read_to_string(out.join("src/main.rs"))
            .expect("read generated lifecycle registration")
            .contains("application::register_services(&mut group, &ctx)?;"));
        assert_eq!(
            fs::read_to_string(out.join("config.yaml")).expect("read config"),
            "name: custom\n"
        );
        assert!(fs::read_to_string(out.join("src/route/mod.rs"))
            .expect("read route")
            .contains("pub fn router"));
        assert!(fs::read_to_string(out.join("src/route/users.rs"))
            .expect("read user routes")
            .contains("handler::users::get_user"));
        assert!(fs::read_to_string(out.join("src/middleware/mod.rs"))
            .expect("read middleware mod")
            .contains("pub use tenant_guard::tenant_guard;"));
        assert_eq!(
            fs::read_to_string(out.join("src/logic/prelude.rs"))
                .expect("read preserved logic prelude"),
            logic_prelude
        );
        assert!(fs::read_to_string(out.join("src/logic/mod.rs"))
            .expect("read generated logic mod")
            .contains("include!(\"prelude.rs\");"));
        assert_eq!(
            fs::read_to_string(out.join("src/logic/users/prelude.rs"))
                .expect("read preserved group logic prelude"),
            group_logic_prelude
        );
        assert_eq!(
            fs::read_to_string(out.join("src/logic/users/admin_map.rs"))
                .expect("read preserved group logic module"),
            "pub struct AdminMap;\n"
        );
        let group_logic_mod = fs::read_to_string(out.join("src/logic/users/mod.rs"))
            .expect("read generated group logic mod");
        assert!(group_logic_mod.contains("include!(\"prelude.rs\");"));
        let refreshed_svc =
            fs::read_to_string(out.join("src/svc/mod.rs")).expect("read refreshed svc");
        assert!(!refreshed_svc.contains("obsolete_customization"));
        assert!(refreshed_svc.contains("pub sql_outbox:"));
        assert!(refreshed_svc.contains("RedisIdempotencyStore::connect"));
        assert!(refreshed_svc.contains("cluster_urls: cache.cluster_urls.clone(),"));
        let cargo = fs::read_to_string(out.join("Cargo.toml")).expect("read cargo");
        assert!(!cargo.contains(ROZE_GIT_URL));
        assert!(cargo.contains("roze-http = { path ="));
        assert!(cargo.contains(r#"name = "custom-service""#));
        assert!(cargo.contains("custom.workspace = true"));

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn rest_update_migrates_legacy_application_hook_and_logic_declarations_once() {
        let spec = parse_api(
            r#"
            service user-api {
                @handler getUser
                get /users/:id (GetUserReq) returns (UserResp)
            }
            type GetUserReq {
                id: u64
            }
            type UserResp {
                name: string
            }
            "#,
        )
        .expect("valid api");
        let root = temp_test_root("rozectl-rest-legacy-extension-migration");
        let out = root.join("user");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");
        generate_rest_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
        )
        .expect("initial generation");

        fs::write(
            out.join("src/application.rs"),
            "use crate::svc::ServiceContext;\n\npub async fn configure_context(ctx: ServiceContext) -> anyhow::Result<ServiceContext> {\n    Ok(ctx)\n}\n",
        )
        .expect("write legacy application hook");
        fs::remove_file(out.join("src/logic/prelude.rs")).expect("remove root prelude");
        fs::write(out.join("src/logic/domain.rs"), "pub struct Domain;\n")
            .expect("write custom root module");
        let mut root_logic =
            fs::read_to_string(out.join("src/logic/mod.rs")).expect("read root logic module");
        root_logic = root_logic.replace("include!(\"prelude.rs\");\n\n", "");
        root_logic.push_str("\npub mod domain;\npub use domain::Domain;\n");
        fs::write(out.join("src/logic/mod.rs"), root_logic)
            .expect("write legacy root logic module");

        let group = out.join("src/logic/users");
        fs::remove_file(group.join("prelude.rs")).expect("remove group prelude");
        fs::write(group.join("policy.rs"), "pub struct Policy;\n")
            .expect("write custom group module");
        let mut group_logic =
            fs::read_to_string(group.join("mod.rs")).expect("read group logic module");
        group_logic = group_logic.replace("include!(\"prelude.rs\");\n\n", "");
        group_logic.push_str("\npub mod policy;\npub use policy::Policy;\n");
        fs::write(group.join("mod.rs"), group_logic).expect("write legacy group logic module");

        let update = GenerateOptions::new(GenerateMode::Update, DependencySource::Path);
        generate_rest_project(&spec, &out, update).expect("migrate legacy REST project");

        let application =
            fs::read_to_string(out.join("src/application.rs")).expect("read application hook");
        assert!(application.contains("pub async fn configure_context"));
        assert_eq!(application.matches("pub fn register_services(").count(), 1);
        let root_prelude =
            fs::read_to_string(out.join("src/logic/prelude.rs")).expect("read root prelude");
        assert!(root_prelude.contains("pub mod domain;"));
        assert!(root_prelude.contains("pub use domain::Domain;"));
        let group_prelude =
            fs::read_to_string(group.join("prelude.rs")).expect("read group prelude");
        assert!(group_prelude.contains("pub mod policy;"));
        assert!(group_prelude.contains("pub use policy::Policy;"));

        generate_rest_project(&spec, &out, update).expect("repeat REST update");
        assert_eq!(
            fs::read_to_string(out.join("src/application.rs")).expect("read repeated application"),
            application
        );
        assert_eq!(
            fs::read_to_string(out.join("src/logic/prelude.rs"))
                .expect("read repeated root prelude"),
            root_prelude
        );
        assert_eq!(
            fs::read_to_string(group.join("prelude.rs")).expect("read repeated group prelude"),
            group_prelude
        );

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn rpc_update_migrates_legacy_application_hook_and_logic_declarations_once() {
        let spec = parse_api(
            r#"
            service strategy-rpc {
                rpc Evaluate (EvaluateReq) returns (EvaluateResp)
            }
            type EvaluateReq {
                strategy_id: string
            }
            type EvaluateResp {
                accepted: bool
            }
            "#,
        )
        .expect("valid api");
        let root = temp_test_root("rozectl-rpc-legacy-extension-migration");
        let out = root.join("strategy");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");
        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
        )
        .expect("initial generation");

        fs::write(
            out.join("src/application.rs"),
            "use crate::svc::ServiceContext;\n\npub async fn configure_context(ctx: ServiceContext) -> anyhow::Result<ServiceContext> {\n    Ok(ctx)\n}\n",
        )
        .expect("write legacy application hook");
        fs::remove_file(out.join("src/logic/prelude.rs")).expect("remove logic prelude");
        fs::write(out.join("src/logic/domain.rs"), "pub struct Domain;\n")
            .expect("write custom logic module");
        let mut logic =
            fs::read_to_string(out.join("src/logic/mod.rs")).expect("read logic module");
        logic = logic.replace("include!(\"prelude.rs\");\n\n", "");
        logic.push_str("\npub mod domain;\npub use domain::Domain;\n");
        fs::write(out.join("src/logic/mod.rs"), logic).expect("write legacy logic module");

        let update = GenerateOptions::new(GenerateMode::Update, DependencySource::Path);
        generate_rpc_project(&spec, &out, update).expect("migrate legacy RPC project");

        let application =
            fs::read_to_string(out.join("src/application.rs")).expect("read application hook");
        assert_eq!(application.matches("pub fn register_services(").count(), 1);
        let prelude =
            fs::read_to_string(out.join("src/logic/prelude.rs")).expect("read logic prelude");
        assert!(prelude.contains("pub mod domain;"));
        assert!(prelude.contains("pub use domain::Domain;"));

        generate_rpc_project(&spec, &out, update).expect("repeat RPC update");
        assert_eq!(
            fs::read_to_string(out.join("src/application.rs")).expect("read repeated application"),
            application
        );
        assert_eq!(
            fs::read_to_string(out.join("src/logic/prelude.rs"))
                .expect("read repeated logic prelude"),
            prelude
        );

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn failed_legacy_extension_migration_leaves_target_project_unchanged() {
        let spec = parse_api(
            r#"
            service audit-rpc {
                rpc Record (RecordReq) returns (RecordResp)
            }
            type RecordReq {
                id: string
            }
            type RecordResp {
                accepted: bool
            }
            "#,
        )
        .expect("valid api");
        let root = temp_test_root("rozectl-legacy-migration-rollback");
        let out = root.join("audit");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");
        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
        )
        .expect("initial generation");

        fs::write(out.join("src/application.rs"), [0xff, 0xfe])
            .expect("write invalid legacy application hook");
        let main_before = fs::read(out.join("src/main.rs")).expect("read main before update");
        let application_before =
            fs::read(out.join("src/application.rs")).expect("read application before update");

        let error = generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
        )
        .expect_err("invalid legacy application hook must fail migration");
        assert!(error
            .to_string()
            .contains("failed to read legacy application hook"));
        assert_eq!(
            fs::read(out.join("src/main.rs")).expect("read main after failed update"),
            main_before
        );
        assert_eq!(
            fs::read(out.join("src/application.rs")).expect("read application after failed update"),
            application_before
        );

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn rpc_application_services_survive_repeated_updates() {
        let spec = parse_api(
            r#"
            service captcha-rpc {
                rpc Verify (VerifyReq) returns (VerifyResp)
            }
            type VerifyReq {
                token string
            }
            type VerifyResp {
                accepted bool
            }
            "#,
        )
        .expect("valid rpc api");
        let root = temp_test_root("rozectl-rpc-application-services");
        let out = root.join("captcha-rpc");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
        )
        .expect("initial generation");
        let application = out.join("src/application.rs");
        let custom = r#"use crate::svc::ServiceContext;

pub async fn configure_context(ctx: ServiceContext) -> anyhow::Result<ServiceContext> {
    Ok(ctx)
}

pub fn register_services(
    group: &mut roze_service::ServiceGroup,
    ctx: &ServiceContext,
) -> anyhow::Result<()> {
    let worker_ctx = ctx.clone();
    group.add_fn("captcha-verification-outbox", move |shutdown| {
        let worker_ctx = worker_ctx.clone();
        async move {
            let _ = worker_ctx;
            shutdown.wait().await;
            Ok(())
        }
    });
    Ok(())
}
"#;
        fs::write(&application, custom).expect("write application lifecycle hook");

        for _ in 0..2 {
            generate_rpc_project(
                &spec,
                &out,
                GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
            )
            .expect("update generation");
        }

        assert_eq!(
            fs::read_to_string(&application).expect("read preserved application hook"),
            custom
        );
        assert!(fs::read_to_string(out.join("src/main.rs"))
            .expect("read generated main")
            .contains("application::register_services(&mut group, &ctx)?;"));
        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn api_update_preserves_config_module_and_refreshes_handler_adapters() {
        let spec = parse_api(
            r#"
            service admin-api {
                @handler authMe
                get /admin/auth/me returns (AdminInfoResp)
            }

            type AdminInfoResp {
                id: u64
            }
            "#,
        )
        .expect("valid api");
        let root = temp_test_root("rozectl-api-update-integration-hooks-test");
        let out = root.join("admin");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        generate_rest_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
        )
        .expect("initial generation");

        fs::write(
            out.join("src/config/mod.rs"),
            "pub struct ServiceConfig {\n    pub rpc_clients: std::collections::BTreeMap<String, String>,\n}\n",
        )
        .expect("write custom config module");
        fs::write(
            out.join("src/handler/admin/auth_me.rs"),
            "use roze_http::http::HeaderMap;\n\npub async fn auth_me(headers: HeaderMap) -> roze_result::Result<()> {\n    let _ = headers;\n    Ok(())\n}\n",
        )
        .expect("write custom handler adapter");
        fs::write(
            out.join("src/handler/admin/mod.rs"),
            "// stale admin handler mod\n",
        )
        .expect("write stale handler group mod");

        generate_rest_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("update generation");

        assert!(fs::read_to_string(out.join("src/config/mod.rs"))
            .expect("read config module")
            .contains("rpc_clients"));
        let main = fs::read_to_string(out.join("src/main.rs")).expect("read generated main");
        assert!(main.contains("pub mod application_config;"));
        assert!(!main.contains("pub use config::application_config;"));
        let handler = fs::read_to_string(out.join("src/handler/admin/auth_me.rs"))
            .expect("read handler adapter");
        assert!(!handler.contains("pub async fn auth_me(headers: HeaderMap)"));
        assert!(handler.contains("let req = EmptyReq {};"));
        assert!(fs::read_to_string(out.join("src/handler/admin/mod.rs"))
            .expect("read handler group mod")
            .contains("pub(crate) use auth_me::auth_me;"));

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn generated_application_config_uses_always_on_debug_redaction() {
        let rendered = application_config_rs();
        assert!(rendered.contains("veil::Redact"));
        assert!(rendered.contains("#[redact(all, fixed = 12)]"));
        assert!(rendered.contains("#[serde(skip)]"));
        assert!(rendered.contains("_roze_redaction_marker"));
        assert!(!rendered.contains("VEIL_DISABLE_REDACTION"));
    }

    #[test]
    fn update_migrates_exact_generated_config_loaders_and_is_byte_stable() {
        let root = temp_test_root("rozectl-config-loader-migration-test");
        let out = root.join("service");
        fs::create_dir_all(out.join("src/config")).expect("create config directory");

        for legacy in [
            legacy_config_rs("load"),
            legacy_config_rs("load_service"),
            root_application_config_rs(),
        ] {
            fs::write(out.join("src/config/mod.rs"), legacy).expect("write legacy config");
            assert_eq!(
                migrate_legacy_config_module(&out, GenerateMode::Update)
                    .expect("migrate legacy config"),
                ConfigMigration::Migrated
            );
            assert_eq!(
                fs::read_to_string(out.join("src/config/mod.rs")).expect("read migrated config"),
                config_rs()
            );
            assert_eq!(
                migrate_legacy_config_module(&out, GenerateMode::Update)
                    .expect("repeat config migration"),
                ConfigMigration::AlreadyCurrent
            );
        }

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn update_preserves_unrecognized_config_loader() {
        let root = temp_test_root("rozectl-custom-config-loader-test");
        let out = root.join("service");
        let path = out.join("src/config/mod.rs");
        fs::create_dir_all(path.parent().expect("config parent")).expect("create config directory");
        let custom = "pub struct Config { pub custom: String }\n";
        fs::write(&path, custom).expect("write custom config");

        assert_eq!(
            migrate_legacy_config_module(&out, GenerateMode::Update)
                .expect("preserve custom config"),
            ConfigMigration::PreservedCustom
        );
        assert_eq!(
            fs::read_to_string(&path).expect("read custom config"),
            custom
        );

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn api_update_refreshes_handler_when_route_request_changes() {
        let initial = parse_api(
            r#"
            service user-api {
                @handler getUser
                get /users/current returns (UserResp)
            }

            type UserResp {
                id: u64
            }
            "#,
        )
        .expect("valid initial api");
        let updated = parse_api(
            r#"
            service user-api {
                @handler getUser
                get /users/current (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                include_profile: bool `query:"includeProfile"`
            }

            type UserResp {
                id: u64
            }
            "#,
        )
        .expect("valid updated api");
        let root = temp_test_root("rozectl-api-update-handler-request-test");
        let out = root.join("user");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        generate_rest_project(
            &initial,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
        )
        .expect("initial generation");
        fs::write(
            out.join("src/logic/users/get_user.rs"),
            "// application-owned logic\n",
        )
        .expect("write application logic");

        generate_rest_project(
            &updated,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("update generation");

        let handler = fs::read_to_string(out.join("src/handler/users/get_user.rs"))
            .expect("read refreshed handler");
        assert!(handler.contains("Query(query): Query<GetUserGetUserReqQuery>"));
        assert!(handler.contains("let req = GetUserReq"));
        assert!(!handler.contains("let req = EmptyReq {};"));
        assert_eq!(
            fs::read_to_string(out.join("src/logic/users/get_user.rs"))
                .expect("read application logic"),
            "// application-owned logic\n"
        );

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn rpc_update_preserves_config_module_extensions() {
        let spec = parse_api(
            r#"
            service catalog-rpc {
                rpc ListProducts (ListProductsReq) returns (ListProductsResp)
            }

            type ListProductsReq {
                page: u64
            }

            type ListProductsResp {
                total: u64
            }
            "#,
        )
        .expect("valid api");
        let root = temp_test_root("rozectl-rpc-update-config-hooks-test");
        let out = root.join("catalog");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
        )
        .expect("initial generation");
        fs::write(
            out.join("src/config/mod.rs"),
            "pub struct ServiceConfig {\n    pub registry_namespace: String,\n}\n",
        )
        .expect("write custom config module");

        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("update generation");

        assert!(fs::read_to_string(out.join("src/config/mod.rs"))
            .expect("read config module")
            .contains("registry_namespace"));
        let main = fs::read_to_string(out.join("src/main.rs")).expect("read generated main");
        assert!(main.contains("pub mod application_config;"));
        assert!(!main.contains("pub use config::application_config;"));

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn rpc_update_generates_managed_clients_from_local_rpc_dependencies() {
        let spec = parse_api(
            r#"
            service order-rpc {
                rpc GetOrder (GetOrderReq) returns (GetOrderResp)
            }

            type GetOrderReq {
                id: u64
            }

            type GetOrderResp {
                id: u64
            }
            "#,
        )
        .expect("valid api");
        let root = temp_test_root("rozectl-rpc-update-managed-clients-test");
        let out = root.join("order");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
        )
        .expect("initial generation");
        let manifest_path = out.join("Cargo.toml");
        let manifest = fs::read_to_string(&manifest_path).expect("read manifest");
        let mut document = manifest
            .parse::<toml_edit::DocumentMut>()
            .expect("parse manifest");
        document["dependencies"]["shop-catalog-rpc"] = r#"{ path = "../shop-catalog-rpc" }"#
            .parse::<toml_edit::Item>()
            .expect("rpc dependency");
        fs::write(&manifest_path, document.to_string()).expect("add local rpc dependency");
        fs::write(
            out.join("config.yaml"),
            "rpc_clients:\n  catalog:\n    target: http://127.0.0.1:9001\n",
        )
        .expect("write named rpc client config");
        let svc_path = out.join("src/svc/mod.rs");
        let svc = fs::read_to_string(&svc_path).expect("read service context");
        fs::write(
            &svc_path,
            format!(
                "{svc}\nimpl ServiceContext {{\n    pub fn obsolete_customization(&self) {{}}\n}}\n"
            ),
        )
        .expect("write unsupported service context customization");

        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("update generation");
        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("repeat update generation");

        let svc = fs::read_to_string(&svc_path).expect("read updated service context");
        assert!(svc.contains("pub catalog_client: shop_catalog_rpc::client::RpcClient"));
        assert!(svc.contains("rpc_client_config(\"catalog\")"));
        assert!(svc.contains("health.register_dependency(\"rpc:catalog\""));
        assert!(svc.contains("catalog_client,"));
        assert!(svc.contains("pub fn catalog(&self) -> shop_catalog_rpc::client::RpcClient"));
        assert!(!svc.contains("obsolete_customization"));
        assert_eq!(svc.matches("<roze:generated-rpc-client-fields>").count(), 1);
        let status = Command::new("rustfmt")
            .args(["--edition", "2021", "--check"])
            .arg(&svc_path)
            .status()
            .expect("check managed RPC service context formatting");
        assert!(
            status.success(),
            "managed RPC service context must pass rustfmt"
        );

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn rpc_and_model_updates_keep_independent_context_ownership() {
        let api_source = r#"
            service system-rpc {
                rpc GetAdmin (GetAdminReq) returns (GetAdminResp)
            }

            type GetAdminReq {
                id: u64
            }

            type GetAdminResp {
                id: u64
            }
            "#;
        let spec = parse_api(api_source).expect("valid api");
        let model_source = r#"
            CREATE TABLE admin_tokens (
                id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
                token VARCHAR(255) NOT NULL
            );
            "#;
        let root = temp_test_root("rozectl-rpc-update-model-composition-test");
        let out = root.join("system");
        let api = root.join("system.api");
        let schema = root.join("admin_tokens.sql");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");
        fs::write(&api, api_source).expect("write rpc contract");
        fs::write(&schema, model_source).expect("write model schema");

        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
        )
        .expect("initial rpc generation");
        model::generate_model_project(
            model_source,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
            model::ModelFormat::Sql,
            model::ModelOrm::Toasty,
        )
        .expect("model generation");
        let model_module =
            fs::read_to_string(out.join("src/model/mod.rs")).expect("read model context");
        assert!(model_module.contains("pub fn model(&self) -> ModelClient<'_>"));
        assert!(model_module.contains("toasty::models!(crate::model::AdminToken)"));
        let service_context =
            fs::read_to_string(out.join("src/svc/mod.rs")).expect("read service context");

        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("rpc update");

        let main = fs::read_to_string(out.join("src/main.rs")).expect("read updated main");
        assert!(main.contains("mod model;"));
        assert_eq!(main.matches("mod model;").count(), 1);
        assert!(main.contains("model::configure_context"));
        assert!(out.join("src/model/admin_token.rs").is_file());
        let svc = fs::read_to_string(out.join("src/svc/mod.rs")).expect("read service context");
        assert_eq!(svc, service_context);
        assert_eq!(
            fs::read_to_string(out.join("src/model/mod.rs")).expect("read preserved model context"),
            model_module
        );
        let registry = registry();
        assert!(diff_project(
            &out,
            GeneratorCommand::RpcGenerate {
                api,
                out: PathBuf::new(),
                options: GenerateOptions::new(GenerateMode::Update, DependencySource::Git,),
            },
            &registry,
        )
        .expect("diff stable rpc project")
        .is_empty());
        assert!(diff_project(
            &out,
            GeneratorCommand::ModelGenerate {
                schema,
                out: PathBuf::new(),
                options: GenerateOptions::new(GenerateMode::Update, DependencySource::Path,),
                format: model::ModelFormat::Sql,
                orm: model::ModelOrm::Toasty,
            },
            &registry,
        )
        .expect("diff stable model project")
        .is_empty());

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn rpc_update_removes_stale_generated_logic_and_preserves_custom_declarations() {
        let initial = parse_api(
            r#"
            service promotion-rpc {
                rpc ListCoupons (ListCouponsReq) returns (ListCouponsResp)
                rpc GetDashboard (GetDashboardReq) returns (GetDashboardResp)
            }

            type ListCouponsReq {
                page: u64
            }

            type ListCouponsResp {
                total: u64
            }

            type GetDashboardReq {
            }

            type GetDashboardResp {
            }
            "#,
        )
        .expect("valid initial api");
        let updated = parse_api(
            r#"
            service promotion-rpc {
                rpc ListCoupons (ListCouponsReq) returns (ListCouponsResp)
            }

            type ListCouponsReq {
                page: u64
            }

            type ListCouponsResp {
                total: u64
            }
            "#,
        )
        .expect("valid updated api");
        let root = temp_test_root("rozectl-rpc-update-logic-mod-test");
        let out = root.join("promotion");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        generate_rpc_project(
            &initial,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
        )
        .expect("initial generation");
        fs::write(out.join("src/logic/coupon_map.rs"), "// custom helper\n")
            .expect("write custom helper");
        let logic_prelude = r#"mod coupon_map;
#[allow(unused_imports)]
use coupon_map::*;
"#;
        fs::write(out.join("src/logic/prelude.rs"), logic_prelude)
            .expect("write custom logic prelude");
        fs::remove_file(out.join("src/logic/get_dashboard.rs"))
            .expect("remove obsolete generated logic");

        generate_rpc_project(
            &updated,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("update generation");

        let logic_mod = fs::read_to_string(out.join("src/logic/mod.rs")).expect("read logic mod");
        assert!(logic_mod.contains("mod list_coupons;"));
        assert!(logic_mod.contains("pub use list_coupons::list_coupons;"));
        assert!(!logic_mod.contains("get_dashboard"));
        assert!(logic_mod.contains("// <roze:generated-rpc-logic>"));
        assert!(logic_mod.contains("include!(\"prelude.rs\");"));
        assert_eq!(
            fs::read_to_string(out.join("src/logic/prelude.rs"))
                .expect("read preserved logic prelude"),
            logic_prelude
        );
        assert_eq!(
            fs::read_to_string(out.join("src/logic/coupon_map.rs")).expect("read helper"),
            "// custom helper\n"
        );

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn rpc_update_refreshes_legacy_default_logic_stub() {
        let spec = parse_api(
            r#"
            service fulfillment {
                rpc CreateAftersales (CreateAftersalesReq) returns (AftersalesOrder)
            }

            type CreateAftersalesReq {
                order_id: string
            }

            type AftersalesOrder {
                id: i64
                aftersales_no: string
                order_id: string
                status: string
                type: string
                refund_amount: string
                created_at: i64
            }
            "#,
        )
        .expect("valid api");
        let root = temp_test_root("rozectl-rpc-update-legacy-logic-test");
        let out = root.join("fulfillment");
        fs::create_dir_all(&root).expect("create test workspace");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Path),
        )
        .expect("initial generation");

        let logic_path = out.join("src/logic/create_aftersales.rs");
        fs::write(
            &logic_path,
            r#"use super::*;

pub async fn create_aftersales(ctx: ServiceContext, request_ctx: roze_context::Context, req: CreateAftersalesReq) -> Result<AftersalesOrder, RozeError> {
    let _ = ctx;
    let _ = request_ctx;
    let _ = req;
    Ok(AftersalesOrder {
        id: Default::default(),
        aftersales_no: String::new(),
        order_id: String::new(),
        status: String::new(),
    })
}
"#,
        )
        .expect("write legacy logic");

        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Path),
        )
        .expect("update generation");

        let logic = fs::read_to_string(logic_path).expect("read logic");
        assert!(logic.contains("Ok(AftersalesOrder::default())"));
        assert!(!logic.contains("Ok(AftersalesOrder {"));

        fs::remove_dir_all(root).expect("remove test output");
    }

    #[test]
    fn registers_new_project_in_nearest_workspace() {
        let root = std::env::temp_dir().join(format!(
            "rozectl-workspace-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ));
        let out = root.join("apps/demo");
        fs::create_dir_all(&out).expect("create project output");
        fs::write(
            root.join("Cargo.toml"),
            "[workspace]\nmembers = [\n]\nresolver = \"2\"\n",
        )
        .expect("write workspace manifest");

        register_workspace_member(&out).expect("register workspace member");

        assert_eq!(
            fs::read_to_string(root.join("Cargo.toml")).expect("read workspace manifest"),
            "[workspace]\nmembers = [\n    \"apps/demo\",\n]\nresolver = \"2\"\n"
        );

        fs::remove_dir_all(root).expect("remove test workspace");
    }

    #[test]
    fn excluded_stream_projects_keep_standalone_manifests_across_updates() {
        let root = temp_test_root("rozectl-excluded-stream");
        let api = root.join("contracts/events.api");
        let out = root.join("services/lumen-worker");
        fs::create_dir_all(api.parent().expect("contract parent")).expect("create contracts");
        let workspace_manifest =
            "[workspace]\nmembers = []\nexclude = [\"services/lumen-worker\"]\nresolver = \"2\"\n";
        fs::write(root.join("Cargo.toml"), workspace_manifest)
            .expect("write excluding workspace manifest");
        fs::write(
            &api,
            r#"
            service lumen-events {
                rpc MessagePublished (MessagePublishedReq) returns (MessagePublishedResp)
            }
            type MessagePublishedReq {
                id string
            }
            type MessagePublishedResp {
                accepted bool
            }
            "#,
        )
        .expect("write stream contract");

        write_stream_worker_project(
            &api,
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("create excluded stream");
        let first = fs::read_to_string(out.join("Cargo.toml")).expect("read standalone manifest");
        assert!(first.contains("version = \"0.1.0\""));
        assert!(first.contains("anyhow = \"1\""));
        assert!(first.contains("[workspace]"));
        assert!(!first.contains(".workspace = true"));

        for _ in 0..2 {
            write_stream_worker_project(
                &api,
                &out,
                GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
            )
            .expect("update excluded stream");
        }
        assert_eq!(
            fs::read_to_string(out.join("Cargo.toml")).expect("read repeated-update manifest"),
            first
        );
        assert_eq!(
            fs::read_to_string(root.join("Cargo.toml")).expect("read workspace manifest"),
            workspace_manifest
        );

        fs::remove_dir_all(root).expect("remove excluded stream workspace");
    }

    #[test]
    fn local_dependency_path_matches_project_depth() {
        let root = std::env::temp_dir().join(format!(
            "rozectl-path-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ));
        fs::create_dir_all(root.join("apps/user")).expect("create nested project");
        fs::create_dir_all(root.join("user")).expect("create root project");
        fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n")
            .expect("write workspace manifest");

        assert_eq!(
            local_crates_prefix(&root.join("user"), &root).expect("root project prefix"),
            "../crates"
        );
        assert_eq!(
            local_crates_prefix(&root.join("apps/user"), &root).expect("nested project prefix"),
            "../../crates"
        );

        fs::remove_dir_all(root).expect("remove test workspace");
    }

    #[test]
    fn creates_rpc_project_from_builtin_template() {
        let root = std::env::temp_dir().join(format!(
            "rozectl-rpc-new-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ));
        let out = root.join("apps/user");
        fs::create_dir_all(root.join("apps")).expect("create apps directory");
        fs::write(
            root.join("Cargo.toml"),
            "[workspace]\nmembers = [\n]\nresolver = \"2\"\n\n[workspace.package]\nedition = \"2021\"\nlicense = \"MIT\"\nversion = \"0.1.0\"\n",
        )
        .expect("write workspace manifest");

        create_rpc_project(
            "user",
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("create RPC project");

        assert!(out.join("user.api").is_file());
        assert!(fs::read_to_string(out.join("proto/service.proto"))
            .expect("read proto")
            .contains("rpc GetUser (GetUserReq) returns (GetUserResp);"));
        assert!(fs::read_to_string(out.join("Cargo.toml"))
            .expect("read project manifest")
            .contains(r#"edition = "2021""#));
        assert!(!fs::read_to_string(out.join("Cargo.toml"))
            .expect("read project manifest")
            .contains("edition.workspace = true"));
        assert!(fs::read_to_string(out.join("Cargo.toml"))
            .expect("read project manifest")
            .contains(ROZE_GIT_URL));
        assert!(fs::read_to_string(root.join("Cargo.toml"))
            .expect("read workspace manifest")
            .contains(r#""apps/user""#));

        fs::remove_dir_all(root).expect("remove test workspace");
    }

    #[test]
    fn creates_standalone_rpc_project_without_workspace() {
        let root = std::env::temp_dir().join(format!(
            "rozectl-standalone-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ));
        let out = root.join("demo");

        create_rpc_project(
            "demo",
            &out,
            GenerateOptions::new(GenerateMode::Create, DependencySource::Git),
        )
        .expect("create standalone RPC project");

        let cargo = fs::read_to_string(out.join("Cargo.toml")).expect("read project manifest");
        assert!(cargo.contains(r#"edition = "2021""#));
        assert!(cargo.contains(r#"anyhow = "1""#));
        assert!(!cargo.contains(".workspace = true"));
        assert!(out.join("demo.api").is_file());
        assert_eq!(
            fs::read_to_string(out.join(".cargo/config.toml")).expect("read cargo config"),
            "[net]\ngit-fetch-with-cli = true\n"
        );

        fs::remove_dir_all(root).expect("remove standalone project");
    }

    #[test]
    fn generated_workspace_features_respect_pins_and_existing_overrides() {
        let root = temp_test_root("workspace-feature-policy");
        fs::create_dir_all(&root).unwrap();
        let manifest = r#"[dependencies]
roze-grpc = { git = "https://github.com/roze-team/roze.git", rev = "same" }
roze-transaction-sql = { git = "https://github.com/roze-team/roze.git", rev = "other" }
"#;
        fs::write(
            root.join("Cargo.toml"),
            manifest
                .replace("[dependencies]", "[workspace.dependencies]")
                .replace("other", "same")
                .replace(" }", ", default-features = false }"),
        )
        .unwrap();
        for (generated, standalone) in [(true, false), (false, false), (true, true)] {
            let mut doc = manifest.parse::<toml_edit::DocumentMut>().unwrap();
            if standalone {
                doc["workspace"] = toml_edit::Item::Table(toml_edit::Table::new());
            }
            normalize_workspace_dependency_document(&mut doc, Some(&root), manifest, generated)
                .unwrap();
            assert_eq!(
                dependency_uses_workspace(&doc["dependencies"]["roze-grpc"]),
                generated && !standalone
            );
            assert!(!dependency_uses_workspace(
                &doc["dependencies"]["roze-transaction-sql"]
            ));
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn rpc_generation_falls_back_for_missing_workspace_dependencies() {
        let root = temp_test_root("rozectl-partial-workspace-rpc");
        let out = root.join("services/catalog");
        fs::create_dir_all(&root).expect("create partial workspace");
        fs::write(
            root.join("Cargo.toml"),
            r#"[workspace]
members = []
resolver = "2"

[workspace.package]
license = "MIT"
version = "0.1.0"

[workspace.dependencies]
anyhow = "1"
tonic = "0.14.6"
"#,
        )
        .expect("write partial workspace manifest");
        let spec = parse_api(
            r#"
            service catalog-rpc {
                rpc GetProduct (GetProductReq) returns (GetProductResp)
            }
            type GetProductReq {
                id: u64
            }
            type GetProductResp {
                name: string
            }
            "#,
        )
        .expect("valid RPC api");
        let options = GenerateOptions::new(GenerateMode::Create, DependencySource::Git);
        generate_rpc_project(&spec, &out, options).expect("generate in partial workspace");

        let manifest_path = out.join("Cargo.toml");
        let first = fs::read_to_string(&manifest_path).expect("read generated manifest");
        assert!(first.contains("anyhow.workspace = true"));
        assert!(first.contains("tonic.workspace = true"));
        assert!(first.contains("config = { version = \"0.15.24\""));
        assert!(first.contains("prost = \"0.14\""));
        assert!(first.contains("protoc-bin-vendored = \"3\""));
        assert!(first.contains("roze-grpc = { git ="));
        assert!(!first.contains("config.workspace = true"));
        assert!(!first.contains("prost.workspace = true"));
        assert!(!first.contains("roze-grpc.workspace = true"));

        fs::write(
            &manifest_path,
            first.replace(
                "[dependencies]\n",
                "[dependencies]\ntoasty.workspace = true\nrust_decimal.workspace = true\n",
            ),
        )
        .expect("seed legacy invalid model dependencies");
        model::generate_model_project(
            r#"
            CREATE TABLE products (
                id BIGINT NOT NULL PRIMARY KEY,
                price DECIMAL(18, 2) NOT NULL
            );
            "#,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
            model::ModelFormat::Sql,
            model::ModelOrm::Toasty,
        )
        .expect("generate Toasty model in partial workspace");
        let modeled = fs::read_to_string(&manifest_path).expect("read modeled manifest");
        assert!(modeled.contains("toasty = { version = \"0.7\""));
        assert!(modeled.contains("rust_decimal = { version = \"1\""));
        assert!(!modeled.contains("toasty.workspace = true"));
        assert!(!modeled.contains("rust_decimal.workspace = true"));

        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("update in partial workspace");
        let updated = fs::read_to_string(&manifest_path).expect("read updated manifest");
        generate_rpc_project(
            &spec,
            &out,
            GenerateOptions::new(GenerateMode::Update, DependencySource::Git),
        )
        .expect("repeat update in partial workspace");
        assert_eq!(
            fs::read_to_string(&manifest_path).expect("reread generated manifest"),
            updated
        );

        fs::remove_dir_all(root).expect("remove partial workspace");
    }

    #[test]
    fn writes_service_markdown_doc_from_api_contract() {
        let root = std::env::temp_dir().join(format!(
            "rozectl-service-doc-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ));
        fs::create_dir_all(&root).expect("create root");
        let api = root.join("user.api");
        let out = root.join("SERVICE.md");
        fs::write(
            &api,
            r#"
            service user-api {
                @handler getUser
                get /users/:id (GetUserReq) returns (UserResp)
                rpc Ping (PingReq) returns (PingResp)
            }

            type (
                GetUserReq {
                    id: i64
                }

                UserResp {
                    id: i64
                }

                PingReq {
                    traceId: string
                }

                PingResp {
                    ok: bool
                }
            )
            "#,
        )
        .expect("write api");

        write_service_markdown_doc(&api, &out, false).expect("write service doc");

        let content = fs::read_to_string(&out).expect("read service doc");
        assert!(content.contains("# user-api Service"));
        assert!(content.contains("| GET | `/users/:id` | `getUser` | `GetUserReq` | `UserResp` |"));
        assert!(content.contains("| `Ping` | `PingReq` | `PingResp` |"));
        assert!(
            content.contains("`src/logic/prelude.rs` | application | preserved during `--update`")
        );
        assert!(content.contains(
            "`src/logic/<group>/prelude.rs` | application | preserved during REST `--update`"
        ));
        assert!(content.contains("`src/logic/**/mod.rs` | framework | refreshed during `--update`"));
        assert!(content.contains(
            "`src/svc/mod.rs` | framework/dependencies | refreshed by `rozectl ... generate --update`"
        ));
        assert!(content.contains("rozectl diff api"));
        assert!(write_service_markdown_doc(&api, &out, false).is_err());
        write_service_markdown_doc(&api, &out, true).expect("force service doc");

        fs::remove_dir_all(root).expect("remove service doc project");
    }

    #[test]
    fn renders_mock_server_from_api_contract() {
        let spec = parse_api(
            r#"
            @server(
                prefix: /api
            )
            service user-api {
                @handler getUser
                get /users/:id (GetUserReq) returns (UserResp)
            }

            type GetUserReq {
                id string `path:"id"`
            }

            type UserResp {
                id string `json:"id"`
                active bool `json:"active"`
                score i64 `json:"score"`
                tags []string `json:"tags"`
            }
            "#,
        )
        .expect("valid api");

        let main = render_mock_main(&spec);

        assert!(main.contains(r#".route("/api/users/{id}", get(getuser_0))"#));
        assert!(main.contains(r#""code": 0"#));
        assert!(main.contains(r#""msg": "OK""#));
        assert!(main.contains(r#""data": {"#));
        assert!(main.contains(r#""id": "string""#));
        assert!(main.contains(r#""active": true"#));
        assert!(main.contains(r#""score": 1"#));
        assert!(main.contains(r#""tags": ["#));
    }

    #[test]
    fn writes_http_smoke_test_project_from_api_contract() {
        let root = temp_test_root("rozectl-contract-test-gen");
        fs::create_dir_all(&root).expect("create contract test root");
        let api = root.join("user.api");
        let out = root.join("contract-tests");
        fs::write(
            &api,
            r#"
            @server(
                prefix: /api
            )
            service user-api {
                @handler getUser
                get /users/:id (GetUserReq) returns (UserResp)

                @handler createUser
                post /users (CreateUserReq) returns (UserResp)
            }

            type GetUserReq {
                id string `path:"id"`
                traceId string `header:"x-trace-id"`
                verbose bool `query:"verbose,optional"`
            }

            type CreateUserReq {
                name string `json:"name"`
            }

            type UserResp {
                id string `json:"id"`
            }
            "#,
        )
        .expect("write api");

        write_http_smoke_test_project(&api, &out, "http://127.0.0.1:3000", false)
            .expect("write contract tests");

        let cargo = fs::read_to_string(out.join("Cargo.toml")).expect("read cargo");
        let tests = fs::read_to_string(out.join("tests/http_smoke.rs")).expect("read tests");
        assert!(cargo.contains(r#"name = "user-api-contract-tests""#));
        assert!(tests.contains(r#"std::env::var("ROZE_TEST_BASE_URL")"#));
        assert!(tests.contains("let mut request = client.get(url)"));
        assert!(tests.contains("let fixture = fixtures::request("));
        assert!(tests.contains("assertions::assert_route"));
        assert!(tests.contains("async fn smoke_framework_healthz()"));
        assert!(tests.contains("async fn smoke_framework_report_export()"));
        assert!(tests.contains("async fn smoke_framework_chart_query()"));
        assert!(tests.contains(r#""/api/reports/exports""#));
        assert!(tests.contains(r#""report":"smoke","format":"csv""#));
        assert!(tests.contains(r#""/api/charts/query""#));
        assert!(tests.contains(r#""/api/users/string""#));
        assert!(tests.contains(r#".header("x-trace-id", "string")"#));
        assert!(tests.contains(r#".query(&[("verbose", "true")])"#));
        assert!(tests.contains(r#""name": "string""#));
        let readme = fs::read_to_string(out.join("README.md")).expect("read readme");
        assert!(readme.contains("## Framework Smoke"));
        assert!(readme.contains("`POST` `/api/reports/exports`"));
        assert!(readme.contains("`POST` `/api/charts/query`"));
        let fixtures_path = out.join("tests/fixtures.rs");
        let assertions_path = out.join("tests/assertions.rs");
        let generated_fixtures = fs::read_to_string(&fixtures_path).expect("read fixtures");
        let multi_service = fs::read_to_string(out.join("tests/multi_service_smoke.rs"))
            .expect("read multi-service smoke");
        assert!(generated_fixtures.contains("ROZE_E2E_SERVICES"));
        assert!(multi_service.contains("fixtures::services()"));
        assert!(multi_service.contains("assert_service_ready"));
        fs::write(&fixtures_path, "// application fixtures\n").expect("customize fixtures");
        fs::write(&assertions_path, "// application assertions\n").expect("customize assertions");
        write_http_smoke_test_project(&api, &out, "http://127.0.0.1:3000", false)
            .expect("update contract tests");
        assert_eq!(
            fs::read_to_string(&fixtures_path).expect("read fixtures"),
            "// application fixtures\n"
        );
        assert_eq!(
            fs::read_to_string(&assertions_path).expect("read assertions"),
            "// application assertions\n"
        );
        write_http_smoke_test_project(&api, &out, "http://127.0.0.1:3000", true)
            .expect("force contract tests");
        assert_eq!(
            fs::read_to_string(&fixtures_path).expect("read fixtures after force"),
            "// application fixtures\n"
        );

        fs::remove_dir_all(root).expect("remove contract test project");
    }

    #[test]
    fn rejects_unsupported_proto_field_type() {
        let spec = parse_api(
            r#"
            service user-api {
                post /users (CreateUserReq) returns (UserResp)
            }

            type CreateUserReq {
                profile: Profile
            }

            type UserResp {
                id: u64
            }
            "#,
        )
        .expect("valid api");

        let err = render_proto(&spec).expect_err("unsupported type should fail");

        assert!(err
            .to_string()
            .contains("unsupported proto field type `Profile`"));
    }

    #[test]
    fn rejects_free_form_json_in_generated_proto_with_guidance() {
        let spec = parse_api(
            r#"
            service user-api {
                post /users (CreateUserReq) returns (UserResp)
            }

            type CreateUserReq {
                metadata: json
            }

            type UserResp {
                id: u64
            }
            "#,
        )
        .expect("valid api");

        let err = render_proto(&spec).expect_err("free-form JSON should require explicit proto");
        let message = err.to_string();
        assert!(message.contains("free-form JSON type `json` is REST-only"));
        assert!(message.contains("google.protobuf.Value"));
    }

    #[test]
    fn allows_known_message_field_type() {
        let spec = parse_api(
            r#"
            service user-api {
                post /users (CreateUserReq) returns (UserResp)
            }

            type CreateUserReq {
                profile: Profile
            }

            type Profile {
                displayName: string
            }

            type UserResp {
                id: u64
            }
            "#,
        )
        .expect("valid api");

        let proto = render_proto(&spec).expect("known message type should render");

        assert!(proto.contains("Profile profile = 1;"));
    }

    #[test]
    fn route_name_from_path_strips_path_syntax() {
        assert_eq!(
            route_name_from_path("/teams/{team-id}/users/:id"),
            "teams_team_id_users_id"
        );
    }

    #[test]
    fn implicit_route_rpc_name_stays_aligned_with_handler_name() {
        let route = crate::parser::RestRoute {
            handler: None,
            doc: None,
            responses: Default::default(),
            websocket: false,
            maud: false,
            signature: false,
            middlewares: Vec::new(),
            permissions: Vec::new(),
            server: None,
            method: HttpMethod::Get,
            path: "/users/:id".to_string(),
            request: "GetUserReq".to_string(),
            response: "UserResp".to_string(),
        };
        let name = format!("get_{}", route_name_from_path(&route.path));

        assert_eq!(to_snake_case(&to_pascal_case(&name)), "get_users_id");
    }
}
