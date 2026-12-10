use std::{future::Future, sync::OnceLock};

pub use opentelemetry::trace::SpanContext;
use opentelemetry::{
    global,
    trace::{
        FutureExt as _, Span as _, SpanBuilder, SpanId, SpanKind, Status, TraceContextExt as _,
        TraceFlags, TraceId, Tracer as _, TracerProvider as _,
    },
    Context,
};
use opentelemetry_sdk::trace::{IdGenerator, RandomIdGenerator, Sampler, SdkTracerProvider};

pub const TRACEPARENT_HEADER: &str = "traceparent";
pub const TRACESTATE_HEADER: &str = "tracestate";

struct RequestTraceId(TraceId);

/// Reuse the legacy correlation ID for Roze server roots when it is a valid trace ID.
#[derive(Debug, Default)]
pub struct RequestTraceIdGenerator {
    random: RandomIdGenerator,
}

impl IdGenerator for RequestTraceIdGenerator {
    fn new_trace_id(&self) -> TraceId {
        Context::map_current(|context| context.get::<RequestTraceId>().map(|id| id.0))
            .unwrap_or_else(|| self.random.new_trace_id())
    }

    fn new_span_id(&self) -> SpanId {
        self.random.new_span_id()
    }
}

/// Parse one W3C traceparent from a transport that has already applied its trust policy.
pub fn remote_parent(value: &str, tracestate: Option<&str>) -> Option<SpanContext> {
    let mut fields = value.trim().splitn(5, '-');
    let version = hex_field(fields.next()?, 2)?;
    let trace = hex_field(fields.next()?, 32)?;
    let parent = hex_field(fields.next()?, 16)?;
    let flags = hex_field(fields.next()?, 2)?;
    let extension = fields.next();
    if version == "ff" || version == "00" && extension.is_some() {
        return None;
    }
    let context = SpanContext::new(
        TraceId::from_hex(trace).ok()?,
        SpanId::from_hex(parent).ok()?,
        TraceFlags::new(u8::from_str_radix(flags, 16).ok()?) & TraceFlags::SAMPLED,
        true,
        tracestate
            .and_then(|state| state.parse().ok())
            .unwrap_or_default(),
    );
    context.is_valid().then_some(context)
}

fn hex_field(value: &str, width: usize) -> Option<&str> {
    (value.len() == width
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then_some(value)
}

/// The server span for one protocol boundary, using a local SDK tracer when no
/// exporter has installed a provider.
pub struct RequestSpan {
    context: Context,
    span_context: SpanContext,
    parent_span_id: Option<SpanId>,
}

impl RequestSpan {
    pub fn start(name: &'static str, trace_id: &str, parent: Option<SpanContext>) -> Self {
        static LOCAL: OnceLock<SdkTracerProvider> = OnceLock::new();

        let parent_span_id = parent.as_ref().map(SpanContext::span_id);
        let parent = parent.map_or_else(Context::new, |parent| {
            Context::new().with_remote_span_context(parent)
        });
        // Limit the ID override to synchronous span creation. A valid parent supplies its own ID.
        let _root_id = if parent_span_id.is_none() {
            hex_field(trace_id, 32)
                .and_then(|id| TraceId::from_hex(id).ok())
                .or_else(|| {
                    uuid::Uuid::parse_str(trace_id)
                        .ok()
                        .map(|id| TraceId::from(id.as_u128()))
                })
                .filter(|id| *id != TraceId::INVALID)
                .map(|id| Context::current_with_value(RequestTraceId(id)).attach())
        } else {
            None
        };
        let builder = SpanBuilder::from_name(name).with_kind(SpanKind::Server);
        let span = global::tracer("roze").build_with_context(builder.clone(), &parent);
        let id = span.span_context();
        let (context, span_context) =
            if id.is_valid() && id.span_id() != parent.span().span_context().span_id() {
                let id = id.clone();
                (parent.with_span(span), id)
            } else {
                let tracer = LOCAL
                    .get_or_init(|| {
                        SdkTracerProvider::builder()
                            .with_id_generator(RequestTraceIdGenerator::default())
                            .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOn)))
                            .build()
                    })
                    .tracer("roze");
                let span = tracer.build_with_context(builder, &parent);
                let id = span.span_context().clone();
                (parent.with_span(span), id)
            };
        Self {
            context,
            span_context,
            parent_span_id,
        }
    }

    pub fn span_context(&self) -> &SpanContext {
        &self.span_context
    }

    pub fn parent_span_id(&self) -> Option<String> {
        self.parent_span_id.map(|id| id.to_string())
    }

    pub async fn scope<F: Future>(&self, future: F) -> F::Output {
        future.with_context(self.context.clone()).await
    }

    pub fn mark_failed(&self) {
        self.context
            .span()
            .set_status(Status::error("request failed"));
    }
}

impl Drop for RequestSpan {
    fn drop(&mut self) {
        self.context.span().end();
    }
}
