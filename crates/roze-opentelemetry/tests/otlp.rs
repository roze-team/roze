use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    thread,
    time::Duration,
};

use opentelemetry::global;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prost::Message as _;
use roze_config::ServiceConfig;
use roze_opentelemetry::build_tracer_provider;
use roze_trace::RequestSpan;

#[test]
fn otlp_http_exports_the_legacy_root_trace_id_and_parent_span() {
    let collector = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/traces", collector.local_addr().unwrap());
    let collector = thread::spawn(move || {
        let (stream, _) = collector.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = BufReader::new(stream);
        let headers: Vec<_> = request
            .by_ref()
            .lines()
            .map(Result::unwrap)
            .take_while(|line| !line.is_empty())
            .collect();
        assert_eq!(headers[0], "POST /v1/traces HTTP/1.1");
        let len = headers
            .iter()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .unwrap()
            .1
            .trim()
            .parse()
            .unwrap();
        let mut payload = vec![0; len];
        request.read_exact(&mut payload).unwrap();
        request
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .unwrap();
        ExportTraceServiceRequest::decode(payload.as_slice()).unwrap()
    });

    let config: ServiceConfig = serde_json::from_value(serde_json::json!({
        "name": "otlp-test",
        "governance": {},
        "telemetry": {"endpoint": endpoint, "batcher": "otlphttp", "sampler": 1.0}
    }))
    .unwrap();
    let provider = build_tracer_provider(&config).unwrap().unwrap();
    let previous = global::tracer_provider();
    global::set_tracer_provider(provider.clone());

    let root = RequestSpan::start("http.request", "01234567-89ab-cdef-0123-456789abcdef", None);
    let root_id = root.span_context().span_id().to_bytes();
    let child = RequestSpan::start(
        "rpc.method",
        "legacy-trace",
        Some(root.span_context().clone()),
    );
    let child_id = child.span_context().span_id().to_bytes();
    drop(child);
    drop(root);
    global::set_tracer_provider(previous);
    provider.force_flush().unwrap();

    let export = collector.join().unwrap();
    let spans: Vec<_> = export
        .resource_spans
        .iter()
        .flat_map(|resource| &resource.scope_spans)
        .flat_map(|scope| &scope.spans)
        .collect();
    assert_eq!(spans.len(), 2);
    let root = spans
        .iter()
        .find(|span| span.name == "http.request")
        .unwrap();
    let child = spans.iter().find(|span| span.name == "rpc.method").unwrap();
    assert_eq!(
        root.trace_id,
        0x0123456789abcdef0123456789abcdef_u128.to_be_bytes()
    );
    assert_eq!(root.span_id, root_id);
    assert!(root.parent_span_id.is_empty());
    assert_eq!(child.trace_id, root.trace_id);
    assert_eq!(child.span_id, child_id);
    assert_eq!(child.parent_span_id, root_id);
}
