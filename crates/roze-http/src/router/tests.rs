use super::*;
use crate::rest;
use crate::{
    route_params::RouteParams, ConnectInfo, MatchedPath, NestedPath, OriginalUri, Path, State,
};
use http::{header, HeaderValue, Request, StatusCode, Uri};
use http_body_util::BodyExt;
use std::{future::Future, net::SocketAddr, pin::Pin};

type BoxFuture = Pin<Box<dyn Future<Output = Result<HttpResponse, Infallible>> + Send>>;

#[test]
#[ignore = "microbenchmark: run with scripts/hot-path-bench.mjs"]
fn bench_route_match() {
    let router = Router::new()
        .get("/healthz", || async { "ok" })
        .get("/teams/{team}/users/{id}", || async { "ok" });
    for (case, uri) in [
        ("static", "/healthz"),
        ("params", "/teams/roze/users/123"),
        ("escaped", "/teams/a%20b/users/%E4%B8%AD"),
    ] {
        let (mut parts, _) = Request::builder().uri(uri).body(()).unwrap().into_parts();
        let mut samples = Vec::new();
        for _ in 0..11 {
            let start = std::time::Instant::now();
            for _ in 0..20_000 {
                std::hint::black_box(router.inner.path_router.match_service(&mut parts).unwrap());
            }
            samples.push(start.elapsed().as_nanos() / 20_000);
        }
        samples.sort_unstable();
        println!("hot_path http_{case} {}", samples[5]);
    }
}

#[test]
fn router_service_types_preserve_tower_bounds() {
    fn assert_service<T>()
    where
        T: Service<IncomingRequest, Response = HttpResponse, Error = Infallible>
            + Clone
            + Send
            + Sync,
        T::Future: Send,
    {
    }

    fn assert_make_service<T>()
    where
        T: Service<SocketAddr> + Clone + Send + Sync,
        T::Future: Send,
    {
    }

    assert_service::<Router>();
    assert_service::<MethodRouter>();
    assert_service::<RouterIntoService>();
    assert_make_service::<IntoMakeService>();
    assert_make_service::<IntoMakeServiceWithConnectInfo<SocketAddr>>();
    assert_make_service::<MethodRouterIntoMakeServiceWithConnectInfo<SocketAddr>>();
}

#[tokio::test]
async fn routes_requests_to_matching_handler() {
    let mut router = Router::new().get("/healthz", || async { "ok" });
    let response = router
        .call(
            Request::builder()
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"ok");
}

#[tokio::test]
async fn handler_can_return_status_headers_and_body_tuple() {
    let mut router = Router::new().route(
        "/queued",
        post(|| async {
            let mut headers = http::HeaderMap::new();
            headers.insert("x-roze-test", HeaderValue::from_static("yes"));
            (StatusCode::ACCEPTED, headers, "queued")
        }),
    );
    let response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/queued")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(
        response.headers().get("x-roze-test"),
        Some(&HeaderValue::from_static("yes"))
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"queued");
}

#[tokio::test]
async fn returns_not_found_for_missing_route() {
    let mut router = Router::new();
    let response = router
        .call(
            Request::builder()
                .uri("/missing")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn uses_fallback_for_missing_route() {
    let mut router = Router::new().fallback(|| async { "fallback" });
    let response = router
        .call(
            Request::builder()
                .uri("/missing")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"fallback");
}

#[tokio::test]
async fn fallback_preserves_original_uri_without_matched_path() {
    let mut router = Router::new()
        .route("/known", get(|| async { "known" }))
        .fallback(
            |matched_path: Option<MatchedPath>, original_uri: OriginalUri| async move {
                format!("{} {}", matched_path.is_none(), original_uri.0)
            },
        );
    let response = router
        .call(
            Request::builder()
                .uri("/missing?trace=1")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"true /missing?trace=1");
}

#[tokio::test]
async fn nested_router_fallback_clears_outer_route_match_metadata() {
    let child = Router::new()
        .route("/known", get(|| async { "known" }))
        .fallback(
            |matched_path: Option<MatchedPath>,
             params: Option<crate::RawPathParams>,
             original_uri: OriginalUri,
             nested_path: NestedPath| async move {
                format!(
                    "{} {} {} {}",
                    matched_path.is_none(),
                    params.is_none(),
                    original_uri.0,
                    nested_path.as_str()
                )
            },
        );
    let mut router = Router::new().nest_service("/api", child);
    let response = router
        .call(
            Request::builder()
                .uri("/api/missing?trace=1")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"true true /api/missing?trace=1 /api");
}

#[tokio::test]
async fn uses_fallback_service_for_missing_route() {
    let service = tower::service_fn(|_request: IncomingRequest| async {
        Ok::<_, Infallible>(rest::text_response(StatusCode::OK, "service fallback"))
    });
    let mut router = Router::new().fallback_service(service);
    let response = router
        .call(
            Request::builder()
                .uri("/missing")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"service fallback");
}

#[test]
#[should_panic(expected = "Router::fallback_service cannot be used with Router")]
fn fallback_service_panics_when_service_is_router() {
    let child = Router::new().route("/users", get(|| async { "users" }));
    let _router = Router::new().fallback_service(child);
}

#[tokio::test]
async fn reset_fallback_restores_not_found() {
    let mut router = Router::new()
        .fallback(|| async { "fallback" })
        .reset_fallback();
    let response = router
        .call(
            Request::builder()
                .uri("/missing")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[test]
fn reports_whether_router_has_routes() {
    assert!(!Router::new().has_routes());
    assert!(Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .has_routes());
}

#[test]
fn router_clones_share_inner_until_a_builder_modifies_one() {
    let router = Router::new().route("/healthz", get(|| async { "ok" }));
    let clone = router.clone();

    assert!(Arc::ptr_eq(&router.inner, &clone.inner));

    let modified = clone.route("/readyz", get(|| async { "ready" }));

    assert!(!Arc::ptr_eq(&router.inner, &modified.inner));
    assert!(!router.inner.path_router.contains_exact_path("/readyz"));
    assert!(modified.inner.path_router.contains_exact_path("/readyz"));
}

#[test]
fn router_debug_reports_route_summary() {
    let router = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .method_not_allowed_fallback(|| async { "nope" });
    let debug = format!("{router:?}");

    assert!(debug.contains("Router"));
    assert!(debug.contains("route_count: 1"));
    assert!(debug.contains("/healthz"));
    assert!(debug.contains("has_method_not_allowed_fallback: true"));
}

#[test]
fn method_router_debug_reports_method_summary() {
    let method_router = get(|| async { "ok" }).post(|| async { "created" });
    let debug = format!("{method_router:?}");

    assert!(debug.contains("MethodRouter"));
    assert!(debug.contains("GET"));
    assert!(debug.contains("POST"));
}

#[tokio::test]
async fn with_state_injects_router_state() {
    let mut router = Router::new()
        .route(
            "/state",
            get(|State(state): State<String>| async move { state }),
        )
        .with_state("router-state".to_string());
    let response = router
        .call(
            Request::builder()
                .uri("/state")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"router-state");
}

#[tokio::test]
async fn with_state_from_ref_injects_outer_and_inner_state() {
    #[derive(Clone)]
    struct AppState {
        api: ApiState,
        name: String,
    }

    #[derive(Clone)]
    struct ApiState {
        tenant: String,
    }

    impl FromRef<AppState> for ApiState {
        fn from_ref(input: &AppState) -> Self {
            input.api.clone()
        }
    }

    let mut router = Router::new()
        .route(
            "/state",
            get(
                |State(app): State<AppState>, State(api): State<ApiState>| async move {
                    format!("{}:{}", app.name, api.tenant)
                },
            ),
        )
        .with_state_from_ref::<AppState, ApiState>(AppState {
            api: ApiState {
                tenant: "tenant-a".to_string(),
            },
            name: "app".to_string(),
        });
    let response = router
        .call(
            Request::builder()
                .uri("/state")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"app:tenant-a");
}

#[tokio::test]
async fn method_router_with_state_injects_state() {
    let mut router = Router::new().route(
        "/state",
        get(|State(state): State<String>| async move { state })
            .with_state("method-state".to_string()),
    );
    let response = router
        .call(
            Request::builder()
                .uri("/state")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"method-state");
}

#[tokio::test]
async fn method_router_with_state_from_ref_injects_inner_state() {
    #[derive(Clone)]
    struct AppState {
        api: ApiState,
    }

    #[derive(Clone)]
    struct ApiState {
        value: String,
    }

    impl FromRef<AppState> for ApiState {
        fn from_ref(input: &AppState) -> Self {
            input.api.clone()
        }
    }

    let mut router = Router::new().route(
        "/state",
        get(|State(api): State<ApiState>| async move { api.value })
            .with_state_from_ref::<AppState, ApiState>(AppState {
                api: ApiState {
                    value: "method-inner".to_string(),
                },
            }),
    );
    let response = router
        .call(
            Request::builder()
                .uri("/state")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"method-inner");
}

#[tokio::test]
async fn with_state_applies_to_fallback() {
    let mut router = Router::new()
        .fallback(|State(state): State<String>| async move { state })
        .with_state("fallback-state".to_string());
    let response = router
        .call(
            Request::builder()
                .uri("/missing")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"fallback-state");
}

#[tokio::test]
async fn optional_state_extractor_can_be_absent_in_handler() {
    let mut router = Router::new().route(
        "/optional-state",
        get(|state: Option<State<String>>| async move {
            state
                .map(|State(value)| value)
                .unwrap_or_else(|| "none".to_string())
        }),
    );
    let response = router
        .call(
            Request::builder()
                .uri("/optional-state")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"none");
}

#[tokio::test]
async fn combines_methods_for_the_same_path() {
    let mut router = Router::new().route(
        "/users",
        get(|| async { "list" }).post(|| async { "create" }),
    );

    let get_response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/users")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let get_body = get_response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&get_body[..], b"list");

    let post_response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/users")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let post_body = post_response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(&post_body[..], b"create");
}

#[tokio::test]
async fn returns_method_not_allowed_for_known_path() {
    let mut router = Router::new().route(
        "/users",
        get(|| async { "list" }).post(|| async { "create" }),
    );
    let response = router
        .call(
            Request::builder()
                .method(Method::PUT)
                .uri("/users")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        response.headers().get(header::ALLOW),
        Some(&HeaderValue::from_static("GET, HEAD, POST"))
    );
}

#[tokio::test]
async fn empty_method_router_returns_empty_allow_header() {
    let mut service = MethodRouter::new();
    let response = service
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        response.headers().get(header::ALLOW),
        Some(&HeaderValue::from_static(""))
    );
}

#[tokio::test]
async fn empty_method_router_route_returns_empty_allow_header() {
    let mut router = Router::new().route("/empty", MethodRouter::new());
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/empty")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        response.headers().get(header::ALLOW),
        Some(&HeaderValue::from_static(""))
    );
}

#[tokio::test]
async fn method_router_can_override_method_not_allowed_fallback() {
    let mut router = Router::new().route(
        "/users",
        get(|| async { "list" }).method_not_allowed_fallback(|| async {
            rest::text_response(StatusCode::IM_A_TEAPOT, "custom method fallback")
        }),
    );
    let response = router
        .call(
            Request::builder()
                .method(Method::PUT)
                .uri("/users")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::IM_A_TEAPOT);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"custom method fallback");
}

#[tokio::test]
async fn method_router_can_override_method_not_allowed_fallback_with_service() {
    let service = tower::service_fn(|request: IncomingRequest| async move {
        Ok::<_, Infallible>(rest::text_response(
            StatusCode::IM_A_TEAPOT,
            format!("service fallback {}", request.method()),
        ))
    });
    let mut router = Router::new().route(
        "/users",
        get(|| async { "list" }).method_not_allowed_fallback_service(service),
    );
    let response = router
        .call(
            Request::builder()
                .method(Method::PUT)
                .uri("/users")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::IM_A_TEAPOT);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"service fallback PUT");
}

#[test]
#[should_panic(
    expected = "MethodRouter::method_not_allowed_fallback_service cannot be used with Router"
)]
fn method_router_method_not_allowed_fallback_service_panics_when_service_is_router() {
    let child = Router::new().route("/users", get(|| async { "users" }));
    let _router = get(|| async { "list" }).method_not_allowed_fallback_service(child);
}

#[tokio::test]
async fn method_router_merge_combines_distinct_methods() {
    let mut router = get(|| async { "get" }).merge(post(|| async { "post" }));
    let get_response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let get_body = get_response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&get_body[..], b"get");

    let post_response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let post_body = post_response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(&post_body[..], b"post");
}

#[test]
#[should_panic(expected = "cannot merge two method routers that both define GET")]
fn method_router_merge_panics_on_overlapping_method() {
    let _router = get(|| async { "left" }).merge(get(|| async { "right" }));
}

#[test]
#[should_panic(
    expected = "cannot merge two method routers that both have method-not-allowed fallbacks"
)]
fn method_router_merge_panics_on_overlapping_method_not_allowed_fallback() {
    let left = get(|| async { "left" }).method_not_allowed_fallback(|| async { "left 405" });
    let right = post(|| async { "right" }).method_not_allowed_fallback(|| async { "right 405" });
    let _router = left.merge(right);
}

#[tokio::test]
async fn router_can_override_method_not_allowed_fallback() {
    let mut router = Router::new()
        .route("/users", get(|| async { "list" }))
        .method_not_allowed_fallback(|| async {
            rest::text_response(StatusCode::BAD_REQUEST, "router method fallback")
        });
    let response = router
        .call(
            Request::builder()
                .method(Method::PUT)
                .uri("/users")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"router method fallback");
}

#[tokio::test]
async fn router_can_override_method_not_allowed_fallback_with_service() {
    let service = tower::service_fn(|request: IncomingRequest| async move {
        Ok::<_, Infallible>(rest::text_response(
            StatusCode::BAD_REQUEST,
            format!("router service fallback {}", request.method()),
        ))
    });
    let mut router = Router::new()
        .route("/users", get(|| async { "list" }))
        .method_not_allowed_fallback_service(service);
    let response = router
        .call(
            Request::builder()
                .method(Method::PUT)
                .uri("/users")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"router service fallback PUT");
}

#[test]
#[should_panic(expected = "Router::method_not_allowed_fallback_service cannot be used with Router")]
fn router_method_not_allowed_fallback_service_panics_when_service_is_router() {
    let child = Router::new().route("/users", get(|| async { "users" }));
    let _router = Router::new()
        .route("/users", get(|| async { "list" }))
        .method_not_allowed_fallback_service(child);
}

#[tokio::test]
async fn router_as_service_and_into_service_call_routes() {
    let mut router = Router::new().route("/healthz", get(|| async { "borrowed" }));
    let borrowed = router
        .as_service()
        .call(
            Request::builder()
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let borrowed_body = borrowed.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&borrowed_body[..], b"borrowed");

    let mut owned = Router::new()
        .route("/readyz", get(|| async { "owned" }))
        .into_service();
    let owned_response = owned
        .call(
            Request::builder()
                .uri("/readyz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let owned_body = owned_response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(&owned_body[..], b"owned");
}

#[tokio::test]
async fn router_into_make_service_builds_request_services() {
    let mut make_service = Router::new()
        .route("/healthz", get(|| async { "made" }))
        .into_make_service();
    let mut service = make_service.call(()).await.unwrap();
    let response = service
        .call(
            Request::builder()
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"made");
}

#[tokio::test]
async fn router_into_make_service_with_connect_info_injects_peer_addr() {
    let peer_addr = SocketAddr::from(([127, 0, 0, 1], 4312));
    let router = Router::new().route(
        "/peer",
        get(|ConnectInfo(addr): ConnectInfo<SocketAddr>| async move { addr.to_string() }),
    );
    let shared_inner = Arc::clone(&router.inner);
    let mut make_service = router.into_make_service_with_connect_info::<SocketAddr>();
    let mut service = make_service.call(peer_addr).await.unwrap();

    assert!(Arc::ptr_eq(&shared_inner, &service.inner.inner));

    let response = service
        .call(
            Request::builder()
                .uri("/peer")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], peer_addr.to_string().as_bytes());
}

#[tokio::test]
async fn method_router_services_route_by_method_without_path_matching() {
    let mut service = get(|| async { "get" }).post(|| async { "post" });
    let response = service
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/any/path")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"post");

    let response = service
        .call(
            Request::builder()
                .method(Method::DELETE)
                .uri("/any/path")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        response.headers().get(header::ALLOW),
        Some(&HeaderValue::from_static("GET, HEAD, POST"))
    );
}

#[tokio::test]
async fn method_router_into_make_service_builds_request_services() {
    let mut make_service = get(|| async { "made" }).into_make_service();
    let mut service = make_service.call(()).await.unwrap();
    let response = service
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/standalone")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"made");
}

#[tokio::test]
async fn method_router_make_service_with_connect_info_injects_peer_addr() {
    let peer_addr = SocketAddr::from(([127, 0, 0, 1], 5321));
    let mut make_service =
        get(|ConnectInfo(addr): ConnectInfo<SocketAddr>| async move { addr.to_string() })
            .into_make_service_with_connect_info::<SocketAddr>();
    let mut service = make_service.call(peer_addr).await.unwrap();
    let response = service
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/peer")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], peer_addr.to_string().as_bytes());
}

#[tokio::test]
async fn matches_parameterized_paths() {
    let mut router = Router::new().route(
        "/users/{id}",
        get(|request: IncomingRequest| async move {
            request
                .extensions()
                .get::<RouteParams>()
                .and_then(|params| params.get("id"))
                .unwrap_or_default()
                .to_string()
        }),
    );
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/users/42")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"42");
}

#[tokio::test]
async fn parameterized_route_deserializes_single_path_value() {
    let mut router = Router::new().route(
        "/users/{name}",
        get(|Path(name): Path<String>| async move { name }),
    );
    let response = router
        .call(
            Request::builder()
                .uri("/users/roze%20team+core")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"roze team+core");
}

#[tokio::test]
async fn dispatch_preserves_uri_query_and_body_while_inserting_route_context() {
    let mut router = Router::new().route(
        "/users/{id}",
        post(|uri: Uri, Path(id): Path<u64>, body: String| async move {
            format!("{id}|{}|{body}", uri.query().unwrap_or_default())
        }),
    );
    let response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/users/42?active=true")
                .body(rest::full_body("payload"))
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"42|active=true|payload");
}

#[tokio::test]
async fn optional_path_handler_supports_routes_with_and_without_captures() {
    async fn optional_path(path: Option<Path<String>>) -> String {
        path.map(|Path(value)| value)
            .unwrap_or_else(|| "none".to_string())
    }

    let mut router = Router::new()
        .route("/users/{name}", get(optional_path))
        .route("/healthz", get(optional_path));

    let captured = router
        .call(
            Request::builder()
                .uri("/users/roze%20team")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = captured.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"roze team");

    let uncaptured = router
        .call(
            Request::builder()
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = uncaptured.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"none");
}

#[tokio::test]
async fn extracts_matched_path() {
    let mut router = Router::new().route(
        "/users/{id}",
        get(|matched_path: MatchedPath| async move { matched_path.as_str().to_string() }),
    );
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/users/42")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"/users/{id}");
}

#[tokio::test]
async fn matched_path_derefs_and_displays_as_str() {
    let mut router =
        Router::new().route(
            "/users/{id}",
            get(|matched_path: MatchedPath| async move {
                format!("{matched_path}:{}", matched_path.len())
            }),
        );
    let response = router
        .call(
            Request::builder()
                .uri("/users/42")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"/users/{id}:11");
}

#[tokio::test]
async fn extracts_original_uri() {
    let mut router = Router::new().route(
        "/users/{id}",
        get(|original_uri: OriginalUri| async move { original_uri.to_string() }),
    );
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/users/42?include=roles")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"/users/42?include=roles");
}

#[tokio::test]
async fn layers_all_routes() {
    let mut router = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .layer(TestHeaderLayer);
    let response = router
        .call(
            Request::builder()
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(
        response.headers().get("x-roze-layer"),
        Some(&HeaderValue::from_static("yes"))
    );
}

#[tokio::test]
async fn layers_method_router() {
    let mut router = Router::new().route("/healthz", get(|| async { "ok" }).layer(TestHeaderLayer));
    let response = router
        .call(
            Request::builder()
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(
        response.headers().get("x-roze-layer"),
        Some(&HeaderValue::from_static("yes"))
    );
}

#[tokio::test]
async fn method_router_layer_applies_to_method_not_allowed_fallback() {
    let mut router = Router::new().route(
        "/healthz",
        get(|| async { "ok" })
            .method_not_allowed_fallback(|| async { "nope" })
            .layer(TestHeaderLayer),
    );
    let response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(
        response.headers().get("x-roze-layer"),
        Some(&HeaderValue::from_static("yes"))
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"nope");
}

#[tokio::test]
async fn method_router_route_layer_skips_method_not_allowed_fallback() {
    let mut router = Router::new().route(
        "/healthz",
        get(|| async { "ok" })
            .method_not_allowed_fallback(|| async { "nope" })
            .route_layer(TestHeaderLayer),
    );
    let matched = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        matched.headers().get("x-roze-layer"),
        Some(&HeaderValue::from_static("yes"))
    );

    let fallback = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(fallback.headers().get("x-roze-layer").is_none());
    let body = fallback.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"nope");
}

#[tokio::test]
async fn route_layer_skips_fallback() {
    let mut router = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route_layer(TestHeaderLayer);
    let matched = router
        .call(
            Request::builder()
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        matched.headers().get("x-roze-layer"),
        Some(&HeaderValue::from_static("yes"))
    );

    let missing = router
        .call(
            Request::builder()
                .uri("/missing")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert!(missing.headers().get("x-roze-layer").is_none());
}

#[tokio::test]
async fn router_route_layer_skips_method_not_allowed_fallback() {
    let mut router = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .method_not_allowed_fallback(|| async { "nope" })
        .route_layer(TestHeaderLayer);

    let matched = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        matched.headers().get("x-roze-layer"),
        Some(&HeaderValue::from_static("yes"))
    );

    let fallback = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(fallback.headers().get("x-roze-layer").is_none());
    let body = fallback.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"nope");
}

#[tokio::test]
async fn router_layer_applies_to_method_not_allowed_fallback() {
    let mut router = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .method_not_allowed_fallback(|| async { "nope" })
        .layer(TestHeaderLayer);
    let response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(
        response.headers().get("x-roze-layer"),
        Some(&HeaderValue::from_static("yes"))
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"nope");
}

#[tokio::test]
async fn router_layer_applies_to_default_method_not_allowed_fallback() {
    let mut router = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .layer(TestHeaderLayer);
    let response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        response.headers().get("x-roze-layer"),
        Some(&HeaderValue::from_static("yes"))
    );
    assert_eq!(
        response.headers().get(header::ALLOW),
        Some(&HeaderValue::from_static("GET, HEAD"))
    );
}

#[test]
#[should_panic(expected = "adding a route_layer before any routes is a no-op")]
fn route_layer_panics_when_router_has_no_routes() {
    let _router = Router::new().route_layer(TestHeaderLayer);
}

#[test]
#[should_panic(expected = "adding a route_layer before any method routes is a no-op")]
fn method_router_route_layer_panics_when_method_router_has_no_routes() {
    let _router = MethodRouter::new().route_layer(TestHeaderLayer);
}

#[tokio::test]
async fn route_layer_can_map_fallible_layer_errors() {
    let mut router = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route_layer(crate::handle_error(FallibleLayer, |FallibleError| async {
            (StatusCode::SERVICE_UNAVAILABLE, "mapped-layer-error")
        }));
    let response = router
        .call(
            Request::builder()
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"mapped-layer-error");
}

#[tokio::test]
async fn nests_routes_under_prefix() {
    let child = Router::new().route(
        "/users/{id}",
        get(|request: IncomingRequest| async move {
            request
                .extensions()
                .get::<RouteParams>()
                .and_then(|params| params.get("id"))
                .unwrap_or_default()
                .to_string()
        }),
    );
    let mut router = Router::new().nest("/api", child);
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/api/users/42")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"42");
}

#[tokio::test]
async fn nested_routes_expose_full_matched_path() {
    let child = Router::new().route(
        "/users/{id}",
        get(|matched_path: MatchedPath| async move { matched_path.as_str().to_string() }),
    );
    let mut router = Router::new().nest("/api", child);
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/api/users/42")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"/api/users/{id}");
}

#[tokio::test]
async fn nested_routes_expose_composed_nested_path() {
    let leaf = Router::new().route(
        "/users/{id}",
        get(|nested_path: NestedPath| async move { nested_path.as_str().to_string() }),
    );
    let child = Router::new().nest("/v1", leaf);
    let mut router = Router::new().nest("/api", child);
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/users/42")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"/api/v1");
}

#[tokio::test]
async fn nested_routes_strip_current_uri_and_preserve_external_context() {
    let child = Router::new().route(
        "/users/{id}",
        get(
            |uri: Uri,
             original_uri: OriginalUri,
             matched_path: MatchedPath,
             nested_path: NestedPath| async move {
                format!(
                    "{}|{}|{}|{}",
                    uri,
                    original_uri.0,
                    matched_path.as_str(),
                    nested_path.as_str()
                )
            },
        ),
    );
    let mut router = Router::new().nest("/api", child);
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/api/users/42?active=1")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        &body[..],
        b"/users/42?active=1|/api/users/42?active=1|/api/users/{id}|/api"
    );
}

#[tokio::test]
async fn nested_capture_prefix_strips_the_actual_request_segments() {
    let child = Router::new().route(
        "/users/{id}",
        get(
            |uri: Uri, params: crate::RawPathParams, nested_path: NestedPath| async move {
                format!(
                    "{}|{}|{}|{}",
                    uri,
                    params.get("tenant").unwrap_or_default(),
                    params.get("id").unwrap_or_default(),
                    nested_path.as_str()
                )
            },
        ),
    );
    let mut router = Router::new().nest("/{tenant}", child);
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/acme/users/42?active=1")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"/users/42?active=1|acme|42|/{tenant}");
}

#[tokio::test]
async fn optional_original_uri_preserves_external_uri_when_nested() {
    let child = Router::new().route(
        "/users",
        get(|original_uri: Option<OriginalUri>| async move {
            original_uri
                .map(|uri| uri.0.to_string())
                .unwrap_or_else(|| "none".to_string())
        }),
    );
    let mut router = Router::new().nest("/api", child);
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/api/users?active=1")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"/api/users?active=1");
}

#[tokio::test]
async fn nested_method_fallback_receives_nested_uri_context() {
    let child = Router::new()
        .route("/users", get(|| async { "users" }))
        .method_not_allowed_fallback(
            |uri: Uri, original_uri: OriginalUri, nested_path: NestedPath| async move {
                (
                    StatusCode::METHOD_NOT_ALLOWED,
                    format!("{}|{}|{}", uri, original_uri.0, nested_path.as_str()),
                )
            },
        );
    let mut router = Router::new().nest("/api", child);
    let response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/api/users?active=1")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"/users?active=1|/api/users?active=1|/api");
}

#[tokio::test]
async fn top_level_routes_have_no_nested_path() {
    let mut router = Router::new().route(
        "/users",
        get(|nested_path: Option<NestedPath>| async move {
            nested_path
                .map(|path| path.as_str().to_string())
                .unwrap_or_else(|| "none".to_string())
        }),
    );
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/users")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"none");
}

#[tokio::test]
async fn merged_top_level_method_does_not_inherit_nested_path() {
    let nested = Router::new().route(
        "/users",
        post(|nested_path: NestedPath| async move { nested_path.as_str().to_string() }),
    );
    let mut router = Router::new()
        .route(
            "/api/users",
            get(|nested_path: Option<NestedPath>| async move {
                nested_path
                    .map(|path| path.as_str().to_string())
                    .unwrap_or_else(|| "none".to_string())
            }),
        )
        .nest("/api", nested);
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/api/users")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"none");
}

#[tokio::test]
async fn nested_routes_do_not_replace_parent_fallback() {
    let child = Router::new().route("/users", get(|| async { "users" }));
    let mut router = Router::new().nest("/api", child);
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/api/missing")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn merges_routers() {
    let left = Router::new().route("/healthz", get(|| async { "health" }));
    let right = Router::new().route("/readyz", get(|| async { "ready" }));
    let mut router = left.merge(right);

    let health = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let health_body = health.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&health_body[..], b"health");

    let ready = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/readyz")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let ready_body = ready.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&ready_body[..], b"ready");
}

#[tokio::test]
async fn merge_uses_other_custom_fallback_when_self_has_default() {
    let mut router = Router::new()
        .route("/healthz", get(|| async { "health" }))
        .merge(Router::new().fallback(|| async { "right fallback" }));
    let response = router
        .call(
            Request::builder()
                .uri("/missing")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"right fallback");
}

#[test]
#[should_panic(expected = "cannot merge two routers that both have a fallback")]
fn merge_panics_when_both_routers_have_custom_fallbacks() {
    let left = Router::new().fallback(|| async { "left" });
    let right = Router::new().fallback(|| async { "right" });
    let _router = left.merge(right);
}

#[tokio::test]
async fn merges_methods_for_same_path() {
    let left = Router::new().route("/users", get(|| async { "list" }));
    let right = Router::new().route("/users", post(|| async { "create" }));
    let mut router = left.merge(right);

    let response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/users")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"create");
}

#[tokio::test]
async fn method_router_converts_into_root_router() {
    let mut router: Router = get(|| async { "root" }).into();
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"root");
}

#[tokio::test]
async fn merge_accepts_method_router_into_router() {
    let mut router = Router::new()
        .route("/healthz", get(|| async { "health" }))
        .merge(post(|| async { "root post" }));
    let response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"root post");
}

#[test]
#[should_panic(expected = "overlapping merged route")]
fn merge_panics_on_overlapping_method() {
    let left = Router::new().route("/users", get(|| async { "left" }));
    let right = Router::new().route("/users", get(|| async { "right" }));
    let _router = left.merge(right);
}

#[test]
#[should_panic(expected = "route path must not be empty")]
fn route_panics_on_empty_path() {
    let _router = Router::new().route("", get(|| async { "empty" }));
}

#[test]
#[should_panic(expected = "route path must start with `/`")]
fn route_panics_on_path_without_leading_slash() {
    let _router = Router::new().route("users", get(|| async { "users" }));
}

#[test]
#[should_panic(expected = "route path segments must not start with `:`")]
fn route_panics_on_legacy_colon_capture() {
    let _router = Router::new().route("/users/:id", get(|| async { "users" }));
}

#[test]
#[should_panic(expected = "route path segments must not start with `*`")]
fn route_panics_on_legacy_wildcard_capture() {
    let _router = Router::new().route("/assets/*tail", get(|| async { "assets" }));
}

#[test]
#[should_panic(expected = "route path must start with `/`")]
fn nest_panics_on_prefix_without_leading_slash() {
    let _router = Router::new().nest(
        "api",
        Router::new().route("/users", get(|| async { "users" })),
    );
}

#[test]
#[should_panic(expected = "nest prefix must not be root; use Router::merge instead")]
fn nest_panics_on_root_prefix() {
    let _router = Router::new().nest(
        "/",
        Router::new().route("/users", get(|| async { "users" })),
    );
}

#[test]
#[should_panic(expected = "nest prefix must not contain wildcard captures")]
fn nest_panics_on_wildcard_prefix() {
    let _router = Router::new().nest(
        "/api/{*tail}",
        Router::new().route("/users", get(|| async { "users" })),
    );
}

#[test]
#[should_panic(expected = "nest prefix must not contain wildcard captures")]
fn nest_service_panics_on_wildcard_prefix() {
    let service = tower::service_fn(|_request: IncomingRequest| async {
        Ok::<_, Infallible>(rest::text_response(StatusCode::OK, "service"))
    });
    let _router = Router::new().nest_service("/api/{*tail}", service);
}

#[test]
#[should_panic(expected = "nest prefix must not be root; use Router::fallback_service instead")]
fn nest_service_panics_on_root_prefix() {
    let service = tower::service_fn(|_request: IncomingRequest| async {
        Ok::<_, Infallible>(rest::text_response(StatusCode::OK, "service"))
    });
    let _router = Router::new().nest_service("/", service);
}

#[tokio::test]
async fn any_routes_all_methods() {
    let mut router = Router::new().route("/events", any(|| async { "accepted" }));
    let response = router
        .call(
            Request::builder()
                .method(Method::PATCH)
                .uri("/events")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"accepted");
}

#[tokio::test]
async fn any_routes_skip_allow_header() {
    let mut router = Router::new().route("/events", any(|| async { "accepted" }));
    let response = router
        .call(
            Request::builder()
                .method(Method::DELETE)
                .uri("/events")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get(header::ALLOW).is_none());
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"accepted");
}

#[tokio::test]
async fn any_service_routes_skip_allow_header() {
    let service = tower::service_fn(|request: IncomingRequest| async move {
        Ok::<_, Infallible>(rest::text_response(
            StatusCode::OK,
            format!("{} {}", request.method(), request.uri().path()),
        ))
    });
    let mut router = Router::new().route("/events", any_service(service));
    let response = router
        .call(
            Request::builder()
                .method(Method::TRACE)
                .uri("/events")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get(header::ALLOW).is_none());
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"TRACE /events");
}

#[test]
#[should_panic(expected = "MethodRouter::any_service cannot be used with Router")]
fn any_service_panics_when_service_is_router() {
    let child = Router::new().route("/users", get(|| async { "users" }));
    let _router = any_service(child);
}

#[tokio::test]
async fn head_uses_get_route_without_response_body() {
    let mut router = Router::new().route("/events", get(|| async { "accepted" }));
    let response = router
        .call(
            Request::builder()
                .method(Method::HEAD)
                .uri("/events")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty());
}

#[tokio::test]
async fn explicit_head_route_overrides_get_route() {
    let mut router = Router::new().route(
        "/events",
        get(|| async { "get" }).head(|| async { (StatusCode::CREATED, "head") }),
    );
    let response = router
        .call(
            Request::builder()
                .method(Method::HEAD)
                .uri("/events")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::CREATED);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty());
}

#[tokio::test]
async fn standalone_method_router_strips_explicit_head_body() {
    let mut method_router = head(|| async { "head" });
    let response = method_router
        .call(
            Request::builder()
                .method(Method::HEAD)
                .uri("/")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(
        response.headers().get(header::CONTENT_LENGTH),
        Some(&HeaderValue::from_static("4"))
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty());
}

#[tokio::test]
async fn successful_connect_response_has_no_http_body_framing() {
    let mut method_router = connect(|| async {
        (
            [
                (header::CONTENT_LENGTH, "6"),
                (header::TRANSFER_ENCODING, "chunked"),
            ],
            "tunnel",
        )
    });
    let response = method_router
        .call(
            Request::builder()
                .method(Method::CONNECT)
                .uri("/")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    assert!(response.status().is_success());
    assert!(response.headers().get(header::CONTENT_LENGTH).is_none());
    assert!(response.headers().get(header::TRANSFER_ENCODING).is_none());
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty());
}

#[tokio::test]
async fn specific_method_overrides_any() {
    let mut router =
        Router::new().route("/events", any(|| async { "any" }).post(|| async { "post" }));
    let response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/events")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"post");
}

#[tokio::test]
async fn top_level_service_helpers_route_services() {
    let service = tower::service_fn(|_request: IncomingRequest| async {
        Ok::<_, Infallible>(rest::text_response(StatusCode::OK, "service get"))
    });
    let mut router = Router::new().route("/svc", get_service(service));
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/svc")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"service get");
}

#[test]
#[should_panic(expected = "MethodRouter::on_service cannot be used with Router")]
fn method_service_helper_panics_when_service_is_router() {
    let child = Router::new().route("/users", get(|| async { "users" }));
    let _router = get_service(child);
}

#[tokio::test]
async fn route_service_routes_all_methods_to_service() {
    let service = tower::service_fn(|request: IncomingRequest| async move {
        Ok::<_, Infallible>(rest::text_response(
            StatusCode::OK,
            format!("service {}", request.method()),
        ))
    });
    let mut router = Router::new().route_service("/svc", service);
    let response = router
        .call(
            Request::builder()
                .method(Method::PATCH)
                .uri("/svc")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"service PATCH");
}

#[test]
#[should_panic(expected = "Router::route_service cannot be used with Router")]
fn route_service_panics_when_service_is_router() {
    let child = Router::new().route("/users", get(|| async { "users" }));
    let _router = Router::new().route_service("/api", child);
}

#[tokio::test]
async fn method_router_chains_service_helpers() {
    let post_service = tower::service_fn(|_request: IncomingRequest| async {
        Ok::<_, Infallible>(rest::text_response(StatusCode::OK, "service post"))
    });
    let mut router = Router::new().route(
        "/mixed",
        get(|| async { "handler get" }).post_service(post_service),
    );

    let get_response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/mixed")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let get_body = get_response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&get_body[..], b"handler get");

    let post_response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/mixed")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let post_body = post_response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(&post_body[..], b"service post");
}

#[tokio::test]
async fn on_routes_multiple_methods_with_filter() {
    let mut router = Router::new().route(
        "/filtered",
        on(MethodFilter::GET | MethodFilter::DELETE, || async {
            "filtered"
        }),
    );

    for method in [Method::GET, Method::DELETE] {
        let response = router
            .call(
                Request::builder()
                    .method(method)
                    .uri("/filtered")
                    .body(empty_incoming())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&body[..], b"filtered");
    }

    let missing_method = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/filtered")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_method.status(), StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn on_service_routes_multiple_methods_with_filter() {
    let service = tower::service_fn(|request: IncomingRequest| async move {
        Ok::<_, Infallible>(rest::text_response(
            StatusCode::OK,
            request.method().as_str(),
        ))
    });
    let mut router = Router::new().route(
        "/filtered-service",
        on_service(MethodFilter::PUT | MethodFilter::PATCH, service),
    );

    let put = router
        .call(
            Request::builder()
                .method(Method::PUT)
                .uri("/filtered-service")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let put_body = put.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&put_body[..], b"PUT");

    let patch = router
        .call(
            Request::builder()
                .method(Method::PATCH)
                .uri("/filtered-service")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let patch_body = patch.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&patch_body[..], b"PATCH");
}

#[test]
fn method_router_reports_method_filter() {
    let router = get(|| async { "get" }).post(|| async { "post" });
    let filter = router.method_filter().expect("method filter");
    assert!(filter.contains(MethodFilter::GET));
    assert!(filter.contains(MethodFilter::POST));
    assert!(!filter.contains(MethodFilter::DELETE));
    assert!(any(|| async { "any" }).method_filter().is_none());
    assert!(get(|| async { "get" })
        .method_not_allowed_fallback(|| async { "fallback" })
        .method_filter()
        .is_none());
}

#[test]
fn method_filter_matches_and_expands_standard_methods() {
    let filter = MethodFilter::GET | MethodFilter::POST;
    assert_eq!(
        MethodFilter::from_method(&Method::GET),
        Some(MethodFilter::GET)
    );
    assert!(filter.matches(&Method::GET));
    assert!(filter.matches(&Method::POST));
    assert!(!filter.matches(&Method::DELETE));
    assert!(!filter.matches(&Method::HEAD));
    assert_eq!(filter.methods(), vec![Method::GET, Method::POST]);
    let brew = Method::from_bytes(b"BREW").unwrap();
    assert_eq!(MethodFilter::from_method(&brew), None);
    assert!(!filter.matches(&brew));
}

#[test]
fn method_filter_supports_assigning_union() {
    let mut filter = MethodFilter::GET;
    filter |= MethodFilter::DELETE;
    assert!(filter.contains(MethodFilter::GET));
    assert!(filter.contains(MethodFilter::DELETE));
    assert_eq!(filter.methods(), vec![Method::GET, Method::DELETE]);
}

#[test]
fn method_filter_supports_intersection_and_difference() {
    let read_methods = MethodFilter::GET | MethodFilter::HEAD | MethodFilter::OPTIONS;
    let cacheable_methods = MethodFilter::GET | MethodFilter::HEAD;
    let mut overlap = read_methods & cacheable_methods;

    assert!(read_methods.intersects(cacheable_methods));
    assert!(!MethodFilter::POST.intersects(cacheable_methods));
    assert_eq!(overlap.methods(), vec![Method::GET, Method::HEAD]);

    overlap -= MethodFilter::HEAD;
    assert_eq!(overlap.methods(), vec![Method::GET]);

    let mut write_methods = MethodFilter::POST | MethodFilter::PUT | MethodFilter::DELETE;
    write_methods &= MethodFilter::POST | MethodFilter::PATCH;
    assert_eq!(write_methods.methods(), vec![Method::POST]);

    let without_delete =
        (MethodFilter::POST | MethodFilter::PUT | MethodFilter::DELETE) - MethodFilter::DELETE;
    assert_eq!(without_delete.methods(), vec![Method::POST, Method::PUT]);
    assert_eq!(
        (MethodFilter::GET | MethodFilter::POST)
            .without(MethodFilter::POST)
            .methods(),
        vec![Method::GET]
    );
}

#[test]
fn method_filter_supports_all_and_complement() {
    assert_eq!(
        MethodFilter::ALL.methods(),
        vec![
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::HEAD,
            Method::OPTIONS,
            Method::TRACE,
            Method::CONNECT,
        ]
    );

    let non_read_methods = !(MethodFilter::GET | MethodFilter::HEAD);
    assert!(!non_read_methods.matches(&Method::GET));
    assert!(!non_read_methods.matches(&Method::HEAD));
    assert!(non_read_methods.matches(&Method::POST));
    assert!(non_read_methods.matches(&Method::CONNECT));
    assert_eq!(
        MethodFilter::POST.complement(),
        MethodFilter::ALL - MethodFilter::POST
    );
}

#[tokio::test]
async fn options_helper_routes_options_method() {
    let mut router = Router::new().route("/events", options(|| async { "options" }));
    let response = router
        .call(
            Request::builder()
                .method(Method::OPTIONS)
                .uri("/events")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"options");
}

#[tokio::test]
async fn nests_service_under_prefix() {
    let service = tower::service_fn(|request: IncomingRequest| async move {
        let current_uri = request
            .uri()
            .path_and_query()
            .map(ToString::to_string)
            .unwrap_or_else(|| request.uri().path().to_string());
        let original_uri = request
            .extensions()
            .get::<OriginalUri>()
            .map(|uri| uri.0.to_string())
            .unwrap_or_default();
        let nested_path = request
            .extensions()
            .get::<NestedPath>()
            .map(|path| path.as_str())
            .unwrap_or_default();
        Ok::<_, Infallible>(rest::text_response(
            StatusCode::OK,
            format!("{current_uri}|{original_uri}|{nested_path}"),
        ))
    });
    let mut router = Router::new().nest_service("/proxy", service);
    let response = router
        .call(
            Request::builder()
                .method(Method::DELETE)
                .uri("/proxy/users/42?active=1")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        &body[..],
        b"/users/42?active=1|/proxy/users/42?active=1|/proxy"
    );
}

#[tokio::test]
async fn nested_services_compose_nested_path() {
    let service = tower::service_fn(|request: IncomingRequest| async move {
        let nested_path = request
            .extensions()
            .get::<NestedPath>()
            .map(|path| path.as_str())
            .unwrap_or_default();
        Ok::<_, Infallible>(rest::text_response(StatusCode::OK, nested_path.to_string()))
    });
    let child = Router::new().nest_service("/v1", service);
    let mut router = Router::new().nest("/api", child);
    let response = router
        .call(
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/users")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"/api/v1");
}

#[tokio::test]
async fn nest_service_matches_prefix_and_trailing_slash() {
    let service = tower::service_fn(|request: IncomingRequest| async move {
        Ok::<_, Infallible>(rest::text_response(
            StatusCode::OK,
            request.uri().path().to_string(),
        ))
    });
    let mut router = Router::new().nest_service("/proxy", service);

    let response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/proxy")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"/");

    let response = router
        .call(
            Request::builder()
                .method(Method::POST)
                .uri("/proxy/")
                .body(empty_incoming())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"/");
}

fn empty_incoming() -> crate::rest::Body {
    crate::rest::empty_body()
}

#[derive(Clone)]
struct TestHeaderLayer;

impl Layer<BoxCloneSyncService<IncomingRequest, HttpResponse, Infallible>> for TestHeaderLayer {
    type Service = TestHeaderService;

    fn layer(
        &self,
        inner: BoxCloneSyncService<IncomingRequest, HttpResponse, Infallible>,
    ) -> Self::Service {
        TestHeaderService { inner }
    }
}

#[derive(Clone)]
struct TestHeaderService {
    inner: BoxCloneSyncService<IncomingRequest, HttpResponse, Infallible>,
}

impl Service<IncomingRequest> for TestHeaderService {
    type Response = HttpResponse;
    type Error = Infallible;
    type Future = BoxFuture;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: IncomingRequest) -> Self::Future {
        let mut inner = self.inner.clone();
        Box::pin(async move {
            let mut response = inner.call(request).await?;
            response
                .headers_mut()
                .insert("x-roze-layer", HeaderValue::from_static("yes"));
            Ok(response)
        })
    }
}

#[derive(Clone)]
struct FallibleLayer;

impl Layer<BoxCloneSyncService<IncomingRequest, HttpResponse, Infallible>> for FallibleLayer {
    type Service = FallibleService;

    fn layer(
        &self,
        inner: BoxCloneSyncService<IncomingRequest, HttpResponse, Infallible>,
    ) -> Self::Service {
        FallibleService { inner }
    }
}

#[derive(Clone)]
struct FallibleService {
    inner: BoxCloneSyncService<IncomingRequest, HttpResponse, Infallible>,
}

#[derive(Debug)]
struct FallibleError;

impl Service<IncomingRequest> for FallibleService {
    type Response = HttpResponse;
    type Error = FallibleError;
    type Future = Pin<Box<dyn Future<Output = Result<HttpResponse, FallibleError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(|_| FallibleError)
    }

    fn call(&mut self, _request: IncomingRequest) -> Self::Future {
        Box::pin(async { Err(FallibleError) })
    }
}
