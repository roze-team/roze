//! Route-scoped HTTP request signing using shared HMAC-SHA256 keys.

use std::{
    collections::{HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use hmac::{Hmac, KeyInit, Mac};
use roze_config::HttpSignatureConfig;
use roze_error::RozeError;
use roze_http::{
    body::{self, BodyError},
    http::{header::CONTENT_TYPE, request::Parts, HeaderMap, HeaderValue, Request, StatusCode},
    middleware::Next,
    HttpResponse, IncomingRequest, IntoResponse,
};
use roze_redis::{redis, RedisClient};
use sha2::{Digest, Sha256};

const KEY_ID: &str = "x-roze-key-id";
const TIMESTAMP: &str = "x-roze-timestamp";
const NONCE: &str = "x-roze-nonce";
const SIGNATURE: &str = "x-roze-signature";
const MAX_LOCAL_NONCES: usize = 100_000;

#[derive(Clone)]
pub struct SignatureVerifier {
    inner: Arc<Verifier>,
}

struct Verifier {
    config: HttpSignatureConfig,
    body_limit: usize,
    replay: ReplayStore,
}

enum ReplayStore {
    Memory(Mutex<LocalNonces>),
    Redis(RedisClient),
}

#[derive(Default)]
struct LocalNonces {
    keys: HashSet<String>,
    expirations: VecDeque<(Instant, String)>,
}

impl SignatureVerifier {
    pub fn new(config: HttpSignatureConfig, body_limit: Option<usize>) -> anyhow::Result<Self> {
        config.validate()?;
        let replay = match config.redis_url.as_deref() {
            Some(url) => ReplayStore::Redis(
                RedisClient::open_topology(url, &[])
                    .map_err(|_| anyhow::anyhow!("invalid signature Redis configuration"))?,
            ),
            None => ReplayStore::Memory(Mutex::new(LocalNonces::default())),
        };
        Ok(Self {
            inner: Arc::new(Verifier {
                config,
                body_limit: body_limit.unwrap_or(roze_http::extract::DEFAULT_BODY_LIMIT),
                replay,
            }),
        })
    }
}

impl ReplayStore {
    async fn claim(&self, key: String, ttl: Duration) -> anyhow::Result<bool> {
        match self {
            Self::Memory(nonces) => {
                let mut nonces = nonces
                    .lock()
                    .map_err(|_| anyhow::anyhow!("nonce lock poisoned"))?;
                let now = Instant::now();
                while nonces
                    .expirations
                    .front()
                    .is_some_and(|(expires, _)| *expires <= now)
                {
                    if let Some((_, expired)) = nonces.expirations.pop_front() {
                        nonces.keys.remove(&expired);
                    }
                }
                if nonces.keys.contains(&key) {
                    return Ok(false);
                }
                anyhow::ensure!(
                    nonces.keys.len() < MAX_LOCAL_NONCES,
                    "nonce capacity exhausted"
                );
                nonces.keys.insert(key.clone());
                nonces.expirations.push_back((now + ttl, key));
                Ok(true)
            }
            Self::Redis(client) => {
                let claimed = tokio::time::timeout(Duration::from_secs(2), async {
                    let mut connection = client.connection().await?;
                    let result: Option<String> = redis::cmd("SET")
                        .arg(key)
                        .arg("1")
                        .arg("NX")
                        .arg("EX")
                        .arg(ttl.as_secs())
                        .query_async(&mut connection)
                        .await?;
                    Ok::<_, anyhow::Error>(result.is_some())
                })
                .await??;
                Ok(claimed)
            }
        }
    }
}

/// Verifies a request using the verifier installed as a router extension.
pub async fn verify_request(request: IncomingRequest, next: Next) -> HttpResponse {
    verify_limited::<0>(request, next).await
}

/// Apply the smaller limit while hashing the same bytes passed to the handler.
pub async fn verify_limited<const LIMIT: usize>(
    request: IncomingRequest,
    next: Next,
) -> HttpResponse {
    match verify(request, LIMIT).await {
        Ok(request) => next.run(request).await,
        Err(error) => error.into_response(),
    }
}

async fn verify(request: IncomingRequest, limit: usize) -> Result<IncomingRequest, RozeError> {
    let verifier = request
        .extensions()
        .get::<SignatureVerifier>()
        .cloned()
        .ok_or_else(|| RozeError::Unavailable("request signing is not configured".into()))?;
    let verifier = &verifier.inner;
    let (parts, body) = request.into_parts();
    let headers = &parts.headers;
    let key_id = single_header(headers, KEY_ID)?.ok_or(RozeError::Unauthorized)?;
    let timestamp = single_header(headers, TIMESTAMP)?.ok_or(RozeError::Unauthorized)?;
    let nonce = single_header(headers, NONCE)?.ok_or(RozeError::Unauthorized)?;
    let signature = single_header(headers, SIGNATURE)?
        .filter(|value| value.len() == 43)
        .ok_or(RozeError::Unauthorized)?;
    if !valid_nonce(nonce) {
        return Err(RozeError::Unauthorized);
    }
    let seconds = timestamp
        .parse::<u64>()
        .map_err(|_| RozeError::Unauthorized)?;
    if timestamp != seconds.to_string() || !is_fresh(seconds, verifier.config.tolerance_secs) {
        return Err(RozeError::Unauthorized);
    }
    let secret = verifier
        .config
        .keys
        .get(key_id)
        .ok_or(RozeError::Unauthorized)?;
    let content_type = single_header(headers, CONTENT_TYPE.as_str())?.unwrap_or_default();
    let signature = URL_SAFE_NO_PAD
        .decode(signature)
        .map_err(|_| RozeError::Unauthorized)?;
    let limit = if limit == 0 {
        verifier.body_limit
    } else {
        limit.min(verifier.body_limit)
    };
    let bytes = body::to_bytes(body, limit)
        .await
        .map_err(|error| match error {
            BodyError::LengthLimitExceeded { .. } => RozeError::fallback_response(
                StatusCode::PAYLOAD_TOO_LARGE.as_u16(),
                Some(serde_json::json!({"code":413,"msg":"request body too large","data":null})),
                Default::default(),
            ),
            BodyError::Body(_) => RozeError::BadRequest("failed to read request body".into()),
        })?;
    if !is_fresh(seconds, verifier.config.tolerance_secs) {
        return Err(RozeError::Unauthorized);
    }
    let scope = [&verifier.config.audience, key_id, nonce];
    request_mac(
        secret.as_bytes(),
        scope,
        timestamp,
        &parts,
        content_type,
        &bytes,
    )
    .verify_slice(&signature)
    .map_err(|_| RozeError::Unauthorized)?;
    let key = format!(
        "roze:signature:v1:{}",
        URL_SAFE_NO_PAD.encode(Sha256::digest(scope.join("\n")))
    );
    let ttl = Duration::from_secs(2 * verifier.config.tolerance_secs + 1);
    match verifier.replay.claim(key, ttl).await {
        Ok(true) => Ok(Request::from_parts(parts, body::full(bytes))),
        Ok(false) => Err(RozeError::Unauthorized),
        Err(_) => Err(RozeError::Unavailable(
            "request replay protection unavailable".into(),
        )),
    }
}

/// Signs the request's current method, target, content type, and exact body bytes.
/// Generate a fresh random nonce for every attempt and use Unix seconds for the timestamp.
pub fn sign_request<B: AsRef<[u8]>>(
    request: Request<B>,
    audience: &str,
    key_id: &str,
    secret: &[u8],
    nonce: &str,
    timestamp: u64,
) -> anyhow::Result<Request<B>> {
    anyhow::ensure!(
        secret.len() >= 32 && valid_nonce(nonce),
        "invalid signing key or nonce"
    );
    let (mut parts, body) = request.into_parts();
    let content_type = single_header(&parts.headers, CONTENT_TYPE.as_str())?.unwrap_or_default();
    let timestamp = timestamp.to_string();
    let mac = request_mac(
        secret,
        [audience, key_id, nonce],
        &timestamp,
        &parts,
        content_type,
        body.as_ref(),
    );
    let signature = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    for (name, value) in [
        (KEY_ID, key_id),
        (TIMESTAMP, &timestamp),
        (NONCE, nonce),
        (SIGNATURE, &signature),
    ] {
        parts.headers.insert(name, HeaderValue::from_str(value)?);
    }
    Ok(Request::from_parts(parts, body))
}

fn request_mac(
    secret: &[u8],
    [audience, key_id, nonce]: [&str; 3],
    timestamp: &str,
    parts: &Parts,
    content_type: &str,
    body: &[u8],
) -> Hmac<Sha256> {
    let target = parts
        .uri
        .path_and_query()
        .map_or(parts.uri.path(), |value| value.as_str());
    let digest = URL_SAFE_NO_PAD.encode(Sha256::digest(body));
    let canonical = [
        "roze-signature-v1",
        audience,
        key_id,
        timestamp,
        nonce,
        parts.method.as_str(),
        target,
        content_type.trim(),
        &digest,
    ]
    .join("\n");
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts arbitrary key lengths");
    mac.update(canonical.as_bytes());
    mac
}

fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, RozeError> {
    let values = headers.get_all(name);
    let mut values = values.iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(RozeError::Unauthorized);
    }
    value
        .to_str()
        .map(Some)
        .map_err(|_| RozeError::Unauthorized)
}

fn valid_nonce(nonce: &str) -> bool {
    (22..=64).contains(&nonce.len())
        && nonce
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
}

fn is_fresh(timestamp: u64, tolerance: u64) -> bool {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .is_ok_and(|now| now.as_secs().abs_diff(timestamp) <= tolerance)
}

#[cfg(test)]
mod tests {
    use super::*;
    use roze_http::{middleware, routing::post, Router};
    use tower::ServiceExt as _;

    const SECRET: &str = "test-32-byte-key-for-request-signing";
    const TOKEN: &str = "0123456789abcdefghij_A";
    const TARGET: &str = "/signed?q=a%2Fb&tag=one&tag=two";

    fn config() -> HttpSignatureConfig {
        HttpSignatureConfig {
            audience: "orders".into(),
            keys: [("current".to_string(), SECRET.to_string())].into(),
            tolerance_secs: 30,
            redis_url: None,
        }
    }

    fn request(timestamp: u64, nonce: &str, body: &'static str) -> Request<&'static str> {
        sign_request(
            Request::post(TARGET)
                .header(CONTENT_TYPE, "application/json")
                .body(body)
                .unwrap(),
            "orders",
            "current",
            SECRET.as_bytes(),
            nonce,
            timestamp,
        )
        .unwrap()
    }

    fn router() -> Router {
        Router::new()
            .route(
                "/signed",
                post(|body: String| async move { body })
                    .route_layer(middleware::from_fn(verify_request)),
            )
            .route("/public", post(|| async { "public" }))
    }

    #[tokio::test]
    async fn signed_routes_reject_tampering_and_replays_before_dispatch() {
        let app = router().layer(middleware::AddExtensionLayer::new(
            SignatureVerifier::new(config(), Some(16)).unwrap(),
        ));
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let (mut parts, payload) = request(now, TOKEN, r#"{"id":1}"#).into_parts();
        parts.uri = "/signed?q=a/b&tag=one&tag=two".parse().unwrap();
        let tampered = Request::from_parts(parts, body::full(payload));
        assert_eq!(app.clone().oneshot(tampered).await.unwrap().status(), 401);

        let signed = || request(now, TOKEN, payload).map(body::full);
        let (a, b) = tokio::join!(app.clone().oneshot(signed()), app.clone().oneshot(signed()));
        let mut responses = [a.unwrap(), b.unwrap()];
        responses.sort_by_key(HttpResponse::status);
        assert_eq!(responses[0].status(), 200);
        assert_eq!(responses[1].status(), 401);
        let [ok, _] = responses;
        assert_eq!(body::to_bytes(ok.into_body(), 16).await.unwrap(), payload);

        let stale = request(now.saturating_sub(31), TOKEN, "").map(body::full);
        assert_eq!(app.clone().oneshot(stale).await.unwrap().status(), 401);
        let oversized = request(now, "0123456789abcdefghij_B", "12345678901234567").map(body::full);
        assert_eq!(app.clone().oneshot(oversized).await.unwrap().status(), 413);
        let mut duplicate = request(now, "0123456789abcdefghij_C", payload).map(body::full);
        duplicate
            .headers_mut()
            .append(NONCE, HeaderValue::from_static(TOKEN));
        assert_eq!(app.clone().oneshot(duplicate).await.unwrap().status(), 401);

        let unsigned = || Request::post("/signed").body(body::empty()).unwrap();
        assert_eq!(app.clone().oneshot(unsigned()).await.unwrap().status(), 401);
        assert_eq!(router().oneshot(unsigned()).await.unwrap().status(), 503);
        let public = Request::post("/public").body(body::empty()).unwrap();
        assert_eq!(app.oneshot(public).await.unwrap().status(), 200);
    }
}
