//! Route-specific request limits and streaming JSON events.
use crate::{body, middleware::Next, HttpResponse, IncomingRequest, IntoResponse};
use futures_util::{Stream, StreamExt};
use http::{header, StatusCode};
use http_body_util::{BodyExt, StreamBody};
use std::time::Duration;

/// Both zero values mean "leave the existing policy alone". Limit the whole
/// request before signature verification, including bodies with no Content-Length.
pub async fn enforce<const MS: u64, const BYTES: usize>(
    request: IncomingRequest,
    next: Next,
) -> HttpResponse {
    let run = async move {
        if BYTES == 0 {
            return next.run(request).await;
        }
        let (parts, body) = request.into_parts();
        match body::to_bytes(body, BYTES).await {
            Ok(data) => {
                next.run(IncomingRequest::from_parts(parts, body::full(data)))
                    .await
            }
            Err(body::BodyError::LengthLimitExceeded { .. }) => {
                StatusCode::PAYLOAD_TOO_LARGE.into_response()
            }
            Err(_) => StatusCode::BAD_REQUEST.into_response(),
        }
    };
    if MS == 0 {
        run.await
    } else {
        tokio::time::timeout(Duration::from_millis(MS), run)
            .await
            .unwrap_or_else(|_| StatusCode::GATEWAY_TIMEOUT.into_response())
    }
}

/// The source is polled on demand and dropped when the client disconnects.
pub fn events<T: serde::Serialize>(
    source: impl Stream<Item = T> + Send + Sync + 'static,
) -> HttpResponse {
    let frames = source.map(|item| {
        let mut bytes = b"data: ".to_vec();
        serde_json::to_writer(&mut bytes, &item).map_err(crate::BoxError::new)?;
        bytes.extend_from_slice(b"\n\n");
        Ok::<_, crate::BoxError>(hyper::body::Frame::data(body::Bytes::from(bytes)))
    });
    http::Response::builder()
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(BodyExt::boxed(StreamBody::new(frames)))
        .expect("static SSE headers")
}

pub fn one_event<T: serde::Serialize + Send + Sync + 'static>(item: T) -> HttpResponse {
    events(futures_util::stream::iter([item]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{middleware::from_fn, routing::post, Router};
    use tower::ServiceExt;

    #[tokio::test]
    async fn multiple_frames_escape_newlines() {
        let response = events(futures_util::stream::iter(["a\nb", "c"]));
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/event-stream"
        );
        assert_eq!(
            body::to_bytes(response.into_body(), 100).await.unwrap(),
            "data: \"a\\nb\"\n\ndata: \"c\"\n\n"
        );
    }
    #[tokio::test]
    async fn rejects_oversize_and_cancels_slow_handler() {
        let router = Router::new().route(
            "/",
            post(|| async { std::future::pending::<String>().await })
                .route_layer(from_fn(enforce::<10, 3>)),
        );
        for (value, status) in [("abcd", 413), ("abc", 504)] {
            let request = http::Request::post("/").body(body::full(value)).unwrap();
            assert_eq!(
                router.clone().oneshot(request).await.unwrap().status(),
                status
            );
        }
    }
}
