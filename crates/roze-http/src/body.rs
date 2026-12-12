use std::{error::Error, fmt};

use http_body_util::BodyExt;

pub use bytes::Bytes;

pub use crate::rest::{Body, BoxError};

pub fn full(data: impl Into<Bytes>) -> Body {
    crate::rest::full_body(data)
}

pub fn empty() -> Body {
    crate::rest::empty_body()
}

/// Buffers at most the configured limit and stops polling at the first oversized frame.
pub async fn to_bytes(body: Body, limit: usize) -> Result<Bytes, BodyError> {
    let mut body = body;
    let mut first: Option<Bytes> = None;
    let mut combined = bytes::BytesMut::new();
    let mut length = 0usize;
    while let Some(frame) = body.frame().await {
        let Ok(data) = frame.map_err(BodyError::Body)?.into_data() else {
            continue;
        };
        length = length.saturating_add(data.len());
        if length > limit {
            return Err(BodyError::LengthLimitExceeded {
                limit,
                actual: length,
            });
        }
        if data.is_empty() {
            continue;
        }
        if !combined.is_empty() {
            combined.extend_from_slice(&data);
        } else if let Some(initial) = first.take() {
            combined.reserve(length);
            combined.extend_from_slice(&initial);
            combined.extend_from_slice(&data);
        } else {
            first = Some(data);
        }
    }
    Ok(first.unwrap_or_else(|| combined.freeze()))
}

#[derive(Debug)]
pub enum BodyError {
    Body(BoxError),
    /// `actual` counts the bytes observed through the frame that exceeded the limit.
    LengthLimitExceeded {
        limit: usize,
        actual: usize,
    },
}

impl fmt::Display for BodyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Body(error) => write!(formatter, "{error}"),
            Self::LengthLimitExceeded { limit, actual } => {
                write!(formatter, "body length {actual} exceeds limit {limit}")
            }
        }
    }
}

impl Error for BodyError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Body(error) => Some(error.as_ref()),
            Self::LengthLimitExceeded { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rejects_over_limit_without_reading_the_next_frame() {
        struct OversizedFrame(bool);

        impl hyper::body::Body for OversizedFrame {
            type Data = Bytes;
            type Error = BoxError;

            fn poll_frame(
                mut self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, BoxError>>> {
                assert!(!self.0, "oversized body was polled again");
                self.0 = true;
                std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(Bytes::from_static(
                    b"large",
                )))))
            }
        }
        let err = to_bytes(OversizedFrame(false).boxed(), 4)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            BodyError::LengthLimitExceeded {
                limit: 4,
                actual: 5
            }
        ));
    }

    #[tokio::test]
    async fn to_bytes_collects_body_under_limit() {
        let bytes = to_bytes(full("roze"), 8).await.unwrap();
        assert_eq!(&bytes[..], b"roze");
    }

    #[tokio::test]
    async fn to_bytes_rejects_body_over_limit() {
        let error = to_bytes(full("roze"), 3).await.unwrap_err();
        assert!(matches!(
            error,
            BodyError::LengthLimitExceeded {
                limit: 3,
                actual: 4
            }
        ));
    }

    #[tokio::test]
    async fn empty_body_collects_to_empty_bytes() {
        let bytes = to_bytes(empty(), 0).await.unwrap();
        assert!(bytes.is_empty());
    }
}
