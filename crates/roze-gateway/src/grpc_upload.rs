use std::sync::{Arc, Mutex};

use bytes::{BufMut, Bytes, BytesMut};
use futures_util::Stream;
use http::StatusCode;
use http_body_util::BodyExt as _;
use roze_http::rest::{self, Body, HttpResponse};
use tonic::{
    codec::{Codec, EncodeBuf, Encoder},
    Status,
};

use super::grpc::{GrpcBytes, InputMapping};

#[derive(Debug, Clone, Copy)]
pub(super) enum UploadError {
    Invalid,
    TooLarge,
    Read,
}

impl UploadError {
    pub(super) fn response(self) -> HttpResponse {
        let (status, message) = match self {
            Self::Invalid => (StatusCode::BAD_REQUEST, "invalid Protobuf HTTP input"),
            Self::TooLarge => (StatusCode::PAYLOAD_TOO_LARGE, "request body too large"),
            Self::Read => (StatusCode::BAD_REQUEST, "failed to read request body"),
        };
        rest::text_response(status, message)
    }
}

pub(super) fn messages(
    mut body: Body,
    limit: usize,
    mapping: InputMapping,
    failure: Arc<Mutex<Option<UploadError>>>,
) -> impl Stream<Item = Result<Bytes, UploadError>> + Send + 'static {
    async_stream::stream! {
        let mut sequence = JsonSequence::default();
        let mut received = 0usize;
        let mut sent = false;
        loop {
            let frame = body.frame().await;
            let eof = frame.is_none();
            let result = match frame {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        received = received.saturating_add(data.len());
                        if received > limit {
                            Err(UploadError::TooLarge)
                        } else {
                            sequence.bytes.extend_from_slice(&data);
                            Ok(())
                        }
                    } else {
                        Ok(())
                    }
                }
                Some(Err(_)) => Err(UploadError::Read),
                None => Ok(()),
            };
            if let Err(error) = result {
                *failure.lock().expect("gRPC input error lock poisoned") = Some(error);
                yield Err(error);
                return;
            }
            while let Some(frame) = sequence.next(eof) {
                let result = mapping.encode_http(&frame);
                if let Err(error) = result {
                    *failure.lock().expect("gRPC input error lock poisoned") = Some(error);
                    yield Err(error);
                    return;
                }
                sent = true;
                yield result;
            }
            if eof {
                if !sent && mapping.has_parameters() {
                    yield mapping.encode_http(&[]);
                }
                break;
            }
        }
    }
}

#[derive(Default)]
struct JsonSequence {
    bytes: BytesMut,
    cursor: usize,
    start: usize,
    root: Option<Root>,
    depth: usize,
    string: bool,
    escape: bool,
}

#[derive(Clone, Copy)]
enum Root {
    Composite,
    String,
    Atom,
}

impl JsonSequence {
    // Scan each byte once. serde validates the complete JSON value after framing.
    fn next(&mut self, eof: bool) -> Option<Bytes> {
        while let Some(&byte) = self.bytes.get(self.cursor) {
            let index = self.cursor;
            self.cursor += 1;
            let Some(root) = self.root else {
                if byte.is_ascii_whitespace() {
                    continue;
                }
                self.start = index;
                self.root = Some(match byte {
                    b'{' | b'[' => {
                        self.depth = 1;
                        Root::Composite
                    }
                    b'"' => {
                        self.string = true;
                        Root::String
                    }
                    _ => Root::Atom,
                });
                continue;
            };
            if matches!(root, Root::Atom) {
                if byte.is_ascii_whitespace() || matches!(byte, b'{' | b'[' | b'"') {
                    return Some(self.take(index));
                }
            } else if self.string {
                if self.escape {
                    self.escape = false;
                } else if byte == b'\\' {
                    self.escape = true;
                } else if byte == b'"' {
                    self.string = false;
                    if matches!(root, Root::String) {
                        return Some(self.take(self.cursor));
                    }
                }
            } else {
                match byte {
                    b'"' => self.string = true,
                    b'{' | b'[' => self.depth += 1,
                    b'}' | b']' => {
                        self.depth -= 1;
                        if self.depth == 0 {
                            return Some(self.take(self.cursor));
                        }
                    }
                    _ => {}
                }
            }
        }
        if self.root.is_none() {
            self.bytes.clear();
            self.cursor = 0;
        } else if eof {
            return Some(self.take(self.cursor));
        }
        None
    }

    fn take(&mut self, end: usize) -> Bytes {
        let frame = self.bytes.split_to(end).freeze().slice(self.start..end);
        self.cursor = 0;
        self.root = None;
        self.depth = 0;
        self.string = false;
        self.escape = false;
        frame
    }
}

pub(super) struct GrpcUpload;

impl Codec for GrpcUpload {
    type Encode = Result<Bytes, UploadError>;
    type Decode = Bytes;
    type Encoder = Self;
    type Decoder = GrpcBytes;

    fn encoder(&mut self) -> Self::Encoder {
        Self
    }

    fn decoder(&mut self) -> Self::Decoder {
        GrpcBytes
    }
}

impl Encoder for GrpcUpload {
    type Item = Result<Bytes, UploadError>;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        let bytes = item.map_err(|error| match error {
            UploadError::TooLarge => Status::resource_exhausted("request body too large"),
            UploadError::Invalid | UploadError::Read => {
                Status::invalid_argument("invalid HTTP upload")
            }
        })?;
        dst.put(bytes);
        Ok(())
    }
}
