//! Bounded async reads. Offsets are byte positions, ranges exclude the end.
use std::io::{Error, ErrorKind, Result, SeekFrom};
use std::ops::Range;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt, Take};

pub async fn range_reader<R: AsyncRead + AsyncSeek + Unpin>(
    mut reader: R,
    range: Range<u64>,
) -> Result<Take<R>> {
    let len = range
        .end
        .checked_sub(range.start)
        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "inverted range"))?;
    reader.seek(SeekFrom::Start(range.start)).await?;
    Ok(reader.take(len))
}

/// Read the last line, trimming only one final LF or CRLF. Reject a line
/// longer than the caller's byte budget instead of returning a partial line.
pub async fn last_line<R: AsyncRead + AsyncSeek + Unpin>(
    mut reader: R,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    let end = reader.seek(SeekFrom::End(0)).await?;
    let start = end.saturating_sub((max_bytes as u64).saturating_add(3));
    let mut buf = Vec::new();
    range_reader(reader, start..end)
        .await?
        .read_to_end(&mut buf)
        .await?;
    if buf.last() == Some(&b'\n') {
        buf.pop();
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
    }
    let offset = buf.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    if (start > 0 && offset == 0) || buf.len() - offset > max_bytes {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "last line exceeds limit",
        ));
    }
    Ok(buf.split_off(offset))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    #[tokio::test]
    async fn tail_and_eof() {
        let data = Cursor::new(b"first\nsecond\r\n");
        assert_eq!(last_line(data.clone(), 6).await.unwrap(), b"second");
        assert!(last_line(data.clone(), 5).await.is_err());
        assert_eq!(last_line(Cursor::new(b"x\n\n"), 1).await.unwrap(), b"");
        let mut r = range_reader(data, 1..4).await.unwrap();
        let mut v = Vec::new();
        r.read_to_end(&mut v).await.unwrap();
        assert_eq!(v, b"irs");
        assert_eq!(r.read(&mut [0; 1]).await.unwrap(), 0);
    }
}
