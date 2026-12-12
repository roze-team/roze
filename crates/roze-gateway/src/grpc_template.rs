use std::ops::Range;

use anyhow::{bail, ensure, Context as _};

#[derive(Debug)]
pub(super) struct PathTemplate {
    segments: Vec<Segment>,
    captures: Vec<Capture>,
    verb: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
enum Segment {
    Literal(String),
    Single,
    Multi,
}

#[derive(Debug)]
struct Capture {
    field: String,
    segments: Range<usize>,
    multi: bool,
}

impl PathTemplate {
    pub(super) fn parse(template: &str) -> anyhow::Result<Self> {
        let source = template
            .strip_prefix('/')
            .context("gRPC path must begin with /")?;
        let (path, verb) = split_verb(source)?;
        let mut segments = Vec::new();
        let mut captures = Vec::new();
        if !path.is_empty() {
            for part in split_segments(path)? {
                if let Some(variable) = part.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
                    let (field, pattern) = variable.split_once('=').unwrap_or((variable, "*"));
                    ensure!(
                        field.split('.').all(is_identifier),
                        "invalid gRPC path field {field}"
                    );
                    let start = segments.len();
                    for segment in pattern.split('/') {
                        segments.push(parse_segment(segment)?);
                    }
                    let end = segments.len();
                    captures.push(Capture {
                        field: field.into(),
                        segments: start..end,
                        multi: end - start > 1 || segments[start] == Segment::Multi,
                    });
                } else {
                    segments.push(parse_segment(part)?);
                }
            }
        }
        ensure!(
            segments
                .iter()
                .take(segments.len().saturating_sub(1))
                .all(|s| *s != Segment::Multi),
            "gRPC ** wildcard must end the path"
        );
        Ok(Self {
            segments,
            captures,
            verb: verb.map(str::to_owned),
        })
    }

    pub(super) fn fields(&self) -> impl Iterator<Item = &str> {
        self.captures.iter().map(|capture| capture.field.as_str())
    }

    pub(super) fn matches(&self, path: &str) -> bool {
        self.match_segments(path).is_some()
    }

    pub(super) fn capture_values(&self, path: &str) -> anyhow::Result<Vec<String>> {
        let segments = self
            .match_segments(path)
            .context("path does not match gRPC template")?;
        self.captures
            .iter()
            .map(|capture| {
                let end = if self.segments[capture.segments.end - 1] == Segment::Multi {
                    segments.len()
                } else {
                    capture.segments.end
                };
                let raw = segments[capture.segments.start..end].join("/");
                if capture.multi {
                    // A reserved expansion preserves encoded slash inside an individual segment.
                    let mut encoded = String::with_capacity(raw.len());
                    let mut rest = raw.as_str();
                    while let Some(index) = rest.find('%') {
                        let (prefix, suffix) = rest.split_at(index);
                        encoded.push_str(prefix);
                        if suffix.starts_with("%2F") || suffix.starts_with("%2f") {
                            encoded.push_str("%25");
                            rest = &suffix[1..];
                        } else {
                            encoded.push('%');
                            rest = &suffix[1..];
                        }
                    }
                    encoded.push_str(rest);
                    Ok(percent_encoding::percent_decode_str(&encoded)
                        .decode_utf8()?
                        .into_owned())
                } else {
                    Ok(percent_encoding::percent_decode_str(&raw)
                        .decode_utf8()?
                        .into_owned())
                }
            })
            .collect()
    }

    pub(super) fn specificity(&self) -> Vec<u8> {
        let mut ranks: Vec<_> = self
            .segments
            .iter()
            .map(|segment| match segment {
                Segment::Literal(_) => 3,
                Segment::Single => 2,
                Segment::Multi => 0,
            })
            .collect();
        // Exact endpoints take precedence over a trailing zero-length wildcard.
        ranks.push(if self.verb.is_some() { 2 } else { 1 });
        ranks
    }

    fn match_segments<'a>(&self, path: &'a str) -> Option<Vec<&'a str>> {
        let path = path.strip_prefix('/')?;
        let path = match &self.verb {
            Some(verb) => path.strip_suffix(verb)?.strip_suffix(':')?,
            None => path,
        };
        let segments: Vec<_> = if path.is_empty() {
            Vec::new()
        } else {
            path.split('/').collect()
        };
        if segments.contains(&"") {
            return None;
        }
        let multi = self.segments.last() == Some(&Segment::Multi);
        let required = self.segments.len() - usize::from(multi);
        if segments.len() < required || (!multi && segments.len() != required) {
            return None;
        }
        for (pattern, value) in self.segments[..required].iter().zip(&segments) {
            if let Segment::Literal(literal) = pattern {
                if literal
                    .as_bytes()
                    .iter()
                    .copied()
                    .ne(percent_encoding::percent_decode(value.as_bytes()))
                {
                    return None;
                }
            }
        }
        Some(segments)
    }
}

fn split_verb(source: &str) -> anyhow::Result<(&str, Option<&str>)> {
    let mut variable = false;
    let mut verb = None;
    for (index, ch) in source.char_indices() {
        match ch {
            '{' if !variable && verb.is_none() => variable = true,
            '}' if variable => variable = false,
            '{' | '}' => bail!("invalid braces in gRPC path template"),
            ':' if !variable && verb.is_none() => verb = Some(index),
            _ => {}
        }
    }
    ensure!(!variable, "unclosed gRPC path variable");
    match verb {
        Some(index) => {
            let suffix = &source[index + 1..];
            ensure!(
                is_literal(suffix) && !suffix.contains('/'),
                "invalid gRPC custom verb"
            );
            Ok((&source[..index], Some(suffix)))
        }
        None => Ok((source, None)),
    }
}

fn split_segments(path: &str) -> anyhow::Result<Vec<&str>> {
    let mut variable = false;
    let mut start = 0;
    let mut parts = Vec::new();
    for (index, ch) in path.char_indices() {
        match ch {
            '{' => variable = true,
            '}' => variable = false,
            '/' if !variable => {
                parts.push(&path[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    parts.push(&path[start..]);
    ensure!(
        parts.iter().all(|part| !part.is_empty()),
        "empty gRPC path segment"
    );
    Ok(parts)
}

fn parse_segment(segment: &str) -> anyhow::Result<Segment> {
    match segment {
        "*" => Ok(Segment::Single),
        "**" => Ok(Segment::Multi),
        literal if is_literal(literal) && !literal.contains('/') => Ok(Segment::Literal(
            percent_encoding::percent_decode_str(literal)
                .decode_utf8()?
                .into_owned(),
        )),
        _ => bail!("invalid gRPC path segment {segment}"),
    }
}

fn is_literal(text: &str) -> bool {
    !text.is_empty()
        && !text.contains(['{', '}', '*', ':', '?', '#'])
        && !text.chars().any(char::is_whitespace)
}

fn is_identifier(text: &str) -> bool {
    let mut chars = text.bytes();
    chars
        .next()
        .is_some_and(|ch| ch.is_ascii_alphabetic() || ch == b'_')
        && chars.all(|ch| ch.is_ascii_alphanumeric() || ch == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_nested_resources_and_verb_without_decoding_reserved_slashes() {
        let pattern = PathTemplate::parse("/v1/{request.name=projects/*/objects/**}:read").unwrap();
        assert_eq!(pattern.fields().collect::<Vec<_>>(), ["request.name"]);
        assert!(!pattern.matches("/v1/projects/a/objects/a%2Fb"));
        assert_eq!(
            pattern
                .capture_values("/v1/projects/a/objects/a%2Fb/c%20d:read")
                .unwrap(),
            ["projects/a/objects/a%2Fb/c d"]
        );
        assert_eq!(
            pattern
                .capture_values("/v1/projects/a/objects:read")
                .unwrap(),
            ["projects/a/objects"]
        );
        assert_eq!(
            PathTemplate::parse("/v1/{name}")
                .unwrap()
                .capture_values("/v1/a%2Fb")
                .unwrap(),
            ["a/b"]
        );
        assert!(PathTemplate::parse("/v1/{name=**}/invalid").is_err());
    }
}
