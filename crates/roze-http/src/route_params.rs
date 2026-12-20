use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RouteParams(Arc<RouteParamsInner>);

#[derive(Debug, PartialEq, Eq)]
enum RouteParamsInner {
    Params(Vec<(String, String)>),
    InvalidUtf8(String),
}

impl Default for RouteParams {
    fn default() -> Self {
        static EMPTY: std::sync::LazyLock<RouteParams> = std::sync::LazyLock::new(|| {
            RouteParams(Arc::new(RouteParamsInner::Params(Vec::new())))
        });
        EMPTY.clone()
    }
}

impl RouteParams {
    pub(crate) fn from_pairs<I, K, V>(pairs: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let params = pairs
            .into_iter()
            .map(|(key, value)| Ok((decode(key.as_ref())?, decode(value.as_ref())?)))
            .collect::<Result<Vec<_>, _>>();

        match params {
            Ok(params) if params.is_empty() => Self::default(),
            Ok(params) => Self(Arc::new(RouteParamsInner::Params(params))),
            Err(error) => Self(Arc::new(RouteParamsInner::InvalidUtf8(error))),
        }
    }

    pub(crate) fn validate(&self) -> Result<(), roze_error::RozeError> {
        match self.0.as_ref() {
            RouteParamsInner::Params(_) => Ok(()),
            RouteParamsInner::InvalidUtf8(error) => {
                Err(roze_error::RozeError::BadRequest(error.clone()))
            }
        }
    }

    pub(crate) fn get(&self, name: &str) -> Option<&str> {
        self.params()
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.params()
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.params().is_empty()
    }

    fn params(&self) -> &[(String, String)] {
        match self.0.as_ref() {
            RouteParamsInner::Params(params) => params,
            RouteParamsInner::InvalidUtf8(_) => &[],
        }
    }

    #[cfg(test)]
    pub(crate) fn shares_storage_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

fn decode(raw: &str) -> Result<String, String> {
    if !raw.as_bytes().contains(&b'%') {
        return Ok(raw.to_owned());
    }
    percent_encoding::percent_decode_str(raw)
        .decode_utf8()
        .map(|value| value.into_owned())
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_routes_share_storage_and_borrowed_params_decode_once() {
        let empty = RouteParams::from_pairs(std::iter::empty::<(&str, &str)>());
        assert!(empty.shares_storage_with(&RouteParams::default()));
        let params = RouteParams::from_pairs([("%69d", "a%252Fb+c"), ("name", "中文")]);
        assert_eq!(params.get("id"), Some("a%2Fb+c"));
        assert_eq!(params.get("name"), Some("中文"));
        assert!(RouteParams::from_pairs([("id", "%FF")]).validate().is_err());
        assert!(RouteParams::from_pairs([("%FF", "ok")]).validate().is_err());
    }
}
