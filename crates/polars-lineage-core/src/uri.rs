//! Dataset naming conventions from <https://openlineage.io/docs/spec/naming/>.

use percent_encoding::percent_decode_str;
use url::Url;

use crate::model::DatasetId;

/// Resolve a dataset URI. Explicit namespaces override the derived namespace.
/// Without a URI, the caller's logical name identifies an in-memory dataset.
/// Relative filesystem paths stay relative so identity is independent of the working directory.
pub fn parse_dataset_uri(
    uri: Option<&str>,
    fallback_name: &str,
    explicit_namespace: Option<&str>,
) -> DatasetId {
    let (namespace, name) = match uri.filter(|uri| !uri.is_empty()) {
        Some(uri) => {
            if let Some((scheme, _)) = uri
                .split_once("://")
                .filter(|(scheme, _)| is_scheme(scheme))
            {
                // A malformed URI may still contain credentials.
                Url::parse(uri).map_or_else(
                    |_| (scheme.to_ascii_lowercase(), fallback_name.into()),
                    |url| from_url(&url, uri),
                )
            } else {
                match Url::parse(uri) {
                    Ok(url) if url.scheme() == "file" => from_url(&url, uri),
                    _ => ("file".into(), uri.into()),
                }
            }
        }
        None => ("polars://memory".into(), fallback_name.into()),
    };
    DatasetId {
        namespace: explicit_namespace.map_or(namespace, str::to_owned),
        name: if name.is_empty() {
            fallback_name.into()
        } else {
            name
        },
    }
}

pub(crate) fn parse_polars_path(path: &str, fallback_name: &str) -> DatasetId {
    if let Some((scheme, rest)) = path.split_once("://") {
        if scheme.eq_ignore_ascii_case("file") {
            // Expanded scan paths and sink targets carry literal filesystem characters.
            let escaped = rest
                .replace('%', "%25")
                .replace('#', "%23")
                .replace('?', "%3F")
                .replace(' ', "%20")
                .replace('\n', "%0A")
                .replace('\r', "%0D")
                .replace('\t', "%09");
            #[cfg(not(windows))]
            let escaped = escaped.replace('\\', "%5C");
            return parse_dataset_uri(Some(&format!("{scheme}://{escaped}")), fallback_name, None);
        }
    }
    parse_dataset_uri(Some(path), fallback_name, None)
}

fn is_scheme(scheme: &str) -> bool {
    let mut bytes = scheme.bytes();
    bytes
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic())
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'))
}

fn from_url(url: &Url, raw: &str) -> (String, String) {
    let scheme = url.scheme();
    let host = url.host_str().unwrap_or_default();
    let authority = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    let namespace = format!("{scheme}://{authority}");
    // An object key can contain dot segments; URL normalization would change its identity.
    let object_key = || {
        raw.split_once("://")
            .and_then(|(_, rest)| rest.split(['?', '#']).next()?.split_once('/'))
            .map_or("", |(_, key)| key)
            .to_owned()
    };
    let dotted_path = || url.path().trim_matches('/').replace('/', ".");
    match scheme {
        "file" if host.is_empty() => (
            "file".into(),
            decode_file_path(url.path()).unwrap_or_else(|| url.path().to_owned()),
        ),
        "s3" | "gs" => (namespace, object_key()),
        "http" | "https" => (
            namespace,
            match url.path() {
                path if path.bytes().all(|b| b == b'/') => path,
                path => path.strip_prefix('/').unwrap_or(path),
            }
            .to_owned(),
        ),
        "abfs" | "abfss" if !url.username().is_empty() => (
            format!("{scheme}://{}@{authority}", url.username()),
            object_key(),
        ),
        "abfs" | "abfss" => (namespace, object_key()),
        "postgres" | "postgresql" | "mysql" => {
            let (scheme, default_port) = if scheme == "mysql" {
                ("mysql", 3306)
            } else {
                ("postgres", 5432)
            };
            let port = url.port().unwrap_or(default_port);
            (format!("{scheme}://{host}:{port}"), dotted_path())
        }
        "snowflake" => (namespace, dotted_path()),
        "bigquery" => {
            let name = [host, &dotted_path()]
                .into_iter()
                .filter(|part| !part.is_empty())
                .collect::<Vec<_>>()
                .join(".");
            ("bigquery".into(), name)
        }
        _ => (namespace, url.path().to_owned()),
    }
}

// Local scan URIs can contain literal query and fragment delimiters. Callers
// pass the path component under their own URI syntax, then share this decoding.
pub fn decode_file_path(path: &str) -> Option<String> {
    let path = percent_decode_str(path).decode_utf8().ok()?;
    if path.contains('\0') {
        return None;
    }
    #[cfg(windows)]
    if matches!(path.as_bytes(), [b'/', drive, b':', rest @ ..]
        if drive.is_ascii_alphabetic() && (rest.is_empty() || rest.starts_with(b"/")))
    {
        return Some(if path.len() == 3 {
            format!("{}\\", &path[1..])
        } else {
            path[1..].replace('/', "\\")
        });
    }
    Some(path.into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_preserves_path_slashes() {
        for (url, name) in [
            ("http://example.com/a//b/", "a//b/"),
            ("https://example.com//a/", "/a/"),
            ("https://example.com/", "/"),
            ("https://example.com//", "//"),
        ] {
            assert_eq!(parse_dataset_uri(Some(url), "unknown", None).name, name);
        }
    }
}
