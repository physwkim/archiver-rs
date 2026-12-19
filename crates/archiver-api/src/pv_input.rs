//! Bulk PV input parsing utilities.
//!
//! Parses PV lists from POST bodies: JSON arrays or newline-delimited text.
//! Compatible with Java EPICS Archiver Appliance bulk endpoints.

use std::collections::HashSet;

use axum::body::Bytes;
use axum::extract::FromRequest;
use axum::http::{Request, header};

use crate::errors::ApiError;

/// Parse a PV list from a string body.
///
/// Tries JSON array first (`["PV:A", "PV:B"]`), falls back to newline-delimited.
/// Trims whitespace, removes empty lines, normalizes each name (strips
/// `ca://`/`pva://` prefixes and trailing `.VAL` per Java archiver
/// convention), and deduplicates (preserving order). Normalizing before
/// dedup means `PV:A` and `PV:A.VAL` collapse to one entry.
pub fn parse_pv_list(body: &str) -> Vec<String> {
    parse_archive_pv_list(body)
        .into_iter()
        .map(|s| archiver_core::registry::normalize_pv_name(&s).to_string())
        .collect()
}

/// As [`parse_pv_list`], but each name keeps the `ca://`/`pva://`
/// prefix that names its archive protocol.
pub fn parse_archive_pv_list(body: &str) -> Vec<String> {
    // Deduplicate by the normalized name while preserving order.
    let mut seen = HashSet::new();
    listed(body)
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| {
            let name = archiver_core::registry::normalize_pv_name(s);
            !name.is_empty() && seen.insert(name.to_string())
        })
        .collect()
}

/// The entries of a body: a JSON array, else its lines.
fn listed(body: &str) -> Vec<String> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    match serde_json::from_str::<Vec<String>>(trimmed) {
        Ok(arr) => arr,
        Err(_) => trimmed.lines().map(|l| l.to_string()).collect(),
    }
}

/// Axum extractor that parses a bulk PV list from the request body.
///
/// - `application/json` content type → JSON array
/// - `text/plain` or other → newline-delimited
pub struct PvListInput(pub Vec<String>);

/// As [`PvListInput`], but each name as the client wrote it: an answer
/// keyed by name is keyed by the name requested, as Java keys it.
pub struct RequestedPvList(pub Vec<String>);

/// A bulk body's names, trimmed and in order, with none that normalizes
/// to nothing.
async fn listed_names<S: Send + Sync>(
    req: Request<axum::body::Body>,
    state: &S,
) -> Result<Vec<String>, ApiError> {
    let content_type = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_lowercase();

    let bytes = Bytes::from_request(req, state)
        .await
        .map_err(|e| ApiError::BadRequest(e.to_string()))?;

    let body = String::from_utf8(bytes.to_vec())
        .map_err(|_| ApiError::BadRequest("Invalid UTF-8 body".to_string()))?;

    let names = if content_type.contains("application/json") {
        serde_json::from_str::<Vec<String>>(&body)
            .map_err(|e| ApiError::BadRequest(format!("Invalid JSON array: {e}")))?
    } else {
        listed(&body)
    };
    Ok(names
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !archiver_core::registry::normalize_pv_name(s).is_empty())
        .collect())
}

impl<S> FromRequest<S> for PvListInput
where
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request(
        req: Request<axum::body::Body>,
        state: &S,
    ) -> Result<Self, Self::Rejection> {
        let mut seen = HashSet::new();
        Ok(PvListInput(
            listed_names(req, state)
                .await?
                .into_iter()
                .map(|s| archiver_core::registry::normalize_pv_name(&s).to_string())
                .filter(|s| seen.insert(s.clone()))
                .collect(),
        ))
    }
}

impl<S> FromRequest<S> for RequestedPvList
where
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request(
        req: Request<axum::body::Body>,
        state: &S,
    ) -> Result<Self, Self::Rejection> {
        let mut seen = HashSet::new();
        Ok(RequestedPvList(
            listed_names(req, state)
                .await?
                .into_iter()
                .filter(|s| seen.insert(s.clone()))
                .collect(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_json_array() {
        let input = r#"["PV:A", "PV:B", "PV:C"]"#;
        let result = parse_pv_list(input);
        assert_eq!(result, vec!["PV:A", "PV:B", "PV:C"]);
    }

    #[test]
    fn test_newline_delimited() {
        let input = "PV:A\nPV:B\nPV:C";
        let result = parse_pv_list(input);
        assert_eq!(result, vec!["PV:A", "PV:B", "PV:C"]);
    }

    #[test]
    fn test_whitespace_and_empty_lines() {
        let input = "  PV:A  \n\n  PV:B  \n  \n  PV:C  \n";
        let result = parse_pv_list(input);
        assert_eq!(result, vec!["PV:A", "PV:B", "PV:C"]);
    }

    #[test]
    fn test_deduplication() {
        let input = "PV:A\nPV:B\nPV:A\nPV:C\nPV:B";
        let result = parse_pv_list(input);
        assert_eq!(result, vec!["PV:A", "PV:B", "PV:C"]);
    }

    #[test]
    fn test_json_deduplication() {
        let input = r#"["PV:A", "PV:B", "PV:A"]"#;
        let result = parse_pv_list(input);
        assert_eq!(result, vec!["PV:A", "PV:B"]);
    }

    #[test]
    fn test_empty_input() {
        assert!(parse_pv_list("").is_empty());
        assert!(parse_pv_list("   ").is_empty());
        assert!(parse_pv_list("\n\n").is_empty());
    }

    #[test]
    fn test_single_pv() {
        let result = parse_pv_list("PV:Single");
        assert_eq!(result, vec!["PV:Single"]);
    }

    #[test]
    fn an_archive_list_keeps_the_protocol_prefix() {
        let input = "pva://PV:A\nPV:A.VAL\nca://PV:B";
        assert_eq!(
            parse_archive_pv_list(input),
            vec!["pva://PV:A", "ca://PV:B"]
        );
        assert_eq!(parse_pv_list(input), vec!["PV:A", "PV:B"]);
    }

    #[test]
    fn test_json_with_whitespace() {
        let input = r#"  ["PV:A", " PV:B "]  "#;
        let result = parse_pv_list(input);
        assert_eq!(result, vec!["PV:A", "PV:B"]);
    }
}
