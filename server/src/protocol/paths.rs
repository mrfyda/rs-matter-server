//! Attribute path parsing.
//!
//! The wire format is `endpoint/cluster/attribute`, where any segment may be
//! `*` for a wildcard. Reads accept wildcards; writes do not, so the two entry
//! points differ only in whether they reject an unresolved segment.

use serde_json::Value;

use super::error::ApiError;
use super::message::Args;

/// A parsed path with each segment still optional.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParsedPath {
    pub endpoint: Option<u16>,
    pub cluster: Option<u32>,
    pub attribute: Option<u32>,
}

/// Render a concrete path back into wire form.
pub fn format_path(endpoint: u16, cluster: u32, attribute: u32) -> String {
    format!("{}/{}/{}", endpoint, cluster, attribute)
}

pub fn parse_path(raw: &str) -> Result<ParsedPath, ApiError> {
    let parts: Vec<&str> = raw.split('/').collect();
    if parts.len() != 3 {
        return Err(ApiError::invalid_args(format!(
            "Invalid attribute path '{}': expected endpoint/cluster/attribute",
            raw
        )));
    }
    let segment = |raw: &str, name: &str, max: u64| -> Result<Option<u64>, ApiError> {
        if raw == "*" {
            return Ok(None);
        }
        let value = raw.parse::<u64>().map_err(|_| {
            ApiError::invalid_args(format!("Invalid {} '{}' in attribute path", name, raw))
        })?;
        if value > max {
            return Err(ApiError::invalid_args(format!(
                "Invalid {} '{}' in attribute path",
                name, raw
            )));
        }
        Ok(Some(value))
    };
    Ok(ParsedPath {
        endpoint: segment(parts[0], "endpoint", u16::MAX as u64)?.map(|v| v as u16),
        cluster: segment(parts[1], "cluster", u32::MAX as u64)?.map(|v| v as u32),
        attribute: segment(parts[2], "attribute", u32::MAX as u64)?.map(|v| v as u32),
    })
}

/// Read the `attribute_path` argument, which is a single path or a list.
pub fn parse_path_arg(args: &Args) -> Result<Vec<ParsedPath>, ApiError> {
    let value = args
        .get("attribute_path")
        .ok_or_else(|| ApiError::invalid_args("Missing attribute_path"))?;
    let paths = match value {
        Value::String(path) => vec![parse_path(path)?],
        Value::Array(items) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .ok_or_else(|| ApiError::invalid_args("attribute_path entries must be strings"))
                    .and_then(parse_path)
            })
            .collect::<Result<Vec<_>, _>>()?,
        _ => {
            return Err(ApiError::invalid_args(
                "attribute_path must be a string or an array of strings",
            ))
        }
    };
    if paths.is_empty() {
        return Err(ApiError::invalid_args(
            "At least one attribute path is required",
        ));
    }
    Ok(paths)
}

/// Writes address exactly one attribute, on one endpoint or on all.
pub fn parse_write_path(args: &Args) -> Result<(Option<u16>, u32, u32), ApiError> {
    let paths = parse_path_arg(args)?;
    if paths.len() != 1 {
        return Err(ApiError::invalid_args(
            "Exactly one attribute path can be written",
        ));
    }
    let path = paths[0];
    match (path.cluster, path.attribute) {
        (Some(cluster), Some(attribute)) => Ok((path.endpoint, cluster, attribute)),
        _ => Err(ApiError::invalid_args(
            "A write supports a wildcard only for the endpoint",
        )),
    }
}

/// What the last part of a path names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Element {
    Attribute,
    Event,
}

/// Parse a path as `read` and `subscribe` take it: every id must be one that
/// Matter can assign (Matter Core § 7.18.2), and the invalid id of its kind is a
/// wildcard too.
pub fn parse_exact_path(raw: &str, element: Element) -> Result<ParsedPath, ApiError> {
    let mut path = parse_path(raw)?;
    path.endpoint = path.endpoint.filter(|id| *id != u16::MAX);
    path.cluster = path.cluster.filter(|id| *id != u32::MAX);
    path.attribute = path.attribute.filter(|id| *id != u32::MAX);
    let assignable = path.cluster.is_none_or(is_cluster_id)
        && path.attribute.is_none_or(|id| match element {
            Element::Attribute => is_attribute_id(id),
            Element::Event => is_vendor_prefix(id >> 16) && id & 0xFFFF <= 0xFF,
        });
    if !assignable {
        return Err(ApiError::invalid_args(format!(
            "The path '{raw}' has an id that is not valid"
        )));
    }
    Ok(path)
}

/// Parse `endpoint/cluster`, both of them numbers.
pub fn parse_cluster_path(raw: &str) -> Result<(u16, u32), ApiError> {
    let path = parse_exact_path(&format!("{raw}/*"), Element::Attribute)?;
    path.endpoint
        .zip(path.cluster)
        .ok_or_else(|| ApiError::invalid_args(format!("The path '{raw}' must name one cluster")))
}

fn is_vendor_prefix(prefix: u32) -> bool {
    prefix <= 0xFFF4
}

fn is_cluster_id(id: u32) -> bool {
    match (id >> 16, id & 0xFFFF) {
        (0, id) => id <= 0x7FFF,
        (prefix, id) => is_vendor_prefix(prefix) && (0xFC00..=0xFFFE).contains(&id),
    }
}

fn is_attribute_id(id: u32) -> bool {
    match (id >> 16, id & 0xFFFF) {
        (0, id) => id <= 0x4FFF || (0xF000..=0xFFFE).contains(&id),
        (prefix, id) => is_vendor_prefix(prefix) && id <= 0x4FFF,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_concrete_and_wildcard_paths() {
        assert_eq!(
            parse_path("1/6/0").unwrap(),
            ParsedPath {
                endpoint: Some(1),
                cluster: Some(6),
                attribute: Some(0)
            }
        );
        let wildcard = parse_path("*/6/*").unwrap();
        assert_eq!(wildcard.endpoint, None);
        assert_eq!(wildcard.cluster, Some(6));
    }

    #[test]
    fn rejects_malformed_paths() {
        assert_eq!(parse_path("1/6").unwrap_err().code.as_i64(), 8);
        assert_eq!(parse_path("a/6/0").unwrap_err().code.as_i64(), 8);
        assert_eq!(parse_path("99999/6/0").unwrap_err().code.as_i64(), 8);
    }

    #[test]
    fn reads_accept_a_list_of_paths() {
        let args = Args::new(json!({ "attribute_path": ["1/6/0", "0/40/1"] }));
        let paths = parse_path_arg(&args).unwrap();
        assert_eq!(paths.len(), 2);
        assert_eq!(paths[1].cluster, Some(40));
    }

    #[test]
    fn writes_take_a_wildcard_for_the_endpoint_alone() {
        let parse = |path| parse_write_path(&Args::new(json!({ "attribute_path": path })));
        assert_eq!(parse("1/6/0").unwrap(), (Some(1), 6, 0));
        assert_eq!(parse("*/6/0").unwrap(), (None, 6, 0));
        for refused in ["1/6/*", "1/*/0"] {
            let error = parse(refused).unwrap_err();
            assert!(error.details.contains("only for the endpoint"));
        }
    }

    #[test]
    fn an_exact_path_has_ids_that_matter_can_assign() {
        let parse = |raw| parse_exact_path(raw, Element::Attribute);
        assert_eq!(parse("1/6/0").unwrap(), parse_path("1/6/0").unwrap());
        let anything = parse_path("*/*/*").unwrap();
        assert_eq!(parse("65535/4294967295/4294967295").unwrap(), anything);
        for good in ["0/40/65533", "1/323615744/0", "1/6/323616768"] {
            assert!(parse(good).is_ok(), "{good}");
        }
        for bad in ["1/32768/0", "1/6/24576", "1/6", "1/x/0", "1/323551232/0"] {
            assert_eq!(parse(bad).unwrap_err().code.as_i64(), 8, "{bad}");
        }
        assert!(parse_exact_path("1/59/255", Element::Event).is_ok());
        assert!(parse_exact_path("1/59/256", Element::Event).is_err());
        assert_eq!(parse_cluster_path("0/40").unwrap(), (0, 40));
        assert!(parse_cluster_path("*/40").is_err());
        assert!(parse_cluster_path("0/40/1").is_err());
    }
}
