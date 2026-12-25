//! The version of dms the kernel names (`GET /v1/modules`), and its order
//! (semantic versions: a release after its pre-releases).

use serde_json::Value;
use std::cmp::Ordering;

/// The first dms whose `finishUnpack` takes archives of many parts within
/// the kernel's `module.timeout` (D-27); older ones get at most
/// [`OLD_DMS_MAX_PARTS`] parts per archive.
pub const MANY_PARTS_DMS: &str = "0.7.0-alpha.11";
/// The parts per archive dms asks for before [`MANY_PARTS_DMS`].
pub const OLD_DMS_MAX_PARTS: usize = 1000;

type Version = ((u64, u64, u64), Vec<String>);

/// A version text as `major.minor.patch` and its pre-release identifiers
/// (`v` and a build suffix ignored).
pub fn parse(v: &str) -> Option<Version> {
    let v = v.trim().trim_start_matches('v').split('+').next()?;
    let (core, pre) = match v.split_once('-') {
        Some((c, p)) => (c, p.split('.').map(String::from).collect()),
        None => (v, Vec::new()),
    };
    let mut it = core.split('.').map(|p| p.parse::<u64>().ok());
    Some(((it.next()??, it.next().flatten().unwrap_or(0), it.next().flatten().unwrap_or(0)), pre))
}

/// Semantic-version order: a release after its pre-releases, numeric
/// identifiers by number and before alphanumeric ones.
pub fn cmp(a: &Version, b: &Version) -> Ordering {
    a.0.cmp(&b.0).then_with(|| match (a.1.is_empty(), b.1.is_empty()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => {
            for (x, y) in a.1.iter().zip(&b.1) {
                let o = match (x.parse::<u64>(), y.parse::<u64>()) {
                    (Ok(m), Ok(n)) => m.cmp(&n),
                    (Ok(_), Err(_)) => Ordering::Less,
                    (Err(_), Ok(_)) => Ordering::Greater,
                    (Err(_), Err(_)) => x.cmp(y),
                };
                if o != Ordering::Equal {
                    return o;
                }
            }
            a.1.len().cmp(&b.1.len())
        }
    })
}

/// Whether version text `v` is `min` or later (false for no version).
pub fn at_least(v: &str, min: &str) -> bool {
    match (parse(v), parse(min)) {
        (Some(a), Some(b)) => cmp(&a, &b).is_ge(),
        _ => false,
    }
}

/// The version dms names in `GET /v1/modules` (a list, or one under
/// `modules` or `items`); `Err` with why there is none.
pub fn of_dms(modules: &Value) -> Result<String, String> {
    let list = modules.as_array().or_else(|| modules["modules"].as_array()).or_else(|| modules["items"].as_array());
    let Some(dms) = list.into_iter().flatten().find(|m| m["name"].as_str() == Some("dms")) else {
        return Err("dms is not listed".into());
    };
    match dms["version"].as_str() {
        Some(v) if parse(v).is_some() => Ok(v.to_string()),
        v => Err(format!("dms names no version ({v:?})")),
    }
}

/// The parts per archive the unpacker takes when nothing is set: dms older
/// than [`MANY_PARTS_DMS`] (or not known) [`OLD_DMS_MAX_PARTS`], else no
/// limit of its own.
pub fn default_max_parts(dms: Option<&str>) -> Option<usize> {
    match dms {
        Some(v) if at_least(v, MANY_PARTS_DMS) => None,
        _ => Some(OLD_DMS_MAX_PARTS),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn versions_in_order_and_the_default_limit_of_parts() {
        for (a, b) in [("0.7.0-alpha.9", "0.7.0-alpha.10"), ("0.7.0-alpha", "0.7.0-alpha.1"), ("0.7.0-alpha.11", "0.7.0-beta.1"), ("0.7.0-beta.1", "0.7.0"), ("0.7.0", "v0.7.1"), ("0.6.99", "0.7.0-alpha.1")] {
            assert!(cmp(&parse(a).unwrap(), &parse(b).unwrap()).is_lt(), "{a} < {b}");
        }
        assert!(at_least("0.8.1+build.3", "0.7.0-alpha.11") && !at_least("x", "0.7.0"));
        assert_eq!(of_dms(&json!([{"name": "dms", "version": "0.7.0-alpha.10"}])), Ok("0.7.0-alpha.10".into()));
        assert_eq!(of_dms(&json!({"modules": [{"name": "base"}, {"name": "dms", "version": "0.8.1"}]})), Ok("0.8.1".into()));
        assert!(of_dms(&json!([{"name": "mail", "version": "0.16.0"}])).is_err() && of_dms(&json!([{"name": "dms"}])).is_err());
        assert_eq!(default_max_parts(Some("0.7.0-alpha.10")), Some(OLD_DMS_MAX_PARTS));
        assert_eq!(default_max_parts(None), Some(OLD_DMS_MAX_PARTS));
        assert_eq!(default_max_parts(Some("0.7.0-alpha.11")), None);
        assert_eq!(default_max_parts(Some("0.7.0")), None);
    }
}
