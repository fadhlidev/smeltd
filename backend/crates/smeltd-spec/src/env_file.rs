//! Environment files: `env/<name>.yaml`, a flat mapping of variable names to
//! values for one environment (`dev`, `prod`, ...).
//!
//! ```yaml
//! ROWS: 1000
//! TARGET_SCHEMA: staging
//! ```

use std::collections::BTreeMap;

use serde_json::Value;
use smeltd_core::{Diagnostic, Diagnostics, KeyPath};

use crate::vars::is_identifier;

/// Reads an environment file. Every problem is reported with its line.
///
/// # Errors
/// Bad YAML, a root that isn't a mapping, or names that can't be variables.
pub fn parse_env_file(src: &str) -> Result<BTreeMap<String, Value>, Diagnostics> {
    let value: Option<BTreeMap<String, Value>> =
        serde_saphyr::from_str_with_options(src, crate::load::yaml_options()).map_err(|e| {
            let mut d = crate::load::syntax(&e);
            if d.location.line.is_none() {
                d.summary = format!(
                    "An environment file must be a mapping of names to values ({}).",
                    d.summary.trim_end_matches('.')
                );
            }
            Diagnostics::from(d)
        })?;
    let vars = value.unwrap_or_default();
    let mut problems: Diagnostics = vars
        .keys()
        .filter(|k| !is_identifier(k))
        .map(|k| {
            Diagnostic::error(format!(
                "\"{k}\" can't be used as a variable name. Use letters, digits and \"_\", and don't start with a digit."
            ))
            .with_detail(format!("env var `{k}`: name must match [A-Za-z_][A-Za-z0-9_]*"))
            .at_path(KeyPath::root().key(k))
        })
        .collect();
    if problems.is_empty() {
        Ok(vars)
    } else {
        crate::source::fill_locations(src, &mut problems);
        Err(problems)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Values keep their YAML type.
    #[test]
    fn reads_values() {
        let vars = parse_env_file("ROWS: 10\nNAME: x\nON: true\n").expect("ok");
        assert_eq!(vars["ROWS"], json!(10));
        assert_eq!(vars["NAME"], json!("x"));
        assert_eq!(vars["ON"], json!(true));
        assert!(parse_env_file("").expect("empty").is_empty());
    }

    /// Bad names point at their line.
    #[test]
    fn rejects_bad_names() {
        let ds = parse_env_file("OK: 1\nbad-name: 2\n").expect_err("bad");
        let d = ds.first_error().expect("error");
        assert!(
            d.summary.starts_with("\"bad-name\" can't be used"),
            "{}",
            d.summary
        );
        assert_eq!(d.location.line, Some(2));
    }

    /// Syntax errors and non-mapping roots are problems.
    #[test]
    fn rejects_bad_yaml() {
        let d = parse_env_file("A: [1\n").expect_err("syntax");
        assert!(
            d.first_error()
                .expect("e")
                .summary
                .contains("not valid YAML")
        );
        let d = parse_env_file("- 1\n").expect_err("list");
        assert!(d.has_errors());
    }
}
