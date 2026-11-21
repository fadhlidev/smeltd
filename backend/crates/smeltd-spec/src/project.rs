//! Project file: `smeltd.yaml` at the root of a project folder. It names the
//! project; `pipelines/`, `workflows/`, `connections/` and `env/` sit next
//! to it.
//!
//! ```yaml
//! name: shop
//! description: Nightly loads of the shop database
//! ```
//!
//! The file is optional: a folder without one is a project named after the
//! folder.

use serde::Deserialize;
use smeltd_core::Diagnostics;

/// Name of the project file inside a project folder.
pub const FILE: &str = "smeltd.yaml";

/// What `smeltd.yaml` says about the project.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectFile {
    /// Project name shown in Studio; the folder name when missing.
    pub name: Option<String>,
    /// One line about what the project holds.
    pub description: Option<String>,
}

/// Reads a project file. An empty file is a project with no name set.
/// Problems carry their line when the YAML tells it.
///
/// # Errors
/// Bad YAML, a root that isn't a mapping, unknown keys or values of the
/// wrong type.
pub fn parse_project_file(src: &str) -> Result<ProjectFile, Diagnostics> {
    let value: Option<serde_value::Value> =
        serde_saphyr::from_str_with_options(src, crate::load::yaml_options())
            .map_err(|e| Diagnostics::from(crate::load::syntax(&e)))?;
    let Some(value) = value else {
        return Ok(ProjectFile::default());
    };
    crate::shape::deserialize(value).map_err(|d| {
        let mut ds = Diagnostics::from(d);
        crate::source::fill_locations(src, &mut ds);
        ds
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Name and description are read; an empty file sets neither.
    #[test]
    fn reads_fields() {
        let p = parse_project_file("name: shop\ndescription: loads\n").expect("ok");
        assert_eq!(p.name.as_deref(), Some("shop"));
        assert_eq!(p.description.as_deref(), Some("loads"));
        assert_eq!(
            parse_project_file("").expect("empty"),
            ProjectFile::default()
        );
        assert_eq!(
            parse_project_file("# only a comment\n").expect("comment"),
            ProjectFile::default()
        );
    }

    /// Typos and wrong types point at their line.
    #[test]
    fn rejects_bad_keys() {
        let ds = parse_project_file("name: shop\nnmae: x\n").expect_err("typo");
        let d = ds.first_error().expect("error");
        assert_eq!(d.location.line, Some(2), "{d:?}");
        let ds = parse_project_file("name: [1]\n").expect_err("type");
        assert_eq!(
            ds.first_error()
                .expect("e")
                .location
                .path
                .as_ref()
                .map(ToString::to_string),
            Some("name".to_owned())
        );
    }

    /// Syntax errors and non-mapping roots are problems.
    #[test]
    fn rejects_bad_yaml() {
        let ds = parse_project_file("name: [x\n").expect_err("syntax");
        assert!(
            ds.first_error()
                .expect("e")
                .summary
                .contains("not valid YAML")
        );
        assert!(parse_project_file("- a\n").expect_err("list").has_errors());
    }
}
