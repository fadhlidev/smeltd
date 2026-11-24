//! Reading a small project YAML file (a schedule, a project file, ...) into
//! a typed value, with every problem pointing at its line.
//!
//! Same two stages as definitions (see [`crate::load`]): `serde-saphyr`
//! reads the text with the loader's options, then [`crate::shape`] fits it
//! to the type so a mismatch keeps its key path, and [`crate::source`]
//! turns that path into a line.

use serde::de::DeserializeOwned;
use smeltd_core::Diagnostics;

/// Reads the YAML document `src` as `T`; `Ok(None)` when it holds nothing
/// (empty or only comments).
///
/// # Errors
/// Bad YAML, or a document that doesn't fit `T` (unknown keys when `T`
/// denies them, wrong types), with line and column.
pub fn read_document<T: DeserializeOwned>(src: &str) -> Result<Option<T>, Diagnostics> {
    let value: Option<serde_value::Value> =
        serde_saphyr::from_str_with_options(src, crate::load::yaml_options())
            .map_err(|e| Diagnostics::from(crate::load::syntax(&e)))?;
    let Some(value) = value else {
        return Ok(None);
    };
    crate::shape::deserialize(value).map(Some).map_err(|d| {
        let mut ds = Diagnostics::from(d);
        crate::source::fill_locations(src, &mut ds);
        ds
    })
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;

    /// A small strict document type for the tests.
    #[derive(Debug, PartialEq, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Doc {
        /// A required text.
        name: String,
        /// An optional number.
        #[serde(default)]
        size: Option<u32>,
    }

    /// Fitting documents are read; empty ones are `None`.
    #[test]
    fn reads_documents() {
        let d: Option<Doc> = read_document("name: a\nsize: 3\n").expect("ok");
        assert_eq!(
            d,
            Some(Doc {
                name: "a".into(),
                size: Some(3)
            })
        );
        assert_eq!(read_document::<Doc>("").expect("empty"), None);
        assert_eq!(read_document::<Doc>("# note\n").expect("comment"), None);
    }

    /// Typos and wrong types carry their line and key.
    #[test]
    fn mismatches_point_at_lines() {
        let ds = read_document::<Doc>("name: a\nsiez: 3\n").expect_err("typo");
        assert_eq!(ds.first_error().expect("e").location.line, Some(2));
        let ds = read_document::<Doc>("name: a\nsize: big\n").expect_err("type");
        let d = ds.first_error().expect("e");
        assert_eq!(d.location.line, Some(2));
        assert_eq!(
            d.location.path.as_ref().map(ToString::to_string),
            Some("size".to_owned())
        );
    }

    /// Broken YAML is a syntax problem with a position.
    #[test]
    fn syntax_errors_have_lines() {
        let ds = read_document::<Doc>("name: [a\n").expect_err("syntax");
        let d = ds.first_error().expect("e");
        assert!(d.summary.contains("not valid YAML"), "{}", d.summary);
        assert!(read_document::<Doc>("just text\n").is_err());
    }
}
