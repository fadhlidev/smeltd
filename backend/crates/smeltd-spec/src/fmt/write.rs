//! Writes a [`Definition`] as YAML text in the canonical form `smeltd fmt`
//! gives, for code that builds definitions (the importer, injected
//! templates) rather than editing a file.

use serde_json::Value;
use smeltd_core::Diagnostic;

use crate::model::Definition;

/// The YAML text of `def`, formatted like `smeltd fmt` does.
///
/// # Errors
/// A [`Diagnostic`] when serialising or formatting fails (a bug: every
/// definition can be written).
pub fn to_yaml(def: &Definition) -> Result<String, Diagnostic> {
    let fail = |detail: String| {
        Diagnostic::error("The definition could not be written as YAML.").with_detail(detail)
    };
    let mut value = serde_json::to_value(def).map_err(|e| fail(e.to_string()))?;
    tidy(&mut value);
    let raw = serde_saphyr::to_string(&value).map_err(|e| fail(e.to_string()))?;
    super::format(&raw).map_err(|d| fail(d.detail.unwrap_or(d.summary)))
}

/// Leaves out what a person wouldn't write: `kind: main` on links (the
/// default) and `.0` on whole-number canvas positions.
fn tidy(v: &mut Value) {
    let Some(root) = v.as_object_mut() else {
        return;
    };
    if let Some(Value::Array(links)) = root.get_mut("links") {
        for l in links.iter_mut().filter_map(Value::as_object_mut) {
            if l.get("kind").and_then(Value::as_str) == Some("main") {
                l.remove("kind");
            }
        }
    }
    if let Some(Value::Object(layout)) = root.get_mut("layout") {
        layout.values_mut().for_each(whole_numbers);
    }
    if let Some(Value::Array(notes)) = root.get_mut("notes") {
        for n in notes.iter_mut().filter_map(Value::as_object_mut) {
            if let Some(at) = n.get_mut("at") {
                whole_numbers(at);
            }
        }
    }
}

/// Every float in the list `v` that is a whole number, written without `.0`.
fn whole_numbers(v: &mut Value) {
    let Value::Array(xs) = v else {
        return;
    };
    for x in xs {
        if let Some(f) = x.as_f64()
            && f.fract() == 0.0
            && f.abs() < 1e15
        {
            // Exact: whole and far inside the i64 range.
            #[allow(clippy::cast_possible_truncation)]
            let n = f as i64;
            *x = Value::from(n);
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::model::Pipeline;

    /// A minimal pipeline writes in canonical key order and reads back.
    #[test]
    fn writes_canonical_yaml() {
        let p = Pipeline {
            api_version: crate::API_VERSION.to_owned(),
            name: "x: y".to_owned(),
            description: None,
            tags: vec![],
            params: Default::default(),
            timeout: None,
            execution_mode: Default::default(),
            nodes: vec![],
            links: vec![],
            layout: Default::default(),
            notes: vec![],
        };
        let y = to_yaml(&Definition::Pipeline(p)).expect("yaml");
        assert!(
            y.starts_with("apiVersion: smeltd/v1\nkind: Pipeline\nname: "),
            "{y}"
        );
        assert!(matches!(
            Definition::parse(&y),
            Ok(Definition::Pipeline(p)) if p.name == "x: y"
        ));
    }

    /// Default link kinds go, error kinds stay; whole positions lose `.0`.
    #[test]
    fn tidies() {
        let mut v = json!({
            "links": [{ "kind": "main" }, { "kind": "error" }, 3],
            "layout": { "a": [1.0, 2.5], "b": [1e20, -4.0], "c": "x" },
            "notes": [{ "at": [3.0, 4.0] }, { "text": "t" }, 1],
        });
        tidy(&mut v);
        assert_eq!(
            v,
            json!({
                "links": [{}, { "kind": "error" }, 3],
                "layout": { "a": [1, 2.5], "b": [1e20, -4], "c": "x" },
                "notes": [{ "at": [3, 4] }, { "text": "t" }, 1],
            })
        );
        let mut s = json!("x");
        tidy(&mut s);
        assert_eq!(s, json!("x"));
    }
}
