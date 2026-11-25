//! Run parameters of a converted file: the ones the source declares, plus
//! every other variable its settings use, so a run can set them and
//! `smeltd validate` knows them.

use std::collections::{BTreeMap, BTreeSet};

use roxmltree::Node;
use serde_json::Value;
use smeltd_core::ValueType;
use smeltd_spec::Param;
use smeltd_spec::vars::{self, Piece, Ref};

use crate::xml;

/// Parameters declared under `<parameters>` of the `<info>` element (or the
/// root, for workflows), names cleaned, defaults kept as text.
pub fn declared(parent: Node<'_, '_>) -> BTreeMap<String, Param> {
    let mut out = BTreeMap::new();
    let Some(list) = xml::child(parent, "parameters") else {
        return out;
    };
    for p in xml::children(list, "parameter") {
        let Some(name) = xml::trimmed(p, "name") else {
            continue;
        };
        let default = xml::text(p, "default_value").map(|d| Value::from(crate::vars::rewrite(d)));
        out.insert(
            crate::vars::clean_name(name),
            Param {
                ty: ValueType::String,
                default,
                required: false,
                description: xml::trimmed(p, "description").map(str::to_owned),
            },
        );
    }
    out
}

/// Adds the name of every `${NAME}` variable used anywhere in `config` to
/// `used`. Secrets and built-ins are not run parameters.
pub fn collect(config: &BTreeMap<String, Value>, used: &mut BTreeSet<String>) {
    for v in config.values() {
        walk(v, used);
    }
}

/// [`collect`] for one value, recursively.
fn walk(v: &Value, used: &mut BTreeSet<String>) {
    match v {
        Value::String(s) => {
            let Ok(pieces) = vars::parse(s) else {
                return;
            };
            for p in pieces {
                if let Piece::Ref(Ref::Var(n)) = p
                    && vars::is_identifier(n)
                    && !vars::BUILTINS.contains(&n)
                {
                    used.insert(n.to_owned());
                }
            }
        }
        Value::Array(a) => a.iter().for_each(|x| walk(x, used)),
        Value::Object(o) => o.values().for_each(|x| walk(x, used)),
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// `declared` plus an optional text parameter for every used name that is
/// not declared.
pub fn merge(
    mut declared: BTreeMap<String, Param>,
    used: &BTreeSet<String>,
) -> BTreeMap<String, Param> {
    for name in used {
        declared.entry(name.clone()).or_insert_with(|| Param {
            ty: ValueType::String,
            default: None,
            required: false,
            description: Some(
                "Used by the imported file. Set it per run or in the environment file.".to_owned(),
            ),
        });
    }
    declared
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Declarations keep defaults and descriptions; names are cleaned.
    #[test]
    fn reads_declarations() {
        let doc = crate::xml::parse(
            "t",
            "<info><parameters>\
             <parameter><name>in.dir</name><default_value>%%HOME%%/x</default_value><description>d</description></parameter>\
             <parameter><name>N</name></parameter>\
             <parameter><default_value>lost</default_value></parameter>\
             </parameters></info>",
        )
        .expect("xml");
        let p = declared(doc.root_element());
        assert_eq!(p.len(), 2);
        assert_eq!(p["in_dir"].default, Some(json!("${HOME}/x")));
        assert_eq!(p["in_dir"].description.as_deref(), Some("d"));
        assert_eq!(p["N"].default, None);
        let doc = crate::xml::parse("t", "<info/>").expect("xml");
        assert!(declared(doc.root_element()).is_empty());
    }

    /// Variables are found anywhere; secrets, built-ins and bad text aren't.
    #[test]
    fn collects_and_merges() {
        let config: BTreeMap<String, Value> = serde_json::from_value(json!({
            "a": "${X} and ${run.id} ${today}",
            "b": [{ "c": "${Y}" }, 1, null, true],
            "s": "${secret:PW}",
            "bad": "${",
        }))
        .expect("config");
        let mut used = BTreeSet::new();
        collect(&config, &mut used);
        assert_eq!(used.iter().collect::<Vec<_>>(), ["X", "Y"]);
        let mut declared = BTreeMap::new();
        declared.insert(
            "X".to_owned(),
            Param {
                ty: ValueType::String,
                default: Some(json!("1")),
                required: false,
                description: None,
            },
        );
        let all = merge(declared, &used);
        assert_eq!(all["X"].default, Some(json!("1")));
        assert!(all["Y"].description.is_some());
        assert!(!all["Y"].required);
    }
}
