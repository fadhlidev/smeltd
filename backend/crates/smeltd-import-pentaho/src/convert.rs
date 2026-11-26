//! What every node and task converter works with: the source step element,
//! the config being built, and the findings (dropped or changed settings)
//! that end up in the report under that step.

use std::collections::BTreeMap;

use roxmltree::Node;
use serde_json::Value;

use crate::report::{Code, Level};
use crate::xml;

/// Settings of the node or task being built, written as its YAML keys.
pub type Config = BTreeMap<String, Value>;

/// Something a converter wants the user to know about one step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Finding {
    /// How much it matters.
    pub level: Level,
    /// What happened.
    pub code: Code,
    /// One plain sentence.
    pub message: String,
    /// Raw source value or other detail.
    pub detail: Option<String>,
}

/// One step being converted.
#[derive(Debug)]
pub struct Ctx<'a, 'i> {
    /// The `<step>` / `<entry>` element.
    pub node: Node<'a, 'i>,
    /// Config built so far.
    pub config: Config,
    /// Output port per target step name, for steps whose targets are chosen
    /// in their settings (e.g. true/false targets of a filter).
    pub ports: BTreeMap<String, String>,
    /// Named input per source step name, for steps that read side streams
    /// (e.g. the lookup records of a stream lookup).
    pub inputs: BTreeMap<String, String>,
    /// Output port of links to target steps not named in [`Ctx::ports`].
    pub default_port: Option<String>,
    /// Why the step can't be converted after all; it becomes a placeholder.
    pub abandoned: Option<String>,
    /// What the user should know.
    pub findings: Vec<Finding>,
    /// Workflow tasks only: run once per record of the previous result.
    pub each_record: bool,
    /// The type the step becomes instead of its mapping row's, for source
    /// types that cover several (e.g. a begin marker or a no-op).
    pub retype: Option<&'static str>,
}

impl<'a, 'i> Ctx<'a, 'i> {
    /// A fresh context for the element `node`.
    pub fn new(node: Node<'a, 'i>) -> Self {
        Self {
            node,
            config: Config::new(),
            ports: BTreeMap::new(),
            inputs: BTreeMap::new(),
            default_port: None,
            abandoned: None,
            findings: Vec::new(),
            each_record: false,
            retype: None,
        }
    }

    /// Text of the child element `name` as written.
    pub fn text(&self, name: &str) -> Option<&'a str> {
        xml::text(self.node, name)
    }

    /// Trimmed text of the child element `name`.
    pub fn trimmed(&self, name: &str) -> Option<&'a str> {
        xml::trimmed(self.node, name)
    }

    /// Yes/no child element `name`.
    pub fn flag(&self, name: &str) -> bool {
        xml::flag(self.node, name)
    }

    /// Yes/no child element `name` written `Y` or `T` (some settings use
    /// true/false letters).
    pub fn yes(&self, name: &str) -> bool {
        self.trimmed(name)
            .is_some_and(|t| t.eq_ignore_ascii_case("y") || t.eq_ignore_ascii_case("t"))
    }

    /// Sets `key` to `value`.
    pub fn set(&mut self, key: &str, value: impl Into<Value>) {
        self.config.insert(key.to_owned(), value.into());
    }

    /// Text of `name` as written, with variable references in Smeltd form.
    pub fn string(&self, name: &str) -> Option<String> {
        self.text(name).map(crate::vars::rewrite)
    }

    /// Sets `key` to the text of `name` (references rewritten) when it has one.
    pub fn copy_text(&mut self, name: &str, key: &str) {
        if let Some(t) = self.string(name) {
            self.set(key, t);
        }
    }

    /// Records that `setting` has no counterpart and was left out.
    pub fn dropped(&mut self, setting: &str, why: &str) {
        self.findings.push(Finding {
            level: Level::Warning,
            code: Code::DroppedSetting,
            message: format!("Setting \"{setting}\" was left out: {why}"),
            detail: None,
        });
    }

    /// Records that `setting` was changed to the closest supported value.
    pub fn changed(&mut self, setting: &str, why: &str, raw: Option<&str>) {
        self.findings.push(Finding {
            level: Level::Warning,
            code: Code::ChangedSetting,
            message: format!("Setting \"{setting}\" was changed: {why}"),
            detail: raw.map(|r| format!("source value: {r}")),
        });
    }

    /// Gives up on this step: its settings can't be expressed, so it becomes
    /// a placeholder. `why` finishes the sentence "Became a placeholder: ".
    pub fn give_up(&mut self, why: &str) {
        self.abandoned = Some(why.to_owned());
    }

    /// Whole number from `name`, or the text itself when it holds a
    /// `${...}` reference resolved at run time. Anything else is reported
    /// and `None`.
    pub fn whole(&mut self, name: &str) -> Option<Value> {
        let t = self.trimmed(name)?;
        if let Ok(n) = t.parse::<i64>() {
            return Some(n.into());
        }
        if t.contains("${") || t.contains("%%") {
            return Some(crate::vars::rewrite(t).into());
        }
        self.changed(name, "it is not a whole number", Some(t));
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Lookups, setters and findings on a small element.
    #[test]
    fn builds_config_and_findings() {
        let doc = crate::xml::parse(
            "t",
            "<step><a> x </a><r>%%R%%/a</r><b>Y</b><n>4</n><v>${N}</v><w>%%M%%</w><z>q</z><t>t</t></step>",
        )
        .expect("xml");
        let mut c = Ctx::new(doc.root_element());
        assert_eq!(c.text("a"), Some(" x "));
        assert_eq!(c.trimmed("a"), Some("x"));
        assert!(c.flag("b"));
        assert!(c.yes("b"));
        assert!(!c.yes("a"));
        assert!(c.yes("t"));
        assert!(!c.each_record);
        assert_eq!(c.retype, None);
        c.copy_text("a", "a");
        c.copy_text("missing", "m");
        c.copy_text("r", "r");
        assert_eq!(c.string("r").as_deref(), Some("${R}/a"));
        assert_eq!(c.config.get("r"), Some(&Value::from("${R}/a")));
        assert_eq!(c.config.get("a"), Some(&Value::from(" x ")));
        assert!(!c.config.contains_key("m"));
        assert_eq!(c.whole("n"), Some(4.into()));
        assert_eq!(c.whole("v"), Some("${N}".into()));
        assert_eq!(c.whole("w"), Some("${M}".into()));
        assert_eq!(c.whole("missing"), None);
        assert!(c.findings.is_empty());
        assert_eq!(c.whole("z"), None);
        c.dropped("k", "no counterpart.");
        assert_eq!(c.abandoned, None);
        c.give_up("why.");
        assert_eq!(c.abandoned.as_deref(), Some("why."));
        assert_eq!(c.findings.len(), 2);
        assert_eq!(c.findings[0].code, Code::ChangedSetting);
        assert_eq!(c.findings[0].detail.as_deref(), Some("source value: q"));
        assert_eq!(c.findings[1].code, Code::DroppedSetting);
        assert_eq!(
            c.findings[1].message,
            "Setting \"k\" was left out: no counterpart."
        );
    }
}
