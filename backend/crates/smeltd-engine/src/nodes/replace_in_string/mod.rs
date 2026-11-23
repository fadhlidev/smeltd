//! `replace_in_string`: replaces text inside text fields, as plain text or by
//! regular expression, in place or into new fields.
//!
//! ```yaml
//! - id: clean
//!   type: replace_in_string
//!   fields:
//!     - field: city
//!       rules:
//!         - { search: "St.", with: "Street" }
//!         - { search: "jkt", with: "Jakarta", whole_word: true, ignore_case: true }
//!     - field: phone
//!       out: phone_local
//!       rules:
//!         - { search: '^\+62(\d+)$', with: '0$1', regex: true }
//! ```
//!
//! Every match is replaced, and rules run in order, each on the result of the
//! one before. Plain `search` and `with` are taken literally; with
//! `regex: true`, `search` is a regular expression and `with` can use groups
//! (`$1`, `${name}`). Matching is done by DataFusion's `replace` and
//! `regexp_replace`; patterns are checked when the pipeline is built.

#[cfg(test)]
mod tests;

use datafusion::functions::expr_fn as f;
use datafusion::logical_expr::{Expr, lit};
use datafusion::prelude::SessionContext;
use regex::Regex;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::text_rewrite::{self, Plan, Rewrite};
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct ReplaceInString;

/// Config of [`ReplaceInString`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReplaceInStringConfig {
    /// Fields to change, each with its rules.
    pub fields: Vec<FieldRules>,
}

/// Replacement rules for one text field.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FieldRules {
    /// Incoming text field.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: String,
    /// New field for the result. Left out: `field` is changed in place.
    #[serde(default)]
    pub out: Option<String>,
    /// Rules, applied in order.
    pub rules: Vec<Rule>,
}

/// One search-and-replace.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    /// Text (or, with `regex`, pattern) to look for.
    pub search: String,
    /// Replacement. Defaults to nothing, which removes the matches.
    #[serde(default)]
    pub with: String,
    /// `search` is a regular expression and `with` may use its groups.
    #[serde(default)]
    pub regex: bool,
    /// Only match whole words.
    #[serde(default)]
    pub whole_word: bool,
    /// Match regardless of letter case.
    #[serde(default)]
    pub ignore_case: bool,
}

impl NodeSpec for ReplaceInString {
    const TYPE: &'static str = "replace_in_string";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "replace";
    type Config = ReplaceInStringConfig;
    const DESCRIPTION: &'static str = "Replaces text inside text fields, as plain text or by regular expression, in place or into new fields.";
    const EXAMPLE: &'static str = r#"- id: clean
  type: replace_in_string
  fields:
    - field: city
      rules:
        - { search: "St.", with: "Street" }
        - { search: "jkt", with: "Jakarta", whole_word: true, ignore_case: true }
    - field: phone
      out: phone_local
      rules:
        - { search: '^\+62(\d+)$', with: '0$1', regex: true }
"#;

    /// Checks names and compiles every rule; fields and types are checked per
    /// set of incoming fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let root = KeyPath::root().key("fields");
        if config.fields.is_empty() {
            return Err(Diagnostic::error("Add at least one field to change.").at_path(root));
        }
        text_rewrite::check_targets(
            config
                .fields
                .iter()
                .map(|f| (f.field.as_str(), f.out.as_deref())),
            &root,
        )?;
        let rewrites = config
            .fields
            .into_iter()
            .enumerate()
            .map(|(i, f)| rewrite(f, root.clone().index(i)))
            .collect::<Result<_, _>>()?;
        Ok(Box::new(Runner {
            rewrites,
            ctx: SessionContext::new(),
        }))
    }
}

/// One entry as a rewrite: its rules chained in order.
fn rewrite(f: FieldRules, at: KeyPath) -> Result<Rewrite, Diagnostic> {
    if f.rules.is_empty() {
        return Err(Diagnostic::error("Add at least one rule.").at_path(at.key("rules")));
    }
    let mut expr = text_rewrite::source(&f.field);
    for (i, rule) in f.rules.iter().enumerate() {
        expr = apply(expr, rule, &at.clone().key("rules").index(i))?;
    }
    Ok(Rewrite {
        field: f.field,
        out: f.out,
        expr,
        at,
    })
}

/// `e` with `rule` applied.
///
/// # Errors
/// Empty `search`, an invalid pattern, or a plain `with` that can't be kept
/// literal.
fn apply(e: Expr, rule: &Rule, at: &KeyPath) -> Result<Expr, Diagnostic> {
    if rule.search.is_empty() {
        return Err(
            Diagnostic::error("\"search\" can't be empty.").at_path(at.clone().key("search"))
        );
    }
    if !rule.regex && !rule.whole_word && !rule.ignore_case {
        return Ok(f::replace(
            e,
            lit(rule.search.as_str()),
            lit(rule.with.as_str()),
        ));
    }
    let (pattern, with) = if rule.regex {
        (rule.search.clone(), rule.with.clone())
    } else {
        (regex::escape(&rule.search), literal_with(&rule.with, at)?)
    };
    let pattern = if rule.whole_word {
        format!(r"\b(?:{pattern})\b")
    } else {
        pattern
    };
    // Same engine and pattern form as the evaluating function (`g` alone
    // leaves the pattern as is, `gi` prefixes `(?i)`), so a pattern that
    // passes here also passes there.
    let (flags, checked) = if rule.ignore_case {
        ("gi", format!("(?i){pattern}"))
    } else {
        ("g", pattern.clone())
    };
    if let Err(e) = Regex::new(&checked) {
        return Err(Diagnostic::error("\"search\" is not a valid pattern.")
            .with_detail(e.to_string())
            .at_path(at.clone().key("search")));
    }
    Ok(f::regexp_replace(
        e,
        lit(pattern),
        lit(with),
        Some(lit(flags)),
    ))
}

/// Plain `with` escaped for use as a regex replacement.
///
/// # Errors
/// A backslash before a digit: the replacement function always reads that as
/// a group, so it can't stay literal.
fn literal_with(with: &str, at: &KeyPath) -> Result<String, Diagnostic> {
    let bytes = with.as_bytes();
    if bytes
        .windows(2)
        .any(|w| w[0] == b'\\' && w[1].is_ascii_digit())
    {
        return Err(Diagnostic::error(
            "A backslash before a digit can't be kept as is with whole_word or ignore_case.",
        )
        .with_detail("use regex: true and write the replacement as a pattern replacement")
        .at_path(at.clone().key("with")));
    }
    Ok(with.replace('$', "$$"))
}

/// Runnable [`ReplaceInString`].
struct Runner {
    /// The compiled config.
    rewrites: Vec<Rewrite>,
    /// DataFusion session, for planning the functions.
    ctx: SessionContext,
}

impl Node for Runner {
    /// Applies the rules to each batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Runner { rewrites, ctx } = *self;
        Box::pin(async move {
            let mut plan = PlanCache::default();
            while let Some(batch) = io.input.recv().await {
                let plan = plan.get(batch.schema_ref(), |s| Plan::new(&rewrites, &ctx, s))?;
                if !io.output.send(plan.apply(&batch)?).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
