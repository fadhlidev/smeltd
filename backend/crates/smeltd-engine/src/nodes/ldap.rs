//! `ldap_input` and `ldap_output`: LDAP/LDAPS directory search and mutation
//! nodes powered by [`ldap3`].

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use ldap3::{LdapConnAsync, Mod, Scope, SearchEntry};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// `ldap_input` node type marker.
pub struct LdapInput;

/// Config of [`LdapInput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LdapInputConfig {
    /// LDAP(S) server URL (e.g. `ldap://127.0.0.1:389` or `ldaps://ldap.example.com:636`).
    pub url: String,
    /// Optional bind DN for simple authentication.
    #[serde(default)]
    pub bind_dn: Option<String>,
    /// Optional bind password (`${secret:NAME}`).
    #[serde(default)]
    pub password: Option<String>,
    /// Search base DN (e.g. `dc=example,dc=com`).
    pub base_dn: String,
    /// LDAP search filter (default `"(objectClass=*)"`).
    #[serde(default = "default_filter")]
    pub filter: String,
    /// Attributes to retrieve and emit as columns (always includes `dn`).
    #[serde(default)]
    pub attributes: Vec<String>,
    /// Separator for multi-valued attributes (default `";"`).
    #[serde(default = "default_sep")]
    pub multi_valued_separator: String,
}

/// Default LDAP filter.
fn default_filter() -> String {
    "(objectClass=*)".to_string()
}

/// Default multi-value separator.
fn default_sep() -> String {
    ";".to_string()
}

impl NodeSpec for LdapInput {
    const TYPE: &'static str = "ldap_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "book-user";
    type Config = LdapInputConfig;
    const DESCRIPTION: &'static str =
        "Searches an LDAP/LDAPS directory and emits matching entries as structured records.";
    const EXAMPLE: &'static str = r#"- id: read_ldap
  type: ldap_input
  url: ldap://ldap.example.com:389
  base_dn: dc=example,dc=com
  filter: "(objectClass=person)"
  attributes: [cn, mail]
"#;

    /// Validates non-blank `url` and `base_dn`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.url.trim().is_empty() {
            return Err(
                Diagnostic::error("`url` must not be blank.").at_path(KeyPath::root().key("url"))
            );
        }
        if config.base_dn.trim().is_empty() {
            return Err(Diagnostic::error("`base_dn` must not be blank.")
                .at_path(KeyPath::root().key("base_dn")));
        }
        Ok(Box::new(LdapInputRunner { config }))
    }
}

/// Runnable `ldap_input` node.
struct LdapInputRunner {
    /// Validated config.
    config: LdapInputConfig,
}

impl Node for LdapInputRunner {
    /// Connects, binds, executes the subtree LDAP search, and emits matching entries.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let (conn, mut ldap) = LdapConnAsync::new(&self.config.url)
                .await
                .map_err(|e| Diagnostic::error(format!("LDAP connect failed: {e}")))?;
            ldap3::drive!(conn);

            if let Some(dn) = &self.config.bind_dn {
                ldap.simple_bind(dn, self.config.password.as_deref().unwrap_or(""))
                    .await
                    .map_err(|e| Diagnostic::error(format!("LDAP bind failed: {e}")))?
                    .success()
                    .map_err(|e| Diagnostic::error(format!("LDAP bind rejected: {e}")))?;
            }

            let req_attrs: Vec<&str> = if self.config.attributes.is_empty() {
                vec!["*"]
            } else {
                self.config.attributes.iter().map(String::as_str).collect()
            };
            let (rs, _res) = ldap
                .search(
                    &self.config.base_dn,
                    Scope::Subtree,
                    &self.config.filter,
                    req_attrs,
                )
                .await
                .map_err(|e| Diagnostic::error(format!("LDAP search failed: {e}")))?
                .success()
                .map_err(|e| Diagnostic::error(format!("LDAP search error: {e}")))?;
            let _ = ldap.unbind().await;

            let entries: Vec<SearchEntry> = rs.into_iter().map(SearchEntry::construct).collect();
            if entries.is_empty() {
                return Ok(());
            }

            let mut col_names = vec!["dn".to_string()];
            if self.config.attributes.is_empty() {
                let mut keys = std::collections::BTreeSet::new();
                for e in &entries {
                    keys.extend(e.attrs.keys().cloned());
                }
                col_names.extend(keys);
            } else {
                for a in &self.config.attributes {
                    if a != "dn" && !col_names.contains(a) {
                        col_names.push(a.clone());
                    }
                }
            }

            let mut fields = Vec::with_capacity(col_names.len());
            let mut cols: Vec<ArrayRef> = Vec::with_capacity(col_names.len());
            for name in &col_names {
                fields.push(Field::new(name, DataType::Utf8, true));
                let mut b = StringBuilder::new();
                for e in &entries {
                    if name == "dn" {
                        b.append_value(&e.dn);
                    } else if let Some(vals) = e.attrs.get(name) {
                        b.append_value(vals.join(&self.config.multi_valued_separator));
                    } else {
                        b.append_null();
                    }
                }
                cols.push(Arc::new(b.finish()));
            }

            let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                Diagnostic::error("Failed building LDAP batch.").with_detail(e.to_string())
            })?;
            let _ = io.output.send(batch).await;
            Ok(())
        })
    }
}

/// Write operation performed by [`LdapOutput`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LdapOperation {
    /// Add new LDAP entries.
    #[default]
    Add,
    /// Replace attributes on existing LDAP entries.
    Update,
    /// Add entry, or replace attributes if it already exists.
    Upsert,
    /// Delete entries by DN.
    Delete,
}

/// `ldap_output` node type marker.
pub struct LdapOutput;

/// Config of [`LdapOutput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LdapOutputConfig {
    /// LDAP(S) server URL.
    pub url: String,
    /// Bind DN for write authentication.
    pub bind_dn: String,
    /// Bind password (`${secret:NAME}`).
    #[serde(default)]
    pub password: Option<String>,
    /// Input column containing the Distinguished Name (`dn`) of each entry.
    pub dn_field: String,
    /// Write operation (`add`, `update`, `upsert`, or `delete`; default `add`).
    #[serde(default)]
    pub operation: LdapOperation,
}

impl NodeSpec for LdapOutput {
    const TYPE: &'static str = "ldap_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "book-user";
    type Config = LdapOutputConfig;
    const DESCRIPTION: &'static str = "Performs add, update, upsert, or delete operations on LDAP directory entries keyed by `dn_field`.";
    const EXAMPLE: &'static str = r#"- id: write_ldap
  type: ldap_output
  url: ldap://ldap.example.com:389
  bind_dn: cn=admin,dc=example,dc=com
  dn_field: dn
  operation: upsert
"#;

    /// Validates non-blank `url`, `bind_dn`, and `dn_field`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        for (k, v) in [
            ("url", &config.url),
            ("bind_dn", &config.bind_dn),
            ("dn_field", &config.dn_field),
        ] {
            if v.trim().is_empty() {
                return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                    .at_path(KeyPath::root().key(k)));
            }
        }
        Ok(Box::new(LdapOutputRunner { config }))
    }
}

/// Runnable `ldap_output` node.
struct LdapOutputRunner {
    /// Validated config.
    config: LdapOutputConfig,
}

impl Node for LdapOutputRunner {
    /// Applies the configured LDAP mutation for every incoming record.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let (conn, mut ldap) = LdapConnAsync::new(&self.config.url)
                .await
                .map_err(|e| Diagnostic::error(format!("LDAP connect failed: {e}")))?;
            ldap3::drive!(conn);
            ldap.simple_bind(
                &self.config.bind_dn,
                self.config.password.as_deref().unwrap_or(""),
            )
            .await
            .map_err(|e| Diagnostic::error(format!("LDAP bind failed: {e}")))?
            .success()
            .map_err(|e| Diagnostic::error(format!("LDAP bind rejected: {e}")))?;

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let dn_idx = schema.index_of(&self.config.dn_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "DN column \"{}\" not found in input.",
                        self.config.dn_field
                    ))
                })?;

                for row in 0..batch.num_rows() {
                    let dn_col = batch.column(dn_idx);
                    if dn_col.is_null(row) {
                        continue;
                    }
                    let dn = array_value_to_string(dn_col, row).unwrap_or_default();
                    let mut attrs: Vec<(String, HashSet<String>)> = Vec::new();
                    for (ci, f) in schema.fields().iter().enumerate() {
                        if ci == dn_idx || batch.column(ci).is_null(row) {
                            continue;
                        }
                        let val = array_value_to_string(batch.column(ci), row).unwrap_or_default();
                        let mut set = HashSet::new();
                        set.insert(val);
                        attrs.push((f.name().clone(), set));
                    }

                    match self.config.operation {
                        LdapOperation::Delete => {
                            ldap.delete(&dn)
                                .await
                                .map_err(|e| Diagnostic::error(format!("LDAP delete failed: {e}")))?
                                .success()
                                .map_err(|e| {
                                    Diagnostic::error(format!("LDAP delete rejected: {e}"))
                                })?;
                        }
                        LdapOperation::Add => {
                            let pairs: Vec<(&str, HashSet<&str>)> = attrs
                                .iter()
                                .map(|(k, s)| (k.as_str(), s.iter().map(String::as_str).collect()))
                                .collect();
                            ldap.add(&dn, pairs)
                                .await
                                .map_err(|e| Diagnostic::error(format!("LDAP add failed: {e}")))?
                                .success()
                                .map_err(|e| {
                                    Diagnostic::error(format!("LDAP add rejected: {e}"))
                                })?;
                        }
                        LdapOperation::Update => {
                            let mods: Vec<Mod<&str>> = attrs
                                .iter()
                                .map(|(k, s)| {
                                    Mod::Replace(k.as_str(), s.iter().map(String::as_str).collect())
                                })
                                .collect();
                            ldap.modify(&dn, mods)
                                .await
                                .map_err(|e| Diagnostic::error(format!("LDAP modify failed: {e}")))?
                                .success()
                                .map_err(|e| {
                                    Diagnostic::error(format!("LDAP modify rejected: {e}"))
                                })?;
                        }
                        LdapOperation::Upsert => {
                            let pairs: Vec<(&str, HashSet<&str>)> = attrs
                                .iter()
                                .map(|(k, s)| (k.as_str(), s.iter().map(String::as_str).collect()))
                                .collect();
                            let add_res = ldap.add(&dn, pairs).await;
                            if add_res.and_then(|r| r.success()).is_err() {
                                let mods: Vec<Mod<&str>> = attrs
                                    .iter()
                                    .map(|(k, s)| {
                                        Mod::Replace(
                                            k.as_str(),
                                            s.iter().map(String::as_str).collect(),
                                        )
                                    })
                                    .collect();
                                ldap.modify(&dn, mods)
                                    .await
                                    .map_err(|e| {
                                        Diagnostic::error(format!("LDAP upsert modify failed: {e}"))
                                    })?
                                    .success()
                                    .map_err(|e| {
                                        Diagnostic::error(format!("LDAP upsert rejected: {e}"))
                                    })?;
                            }
                        }
                    }
                }
                let _ = io.output.send(batch).await;
            }
            let _ = ldap.unbind().await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::config;

    #[test]
    fn validates_ldap_configs() {
        let bad_in: LdapInputConfig = config(json!({ "url": "", "base_dn": "dc=x" }));
        assert!(LdapInput::build(bad_in).is_err());

        let bad_out: LdapOutputConfig = config(json!({
            "url": "ldap://localhost:389",
            "bind_dn": "cn=admin",
            "dn_field": ""
        }));
        assert!(LdapOutput::build(bad_out).is_err());
    }
}
