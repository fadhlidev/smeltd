//! Step ids and file names made from free-form source names ("Read
//! customers (CSV)" becomes `read_customers_csv`), unique within one file.

use std::collections::{BTreeMap, BTreeSet};

/// `name` in lowercase snake case: ASCII letters and digits kept, every run
/// of anything else one `_`. Never empty, never starts with a digit.
pub fn slug(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for c in name.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
        } else if !out.is_empty() && !out.ends_with('_') {
            out.push('_');
        }
    }
    while out.ends_with('_') {
        out.pop();
    }
    if out.is_empty() {
        out.push_str("step");
    }
    if out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert_str(0, "s_");
    }
    out
}

/// Gives every source name its own id: the slug, with `_2`, `_3`, ...
/// added when two names slug the same.
#[derive(Debug, Default)]
pub struct Ids {
    /// Id given to each source name.
    by_name: BTreeMap<String, String>,
    /// Ids handed out so far.
    taken: BTreeSet<String>,
}

impl Ids {
    /// The id of `name`, made on first use.
    pub fn id(&mut self, name: &str) -> String {
        if let Some(id) = self.by_name.get(name) {
            return id.clone();
        }
        let base = slug(name);
        let mut id = base.clone();
        let mut n = 2;
        while self.taken.contains(&id) {
            id = format!("{base}_{n}");
            n += 1;
        }
        self.taken.insert(id.clone());
        self.by_name.insert(name.to_owned(), id.clone());
        id
    }

    /// The id already given to `name`, if any.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.by_name.get(name).map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    /// Common names, punctuation, unicode, digits and empty names.
    #[test]
    fn slugs() {
        assert_eq!(slug("Read customers (CSV)"), "read_customers_csv");
        assert_eq!(slug("  a--b  "), "a_b");
        assert_eq!(slug("Größe"), "gr_e");
        assert_eq!(slug("2nd pass"), "s_2nd_pass");
        assert_eq!(slug(""), "step");
        assert_eq!(slug("!!"), "step");
    }

    /// Same slug twice gets a number; the same name keeps its id.
    #[test]
    fn unique_ids() {
        let mut ids = Ids::default();
        assert_eq!(ids.id("A b"), "a_b");
        assert_eq!(ids.id("a-b"), "a_b_2");
        assert_eq!(ids.id("a b!"), "a_b_3");
        assert_eq!(ids.id("A b"), "a_b");
        assert_eq!(ids.get("a-b"), Some("a_b_2"));
        assert_eq!(ids.get("nope"), None);
        // A name whose slug equals an id made by numbering still differs.
        assert_eq!(ids.id("a_b_2"), "a_b_2_2");
    }

    proptest! {
        /// Slugs are plain identifiers.
        #[test]
        fn slugs_are_identifiers(s in "\\PC{0,30}") {
            let id = slug(&s);
            prop_assert!(smeltd_spec::vars::is_identifier(&id), "{id}");
            prop_assert!(!id.chars().any(|c| c.is_ascii_uppercase()));
        }
    }
}
