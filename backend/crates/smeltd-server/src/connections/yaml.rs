//! Connection files as YAML text: keys written in a fixed, readable order
//! (`type` first, then where and who, then tuning) whatever order a client
//! sent them in.

use std::collections::BTreeMap;

use serde::ser::{Serialize, SerializeMap, Serializer};
use serde_json::Value;

/// Keys written first, in this order; the others follow alphabetically.
const ORDER: [&str; 9] = [
    "type", "host", "port", "database", "user", "password", "sslmode", "options", "pool",
];

/// A connection's keys, serialised in [`ORDER`].
struct Ordered<'a>(&'a BTreeMap<String, Value>);

impl Serialize for Ordered<'_> {
    /// Writes the keys of [`ORDER`] that are set, then the rest.
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut m = s.serialize_map(Some(self.0.len()))?;
        for k in ORDER {
            if let Some(v) = self.0.get(k) {
                m.serialize_entry(k, v)?;
            }
        }
        for (k, v) in self.0.iter().filter(|(k, _)| !ORDER.contains(&k.as_str())) {
            m.serialize_entry(k, v)?;
        }
        m.end()
    }
}

/// The text of a connection file holding `keys`.
///
/// # Errors
/// A value YAML can't hold (never for values read from JSON).
pub fn to_yaml(keys: &BTreeMap<String, Value>) -> Result<String, serde_saphyr::ser::Error> {
    serde_saphyr::to_string(&Ordered(keys))
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use smeltd_spec::connection::parse_connection_file;

    use super::*;

    /// `type` comes first and the file reads back as the same keys,
    /// references and odd strings included.
    #[test]
    fn writes_readable_files() {
        let keys: BTreeMap<String, Value> = serde_json::from_value(json!({
            "zeta": true,
            "pool": { "max": 4 },
            "password": "${secret:SHOP}",
            "database": "yes",
            "port": 5432,
            "host": "db: one # two",
            "type": "postgres",
            "options": { "application_name": "smeltd" }
        }))
        .expect("keys");
        let text = to_yaml(&keys).expect("yaml");
        let firsts: Vec<&str> = text
            .lines()
            .filter(|l| !l.starts_with(' '))
            .map(|l| l.split(':').next().unwrap_or_default())
            .collect();
        assert_eq!(
            firsts,
            [
                "type", "host", "port", "database", "password", "options", "pool", "zeta"
            ],
            "{text}"
        );
        assert_eq!(
            parse_connection_file(&text).expect("reads back"),
            keys,
            "{text}"
        );
    }
}
