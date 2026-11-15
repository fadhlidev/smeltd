//! Maps a [`KeyPath`] back to its line and column in the YAML source.
//!
//! Built only when a problem needs a location (never on the happy path): the
//! source is parsed a second time into a tree of `serde_saphyr::Spanned` nodes
//! that remembers where every key and value starts.

use std::fmt;

use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_saphyr::Spanned;
use smeltd_core::{Diagnostics, KeyPath, PathSegment};

/// One YAML node with the position of every child.
#[derive(Debug)]
enum Node {
    /// Mapping: each key with its own position, and its value.
    Map(Vec<(Spanned<String>, Spanned<Node>)>),
    /// Sequence of items.
    Seq(Vec<Spanned<Node>>),
    /// Scalar or null. Its position is on the parent's `Spanned`.
    Leaf,
}

/// Builds [`Node`]s from any YAML value.
struct NodeVisitor;

/// Every scalar visitor method returns [`Node::Leaf`].
macro_rules! leaves {
    ($($name:ident: $ty:ty),*) => {$(
        /// Scalars carry no children.
        fn $name<E: de::Error>(self, _: $ty) -> Result<Node, E> {
            Ok(Node::Leaf)
        }
    )*};
}

impl<'de> Visitor<'de> for NodeVisitor {
    type Value = Node;

    /// Shown only if the YAML holds something serde can't describe.
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any YAML value")
    }

    leaves!(visit_bool: bool, visit_i64: i64, visit_u64: u64, visit_i128: i128,
        visit_u128: u128, visit_f64: f64, visit_str: &str, visit_bytes: &[u8]);

    /// Null.
    fn visit_unit<E: de::Error>(self) -> Result<Node, E> {
        Ok(Node::Leaf)
    }

    /// Null, reported as an absent option.
    fn visit_none<E: de::Error>(self) -> Result<Node, E> {
        Ok(Node::Leaf)
    }

    /// Present option: recurse into the inner value.
    fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Node, D::Error> {
        Node::deserialize(d)
    }

    /// Mapping: keep each key's own span so keys can be pointed at.
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Node, A::Error> {
        let mut entries = Vec::new();
        while let Some(key) = map.next_key::<Spanned<String>>()? {
            entries.push((key, map.next_value()?));
        }
        Ok(Node::Map(entries))
    }

    /// Sequence.
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Node, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element()? {
            items.push(item);
        }
        Ok(Node::Seq(items))
    }
}

impl<'de> Deserialize<'de> for Node {
    /// Self-describing: YAML always tells us what comes next.
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(NodeVisitor)
    }
}

/// Positions of every key and value in one YAML document.
#[derive(Debug)]
pub struct SourceMap(Spanned<Node>);

impl SourceMap {
    /// Parses `src`. Returns `None` if it isn't readable YAML (that error is
    /// reported separately, with its own position).
    pub fn new(src: &str) -> Option<Self> {
        serde_saphyr::from_str_with_options(src, crate::load::yaml_options())
            .ok()
            .map(Self)
    }

    /// 1-based `(line, column)` of `path`. A key segment points at the key
    /// itself, an index at the item. If the path goes deeper than the file
    /// (e.g. a missing key), the deepest existing parent is returned.
    pub fn locate(&self, path: &KeyPath) -> Option<(u32, u32)> {
        let mut node = &self.0;
        let mut at = None;
        for seg in path.segments() {
            let next = match (&node.value, seg) {
                (Node::Map(entries), PathSegment::Key(k)) => entries
                    .iter()
                    .find(|(key, _)| key.value == *k)
                    .map(|(key, value)| (position(key), value)),
                (Node::Seq(items), PathSegment::Index(i)) => {
                    items.get(*i).map(|item| (position(item), item))
                }
                _ => None,
            };
            let Some((pos, child)) = next else { break };
            at = pos.or(at);
            node = child;
        }
        at
    }

    /// Fills line and column on every diagnostic that has a path but no position yet.
    pub fn fill(&self, diags: &mut Diagnostics) {
        for d in diags.iter_mut() {
            if d.location.line.is_some() {
                continue;
            }
            let found = d.location.path.as_ref().and_then(|p| self.locate(p));
            if let Some((line, column)) = found {
                d.location.line = Some(line);
                d.location.column = Some(column);
            }
        }
    }
}

/// Adds positions to `diags` from `src`, parsing the source map only if some
/// diagnostic actually needs one.
pub fn fill_locations(src: &str, diags: &mut Diagnostics) {
    let needs = diags
        .iter()
        .any(|d| d.location.line.is_none() && d.location.path.is_some());
    if let Some(map) = needs.then(|| SourceMap::new(src)).flatten() {
        map.fill(diags);
    }
}

/// 1-based position of a spanned value, or `None` if the parser didn't record one.
fn position<T>(s: &Spanned<T>) -> Option<(u32, u32)> {
    let line = u32::try_from(s.referenced.line()).ok()?;
    let column = u32::try_from(s.referenced.column()).ok()?;
    (line > 0).then_some((line, column))
}

#[cfg(test)]
mod tests {
    use smeltd_core::Diagnostic;

    use super::*;

    /// Small document with block and flow styles, an alias and odd keys.
    const SRC: &str = "apiVersion: smeltd/v1\nnodes:\n  - { id: a, type: x }\n  - id: b\n    l: [1, {k: v}]\nanch: &x { k: 1 }\nref: *x\n\"a.b\": 1\n";

    /// Shorthand: locate a path built from segments.
    fn at(path: KeyPath) -> Option<(u32, u32)> {
        SourceMap::new(SRC).expect("parses").locate(&path)
    }

    /// Keys point at the key, items at the item, in both block and flow style.
    #[test]
    fn locates_keys_and_items() {
        let root = KeyPath::root;
        assert_eq!(at(root().key("apiVersion")), Some((1, 1)));
        assert_eq!(at(root().key("nodes").index(0)), Some((3, 5)));
        assert_eq!(at(root().key("nodes").index(0).key("type")), Some((3, 14)));
        assert_eq!(
            at(root().key("nodes").index(1).key("l").index(1).key("k")),
            Some((5, 13))
        );
        assert_eq!(at(root().key("a.b")), Some((8, 1)));
    }

    /// Paths through an alias resolve to where the alias is used.
    #[test]
    fn follows_aliases() {
        assert_eq!(at(KeyPath::root().key("ref").key("k")), Some((7, 6)));
    }

    /// Missing segments fall back to the deepest existing parent; nothing found is `None`.
    #[test]
    fn falls_back_to_parent() {
        assert_eq!(
            at(KeyPath::root().key("nodes").index(0).key("nope")),
            Some((3, 5))
        );
        assert_eq!(at(KeyPath::root().key("nodes").index(9)), Some((2, 1)));
        assert_eq!(at(KeyPath::root().key("missing")), None);
        assert_eq!(at(KeyPath::root()), None);
    }

    /// `fill_locations` sets positions only where missing, and tolerates bad YAML.
    #[test]
    fn fills_only_missing_positions() {
        let mut ds: Diagnostics = [
            Diagnostic::error("a").at_path(KeyPath::root().key("nodes")),
            Diagnostic::error("b")
                .at_path(KeyPath::root().key("nodes"))
                .at_line_col(9, 9),
            Diagnostic::error("c"),
        ]
        .into_iter()
        .collect();
        fill_locations(SRC, &mut ds);
        let lines: Vec<_> = ds.iter().map(|d| d.location.line).collect();
        assert_eq!(lines, [Some(2), Some(9), None]);

        let mut broken =
            Diagnostics::from(Diagnostic::error("x").at_path(KeyPath::root().key("a")));
        fill_locations("a: [", &mut broken);
        assert_eq!(broken.iter().next().and_then(|d| d.location.line), None);
    }
}
