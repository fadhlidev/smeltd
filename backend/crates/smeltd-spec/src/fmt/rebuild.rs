//! Rewrites a YAML syntax tree with every known mapping in canonical key
//! order. Comments and blank lines travel with the key they belong to;
//! spacing is left for the pretty-printer to normalise afterwards.

use yaml_parser::{SyntaxElement, SyntaxKind, SyntaxNode};

use super::order::Place;

/// Text of the whole file under `root` with its mappings reordered. `src` is
/// the text `root` was parsed from, used to find each mapping's indentation.
pub(super) fn render(root: &SyntaxNode, src: &str) -> String {
    walk(root, Place::Root, src)
}

/// Text of `node`, reordering mappings below it according to `place`.
fn walk(node: &SyntaxNode, place: Place, src: &str) -> String {
    if place == Place::Other {
        return node.text().to_string();
    }
    match node.kind() {
        SyntaxKind::BLOCK_MAP if !place.keys().is_empty() => {
            block_map(node, place, src).unwrap_or_else(|| concat(node, place, src))
        }
        SyntaxKind::FLOW_MAP_ENTRIES if !place.keys().is_empty() => {
            flow_entries(node, place, src).unwrap_or_else(|| concat(node, place, src))
        }
        SyntaxKind::BLOCK_MAP_ENTRY | SyntaxKind::FLOW_MAP_ENTRY => entry(node, place, src),
        SyntaxKind::BLOCK_SEQ_ENTRY | SyntaxKind::FLOW_SEQ_ENTRY => concat(node, place.item(), src),
        _ => concat(node, place, src),
    }
}

/// Text of every child of `node`, each walked with the same `place`.
fn concat(node: &SyntaxNode, place: Place, src: &str) -> String {
    node.children_with_tokens()
        .map(|e| element(&e, place, src))
        .collect()
}

/// Text of a child that is either a node (walked) or a token (as written).
fn element(e: &SyntaxElement, place: Place, src: &str) -> String {
    match (e.as_node(), e.as_token()) {
        (Some(n), _) => walk(n, place, src),
        (_, Some(t)) => t.text().to_owned(),
        (None, None) => String::new(),
    }
}

/// Text of one `key: value` entry of a mapping at `place`; the value is
/// walked with the place its key leads to.
fn entry(node: &SyntaxNode, place: Place, src: &str) -> String {
    let inner = place.value(key(node).as_deref());
    node.children_with_tokens()
        .map(|e| match e.kind() {
            SyntaxKind::BLOCK_MAP_VALUE | SyntaxKind::FLOW_MAP_VALUE => element(&e, inner, src),
            _ => element(&e, Place::Other, src),
        })
        .collect()
}

/// The key of a mapping entry as plain text, without quotes. `None` for
/// entries without a key or with a complex (non-scalar) key.
fn key(entry: &SyntaxNode) -> Option<String> {
    let k = entry.children().find(|c| {
        matches!(
            c.kind(),
            SyntaxKind::BLOCK_MAP_KEY | SyntaxKind::FLOW_MAP_KEY
        )
    })?;
    let text = k.text().to_string();
    let text = text.trim();
    let unquoted = ['"', '\'']
        .iter()
        .find_map(|q| text.strip_prefix(*q).and_then(|t| t.strip_suffix(*q)));
    Some(unquoted.unwrap_or(text).to_owned())
}

/// One entry of a block mapping with the comments that belong to it.
struct Unit {
    /// A blank line separated it from the entry before.
    blank: bool,
    /// Whole-line comments right above the entry.
    lead: Vec<String>,
    /// The entry's text, already reordered inside.
    text: String,
    /// Comment at the end of the entry's last line.
    tail: Option<String>,
    /// Sort rank of its key.
    rank: usize,
}

/// A block mapping with its entries in canonical order, or `None` if it holds
/// something this rewriter doesn't know (then it is kept as written).
fn block_map(node: &SyntaxNode, place: Place, src: &str) -> Option<String> {
    let mut units: Vec<Unit> = Vec::new();
    let (mut lead, mut blank, mut new_line) = (Vec::new(), false, false);
    for e in node.children_with_tokens() {
        match e.kind() {
            SyntaxKind::WHITESPACE => {
                let text = e.as_token()?.text();
                new_line |= text.contains('\n');
                blank |= text.matches('\n').count() > 1;
            }
            SyntaxKind::COMMENT => {
                let text = e.as_token()?.text().to_owned();
                match units.last_mut() {
                    Some(last) if !new_line && last.tail.is_none() => last.tail = Some(text),
                    _ => lead.push(text),
                }
            }
            SyntaxKind::BLOCK_MAP_ENTRY => {
                let n = e.as_node()?;
                units.push(Unit {
                    blank: blank && !units.is_empty(),
                    lead: std::mem::take(&mut lead),
                    text: walk(n, place, src),
                    tail: None,
                    rank: place.rank(key(n).as_deref()),
                });
                (blank, new_line) = (false, false);
            }
            _ => return None,
        }
    }
    units.sort_by_key(|u| u.rank);
    let indent = " ".repeat(column(node, src));
    let mut out = String::new();
    for (i, u) in units.iter().enumerate() {
        if i > 0 {
            out.push('\n');
            if u.blank {
                out.push('\n');
            }
            out.push_str(&indent);
        }
        for c in &u.lead {
            out.push_str(c);
            out.push('\n');
            out.push_str(&indent);
        }
        out.push_str(&u.text);
        if let Some(c) = &u.tail {
            out.push(' ');
            out.push_str(c);
        }
    }
    for c in &lead {
        out.push('\n');
        out.push_str(&indent);
        out.push_str(c);
    }
    Some(out)
}

/// Entries of a flow mapping (`{ a: 1, b: 2 }`) in canonical order, or
/// `None` when the mapping holds comments (it is then kept as written).
fn flow_entries(node: &SyntaxNode, place: Place, src: &str) -> Option<String> {
    let mut entries = Vec::new();
    for e in node.children_with_tokens() {
        match e.kind() {
            SyntaxKind::FLOW_MAP_ENTRY => {
                let n = e.as_node()?;
                entries.push((place.rank(key(n).as_deref()), walk(n, place, src)));
            }
            SyntaxKind::WHITESPACE | SyntaxKind::COMMA => {}
            _ => return None,
        }
    }
    entries.sort_by_key(|(rank, _)| *rank);
    let texts: Vec<String> = entries.into_iter().map(|(_, t)| t).collect();
    Some(texts.join(", "))
}

/// Zero-based column where `node` starts in `src`: the indentation every
/// entry of a block mapping shares.
fn column(node: &SyntaxNode, src: &str) -> usize {
    let start = usize::from(node.text_range().start());
    let line = src.get(..start).unwrap_or_default();
    line.rfind('\n')
        .map_or(line.len(), |nl| line.len() - nl - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Parses `src` and returns the first node of `kind`.
    fn first(src: &str, kind: SyntaxKind) -> SyntaxNode {
        yaml_parser::parse(src)
            .expect("yaml")
            .descendants()
            .find(|n| n.kind() == kind)
            .expect("node")
    }

    /// Keys are read without quotes; a mapping's column is its indentation.
    #[test]
    fn reads_keys_and_columns() {
        let src = "a:\n  \"b c\": 1\n";
        let entry = first(src, SyntaxKind::BLOCK_MAP_ENTRY);
        assert_eq!(key(&entry).as_deref(), Some("a"));
        let inner = entry
            .descendants()
            .find(|n| n.kind() == SyntaxKind::BLOCK_MAP)
            .expect("inner");
        assert_eq!(column(&inner, src), 2);
        let quoted = inner.children().next().expect("entry");
        assert_eq!(key(&quoted).as_deref(), Some("b c"));
        let single = first("'x': 1\n", SyntaxKind::BLOCK_MAP_ENTRY);
        assert_eq!(key(&single).as_deref(), Some("x"));
    }

    /// A flow mapping with a comment inside is kept as written.
    #[test]
    fn keeps_flow_maps_with_comments() {
        let src = "{ name: p, # n\n  kind: Pipeline }\n";
        assert_eq!(render(&yaml_parser::parse(src).expect("yaml"), src), src);
    }
}
