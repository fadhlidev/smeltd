//! Lightweight, pure-Rust XPath evaluator over `roxmltree::Node`.
//!
//! Supports absolute (`/a/b`), descendant (`//b`), relative (`a/b`), self
//! (`.`), parent (`..`), wildcard (`*`), attributes (`@attr`), `text()`, and
//! predicates (`[1]`, `[@k='v']`, `[child='v']`).

use roxmltree::{Document, Node};
use smeltd_core::Diagnostic;

/// Compiled XPath expression.
#[derive(Debug, Clone)]
pub(super) struct XPath {
    /// True when the expression starts from the document root (`/` or `//`).
    absolute: bool,
    /// Ordered navigation steps.
    steps: Vec<Step>,
}

/// One step in an XPath expression.
#[derive(Debug, Clone)]
struct Step {
    /// True when preceded by `//` (descendant-or-self axis).
    descendant: bool,
    /// Node test.
    test: Test,
    /// Optional predicate (`[1]`, `[@k='v']`, `[child='v']`).
    predicate: Option<Predicate>,
}

/// Node test of a step.
#[derive(Debug, Clone)]
enum Test {
    /// Current node (`.`).
    SelfNode,
    /// Parent node (`..`).
    Parent,
    /// Any child element (`*`).
    AnyElement,
    /// Element matching a tag name.
    Element(String),
    /// Attribute value (`@name`).
    Attr(String),
    /// Text content (`text()`).
    Text,
}

/// Filter predicate attached to a step.
#[derive(Debug, Clone)]
enum Predicate {
    /// 1-based positional index (`[1]`, `[2]`, ...).
    Index(usize),
    /// Attribute equals literal (`[@attr='val']`).
    AttrEq(String, String),
    /// Child element text equals literal (`[child='val']`).
    ChildEq(String, String),
}

impl XPath {
    /// Parses an XPath expression string.
    ///
    /// # Errors
    /// Blank expression, malformed predicate, or invalid step syntax.
    pub(super) fn parse(input: &str) -> Result<Self, Diagnostic> {
        let s = input.trim();
        if s.is_empty() {
            return Err(Diagnostic::error("XPath expression can't be empty."));
        }
        let absolute = s.starts_with('/');
        let mut rest = s;
        let mut steps = Vec::new();
        while !rest.is_empty() {
            let descendant = if let Some(after) = rest.strip_prefix("//") {
                rest = after;
                true
            } else if let Some(after) = rest.strip_prefix('/') {
                rest = after;
                false
            } else {
                false
            };
            if rest.is_empty() {
                return Err(Diagnostic::error(format!(
                    "\"{input}\" ends with a trailing slash."
                )));
            }
            let (seg, tail) = split_segment(rest);
            rest = tail;
            steps.push(parse_step(seg, descendant, input)?);
        }
        if steps.is_empty() {
            return Err(Diagnostic::error(format!(
                "\"{input}\" is not a valid XPath."
            )));
        }
        Ok(Self { absolute, steps })
    }

    /// Evaluates the XPath against `doc` returning all matched XML nodes.
    pub(super) fn select_nodes<'a, 'd>(
        &self,
        doc: &'a Document<'d>,
        ignore_ns: bool,
    ) -> Vec<Node<'a, 'd>> {
        self.eval_nodes(doc.root(), ignore_ns)
    }

    /// Evaluates the XPath relative to `context` and extracts the first text
    /// or attribute value, if any.
    pub(super) fn eval_text<'a, 'd>(
        &self,
        context: Node<'a, 'd>,
        ignore_ns: bool,
    ) -> Option<String> {
        let start = if self.absolute {
            context.document().root()
        } else {
            context
        };
        let mut current = vec![start];
        for (idx, step) in self.steps.iter().enumerate() {
            let is_last = idx + 1 == self.steps.len();
            if let Test::Attr(ref attr) = step.test {
                if !is_last {
                    return None;
                }
                for n in &current {
                    if let Some(v) = find_attr(*n, attr, ignore_ns) {
                        return Some(v.to_owned());
                    }
                }
                return None;
            }
            if matches!(step.test, Test::Text) {
                for n in &current {
                    let t = collect_text(*n);
                    if !t.is_empty() {
                        return Some(t);
                    }
                }
                return None;
            }
            current = apply_step(&current, step, ignore_ns);
            if current.is_empty() {
                return None;
            }
        }
        let first = current.first()?;
        let t = collect_text(*first);
        Some(t)
    }

    /// Evaluates all element-producing steps starting from `start`.
    fn eval_nodes<'a, 'd>(&self, start: Node<'a, 'd>, ignore_ns: bool) -> Vec<Node<'a, 'd>> {
        let mut current = vec![start];
        for step in &self.steps {
            current = apply_step(&current, step, ignore_ns);
            if current.is_empty() {
                break;
            }
        }
        current
    }
}

/// Splits the next `/` segment while respecting `[...]` brackets and quotes.
fn split_segment(s: &str) -> (&str, &str) {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    for (i, c) in s.char_indices() {
        if let Some(q) = quote {
            if c == q {
                quote = None;
            }
            continue;
        }
        match c {
            '\'' | '"' => quote = Some(c),
            '[' => depth += 1,
            ']' => depth = depth.saturating_sub(1),
            '/' if depth == 0 => return (&s[..i], &s[i..]),
            _ => {}
        }
    }
    (s, "")
}

/// Parses a single segment (optionally with `[predicate]`).
fn parse_step(seg: &str, descendant: bool, full: &str) -> Result<Step, Diagnostic> {
    let (head, pred) = match seg.find('[') {
        Some(open) => {
            let Some(inner) = seg[open + 1..].strip_suffix(']') else {
                return Err(Diagnostic::error(format!(
                    "Unclosed '[' in XPath \"{full}\"."
                )));
            };
            (&seg[..open], Some(parse_predicate(inner, full)?))
        }
        None => (seg, None),
    };
    let test = match head {
        "." => Test::SelfNode,
        ".." => Test::Parent,
        "*" => Test::AnyElement,
        "text()" => Test::Text,
        s if s.starts_with('@') => {
            let name = &s[1..];
            if name.is_empty() {
                return Err(Diagnostic::error(format!(
                    "Missing attribute name after '@' in XPath \"{full}\"."
                )));
            }
            Test::Attr(name.to_owned())
        }
        name if !name.is_empty() => Test::Element(name.to_owned()),
        _ => {
            return Err(Diagnostic::error(format!(
                "Invalid step in XPath \"{full}\"."
            )));
        }
    };
    Ok(Step {
        descendant,
        test,
        predicate: pred,
    })
}

/// Parses a predicate inside `[...]`.
fn parse_predicate(inner: &str, full: &str) -> Result<Predicate, Diagnostic> {
    let inner = inner.trim();
    if let Ok(idx) = inner.parse::<usize>()
        && idx >= 1
    {
        return Ok(Predicate::Index(idx));
    }
    if let Some((lhs, rhs)) = inner.split_once('=') {
        let lhs = lhs.trim();
        let rhs = rhs.trim();
        let val = rhs
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .or_else(|| rhs.strip_prefix('"').and_then(|s| s.strip_suffix('"')))
            .ok_or_else(|| {
                Diagnostic::error(format!(
                    "Predicate value must be quoted in XPath \"{full}\"."
                ))
            })?;
        if let Some(attr) = lhs.strip_prefix('@') {
            return Ok(Predicate::AttrEq(attr.to_owned(), val.to_owned()));
        }
        if !lhs.is_empty() {
            return Ok(Predicate::ChildEq(lhs.to_owned(), val.to_owned()));
        }
    }
    Err(Diagnostic::error(format!(
        "Unsupported predicate \"[{inner}]\" in XPath \"{full}\"."
    )))
}

/// Applies one navigation step to all nodes in `current`.
fn apply_step<'a, 'd>(current: &[Node<'a, 'd>], step: &Step, ignore_ns: bool) -> Vec<Node<'a, 'd>> {
    let mut out = Vec::new();
    for &node in current {
        let mut candidates: Vec<Node<'a, 'd>> = match &step.test {
            Test::SelfNode => vec![node],
            Test::Parent => node.parent().into_iter().collect(),
            Test::AnyElement => {
                if step.descendant {
                    node.descendants().filter(Node::is_element).collect()
                } else {
                    node.children().filter(Node::is_element).collect()
                }
            }
            Test::Element(name) => {
                if step.descendant {
                    node.descendants()
                        .filter(|n| n.is_element() && name_matches(*n, name, ignore_ns))
                        .collect()
                } else {
                    node.children()
                        .filter(|n| n.is_element() && name_matches(*n, name, ignore_ns))
                        .collect()
                }
            }
            Test::Attr(_) | Test::Text => Vec::new(),
        };
        if let Some(ref pred) = step.predicate {
            match pred {
                Predicate::Index(one_based) => {
                    candidates = candidates
                        .into_iter()
                        .nth(one_based - 1)
                        .into_iter()
                        .collect();
                }
                Predicate::AttrEq(attr, val) => {
                    candidates.retain(|n| find_attr(*n, attr, ignore_ns) == Some(val.as_str()));
                }
                Predicate::ChildEq(child, val) => {
                    candidates.retain(|n| {
                        n.children().any(|c| {
                            c.is_element()
                                && name_matches(c, child, ignore_ns)
                                && collect_text(c) == *val
                        })
                    });
                }
            }
        }
        out.extend(candidates);
    }
    out
}

/// Checks whether element `node` matches `name` (respecting `ignore_ns`).
fn name_matches(node: Node<'_, '_>, name: &str, ignore_ns: bool) -> bool {
    if ignore_ns {
        let local = name.rsplit_once(':').map_or(name, |(_, l)| l);
        node.tag_name().name() == local
    } else {
        node.tag_name().name() == name
    }
}

/// Looks up attribute `name` on `node`.
fn find_attr<'a>(node: Node<'a, '_>, name: &str, ignore_ns: bool) -> Option<&'a str> {
    if ignore_ns {
        let local = name.rsplit_once(':').map_or(name, |(_, l)| l);
        node.attributes()
            .find(|a| a.name() == local)
            .map(|a| a.value())
    } else {
        node.attribute(name)
    }
}

/// Concatenates all descendant text nodes of `node`.
fn collect_text(node: Node<'_, '_>) -> String {
    let mut s = String::new();
    for d in node.descendants() {
        if d.is_text()
            && let Some(t) = d.text()
        {
            s.push_str(t);
        }
    }
    s
}
