//! Reading the source XML: bytes to text in the declared character set, text
//! to a read-only tree, and small lookups the converters share (`child`,
//! `text`, `flag`). DTDs are refused, so no entity can expand or reach out.

use roxmltree::{Document, Node, ParsingOptions};

use crate::error::ImportError;

/// Most XML nodes one file may hold; far above any real definition, low
/// enough that a hostile upload can't exhaust memory.
const NODES_LIMIT: u32 = 5_000_000;

/// Turns raw file bytes into text. A UTF-8/UTF-16 byte order mark wins,
/// then the `encoding` of the XML declaration, then UTF-8.
///
/// # Errors
/// [`ImportError::Encoding`] when the declared character set is unknown or
/// the bytes are not valid in it.
pub fn decode(source: &str, bytes: &[u8]) -> Result<String, ImportError> {
    let declared = declared_encoding(bytes).unwrap_or("UTF-8");
    let enc = encoding_rs::Encoding::for_label(declared.as_bytes()).ok_or_else(|| {
        ImportError::Encoding {
            file: source.to_owned(),
            detail: format!("unknown character set `{declared}`"),
        }
    })?;
    let (text, used, bad) = enc.decode(bytes);
    if bad {
        return Err(ImportError::Encoding {
            file: source.to_owned(),
            detail: format!("bytes that are not valid {}", used.name()),
        });
    }
    Ok(text.into_owned())
}

/// The `encoding="..."` value of the XML declaration at the start of
/// `bytes`, when there is one. Only ASCII-compatible prologues are read; a
/// byte order mark decides UTF-16 before this matters.
fn declared_encoding(bytes: &[u8]) -> Option<&str> {
    let head = std::str::from_utf8(bytes.get(..bytes.len().min(200))?)
        .ok()
        .or_else(|| {
            // The cut may split a multi-byte character; read up to it.
            let n = (0..bytes.len().min(200))
                .rev()
                .find(|&n| std::str::from_utf8(&bytes[..n]).is_ok())?;
            std::str::from_utf8(&bytes[..n]).ok()
        })?;
    let decl = head.trim_start_matches('\u{feff}');
    let decl = decl.strip_prefix("<?xml")?;
    let decl = &decl[..decl.find("?>")?];
    let at = decl.find("encoding")?;
    let rest = decl[at + "encoding".len()..]
        .trim_start()
        .strip_prefix('=')?;
    let rest = rest.trim_start();
    let quote = rest.chars().next().filter(|c| *c == '"' || *c == '\'')?;
    let rest = &rest[1..];
    Some(&rest[..rest.find(quote)?])
}

/// Parses `text` into a tree.
///
/// # Errors
/// [`ImportError::Xml`] with the line and column of the first problem.
pub fn parse<'i>(source: &str, text: &'i str) -> Result<Document<'i>, ImportError> {
    let opts = ParsingOptions {
        allow_dtd: false,
        nodes_limit: NODES_LIMIT,
        ..ParsingOptions::default()
    };
    Document::parse_with_options(text, opts).map_err(|e| {
        let pos = e.pos();
        ImportError::Xml {
            file: source.to_owned(),
            line: pos.row,
            column: pos.col,
            detail: e.to_string(),
        }
    })
}

/// First child element of `n` named `name`.
pub fn child<'a, 'i>(n: Node<'a, 'i>, name: &str) -> Option<Node<'a, 'i>> {
    n.children().find(|c| c.has_tag_name(name))
}

/// Every child element of `n` named `name`, in document order.
pub fn children<'a, 'i: 'a>(
    n: Node<'a, 'i>,
    name: &'a str,
) -> impl Iterator<Item = Node<'a, 'i>> + 'a {
    n.children().filter(move |c| c.has_tag_name(name))
}

/// Text of the child element `name`, `None` when missing or empty. Text is
/// kept as written: leading spaces can matter (delimiters, SQL).
pub fn text<'a>(n: Node<'a, '_>, name: &str) -> Option<&'a str> {
    child(n, name)
        .and_then(|c| c.text())
        .filter(|t| !t.is_empty())
}

/// Text of `name` with surrounding white space removed, `None` when blank.
pub fn trimmed<'a>(n: Node<'a, '_>, name: &str) -> Option<&'a str> {
    text(n, name).map(str::trim).filter(|t| !t.is_empty())
}

/// Yes/no setting: `Y` (any case) is yes, anything else or missing is no.
pub fn flag(n: Node<'_, '_>, name: &str) -> bool {
    trimmed(n, name).is_some_and(|t| t.eq_ignore_ascii_case("y"))
}

/// The element at the child path `names` (e.g. `["compare", "condition"]`).
pub fn path_child<'a, 'i>(n: Node<'a, 'i>, names: &[&str]) -> Option<Node<'a, 'i>> {
    names.iter().try_fold(n, |at, name| child(at, name))
}

/// The child path `names` (e.g. `["GUI", "xloc"]`) as text.
pub fn path_text<'a>(n: Node<'a, '_>, names: &[&str]) -> Option<&'a str> {
    let (last, parents) = names.split_last()?;
    let mut at = n;
    for p in parents {
        at = child(at, p)?;
    }
    trimmed(at, last)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// UTF-8 without declaration, with a BOM and with a declaration.
    #[test]
    fn decodes_utf8() {
        assert_eq!(decode("a", b"<a/>").expect("plain"), "<a/>");
        assert_eq!(
            decode("a", "\u{feff}<a>é</a>".as_bytes()).expect("bom"),
            "<a>é</a>"
        );
        let src = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><a>ü</a>";
        assert_eq!(decode("a", src.as_bytes()).expect("decl"), src);
    }

    /// A declared single-byte character set is honoured.
    #[test]
    fn decodes_declared_latin1() {
        let mut bytes = b"<?xml version='1.0' encoding='ISO-8859-1'?><a>".to_vec();
        bytes.push(0xe9);
        bytes.extend_from_slice(b"</a>");
        let text = decode("a", &bytes).expect("latin1");
        assert!(text.ends_with("<a>é</a>"), "{text}");
    }

    /// UTF-16 with a byte order mark decodes whatever the declaration says.
    #[test]
    fn decodes_utf16_bom() {
        let mut bytes = vec![0xff, 0xfe];
        for u in "<a>x</a>".encode_utf16() {
            bytes.extend_from_slice(&u.to_le_bytes());
        }
        assert_eq!(decode("a", &bytes).expect("utf16"), "<a>x</a>");
    }

    /// Unknown character sets and invalid bytes are reported, not replaced.
    #[test]
    fn rejects_bad_encodings() {
        let e =
            decode("f.ktr", b"<?xml version='1.0' encoding='klingon'?><a/>").expect_err("unknown");
        assert!(e.to_string().contains("f.ktr"), "{e}");
        assert!(
            matches!(e, ImportError::Encoding { ref detail, .. } if detail.contains("klingon"))
        );
        let e = decode("f.ktr", b"<a>\xff\xfe\xfd</a>").expect_err("invalid");
        assert!(matches!(e, ImportError::Encoding { ref detail, .. } if detail.contains("UTF-8")));
    }

    /// The declaration reader copes with odd prologues.
    #[test]
    fn reads_declarations() {
        assert_eq!(declared_encoding(b"<?xml encoding = \"x\" ?>"), Some("x"));
        assert_eq!(declared_encoding(b"<?xml version='1.0'?>"), None);
        assert_eq!(declared_encoding(b"<a/>"), None);
        assert_eq!(declared_encoding(b"<?xml encoding=x?>"), None);
        assert_eq!(declared_encoding(b"<?xml encoding='x"), None);
        assert_eq!(declared_encoding(b""), None);
        let mut long = b"<?xml encoding='y'?>".to_vec();
        long.extend(std::iter::repeat_n(b'a', 190));
        long.extend_from_slice("é".as_bytes());
        assert_eq!(declared_encoding(&long), Some("y"));
    }

    /// Broken XML reports where; DTDs are refused.
    #[test]
    fn parse_errors() {
        let e = parse("f.ktr", "<a>\n<b></a>").expect_err("broken");
        let ImportError::Xml { line, .. } = e else {
            panic!("expected xml error")
        };
        assert_eq!(line, 2);
        let bomb = "<!DOCTYPE a [<!ENTITY x \"y\">]><a>&x;</a>";
        assert!(matches!(parse("f", bomb), Err(ImportError::Xml { .. })));
    }

    /// Lookups: missing, empty, trimmed, flags and paths.
    #[test]
    fn lookups() {
        let doc = parse(
            "t",
            "<s><a> x </a><e></e><f>y</f><g>N</g><n> 12 </n><n>3</n><GUI><xloc>5</xloc></GUI></s>",
        )
        .expect("xml");
        let s = doc.root_element();
        assert_eq!(text(s, "a"), Some(" x "));
        assert_eq!(trimmed(s, "a"), Some("x"));
        assert_eq!(text(s, "e"), None);
        assert_eq!(text(s, "missing"), None);
        assert!(flag(s, "f"));
        assert!(!flag(s, "g"));
        assert!(!flag(s, "missing"));
        assert_eq!(children(s, "n").count(), 2);
        assert_eq!(path_text(s, &["GUI", "xloc"]), Some("5"));
        assert_eq!(path_text(s, &["GUI", "yloc"]), None);
        assert_eq!(path_text(s, &["nope", "x"]), None);
        assert_eq!(path_text(s, &[]), None);
        assert!(path_child(s, &["GUI", "xloc"]).is_some());
        assert!(path_child(s, &["GUI", "nope"]).is_none());
        assert_eq!(path_child(s, &[]), Some(s));
    }
}
