//! Reading a [`KeyPath`] back from its display text (`nodes[0].id`,
//! `layout["a.b"]`), so a diagnostic serialised by one process (e.g. a
//! remote worker) reads back the same in another.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer};

use super::{KeyPath, PathSegment, is_plain_key};

/// The text isn't a key path as [`KeyPath`]'s `Display` writes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BadKeyPath(pub String);

impl fmt::Display for BadKeyPath {
    /// Names the text that couldn't be read.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "\"{}\" isn't a key path", self.0)
    }
}

impl std::error::Error for BadKeyPath {}

impl FromStr for KeyPath {
    type Err = BadKeyPath;

    /// The inverse of `Display`: `.` is the root, plain keys are joined by
    /// `.`, indexes are `[n]` and other keys are `["quoted"]` with Rust
    /// string escapes.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bad = || BadKeyPath(s.to_owned());
        if s == "." {
            return Ok(Self::root());
        }
        let mut rest = s;
        let mut out = Vec::new();
        while !rest.is_empty() {
            let first = out.is_empty();
            if let Some(after) = rest.strip_prefix('[') {
                let (seg, tail) = bracket(after).ok_or_else(bad)?;
                out.push(seg);
                rest = tail;
                continue;
            }
            let body = if first {
                rest
            } else {
                rest.strip_prefix('.').ok_or_else(bad)?
            };
            let end = body.find(['.', '[']).unwrap_or(body.len());
            let key = &body[..end];
            if !is_plain_key(key) {
                return Err(bad());
            }
            out.push(PathSegment::Key(key.to_owned()));
            rest = &body[end..];
        }
        if out.is_empty() {
            return Err(bad());
        }
        Ok(Self(out))
    }
}

/// One `[...]` segment after its `[`: an index or a quoted key, and the
/// text after its `]`.
fn bracket(s: &str) -> Option<(PathSegment, &str)> {
    if let Some(quoted) = s.strip_prefix('"') {
        let (key, tail) = unquote(quoted)?;
        return Some((PathSegment::Key(key), tail.strip_prefix(']')?));
    }
    let end = s.find(']')?;
    let digits = &s[..end];
    // `Display` writes plain decimal: no sign, no leading zeros.
    if digits.is_empty()
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
    {
        return None;
    }
    Some((PathSegment::Index(digits.parse().ok()?), &s[end + 1..]))
}

/// A string written by `{:?}` after its opening quote: the text and what
/// follows the closing quote.
fn unquote(s: &str) -> Option<(String, &str)> {
    let mut out = String::new();
    let mut chars = s.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '"' => return Some((out, &s[i + 1..])),
            '\\' => {
                let (_, e) = chars.next()?;
                out.push(match e {
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    '0' => '\0',
                    '\\' | '"' | '\'' => e,
                    'u' => {
                        let (_, '{') = chars.next()? else {
                            return None;
                        };
                        let mut hex = String::new();
                        loop {
                            match chars.next()? {
                                (_, '}') => break,
                                (_, h) if h.is_ascii_hexdigit() && hex.len() < 6 => hex.push(h),
                                _ => return None,
                            }
                        }
                        char::from_u32(u32::from_str_radix(&hex, 16).ok()?)?
                    }
                    _ => return None,
                });
            }
            c => out.push(c),
        }
    }
    None
}

impl<'de> Deserialize<'de> for KeyPath {
    /// Read from its display string, e.g. `"links[2].port"`.
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    /// Text and segments of a few paths.
    #[test]
    fn reads_what_display_writes() {
        let p = KeyPath::root().key("links").index(2).key("port");
        assert_eq!("links[2].port".parse::<KeyPath>(), Ok(p));
        assert_eq!(".".parse::<KeyPath>(), Ok(KeyPath::root()));
        let odd = KeyPath::root().key("layout").key("a.b").key("");
        assert_eq!(r#"layout["a.b"][""]"#.parse::<KeyPath>(), Ok(odd));
        let top = KeyPath::root().index(1).key("x");
        assert_eq!("[1].x".parse::<KeyPath>(), Ok(top));
        let esc = KeyPath::root().key("q\"\\\n\t\r\0\u{7f}é");
        assert_eq!(esc.to_string().parse::<KeyPath>(), Ok(esc));
        assert_eq!(r#"["\'"]"#.parse::<KeyPath>(), Ok(KeyPath::root().key("'")));
    }

    /// Text `Display` never writes is refused.
    #[test]
    fn refuses_other_text() {
        for s in [
            "",
            "a..b",
            ".a",
            "a.",
            "a[",
            "a[x]",
            "a[-1]",
            "a[01]",
            "a[]",
            "a b",
            r#"a["x"#,
            r#"a["x"]y"#,
            r#"a["\q"]"#,
            r#"a["\u{zz}"]"#,
            r#"a["\u{110000}"]"#,
            r#"a["\u{1"]"#,
            r#"a["\u1"]"#,
            "a[99999999999999999999999]",
            "a]",
        ] {
            let e = s.parse::<KeyPath>().expect_err(s);
            assert_eq!(e, BadKeyPath(s.to_owned()));
            assert!(e.to_string().contains("isn't a key path"));
        }
    }

    /// JSON reads back the same path; a bad one is a serde error.
    #[test]
    fn deserialises() {
        let p = KeyPath::root().key("nodes").index(0).key("id");
        let json = serde_json::to_string(&p).expect("json");
        assert_eq!(serde_json::from_str::<KeyPath>(&json).expect("read"), p);
        assert!(serde_json::from_str::<KeyPath>("\"a..b\"").is_err());
        assert!(serde_json::from_str::<KeyPath>("3").is_err());
    }

    /// Any segment.
    fn segment() -> impl Strategy<Value = PathSegment> {
        prop_oneof![
            any::<usize>().prop_map(PathSegment::Index),
            any::<String>().prop_map(PathSegment::Key),
            "[a-z_][a-z0-9_-]{0,6}".prop_map(PathSegment::Key),
        ]
    }

    proptest! {
        /// Every path reads back from its text.
        #[test]
        fn round_trips(segs in proptest::collection::vec(segment(), 0..6)) {
            let p: KeyPath = segs.into_iter().collect();
            prop_assert_eq!(p.to_string().parse::<KeyPath>(), Ok(p));
        }
    }
}
