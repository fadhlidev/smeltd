//! Field metadata shared by many converters: source type names to Smeltd
//! value types, and date masks from the source's pattern letters (`yyyy-MM-dd`)
//! to Smeltd's `%Y-%m-%d`.
//!
//! The mask translation is our own: the crates that read the source pattern
//! language (`simpledateformat` 0.1, `java-compat-rs` 0.1) format dates
//! themselves instead of translating patterns, are barely adopted, and
//! would add a second date library next to chrono.

use serde_json::{Map, Value};

/// Smeltd type name for a source type name, `None` when it has none.
/// Missing or `None` types read as text, like the source does.
pub fn value_type(source: Option<&str>) -> Option<&'static str> {
    Some(match source.map(str::trim).unwrap_or("String") {
        "" | "-" | "None" | "String" | "Internet Address" => "string",
        "Integer" => "integer",
        "Number" => "number",
        "BigNumber" => "big_number",
        "Boolean" => "boolean",
        "Date" => "date",
        "Timestamp" => "timestamp",
        "Binary" => "binary",
        _ => return None,
    })
}

/// Whether `mask` is meant for dates (it holds a date or time letter outside
/// quotes) rather than numbers (`#,##0.00`).
pub fn is_date_mask(mask: &str) -> bool {
    let mut quoted = false;
    for c in mask.chars() {
        match c {
            '\'' => quoted = !quoted,
            'y' | 'M' | 'd' | 'H' | 'h' | 'm' | 's' | 'S' | 'E' | 'a' | 'k' | 'K' | 'z' | 'Z'
            | 'X' | 'D' | 'u'
                if !quoted =>
            {
                return true;
            }
            _ => {}
        }
    }
    false
}

/// Translates a source date mask into Smeltd's form. Returns the new mask
/// and the pattern letters that have no counterpart (left out).
pub fn date_mask(mask: &str) -> (String, Vec<char>) {
    let chars: Vec<char> = mask.chars().collect();
    let mut out = String::with_capacity(mask.len() + 4);
    let mut lost = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '\'' {
            i = quoted(&chars, i + 1, &mut out);
            continue;
        }
        if !c.is_ascii_alphabetic() {
            if c == '%' {
                out.push_str("%%");
            } else {
                out.push(c);
            }
            i += 1;
            continue;
        }
        let run = chars[i..].iter().take_while(|&&x| x == c).count();
        match letter(c, run) {
            Some(spec) => out.push_str(spec),
            None => {
                if !lost.contains(&c) {
                    lost.push(c);
                }
            }
        }
        i += run;
    }
    (out, lost)
}

/// Copies quoted literal text starting after the opening quote at `i`;
/// `''` is one quote. Returns the index after the closing quote.
fn quoted(chars: &[char], mut i: usize, out: &mut String) -> usize {
    if chars.get(i) == Some(&'\'') {
        out.push('\'');
        return i + 1;
    }
    while i < chars.len() {
        match chars[i] {
            '\'' if chars.get(i + 1) == Some(&'\'') => {
                out.push('\'');
                i += 2;
            }
            '\'' => return i + 1,
            '%' => {
                out.push_str("%%");
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    i
}

/// Smeltd specifier for `run` repeats of the pattern letter `c`.
fn letter(c: char, run: usize) -> Option<&'static str> {
    Some(match (c, run) {
        ('y' | 'u', 2) => "%y",
        ('y' | 'u', _) => "%Y",
        ('M', 1) => "%-m",
        ('M', 2) => "%m",
        ('M', 3) => "%b",
        ('M', _) => "%B",
        ('d', 1) => "%-d",
        ('d', _) => "%d",
        ('D', _) => "%j",
        ('H', 1) => "%-H",
        ('H', _) => "%H",
        ('k', _) => "%H",
        ('h', 1) => "%-I",
        ('h', _) => "%I",
        ('K', _) => "%I",
        ('m', 1) => "%-M",
        ('m', _) => "%M",
        ('s', 1) => "%-S",
        ('s', _) => "%S",
        ('S', 1..=3) => "%3f",
        ('S', 4..=6) => "%6f",
        ('S', _) => "%9f",
        ('a', _) => "%p",
        ('E', 1..=3) => "%a",
        ('E', _) => "%A",
        ('Z', _) => "%z",
        ('X', 1 | 2) => "%z",
        ('X', _) => "%:z",
        ('z', _) => "%Z",
        _ => return None,
    })
}

/// The `format:` mapping of a field from its source mask, decimal and
/// grouping symbols, or `None` when none is set. Problems (letters left out,
/// separators longer than one character) are pushed to `notes`.
pub fn format(
    mask: Option<&str>,
    decimal: Option<&str>,
    grouping: Option<&str>,
    notes: &mut Vec<String>,
) -> Option<Value> {
    let mut f = Map::new();
    if let Some(m) = mask.filter(|m| !m.trim().is_empty()) {
        if is_date_mask(m) {
            let (out, lost) = date_mask(m);
            if !lost.is_empty() {
                let letters: String = lost.into_iter().collect();
                notes.push(format!(
                    "date mask \"{m}\": letters \"{letters}\" were left out"
                ));
            }
            f.insert("mask".into(), out.into());
        } else {
            f.insert("mask".into(), m.into());
        }
    }
    for (key, v) in [("decimal", decimal), ("grouping", grouping)] {
        match v {
            Some(s) if s.chars().count() == 1 => {
                f.insert(key.into(), s.into());
            }
            Some(s) if !s.is_empty() => {
                notes.push(format!("{key} symbol \"{s}\" is not one character"))
            }
            _ => {}
        }
    }
    (!f.is_empty()).then_some(Value::Object(f))
}

/// The JSON value of the constant text `text` for a field of Smeltd type
/// `ty`: numbers and yes/no values become JSON numbers and booleans (the
/// engine reads those types only so), other types stay text. `decimal`
/// and `grouping` are the source's symbols for numbers. `None` when the
/// text is not a plain value of the type (e.g. a `${VAR}` reference).
pub fn typed_value(
    ty: &str,
    text: &str,
    decimal: Option<&str>,
    grouping: Option<&str>,
) -> Option<Value> {
    let t = text.trim();
    let plain = |t: &str| -> String {
        let mut s = t.to_owned();
        if let Some(g) = grouping.filter(|g| !g.is_empty()) {
            s = s.replace(g, "");
        }
        if let Some(d) = decimal.filter(|d| !d.is_empty() && *d != ".") {
            s = s.replace(d, ".");
        }
        s
    };
    match ty {
        "integer" => plain(t).parse::<i64>().ok().map(Value::from),
        "number" => plain(t)
            .parse::<f64>()
            .ok()
            .filter(|n| n.is_finite())
            .map(Value::from),
        "boolean" => match t.to_ascii_lowercase().as_str() {
            "y" | "yes" | "true" | "1" => Some(true.into()),
            "n" | "no" | "false" | "0" => Some(false.into()),
            _ => None,
        },
        _ => Some(text.into()),
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;

    /// Numbers and yes/no become JSON values; other types stay text.
    #[test]
    fn typed_values() {
        assert_eq!(typed_value("integer", " 7 ", None, None), Some(json!(7)));
        assert_eq!(
            typed_value("integer", "1.234", None, Some(".")),
            Some(json!(1234))
        );
        assert_eq!(typed_value("integer", "1.5", None, None), None);
        assert_eq!(typed_value("integer", "${N}", None, None), None);
        assert_eq!(
            typed_value("number", "1.234,5", Some(","), Some(".")),
            Some(json!(1234.5))
        );
        assert_eq!(
            typed_value("number", "2.5", Some("."), Some("")),
            Some(json!(2.5))
        );
        assert_eq!(typed_value("number", "NaN", None, None), None);
        for (t, b) in [
            ("Y", true),
            ("yes", true),
            ("TRUE", true),
            ("1", true),
            ("n", false),
            ("No", false),
            ("false", false),
            ("0", false),
        ] {
            assert_eq!(typed_value("boolean", t, None, None), Some(json!(b)), "{t}");
        }
        assert_eq!(typed_value("boolean", "maybe", None, None), None);
        assert_eq!(typed_value("date", " x ", None, None), Some(json!(" x ")));
    }

    /// Every known type name maps; unknown ones don't.
    #[test]
    fn value_types() {
        for (s, t) in [
            (None, "string"),
            (Some("String"), "string"),
            (Some(" Integer "), "integer"),
            (Some("Number"), "number"),
            (Some("BigNumber"), "big_number"),
            (Some("Boolean"), "boolean"),
            (Some("Date"), "date"),
            (Some("Timestamp"), "timestamp"),
            (Some("Binary"), "binary"),
            (Some("Internet Address"), "string"),
            (Some("None"), "string"),
            (Some("-"), "string"),
            (Some(""), "string"),
        ] {
            assert_eq!(value_type(s), Some(t), "{s:?}");
        }
        assert_eq!(value_type(Some("Serializable")), None);
    }

    /// Date and number masks are told apart; quoted text doesn't count.
    #[test]
    fn mask_kinds() {
        assert!(is_date_mask("yyyy-MM-dd"));
        assert!(is_date_mask("HH:mm"));
        assert!(!is_date_mask("#,##0.00"));
        assert!(!is_date_mask("'day'0"));
        assert!(!is_date_mask(""));
    }

    /// Common masks translate; quotes and percent signs stay literal.
    #[test]
    fn date_masks() {
        let t = |m| date_mask(m).0;
        assert_eq!(t("yyyy-MM-dd"), "%Y-%m-%d");
        assert_eq!(t("dd/MM/yy HH:mm:ss.SSS"), "%d/%m/%y %H:%M:%S.%3f");
        assert_eq!(t("d-M-yyyy h:m:s a"), "%-d-%-m-%Y %-I:%-M:%-S %p");
        assert_eq!(t("EEE, dd MMM yyyy"), "%a, %d %b %Y");
        assert_eq!(t("EEEE MMMM"), "%A %B");
        assert_eq!(t("yyyyMMdd'T'HHmmssZ"), "%Y%m%dT%H%M%S%z");
        assert_eq!(t("XXX X z"), "%:z %z %Z");
        assert_eq!(t("'it''s' '' 100%"), "it's ' 100%%");
        assert_eq!(t("'50%'"), "50%%");
        assert_eq!(t("SSSSSS SSSSSSSSS D k K uuuu"), "%6f %9f %j %H %I %Y");
        assert_eq!(t("'open"), "open");
    }

    /// Letters with no counterpart are listed once and left out.
    #[test]
    fn lost_letters() {
        let (out, lost) = date_mask("yyyy G w W F");
        assert_eq!(out, "%Y    ");
        assert_eq!(lost, ['G', 'w', 'W', 'F']);
        let (_, lost) = date_mask("G G");
        assert_eq!(lost, ['G']);
    }

    /// The format mapping keeps what is set and reports what it can't hold.
    #[test]
    fn formats() {
        let mut notes = Vec::new();
        assert_eq!(format(None, None, None, &mut notes), None);
        assert_eq!(format(Some(" "), Some(""), None, &mut notes), None);
        assert_eq!(
            format(Some("dd.MM.yyyy"), Some(","), Some("."), &mut notes),
            Some(json!({ "mask": "%d.%m.%Y", "decimal": ",", "grouping": "." }))
        );
        assert_eq!(
            format(Some("#,##0.00"), None, None, &mut notes),
            Some(json!({ "mask": "#,##0.00" }))
        );
        assert!(notes.is_empty());
        assert_eq!(
            format(Some("yyyy G"), Some("ab"), None, &mut notes),
            Some(json!({ "mask": "%Y " }))
        );
        assert_eq!(notes.len(), 2, "{notes:?}");
        assert!(notes[0].contains("\"G\""));
        assert!(notes[1].contains("decimal symbol \"ab\""));
    }

    proptest! {
        /// Any mask translates without panicking.
        #[test]
        fn never_panics(m in "\\PC{0,30}") {
            let _ = date_mask(&m);
            let _ = is_date_mask(&m);
        }
    }
}
