//! Why an input could not be imported at all. Problems with single steps or
//! settings never end up here: they go to the [`crate::Report`] and the rest
//! of the file is still converted.

/// An input that can't be read as a definition.
#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    /// The file name says nothing we can read.
    #[error(
        "{file} is not a file that can be imported. Use a .ktr, .kjb, repository .xml or .zip file."
    )]
    UnknownKind {
        /// File name as given.
        file: String,
    },
    /// The bytes are not text in the declared character set.
    #[error("{file} can't be read as text: {detail}.")]
    Encoding {
        /// File name.
        file: String,
        /// Character set problem.
        detail: String,
    },
    /// The text is not well-formed XML (or holds a DTD).
    #[error("{file} is not valid XML (line {line}, column {column}).")]
    Xml {
        /// File name.
        file: String,
        /// 1-based line of the first problem.
        line: u32,
        /// 1-based column of the first problem.
        column: u32,
        /// Parser message.
        detail: String,
    },
    /// Valid XML, but not the document the file name promises.
    #[error("{file} doesn't hold a {expected} definition (its root element is <{found}>).")]
    WrongRoot {
        /// File name.
        file: String,
        /// What was expected, in plain words.
        expected: &'static str,
        /// Root element found.
        found: String,
    },
    /// A converted definition could not be written as YAML.
    #[error("{file} could not be written as YAML.")]
    Write {
        /// File name.
        file: String,
        /// Serialiser or formatter message.
        detail: String,
    },
}

impl ImportError {
    /// Technical cause behind the message, when there is one.
    pub fn detail(&self) -> Option<&str> {
        match self {
            Self::Encoding { detail, .. }
            | Self::Xml { detail, .. }
            | Self::Write { detail, .. } => Some(detail),
            Self::UnknownKind { .. } | Self::WrongRoot { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Messages name the file and carry the detail separately.
    #[test]
    fn messages_and_details() {
        let e = ImportError::UnknownKind {
            file: "a.txt".into(),
        };
        assert!(e.to_string().starts_with("a.txt is not a file"));
        assert_eq!(e.detail(), None);
        let e = ImportError::Xml {
            file: "a.ktr".into(),
            line: 3,
            column: 4,
            detail: "boom".into(),
        };
        assert_eq!(e.to_string(), "a.ktr is not valid XML (line 3, column 4).");
        assert_eq!(e.detail(), Some("boom"));
        let e = ImportError::WrongRoot {
            file: "a.ktr".into(),
            expected: "pipeline",
            found: "job".into(),
        };
        assert!(e.to_string().contains("<job>"));
        assert_eq!(e.detail(), None);
        let e = ImportError::Write {
            file: "a".into(),
            detail: "d".into(),
        };
        assert_eq!(e.detail(), Some("d"));
        let e = ImportError::Encoding {
            file: "a".into(),
            detail: "d".into(),
        };
        assert_eq!(e.detail(), Some("d"));
    }
}
