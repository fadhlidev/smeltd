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
    /// A path inside the upload that could land outside the output folder.
    #[error(
        "{file} holds the path \"{path}\", which leaves the import folder. Only relative paths without \"..\" can be imported."
    )]
    UnsafePath {
        /// Upload (or archive) it came from.
        file: String,
        /// The offending path.
        path: String,
    },
    /// The upload is bigger than the import limits allow.
    #[error("{file} is too big to import: {what}. Split the upload or raise the limit.")]
    TooBig {
        /// Upload (or archive entry) that crossed the limit.
        file: String,
        /// Which limit, in plain words.
        what: String,
    },
    /// A ZIP archive that can't be read.
    #[error("{file} can't be read as a ZIP archive.")]
    Archive {
        /// Archive name.
        file: String,
        /// Reader message.
        detail: String,
    },
    /// Nothing in the upload can be imported.
    #[error("{file} holds no .ktr, .kjb or repository .xml file to import.")]
    Empty {
        /// Upload name.
        file: String,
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
            | Self::Archive { detail, .. }
            | Self::Write { detail, .. } => Some(detail),
            Self::UnknownKind { .. }
            | Self::WrongRoot { .. }
            | Self::UnsafePath { .. }
            | Self::TooBig { .. }
            | Self::Empty { .. } => None,
        }
    }

    /// The file the error is about, as named in the upload.
    pub fn file(&self) -> &str {
        match self {
            Self::UnknownKind { file }
            | Self::Encoding { file, .. }
            | Self::Xml { file, .. }
            | Self::WrongRoot { file, .. }
            | Self::UnsafePath { file, .. }
            | Self::TooBig { file, .. }
            | Self::Archive { file, .. }
            | Self::Empty { file }
            | Self::Write { file, .. } => file,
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
        assert_eq!(e.file(), "a");
    }

    /// Upload-level errors: paths, limits, archives, empty uploads.
    #[test]
    fn upload_errors() {
        let e = ImportError::UnsafePath {
            file: "u.zip".into(),
            path: "../x.ktr".into(),
        };
        assert!(e.to_string().contains("\"../x.ktr\""), "{e}");
        assert_eq!((e.detail(), e.file()), (None, "u.zip"));
        let e = ImportError::TooBig {
            file: "u.zip".into(),
            what: "more than 2 files".into(),
        };
        assert_eq!(
            e.to_string(),
            "u.zip is too big to import: more than 2 files. Split the upload or raise the limit."
        );
        assert_eq!(e.detail(), None);
        let e = ImportError::Archive {
            file: "u.zip".into(),
            detail: "bad".into(),
        };
        assert_eq!(e.detail(), Some("bad"));
        let e = ImportError::Empty { file: "u".into() };
        assert!(e.to_string().starts_with("u holds no"));
        assert_eq!((e.detail(), e.file()), (None, "u"));
        for e in [
            ImportError::UnknownKind { file: "k".into() },
            ImportError::Xml {
                file: "k".into(),
                line: 1,
                column: 1,
                detail: String::new(),
            },
            ImportError::WrongRoot {
                file: "k".into(),
                expected: "x",
                found: "y".into(),
            },
            ImportError::Write {
                file: "k".into(),
                detail: String::new(),
            },
        ] {
            assert_eq!(e.file(), "k");
        }
    }
}
