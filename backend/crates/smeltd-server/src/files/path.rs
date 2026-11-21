//! Project-relative file paths as the file API accepts them.
//!
//! A path is `/`-separated, relative to the project folder, and every part is
//! a plain name: no empty parts, no `.`/`..`, no backslash, colon or NUL, and
//! no part starting with `.`. The last rule keeps `.git/` and the revision
//! store `.smeltd/` out of reach of the API. The folder handle in
//! [`super::store`] still refuses symlinks leading outside the project; this
//! check makes the common mistakes a clear 400 instead.

use super::error::FileError;

/// Longest path accepted, in bytes.
const MAX_LEN: usize = 1024;

/// A checked project-relative path (`pipelines/daily.pipeline.yaml`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelPath(String);

impl RelPath {
    /// Checks `raw` against the rules in the module doc.
    ///
    /// # Errors
    /// [`FileError::InvalidPath`] naming the rule that failed.
    pub fn parse(raw: &str) -> Result<Self, FileError> {
        let bad = |why: &str| Err(FileError::InvalidPath(format!("\"{raw}\" {why}")));
        if raw.is_empty() {
            return Err(FileError::InvalidPath("The file path is empty.".into()));
        }
        if raw.len() > MAX_LEN {
            return bad("is longer than 1024 bytes.");
        }
        if raw.contains(['\\', ':', '\0']) {
            return bad("has a backslash, colon or NUL; use / between folders.");
        }
        for part in raw.split('/') {
            if part.is_empty() {
                return bad("must be relative to the project, with one / between names.");
            }
            if part.starts_with('.') {
                return bad("has a part starting with \".\"; hidden files and .. aren't served.");
            }
        }
        Ok(Self(raw.to_owned()))
    }

    /// The path as given (`a/b/c.yaml`).
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Folder part (`a/b`), or `None` for a file at the project root.
    pub fn parent(&self) -> Option<&str> {
        self.0.rsplit_once('/').map(|(p, _)| p)
    }

    /// Last part (`c.yaml`).
    pub fn file_name(&self) -> &str {
        self.0.rsplit_once('/').map_or(&self.0, |(_, n)| n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Plain relative paths pass and split into folder and name.
    #[test]
    fn accepts_relative_paths() {
        let p = RelPath::parse("pipelines/sub/a.pipeline.yaml").expect("ok");
        assert_eq!(p.as_str(), "pipelines/sub/a.pipeline.yaml");
        assert_eq!(p.parent(), Some("pipelines/sub"));
        assert_eq!(p.file_name(), "a.pipeline.yaml");
        let root = RelPath::parse("smeltd.yaml").expect("ok");
        assert_eq!((root.parent(), root.file_name()), (None, "smeltd.yaml"));
    }

    /// Every rule rejects with a message pointing at it.
    #[test]
    fn rejects_unsafe_paths() {
        let cases = [
            ("", "empty"),
            ("/etc/passwd", "relative"),
            ("a//b", "relative"),
            ("a/", "relative"),
            ("../x", "\".\""),
            ("a/./b", "\".\""),
            (".git/config", "\".\""),
            (".smeltd/history/x", "\".\""),
            ("a\\b", "backslash"),
            ("C:/x", "colon"),
            ("a\0b", "NUL"),
        ];
        for (raw, why) in cases {
            let e = RelPath::parse(raw).expect_err(raw);
            assert!(e.to_string().contains(why), "{raw}: {e}");
        }
        let long = "a".repeat(MAX_LEN + 1);
        assert!(
            RelPath::parse(&long)
                .expect_err("long")
                .to_string()
                .contains("1024")
        );
        assert!(RelPath::parse(&"a".repeat(MAX_LEN)).is_ok());
    }
}
