//! Paths inside an upload: made safe (relative, no `..`, forward slashes)
//! before anything is named after them, and resolved against each other so
//! a workflow can point at the converted file of the pipeline it runs.

use crate::error::ImportError;

/// `raw`, a path found in the upload `file`, as a clean relative path:
/// forward slashes, no empty or `.` parts.
///
/// # Errors
/// [`ImportError::UnsafePath`] when `raw` is absolute, names a drive,
/// holds `..` or a NUL, or is empty: such a path could write outside the
/// output folder.
pub fn safe(file: &str, raw: &str) -> Result<String, ImportError> {
    let unsafe_path = || ImportError::UnsafePath {
        file: file.to_owned(),
        path: raw.to_owned(),
    };
    let path = raw.replace('\\', "/");
    let drive = path.as_bytes().get(1) == Some(&b':');
    if path.starts_with('/') || drive || path.contains('\0') {
        return Err(unsafe_path());
    }
    let mut parts = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => return Err(unsafe_path()),
            p => parts.push(p),
        }
    }
    if parts.is_empty() {
        return Err(unsafe_path());
    }
    Ok(parts.join("/"))
}

/// `rel` read from the folder `dir` (`""` or ending in `/`), as a path
/// from the upload root. `None` when it climbs above the root or is
/// absolute.
pub fn join(dir: &str, rel: &str) -> Option<String> {
    if rel.starts_with('/') {
        return None;
    }
    let mut parts: Vec<&str> = dir.split('/').filter(|p| !p.is_empty()).collect();
    for part in rel.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            p => parts.push(p),
        }
    }
    Some(parts.join("/"))
}

/// The path that leads from the folder `dir` (`""` or ending in `/`) to
/// `to`, both from the upload root: `../` for every folder to leave.
pub fn relative(dir: &str, to: &str) -> String {
    let from: Vec<&str> = dir.split('/').filter(|p| !p.is_empty()).collect();
    let target: Vec<&str> = to.split('/').collect();
    let (folders, _) = target.split_at(target.len().saturating_sub(1));
    let common = from.iter().zip(folders).take_while(|(a, b)| a == b).count();
    let mut out = "../".repeat(from.len() - common);
    out.push_str(&target[common..].join("/"));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Clean relative paths pass, tidied.
    #[test]
    fn keeps_relative_paths() {
        assert_eq!(safe("u", "a/b.ktr").expect("ok"), "a/b.ktr");
        assert_eq!(safe("u", "a\\.\\b.ktr").expect("ok"), "a/b.ktr");
        assert_eq!(safe("u", "a//b/").expect("ok"), "a/b");
        assert_eq!(safe("u", "ünï cödé.kjb").expect("ok"), "ünï cödé.kjb");
    }

    /// Anything that can leave the folder is refused.
    #[test]
    fn refuses_escapes() {
        for raw in [
            "/etc/x.ktr",
            "\\x.ktr",
            "C:/x.ktr",
            "c:x",
            "a/../../x",
            "..",
            "",
            "./",
            "a\0b",
        ] {
            let e = safe("u.zip", raw).expect_err(raw);
            assert!(
                matches!(&e, ImportError::UnsafePath { file, path } if file == "u.zip" && path == raw),
                "{raw}: {e:?}"
            );
        }
    }

    /// Joins follow `.` and `..`, never above the root.
    #[test]
    fn joins() {
        assert_eq!(join("a/b/", "c.yaml").as_deref(), Some("a/b/c.yaml"));
        assert_eq!(join("a/b/", "../c.yaml").as_deref(), Some("a/c.yaml"));
        assert_eq!(join("", "./x/c.yaml").as_deref(), Some("x/c.yaml"));
        assert_eq!(join("a/", "../../c.yaml"), None);
        assert_eq!(join("a/", "/c.yaml"), None);
    }

    /// Relative paths climb only as far as needed.
    #[test]
    fn relatives() {
        assert_eq!(relative("", "a/b.yaml"), "a/b.yaml");
        assert_eq!(relative("a/", "a/b.yaml"), "b.yaml");
        assert_eq!(relative("a/x/", "a/b.yaml"), "../b.yaml");
        assert_eq!(relative("x/y/", "b.yaml"), "../../b.yaml");
        assert_eq!(relative("a/", "ab/c.yaml"), "../ab/c.yaml");
    }
}
