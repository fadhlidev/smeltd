//! Names of project files the API manages by name (connections,
//! environments) and listing them.

use std::sync::Arc;

use axum::http::StatusCode;

use crate::error::ApiError;
use crate::files::Files;

/// True when `name` can name a file of `dir/<name>.yaml`: letters,
/// digits, `_` and `-`, not starting with `-`.
pub fn is_name(name: &str) -> bool {
    smeltd_spec::connection::is_connection_name(name)
}

/// `name` when [`is_name`] accepts it, else 400 `invalid_name` naming
/// `what` ("connection", "environment").
pub fn checked<'a>(what: &str, name: &'a str) -> Result<&'a str, ApiError> {
    if is_name(name) {
        return Ok(name);
    }
    Err(ApiError {
        status: StatusCode::BAD_REQUEST,
        code: "invalid_name",
        message: format!(
            "\"{name}\" can't name {} {what}. Use letters, digits, \"_\" and \"-\", not starting with \"-\".",
            if what.starts_with(['a', 'e', 'i', 'o', 'u']) {
                "an"
            } else {
                "a"
            }
        ),
        issues: None,
    })
}

/// Names of the `dir/<name>.yaml` files of the project, sorted; files in
/// sub folders and other names are left out.
pub async fn yaml_files(files: &Arc<Files>, dir: &str) -> Result<Vec<String>, ApiError> {
    let prefix = format!("{dir}/");
    let mut out: Vec<String> = files
        .entries()
        .await?
        .into_iter()
        .filter(|e| e.kind == "file")
        .filter_map(|e| {
            let name = e.path.strip_prefix(&prefix)?.strip_suffix(".yaml")?;
            is_name(name).then(|| name.to_owned())
        })
        .collect();
    out.sort();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::temp_dir;

    /// Names follow the file name rule; messages pick "a" or "an".
    #[test]
    fn checks_names() {
        assert_eq!(checked("connection", "shop-1").ok(), Some("shop-1"));
        for bad in ["", "-x", "a/b", "a.b", "../x"] {
            let e = checked("environment", bad).expect_err(bad);
            assert_eq!(e.code, "invalid_name");
            assert!(e.message.contains("name an environment"), "{}", e.message);
        }
        let e = checked("connection", "").expect_err("empty");
        assert!(e.message.contains("name a connection"), "{}", e.message);
    }

    /// Only `dir/<name>.yaml` files list, sorted.
    #[tokio::test]
    async fn lists_yaml_files() {
        let dir = temp_dir("names-list");
        for f in [
            "env/b.yaml",
            "env/a.yaml",
            "env/x.txt",
            "env/s/c.yaml",
            "env/-d.yaml",
            "other/e.yaml",
        ] {
            let p = dir.join(f);
            std::fs::create_dir_all(p.parent().expect("parent")).expect("dirs");
            std::fs::write(p, "").expect("write");
        }
        let files = Arc::new(Files::open(&dir).expect("files"));
        assert_eq!(yaml_files(&files, "env").await.expect("list"), ["a", "b"]);
        assert!(yaml_files(&files, "none").await.expect("list").is_empty());
    }
}
