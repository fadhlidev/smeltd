//! Static SPA asset server for Smeltd Studio (`frontend/out/`).
//!
//! When built with the `embed-ui` Cargo feature, every exported HTML/JS/CSS
//! asset from `frontend/out/` is embedded into the single `smeltd` binary via
//! `rust-embed`. At runtime, setting `SMELTD_UI_DIR` overrides embedded assets
//! with a local directory on disk (useful for development or custom themes).

use std::borrow::Cow;
use std::path::{Component, Path, PathBuf};

use axum::http::{HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};

/// Embedded static SPA bundle compiled from `frontend/out/`.
#[cfg(feature = "embed-ui")]
#[derive(rust_embed::RustEmbed)]
#[folder = "../../../frontend/out"]
struct EmbeddedAssets;

/// Reads a static asset from `dir` on disk, guarding against path traversal.
fn read_disk_asset(dir: &Path, rel: &str) -> Option<Cow<'static, [u8]>> {
    let mut clean = PathBuf::new();
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(seg) => clean.push(seg),
            Component::CurDir => {}
            _ => return None,
        }
    }
    let full = dir.join(clean);
    if !full.is_file() {
        return None;
    }
    std::fs::read(full).ok().map(Cow::Owned)
}

/// Reads a static asset from `SMELTD_UI_DIR` (if set) or the embedded bundle.
fn load_asset(rel: &str) -> Option<Cow<'static, [u8]>> {
    if let Ok(dir) = std::env::var("SMELTD_UI_DIR")
        && !dir.trim().is_empty()
    {
        return read_disk_asset(Path::new(dir.trim()), rel);
    }
    #[cfg(feature = "embed-ui")]
    {
        EmbeddedAssets::get(rel).map(|f| f.data)
    }
    #[cfg(not(feature = "embed-ui"))]
    {
        let _ = rel;
        None
    }
}

/// Resolves a browser request path to a static export file name and its bytes.
fn resolve_spa_asset(path: &str) -> Option<(String, Cow<'static, [u8]>)> {
    let trimmed = path.trim_start_matches('/').trim_end_matches('/');
    if trimmed.is_empty() {
        return load_asset("index.html").map(|b| ("index.html".to_owned(), b));
    }
    // 1. Exact file match (JS, CSS, icons, manifest, pre-rendered .html, .txt).
    if let Some(bytes) = load_asset(trimmed) {
        return Some((trimmed.to_owned(), bytes));
    }
    // 2. Next.js static export clean-URL page (`connections` -> `connections.html`).
    let html = format!("{trimmed}.html");
    if let Some(bytes) = load_asset(&html) {
        return Some((html, bytes));
    }
    // 3. Directory index (`connections/` -> `connections/index.html`).
    let idx = format!("{trimmed}/index.html");
    if let Some(bytes) = load_asset(&idx) {
        return Some((idx, bytes));
    }
    // 4. SPA client-side route fallback (only when path has no file extension).
    if !trimmed.rsplit('/').next().unwrap_or("").contains('.')
        && let Some(bytes) = load_asset("index.html")
    {
        return Some(("index.html".to_owned(), bytes));
    }
    None
}

/// Builds an HTTP response with inferred MIME type and appropriate `Cache-Control`.
fn asset_response(name: &str, bytes: Cow<'static, [u8]>, status: StatusCode) -> Response {
    let mime = mime_guess::from_path(name).first_or_octet_stream();
    let cache = if name.starts_with("_next/static/") {
        "public, max-age=31536000, immutable"
    } else if name.ends_with(".html") {
        "no-cache"
    } else {
        "public, max-age=3600"
    };
    let mut resp = (status, bytes.into_owned()).into_response();
    if let Ok(ct) = HeaderValue::from_str(mime.as_ref()) {
        resp.headers_mut().insert(header::CONTENT_TYPE, ct);
    }
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    resp
}

/// Axum fallback handler serving Smeltd Studio's static SPA bundle.
///
/// Paths under `/api/` are never rewritten to `index.html` and always return `404`.
pub async fn serve_spa(uri: Uri) -> Response {
    let path = uri.path();
    if path == "/api" || path.starts_with("/api/") {
        return StatusCode::NOT_FOUND.into_response();
    }
    if let Some((name, bytes)) = resolve_spa_asset(path) {
        return asset_response(&name, bytes, StatusCode::OK);
    }
    if let Some(bytes) = load_asset("404.html") {
        return asset_response("404.html", bytes, StatusCode::NOT_FOUND);
    }
    StatusCode::NOT_FOUND.into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_disk_spa_routes_and_headers() {
        let dir = std::env::temp_dir().join(format!("smeltd-ui-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("_next/static/chunks")).expect("mkdir");
        std::fs::write(dir.join("index.html"), b"<html>root</html>").expect("index");
        std::fs::write(dir.join("connections.html"), b"<html>conn</html>").expect("conn");
        std::fs::write(dir.join("_next/static/chunks/app.js"), b"console.log(1);").expect("js");

        assert_eq!(
            read_disk_asset(&dir, "index.html").as_deref(),
            Some(b"<html>root</html>".as_slice())
        );
        // Path traversal is blocked.
        assert!(read_disk_asset(&dir, "../Cargo.toml").is_none());
        let _ = std::fs::remove_dir_all(&dir);

        let js_resp = asset_response(
            "_next/static/chunks/app.js",
            Cow::Borrowed(b"console.log(1);"),
            StatusCode::OK,
        );
        assert_eq!(
            js_resp.headers().get(header::CACHE_CONTROL).expect("cc"),
            "public, max-age=31536000, immutable"
        );
        let html_resp = asset_response("index.html", Cow::Borrowed(b"<html>"), StatusCode::OK);
        assert_eq!(
            html_resp.headers().get(header::CACHE_CONTROL).expect("cc"),
            "no-cache"
        );
    }

    #[tokio::test]
    async fn api_paths_never_fallback_to_spa() {
        let resp = serve_spa(Uri::from_static("/api/v1/does-not-exist")).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[cfg(feature = "embed-ui")]
    #[tokio::test]
    async fn embedded_spa_serves_root_and_clean_routes() {
        let root = serve_spa(Uri::from_static("/")).await;
        assert_eq!(root.status(), StatusCode::OK);
        assert_eq!(
            root.headers().get(header::CONTENT_TYPE).expect("ct"),
            "text/html"
        );
        let conn = serve_spa(Uri::from_static("/connections")).await;
        assert_eq!(conn.status(), StatusCode::OK);
    }
}
