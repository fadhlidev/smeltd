//! Unit and real `testcontainers` E2E tests for SSO OIDC (`mock-oauth2-server`)
//! and LDAP/AD (`test-openldap`).

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt as _;
use serde_json::{Value, json};
use testcontainers::core::{IntoContainerPort as _, WaitFor};
use testcontainers::runners::AsyncRunner as _;
use testcontainers::{GenericImage, ImageExt as _, ReuseDirective};
use tokio::sync::OnceCell;
use tower::ServiceExt as _;

use super::ldap::{LdapConfig, LdapProvider, escape_filter};
use super::oidc::{OidcConfig, OidcProvider, map_groups_to_role};
use super::{Auth, Role};
use crate::test_util::temp_dir;

/// Waits until `host:port` accepts TCP connections.
async fn wait_tcp(host: &str, port: u16) {
    let start = std::time::Instant::now();
    while tokio::net::TcpStream::connect((host, port)).await.is_err() {
        assert!(
            start.elapsed().as_secs() < 60,
            "nothing listening on {host}:{port}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

/// Starts or reuses `ghcr.io/navikt/mock-oauth2-server:2.1.10`: `(host, port)`.
async fn oidc_container() -> &'static (String, u16) {
    static S: OnceCell<(String, u16)> = OnceCell::const_new();
    S.get_or_init(|| async {
        let c = GenericImage::new("ghcr.io/navikt/mock-oauth2-server", "2.1.10")
            .with_exposed_port(8080.tcp())
            .with_wait_for(WaitFor::Nothing)
            .with_container_name("smeltd-test-oidc")
            .with_reuse(ReuseDirective::Always)
            .start()
            .await
            .expect("start OIDC testcontainer (is DOCKER_HOST set?)");
        let host = c.get_host().await.expect("oidc host").to_string();
        let port = c.get_host_port_ipv4(8080).await.expect("oidc port");
        std::mem::forget(c);
        wait_tcp(&host, port).await;
        // Wait for the HTTP server to answer discovery.
        let probe_url = format!("http://{host}:{port}/default/.well-known/openid-configuration");
        let client = reqwest::Client::new();
        let start = std::time::Instant::now();
        while client.get(&probe_url).send().await.is_err_and(|_| true) {
            assert!(start.elapsed().as_secs() < 60, "OIDC discovery not ready");
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
        (host, port)
    })
    .await
}

/// Starts or reuses `docker.io/rroemhild/test-openldap:2.1`: `(host, port)`.
/// Pre-seeded Planet Express directory:
/// - base DN: `dc=planetexpress,dc=com`
/// - users: `fry`/`fry` (ship_crew), `professor`/`professor` (admin_staff)
async fn ldap_container() -> &'static (String, u16) {
    static S: OnceCell<(String, u16)> = OnceCell::const_new();
    S.get_or_init(|| async {
        let c = GenericImage::new("docker.io/rroemhild/test-openldap", "2.1")
            .with_exposed_port(10389.tcp())
            .with_wait_for(WaitFor::message_on_stderr("slapd starting"))
            .with_container_name("smeltd-test-ldap")
            .with_reuse(ReuseDirective::Always)
            .start()
            .await
            .expect("start OpenLDAP testcontainer (is DOCKER_HOST set?)");
        let host = c.get_host().await.expect("ldap host").to_string();
        let port = c.get_host_port_ipv4(10389).await.expect("ldap port");
        std::mem::forget(c);
        wait_tcp(&host, port).await;
        (host, port)
    })
    .await
}

/// Sends an HTTP request to `app` and returns `(status, location_header, body)`.
async fn send(
    app: &axum::Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<String>,
) -> (StatusCode, Option<String>, String) {
    let mut b = Request::builder().method(method).uri(uri);
    if let Some(tok) = token {
        b = b.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    if body.is_some() {
        b = b.header(header::CONTENT_TYPE, "application/json");
    }
    let req = b
        .body(Body::from(body.unwrap_or_default()))
        .expect("request");
    let resp = app.clone().oneshot(req).await.expect("oneshot");
    let st = resp.status();
    let loc = resp
        .headers()
        .get(header::LOCATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let bytes = resp.into_body().collect().await.expect("body").to_bytes();
    (st, loc, String::from_utf8_lossy(&bytes).into_owned())
}

/// Verifies RFC 4515 LDAP filter escaping and group-to-role mapping.
#[test]
fn ldap_escape_and_role_mapping() {
    assert_eq!(escape_filter("a*(b)\\c\0"), "a\\2a\\28b\\29\\5cc\\00");
    assert_eq!(
        map_groups_to_role(
            &["devs".into(), "admins".into()],
            &["admins".into()],
            &["devs".into()]
        ),
        Role::Admin
    );
    assert_eq!(
        map_groups_to_role(&["devs".into()], &["admins".into()], &["devs".into()]),
        Role::Editor
    );
    assert_eq!(
        map_groups_to_role(&["guests".into()], &["admins".into()], &["devs".into()]),
        Role::Viewer
    );
}

/// Real OIDC E2E against `ghcr.io/navikt/mock-oauth2-server:2.1.10`:
/// Discovery -> `/auth/oidc/start` -> IdP authorization -> `/auth/oidc/callback`
/// -> verified JWT + session token -> `/auth/me`.
#[tokio::test]
async fn oidc_testcontainer_e2e() {
    let (host, port) = oidc_container().await;
    let issuer = format!("http://{host}:{port}/default");
    let redirect_url = "http://127.0.0.1:8080/api/v1/auth/oidc/callback".to_owned();

    let oidc = Arc::new(OidcProvider::new(OidcConfig {
        name: "MockIdP".into(),
        issuer,
        client_id: "smeltd-client".into(),
        client_secret: Some("smeltd-secret".into()),
        redirect_url,
        scopes: vec!["openid".into(), "profile".into(), "email".into()],
        username_claim: "sub".into(),
        groups_claim: "groups".into(),
        admin_groups: vec!["smeltd-admins".into()],
        editor_groups: vec!["smeltd-editors".into()],
    }));

    let dir = temp_dir("oidc-e2e");
    let proj_dir = dir.join("proj");
    std::fs::create_dir_all(&proj_dir).expect("mkdir");
    let project = Arc::new(crate::Project::open(&proj_dir).expect("project"));
    let files = Arc::new(crate::files::Files::open(&project.dir).expect("files"));
    let auth = Arc::new(Auth::new(dir.join("users.json")).with_oidc(Some(oidc)));
    let app = crate::router(
        smeltd_engine::secrets::StoreLocation {
            file: dir.join("secrets.json"),
            key_file: dir.join("master.key"),
            key: None,
        },
        project,
        files,
        "git".into(),
        Arc::default(),
        auth,
        crate::import::ImportLimits::default(),
    );

    // 1. Discovery endpoint advertises OIDC.
    let (st, _, body) = send(&app, Method::GET, "/api/v1/auth/providers", None, None).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let prov: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(prov["oidc"]["name"], "MockIdP");

    // 2. Start OIDC login -> 302 redirect to mock-oauth2-server with PKCE + state + nonce.
    let (st, loc, body) = send(&app, Method::GET, "/api/v1/auth/oidc/start", None, None).await;
    assert_eq!(st, StatusCode::FOUND, "{body}");
    let auth_url = loc.expect("Location header");
    assert!(auth_url.contains("code_challenge="), "{auth_url}");

    // 3. Submit mock-oauth2-server's interactive login form to obtain `code` + `state`.
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("client");
    let parsed = reqwest::Url::parse(&auth_url).expect("url");
    let q: std::collections::HashMap<String, String> = parsed.query_pairs().into_owned().collect();
    let form = [
        ("username", "alice@example.com"),
        ("claims", r#"{"groups":["smeltd-admins"]}"#),
        ("client_id", q["client_id"].as_str()),
        ("redirect_uri", q["redirect_uri"].as_str()),
        ("scope", q["scope"].as_str()),
        ("state", q["state"].as_str()),
        ("nonce", q["nonce"].as_str()),
        ("code_challenge", q["code_challenge"].as_str()),
        ("code_challenge_method", "S256"),
        ("response_type", "code"),
    ];
    let idp_resp = client
        .post(&auth_url)
        .form(&form)
        .send()
        .await
        .expect("post to mock-oauth2-server");
    assert!(idp_resp.status().is_redirection(), "{}", idp_resp.status());
    let cb_loc = idp_resp
        .headers()
        .get(reqwest::header::LOCATION)
        .expect("callback redirect")
        .to_str()
        .expect("str");
    let cb_url = reqwest::Url::parse(cb_loc).expect("cb url");
    let cb_query = cb_url.query().expect("cb query");

    // 4. Complete callback on Smeltd -> exchanges code, verifies JWKS signature, issues session!
    let (st, _, body) = send(
        &app,
        Method::GET,
        &format!("/api/v1/auth/oidc/callback?{cb_query}"),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let signed_in: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(signed_in["user"], "alice@example.com");
    assert_eq!(signed_in["role"], "admin");
    let token = signed_in["token"].as_str().expect("token");

    // 5. Use session token on `/api/v1/auth/me` and Admin-only `/api/v1/audit`.
    let (st, _, body) = send(&app, Method::GET, "/api/v1/auth/me", Some(token), None).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let me: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(me["user"], "alice@example.com");
    assert_eq!(me["role"], "admin");

    let (st, _, _) = send(&app, Method::GET, "/api/v1/audit", Some(token), None).await;
    assert_eq!(st, StatusCode::OK);

    let _ = std::fs::remove_dir_all(&dir);
}

/// Real LDAP E2E against `docker.io/rroemhild/test-openldap:2.1`:
/// tests `POST /api/v1/auth/login` for wrong password (401), `fry` (Viewer),
/// and `professor` (Admin via `admin_staff` group).
#[tokio::test]
async fn ldap_testcontainer_e2e() {
    let (host, port) = ldap_container().await;
    let ldap = Arc::new(LdapProvider::new(LdapConfig {
        url: format!("ldap://{host}:{port}"),
        bind_dn: Some("cn=admin,dc=planetexpress,dc=com".into()),
        bind_password: Some("GoodNewsEveryone".into()),
        base_dn: "dc=planetexpress,dc=com".into(),
        user_filter: "(uid={username})".into(),
        group_filter: Some("(&(objectClass=Group)(member={dn}))".into()),
        group_attr: "cn".into(),
        admin_groups: vec!["admin_staff".into()],
        editor_groups: vec!["ship_crew".into()],
        starttls: false,
    }));

    let dir = temp_dir("ldap-e2e");
    let proj_dir = dir.join("proj");
    std::fs::create_dir_all(&proj_dir).expect("mkdir");
    let project = Arc::new(crate::Project::open(&proj_dir).expect("project"));
    let files = Arc::new(crate::files::Files::open(&project.dir).expect("files"));
    let auth = Arc::new(Auth::new(dir.join("users.json")).with_ldap(Some(ldap)));
    let app = crate::router(
        smeltd_engine::secrets::StoreLocation {
            file: dir.join("secrets.json"),
            key_file: dir.join("master.key"),
            key: None,
        },
        project,
        files,
        "git".into(),
        Arc::default(),
        auth,
        crate::import::ImportLimits::default(),
    );

    // 1. Wrong password -> 401.
    let (st, _, _) = send(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "user": "professor", "password": "wrong" }).to_string()),
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    // 2. Empty password -> 401 (never anonymous bind).
    let (st, _, _) = send(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "user": "professor", "password": "" }).to_string()),
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    // 3. `professor` (`admin_staff` group) -> Admin session!
    let (st, _, body) = send(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "user": "professor", "password": "professor" }).to_string()),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let signed: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(signed["user"], "professor");
    assert_eq!(signed["role"], "admin");
    let prof_tok = signed["token"].as_str().expect("tok");

    let (st, _, _) = send(&app, Method::GET, "/api/v1/audit", Some(prof_tok), None).await;
    assert_eq!(st, StatusCode::OK);

    // 4. `fry` (`ship_crew` group) -> Editor session (blocked from Admin `/audit`).
    let (st, _, body) = send(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "user": "fry", "password": "fry" }).to_string()),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let fry: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(fry["user"], "fry");
    assert_eq!(fry["role"], "editor");
    let fry_tok = fry["token"].as_str().expect("tok");

    let (st, _, _) = send(&app, Method::GET, "/api/v1/audit", Some(fry_tok), None).await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let _ = std::fs::remove_dir_all(&dir);
}
