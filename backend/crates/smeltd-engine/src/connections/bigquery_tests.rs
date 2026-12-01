//! Tests of the BigQuery REST client: connection settings, sign-in,
//! request bodies and answers. Statements against a server run in the
//! node and task tests (the BigQuery emulator).

use std::collections::BTreeMap;

use jsonwebtoken::{DecodingKey, Validation};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;

use super::*;
use crate::connections::config::{Driver, PoolConfig};

/// A throwaway RSA key (PKCS#8) made for these tests only.
const KEY: &str = include_str!("testdata/snowflake_test_key_pkcs8.pem");
/// Its public key.
const KEY_PUB: &str = include_str!("testdata/snowflake_test_key_pub.pem");

/// A BigQuery connection signing in with `password`.
fn conn(password: &str) -> Connection {
    Connection {
        name: Some("bq".into()),
        driver: Driver::Bigquery,
        host: None,
        port: None,
        database: "shop".into(),
        user: None,
        password: Some(password.into()),
        sslmode: SslMode::default(),
        options: BTreeMap::from([("dataset".into(), "sales".into())]),
        pool: PoolConfig::default(),
    }
}

/// A service account key file exchanging tokens at `token_uri`.
fn key_file(token_uri: Option<&str>) -> String {
    let mut v = json!({
        "type": "service_account",
        "client_email": "etl@shop.iam.gserviceaccount.com",
        "private_key": KEY,
    });
    if let Some(u) = token_uri {
        v["token_uri"] = u.into();
    }
    v.to_string()
}

/// Serves `answers` one per connection on a local port, in order, and
/// hands back every request it read (head and body).
async fn serve(answers: Vec<(u16, String)>) -> (u16, tokio::task::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let handle = tokio::spawn(async move {
        let mut seen = Vec::new();
        for (status, body) in answers {
            let (mut s, _) = listener.accept().await.expect("accept");
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                let n = s.read(&mut chunk).await.expect("read");
                buf.extend_from_slice(&chunk[..n]);
                let text = String::from_utf8_lossy(&buf).to_string();
                if let Some(end) = text.find("\r\n\r\n") {
                    let len = text[..end]
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                        })
                        .unwrap_or(0);
                    if buf.len() >= end + 4 + len {
                        break;
                    }
                }
                if n == 0 {
                    break;
                }
            }
            seen.push(String::from_utf8_lossy(&buf).to_string());
            let reply = format!(
                "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\n\
                 content-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            s.write_all(reply.as_bytes()).await.expect("write");
            s.shutdown().await.ok();
        }
        seen
    });
    (port, handle)
}

/// A client of a test server on `port` with `password`.
fn local(port: u16, password: &str) -> Client {
    let mut c = conn(password);
    c.host = Some("127.0.0.1".into());
    c.port = Some(port);
    c.sslmode = SslMode::Disable;
    client(&c).expect("client")
}

/// The URL follows host, port, sslmode and project; IPv6 hosts get
/// brackets; the debug output hides the token.
#[test]
fn builds_urls() {
    let c = client(&conn("secret-token")).expect("client");
    assert_eq!(
        c.base.as_str(),
        "https://bigquery.googleapis.com/bigquery/v2/projects/shop"
    );
    assert_eq!(
        c.url(&["datasets", "a b", "tables"]).as_str(),
        "https://bigquery.googleapis.com/bigquery/v2/projects/shop/datasets/a%20b/tables"
    );
    let mut plain = conn("t");
    plain.host = Some("::1".into());
    plain.port = Some(9050);
    plain.sslmode = SslMode::Disable;
    let c = client(&plain).expect("client");
    assert_eq!(
        c.base.as_str(),
        "http://[::1]:9050/bigquery/v2/projects/shop"
    );
    assert_eq!(c.dataset(), "sales");
    let shown = format!("{c:?}");
    assert!(
        shown.contains("[::1]") && !shown.contains("secret"),
        "{shown}"
    );
    let shown = format!("{:?}", client(&conn("secret-token")).expect("client"));
    assert!(!shown.contains("secret-token"), "{shown}");
}

/// Options are kept; blanks count as unset; an unknown one points at its
/// key.
#[test]
fn takes_options() {
    let mut c = conn("t");
    c.options.insert("location".into(), " EU ".into());
    let made = client(&c).expect("client");
    assert_eq!(made.location.as_deref(), Some("EU"));
    c.options.insert("location".into(), "  ".into());
    assert_eq!(client(&c).expect("client").location, None);
    c.options.insert("schema".into(), "x".into());
    let e = client(&c).expect_err("unknown");
    assert!(e.summary.contains("\"schema\""), "{}", e.summary);
}

/// A JSON password is read as a service account key; a bad one is
/// refused with a reason.
#[test]
fn reads_service_account_keys() {
    let c = client(&conn(&key_file(None))).expect("client");
    match &c.auth {
        Auth::ServiceAccount {
            email, token_uri, ..
        } => {
            assert_eq!(email, "etl@shop.iam.gserviceaccount.com");
            assert_eq!(token_uri, TOKEN_URI);
        }
        Auth::Token(_) => panic!("not a service account"),
    }
    assert!(matches!(
        client(&conn("ya29.token")).expect("client").auth,
        Auth::Token(ref t) if t == "ya29.token"
    ));
    let user = json!({ "type": "authorized_user", "client_email": "a", "private_key": KEY });
    let e = client(&conn(&user.to_string())).expect_err("user key");
    assert!(e.summary.contains("service account key"), "{}", e.summary);
    assert!(
        e.detail
            .as_deref()
            .unwrap_or("")
            .contains("authorized_user"),
        "{e:?}"
    );
    let bad = json!({ "type": "service_account", "client_email": "a", "private_key": "x" });
    assert!(client(&conn(&bad.to_string())).is_err());
    assert!(client(&conn("{not json")).is_err());
}

/// The query body binds every value as text, null as an empty value, and
/// names the dataset and location.
#[test]
fn builds_bodies() {
    let mut c = conn("t");
    c.options.insert("location".into(), "EU".into());
    let made = client(&c).expect("client");
    let body = made.body("SELECT ?, ?", &[Some("1".into()), None]);
    assert_eq!(body["query"], "SELECT ?, ?");
    assert_eq!(body["useLegacySql"], false);
    assert_eq!(body["location"], "EU");
    assert_eq!(
        body["defaultDataset"],
        json!({ "projectId": "shop", "datasetId": "sales" })
    );
    assert_eq!(body["parameterMode"], "POSITIONAL");
    assert_eq!(
        body["queryParameters"],
        json!([
            { "parameterType": { "type": "STRING" }, "parameterValue": { "value": "1" } },
            { "parameterType": { "type": "STRING" }, "parameterValue": {} },
        ])
    );
    assert_eq!(body["formatOptions"]["useInt64Timestamp"], true);
    let plain = client(&conn("t")).expect("client").body("SELECT 1", &[]);
    assert!(plain.get("queryParameters").is_none());
    assert!(plain.get("location").is_none());
}

/// Error answers keep status, reason and message; others say what came.
#[test]
fn reads_error_answers() {
    let body = br#"{"error":{"errors":[{"reason":""},{"reason":"notFound"}],"code":404,"message":"table nope is not found"}}"#;
    let e = answered::<Value>(404, body).expect_err("404");
    assert!(e.not_found());
    assert_eq!(
        e.to_string(),
        "table nope is not found (HTTP 404, notFound)"
    );
    let e = answered::<Value>(400, br#"{"error":{"errors":[{"reason":"notFound"}]}}"#)
        .expect_err("400");
    assert!(e.not_found());
    assert!(e.to_string().contains("HTTP status 400"), "{e}");
    let e = answered::<Value>(502, b"<html>bad gateway</html>").expect_err("502");
    assert!(!e.not_found());
    assert!(e.to_string().contains("bad gateway"), "{e}");
    let e = answered::<Answer>(200, b"7").expect_err("not an answer");
    assert!(matches!(e, Error::Answer(_)), "{e}");
    assert!(answered::<Value>(200, b"{}").is_ok());
}

/// Values become text: null empty, text as it is, the rest as JSON.
#[test]
fn shows_values_as_text() {
    assert_eq!(text(&Value::Null), "");
    assert_eq!(text(&json!("a")), "a");
    assert_eq!(text(&json!([{ "v": "1" }])), r#"[{"v":"1"}]"#);
    assert_eq!(text(&json!(true)), "true");
}

/// Field types read back as SQL types.
#[test]
fn names_field_types() {
    let f = |v: Value| serde_json::from_value::<Field>(v).expect("field");
    assert_eq!(
        f(json!({ "name": "a", "type": "INTEGER" })).sql_type(),
        "INT64"
    );
    assert_eq!(
        f(json!({ "name": "a", "type": "FLOAT" })).sql_type(),
        "FLOAT64"
    );
    assert_eq!(
        f(json!({ "name": "a", "type": "BOOLEAN" })).sql_type(),
        "BOOL"
    );
    assert_eq!(
        f(json!({ "name": "a", "type": "NUMERIC", "precision": "10", "scale": "2" })).sql_type(),
        "NUMERIC(10, 2)"
    );
    assert_eq!(
        f(json!({ "name": "a", "type": "NUMERIC", "precision": "10" })).sql_type(),
        "NUMERIC(10)"
    );
    assert_eq!(
        f(json!({ "name": "a", "type": "STRING", "maxLength": "20" })).sql_type(),
        "STRING(20)"
    );
    let list = f(json!({ "name": "a", "type": "INTEGER", "mode": "REPEATED" }));
    assert!(list.repeated());
    assert_eq!(list.sql_type(), "ARRAY<INT64>");
    let rec =
        f(json!({ "name": "a", "type": "RECORD", "fields": [{ "name": "b", "type": "STRING" }] }));
    assert_eq!(rec.sql_type(), "STRUCT");
    assert_eq!(rec.fields.len(), 1);
    assert!(!rec.repeated());
}

/// A refused connection counts as unreachable; an API error doesn't.
#[tokio::test]
async fn tells_unreachable_servers() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);
    let e = execute(&local(port, "t"), "SELECT 1")
        .await
        .expect_err("down");
    assert!(unreachable(&e), "{e}");
    assert!(!unreachable(&Error::Answer("x".into())));
}

/// A query that doesn't end at once is waited for, then paged through;
/// the token is sent as bearer.
#[tokio::test]
async fn waits_and_pages() {
    let job = r#""jobReference":{"jobId":"j1","location":"EU"}"#;
    let (port, seen) = serve(vec![
        (200, format!(r#"{{{job},"jobComplete":false}}"#)),
        (
            200,
            format!(
                r#"{{{job},"jobComplete":true,"schema":{{"fields":[{{"name":"a","type":"INTEGER"}}]}},"rows":[{{"f":[{{"v":"1"}}]}}],"pageToken":"p2"}}"#
            ),
        ),
        (
            200,
            format!(r#"{{{job},"jobComplete":true,"rows":[{{"f":[{{"v":null}}]}}]}}"#),
        ),
    ])
    .await;
    let c = local(port, "tok");
    let rows = text_rows(&c, "SELECT a FROM t", &[], 5)
        .await
        .expect("rows");
    assert_eq!(rows, vec![vec!["1".to_owned()], vec![String::new()]]);
    let seen = seen.await.expect("server");
    assert!(
        seen[0].starts_with("POST /bigquery/v2/projects/shop/queries "),
        "{}",
        seen[0]
    );
    assert!(
        seen[0]
            .to_ascii_lowercase()
            .contains("authorization: bearer tok"),
        "{}",
        seen[0]
    );
    assert!(
        seen[1]
            .starts_with("GET /bigquery/v2/projects/shop/queries/j1?timeoutMs=10000&location=EU "),
        "{}",
        seen[1]
    );
    assert!(seen[2].contains("pageToken=p2"), "{}", seen[2]);
}

/// DML answers report the rows they changed; without a count it is 0; a
/// running query without job is refused.
#[tokio::test]
async fn counts_changed_rows() {
    let (port, seen) = serve(vec![
        (
            200,
            r#"{"jobComplete":true,"numDmlAffectedRows":"3"}"#.into(),
        ),
        (200, r#"{"jobComplete":true,"schema":{},"rows":[]}"#.into()),
        (200, r#"{"jobComplete":false}"#.into()),
    ])
    .await;
    let c = local(port, "t");
    assert_eq!(
        execute(&c, "DELETE FROM t WHERE TRUE").await.expect("dml"),
        3
    );
    assert_eq!(execute(&c, "TRUNCATE TABLE t").await.expect("dml"), 0);
    let e = execute(&c, "SELECT 1").await.expect_err("no job");
    assert!(e.to_string().contains("without job"), "{e}");
    seen.await.expect("server");
}

/// Tables are looked up (missing ones as `None`), listed over pages, and
/// the dataset is checked.
#[tokio::test]
async fn looks_up_tables() {
    let not_found = r#"{"error":{"errors":[{"reason":"notFound"}],"code":404,"message":"table nope is not found"}}"#;
    let (port, seen) = serve(vec![
        (
            200,
            r#"{"schema":{"fields":[{"name":"a","type":"INTEGER","mode":"NULLABLE"}]}}"#.into(),
        ),
        (404, not_found.into()),
        (500, r#"{"error":{"message":"boom"}}"#.into()),
        (
            200,
            r#"{"tables":[{"tableReference":{"tableId":"a"}}],"nextPageToken":"n"}"#.into(),
        ),
        (
            200,
            r#"{"tables":[{"tableReference":{"tableId":"b"}}]}"#.into(),
        ),
        (200, r#"{"datasetReference":{"datasetId":"sales"}}"#.into()),
        (404, not_found.into()),
    ])
    .await;
    let c = local(port, "t");
    let t = c.table(None, "t1").await.expect("get").expect("exists");
    assert_eq!(t.columns()[0].name, "a");
    assert!(c.table(Some("other"), "nope").await.expect("get").is_none());
    assert!(c.table(None, "x").await.is_err());
    assert_eq!(c.tables(None).await.expect("list"), ["a", "b"]);
    c.check_dataset().await.expect("dataset");
    assert!(c.check_dataset().await.expect_err("gone").not_found());
    let seen = seen.await.expect("server");
    assert!(seen[0].starts_with("GET /bigquery/v2/projects/shop/datasets/sales/tables/t1 "));
    assert!(seen[1].contains("/datasets/other/tables/nope "));
    assert!(
        seen[4].contains("/datasets/sales/tables?pageToken=n "),
        "{}",
        seen[4]
    );
    let empty: TableInfo = serde_json::from_str("{}").expect("info");
    assert!(empty.columns().is_empty());
}

/// A service account signs a JWT, exchanges it once and reuses the token;
/// a refused exchange is an error.
#[tokio::test]
async fn signs_in_with_service_accounts() {
    let (port, seen) = serve(vec![
        (200, r#"{"access_token":"at1","expires_in":3600}"#.into()),
        (200, r#"{"jobComplete":true}"#.into()),
        (200, r#"{"jobComplete":true}"#.into()),
    ])
    .await;
    let uri = format!("http://127.0.0.1:{port}/token");
    let c = local(port, &key_file(Some(&uri)));
    execute(&c, "SELECT 1").await.expect("first");
    execute(&c.clone(), "SELECT 2").await.expect("second");
    let seen = seen.await.expect("server");
    assert!(seen[0].starts_with("POST /token "), "{}", seen[0]);
    let body = &seen[0][seen[0].find("\r\n\r\n").expect("body") + 4..];
    let jwt = body
        .split('&')
        .find_map(|p| p.strip_prefix("assertion="))
        .expect("assertion");
    assert!(body.contains("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer"));
    let mut v = Validation::new(Algorithm::RS256);
    v.set_audience(&[uri.as_str()]);
    let read = jsonwebtoken::decode::<Value>(
        jwt,
        &DecodingKey::from_rsa_pem(KEY_PUB.as_bytes()).expect("pub"),
        &v,
    )
    .expect("valid jwt");
    assert_eq!(read.claims["iss"], "etl@shop.iam.gserviceaccount.com");
    assert_eq!(read.claims["scope"], SCOPE);
    assert!(seen[1].to_ascii_lowercase().contains("bearer at1"));
    assert!(seen[2].to_ascii_lowercase().contains("bearer at1"));

    let (port, seen) = serve(vec![
        (401, r#"{"error":"invalid_grant"}"#.into()),
        (200, "not json".into()),
    ])
    .await;
    let uri = format!("http://127.0.0.1:{port}/token");
    let c = local(port, &key_file(Some(&uri)));
    let e = execute(&c, "SELECT 1").await.expect_err("refused");
    assert!(
        e.to_string()
            .contains("could not sign in: {\"error\":\"invalid_grant\"}"),
        "{e}"
    );
    let e = execute(&c, "SELECT 1").await.expect_err("bad token");
    assert!(matches!(e, Error::Answer(_)), "{e}");
    seen.await.expect("server");
}
