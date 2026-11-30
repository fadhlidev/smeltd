//! Tests of the Snowflake SQL API client: connection settings, sign-in,
//! request bodies and answers. Statements against a server run in the
//! node and task tests (fakesnow).

use std::collections::BTreeMap;

use jsonwebtoken::{DecodingKey, Validation};

use super::*;
use crate::connections::config::{Driver, PoolConfig};

/// A throwaway RSA key (PKCS#8) made for these tests only.
const KEY_PKCS8: &str = include_str!("testdata/snowflake_test_key_pkcs8.pem");
/// The same key as PKCS#1.
const KEY_PKCS1: &str = include_str!("testdata/snowflake_test_key_pkcs1.pem");
/// Its public key.
const KEY_PUB: &str = include_str!("testdata/snowflake_test_key_pub.pem");
/// Base64 SHA-256 of its public key (DER), as `openssl` prints it.
const FINGERPRINT: &str = "hoZBxFSCymjzXuSErlFD/qrNpRTQxXEszocOou7T8Vc=";

/// A Snowflake connection to `host` signing in with `password`.
fn conn(host: &str, password: &str) -> Connection {
    Connection {
        name: Some("wh".into()),
        driver: Driver::Snowflake,
        host: Some(host.into()),
        port: None,
        database: "SHOP".into(),
        user: Some("etl".into()),
        password: Some(password.into()),
        sslmode: SslMode::default(),
        options: BTreeMap::new(),
        pool: PoolConfig::default(),
    }
}

/// Claims read back from a JWT.
#[derive(Debug, Deserialize)]
struct Read {
    /// Issuer.
    iss: String,
    /// Subject.
    sub: String,
    /// Issued at.
    iat: u64,
    /// Expires at.
    exp: u64,
}

/// The URL follows host, port and sslmode; IPv6 hosts get brackets.
#[test]
fn builds_urls() {
    let c = client(&conn("acme.snowflakecomputing.com", "t")).expect("client");
    assert_eq!(
        c.url,
        "https://acme.snowflakecomputing.com:443/api/v2/statements"
    );
    let mut plain = conn("::1", "t");
    plain.sslmode = SslMode::Disable;
    plain.port = Some(64616);
    let c = client(&plain).expect("client");
    assert_eq!(c.url, "http://[::1]:64616/api/v2/statements");
    let shown = format!("{c:?}");
    assert!(
        shown.contains("[::1]") && !shown.contains("Token"),
        "{shown}"
    );
}

/// Options are kept; an unknown one points at its key.
#[test]
fn takes_options() {
    let mut c = conn("acme", "t");
    for k in ["schema", "warehouse", "role"] {
        c.options.insert(k.into(), format!("{k}1"));
    }
    let made = client(&c).expect("client");
    assert_eq!(made.schema.as_deref(), Some("schema1"));
    assert_eq!(made.warehouse.as_deref(), Some("warehouse1"));
    assert_eq!(made.role.as_deref(), Some("role1"));
    c.options.insert("bogus".into(), "x".into());
    let e = client(&c).expect_err("unknown");
    assert!(e.summary.contains("isn't known"), "{}", e.summary);
}

/// A private key, PKCS#8 or PKCS#1, signs a JWT Snowflake accepts: names
/// upper case, the account's periods as hyphens, the key's fingerprint,
/// less than an hour of life.
#[test]
fn signs_with_key_pair() {
    for pem in [KEY_PKCS8, KEY_PKCS1] {
        let mut c = conn("my.acct.snowflakecomputing.com", pem);
        c.options.insert("account".into(), "org.acct".into());
        let made = client(&c).expect("client");
        let Auth::KeyPair {
            issuer, subject, ..
        } = &made.auth
        else {
            panic!("key pair expected");
        };
        assert_eq!(subject, "ORG-ACCT.ETL");
        assert_eq!(issuer, &format!("ORG-ACCT.ETL.SHA256:{FINGERPRINT}"));
        let request = made
            .signed(reqwest::Client::new().get("http://x/"))
            .expect("signed")
            .build()
            .expect("request");
        let h = request.headers();
        assert_eq!(h["X-Snowflake-Authorization-Token-Type"], "KEYPAIR_JWT");
        assert_eq!(h["accept"], "application/json");
        let token = h["authorization"]
            .to_str()
            .expect("text")
            .strip_prefix("Bearer ")
            .expect("bearer")
            .to_owned();
        let key = DecodingKey::from_rsa_pem(KEY_PUB.as_bytes()).expect("public key");
        let claims = jsonwebtoken::decode::<Read>(&token, &key, &Validation::new(Algorithm::RS256))
            .expect("valid")
            .claims;
        assert_eq!(claims.sub, "ORG-ACCT.ETL");
        assert_eq!(claims.iss, *issuer);
        assert_eq!(claims.exp - claims.iat, 59 * 60);
    }
}

/// Without an `account` option the account is the host's first label.
#[test]
fn account_from_host() {
    let made = client(&conn("acme.eu.snowflakecomputing.com", KEY_PKCS8)).expect("client");
    let Auth::KeyPair { subject, .. } = made.auth else {
        panic!("key pair expected");
    };
    assert_eq!(subject, "ACME.ETL");
}

/// A key that can't be read is named, its words as detail.
#[test]
fn refuses_bad_keys() {
    let e = client(&conn("acme", "-----BEGIN PRIVATE KEY-----\nnope\n")).expect_err("bad");
    assert_eq!(
        e.summary,
        "connection \"wh\": \"password\" holds a private key that can't be read."
    );
    assert!(e.detail.is_some());
}

/// Anything else is an access token, sent as it is, without the key-pair
/// header.
#[test]
fn signs_with_token() {
    let made = client(&conn("acme", " tok-1 ")).expect("client");
    let request = made
        .signed(reqwest::Client::new().get("http://x/"))
        .expect("signed")
        .build()
        .expect("request");
    assert_eq!(request.headers()["authorization"], "Bearer tok-1");
    assert!(
        !request
            .headers()
            .contains_key("X-Snowflake-Authorization-Token-Type")
    );
}

/// The body names where to run, asks for JSON, and binds every value as
/// text (null as null); no bindings without values.
#[test]
fn builds_bodies() {
    let mut c = conn("acme", "t");
    c.options.insert("warehouse".into(), "WH".into());
    let made = client(&c).expect("client");
    assert_eq!(
        made.body("SELECT 1", &[]),
        json!({ "statement": "SELECT 1", "database": "SHOP", "warehouse": "WH",
            "resultSetMetaData": { "format": "jsonv2" } })
    );
    let body = made.body("SELECT ?, ?", &[Some("é".into()), None]);
    assert_eq!(
        body["bindings"],
        json!({ "1": { "type": "TEXT", "value": "é" },
                "2": { "type": "TEXT", "value": null } })
    );
}

/// 200 ends a statement, 202 is one still running; anything else, or a
/// 200 with an error code, is the server's error; a body that isn't an
/// answer says so.
#[test]
fn reads_answers() {
    let done = answered(
        200,
        br#"{"code":"090001","statementHandle":"h","data":[["1",null]],
            "resultSetMetaData":{"rowType":[{"name":"A","type":"fixed","precision":38,"scale":0}],
            "partitionInfo":[{},{}]}}"#,
    )
    .expect("done");
    let Answered::Done(a) = done else {
        panic!("done expected");
    };
    assert_eq!(a.data, [[Some("1".to_owned()), None]]);
    let meta = a.meta.expect("meta");
    assert_eq!(meta.partition_info.len(), 2);
    assert_eq!(meta.row_type[0].precision, Some(38));

    let running = answered(202, br#"{"code":"333334","statementHandle":"h1"}"#).expect("running");
    assert!(matches!(running, Answered::Running(h) if h == "h1"));
    let e = answered(202, br#"{"code":"333334"}"#).expect_err("no handle");
    assert!(matches!(e, Error::Answer(_)), "{e}");

    let e = answered(
        422,
        br#"{"code":"002003","sqlState":"42S02","message":"Table nope does not exist"}"#,
    )
    .expect_err("sql");
    assert_eq!(
        e.to_string(),
        "Table nope does not exist (code 002003, SQL state 42S02)"
    );
    let e = answered(200, br#"{"code":"000123","message":"odd"}"#).expect_err("code");
    assert!(
        matches!(e, Error::Sql { ref code, .. } if code == "000123"),
        "{e}"
    );
    let e = answered(500, b"{}").expect_err("bare");
    assert_eq!(e.to_string(), "HTTP status 500 (code , SQL state )");
    let e = answered(502, b"<html>bad gateway</html>").expect_err("not json");
    assert!(e.to_string().contains("HTTP 502"), "{e}");
    assert!(!unreachable(&e));
}

/// Rows changed add up from the DML count columns; a query changes none.
#[test]
fn counts_changes() {
    let col = |name: &str| RowType {
        name: name.into(),
        kind: "fixed".into(),
        precision: None,
        scale: None,
    };
    let rows = |columns, first| Rows {
        columns,
        first,
        handle: String::new(),
        partitions: 1,
    };
    let merge = rows(
        vec![
            col("number of rows inserted"),
            col("number of rows updated"),
            col("X"),
        ],
        vec![vec![Some("2".into()), Some("3".into()), Some("9".into())]],
    );
    assert_eq!(merge.changed(), 5);
    assert_eq!(
        rows(vec![col("A")], vec![vec![Some("1".into())]]).changed(),
        0
    );
    assert_eq!(
        rows(vec![col("number of rows deleted")], vec![]).changed(),
        0
    );
}

/// A server that isn't there is unreachable.
#[tokio::test]
async fn unreachable_server() {
    let mut c = conn("127.0.0.1", "t");
    c.sslmode = SslMode::Disable;
    c.port = Some(1);
    let made = client(&c).expect("client");
    let e = execute(&made, "SELECT 1").await.expect_err("nothing there");
    assert!(unreachable(&e), "{e}");
}
