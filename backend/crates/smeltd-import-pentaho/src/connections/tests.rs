//! Unit tests of the connection file converter.

use super::*;

/// Converts the connections of `body` wrapped in a pipeline root.
fn conv(body: &str) -> (Vec<OutputFile>, Report) {
    let text = format!("<transformation>{body}</transformation>");
    let doc = crate::xml::parse("t.ktr", &text).expect("xml");
    let mut r = Report::default();
    let files = convert("t.ktr", doc.root_element(), &mut r);
    (files, r)
}

/// Names, secrets and types.
#[test]
fn helpers() {
    assert_eq!(file_name("SampleDataAdmin.H2"), "sampledataadmin_h2");
    assert_eq!(secret_name("shop_db"), "SHOP_DB_PASSWORD");
    assert_eq!(driver("POSTGRESQL"), Some("postgres"));
    assert_eq!(driver(" mysql "), Some("mysql"));
    assert_eq!(driver("MARIADB"), Some("mariadb"));
    assert_eq!(driver("SQLITE"), Some("sqlite"));
    assert_eq!(driver("MSSQL"), Some("sqlserver"));
    assert_eq!(driver("MSSQLNATIVE"), Some("sqlserver"));
    assert_eq!(driver("ORACLE"), None);
    assert!(has_password(Some("x")));
    assert!(has_password(Some(
        "Encrypted 2be98afc86aa7f2e4cb79ce10cc9da0ce"
    )));
    assert!(!has_password(Some("Encrypted ")));
    assert!(!has_password(Some("  ")));
    assert!(!has_password(None));
}

/// A full server connection: host, port, user and a secret password.
#[test]
fn server_connection() {
    let (files, r) = conv(
        "<connection><name>Shop DB</name><server>${DB_HOST}</server><type>POSTGRESQL</type>\
         <access>Native</access><database>shop</database><port>5433</port>\
         <username>etl</username><password>Encrypted 2be98afc86aa</password>\
         <attributes><attribute><code>EXTRA_OPTION_POSTGRESQL.ssl</code><attribute>true</attribute></attribute>\
         <attribute><code>PORT_NUMBER</code><attribute>5433</attribute></attribute></attributes>\
         </connection>",
    );
    assert_eq!(files.len(), 1);
    let f = &files[0];
    assert_eq!(f.path, "connections/shop_db.yaml");
    assert_eq!(f.kind, FileKind::Connection);
    assert_eq!(f.source, "t.ktr");
    assert_eq!(
        f.content,
        "type: postgres\nhost: ${DB_HOST}\nport: 5433\ndatabase: shop\nuser: etl\npassword: ${secret:SHOP_DB_PASSWORD}\n"
    );
    let map = smeltd_spec::connection::parse_connection_file(&f.content).expect("parse");
    assert_eq!(map.len(), 6);
    assert_eq!(r.count(Code::SecretReference), 1);
    assert_eq!(r.count(Code::DroppedSetting), 1);
    assert_eq!(r.count(Code::Converted), 1);
    let secret = &r.entries()[0];
    assert!(
        secret
            .message
            .contains("smeltd secret set SHOP_DB_PASSWORD"),
        "{secret:?}"
    );
}

/// SQLite keeps only the file; no password, no access tag, no port.
#[test]
fn sqlite_connection() {
    let (files, r) = conv(
        "<connection><name>local</name><type>SQLITE</type><server>h</server>\
         <database>%%DIR%%/a.db</database><port>-1</port><username>u</username>\
         <password/></connection>",
    );
    assert_eq!(files[0].content, "type: sqlite\ndatabase: ${DIR}/a.db\n");
    assert_eq!(r.entries().len(), 1);
}

/// Odd ports: references kept, junk reported and left out.
#[test]
fn ports() {
    let (files, r) = conv(
        "<connection><name>a</name><type>MYSQL</type><database>d</database><port>${P}</port></connection>\
         <connection><name>b</name><type>MYSQL</type><database>d</database><port>x</port></connection>",
    );
    assert_eq!(files[0].content, "type: mysql\nport: ${P}\ndatabase: d\n");
    assert_eq!(files[1].content, "type: mysql\ndatabase: d\n");
    assert_eq!(r.count(Code::ChangedSetting), 1);
}

/// Unknown types, other access kinds, no database, clashing names and
/// nameless entries are skipped with a reason.
#[test]
fn skipped() {
    let (files, r) = conv(
        "<connection><type>MYSQL</type></connection>\
         <connection><name>o</name><type>ORACLE</type><database>d</database></connection>\
         <connection><name>j</name><type>MYSQL</type><access>JNDI</access><database>d</database></connection>\
         <connection><name>n</name><type>MYSQL</type></connection>\
         <connection><name>x.y</name><type>MYSQL</type><database>d</database></connection>\
         <connection><name>x y</name><type>MYSQL</type><database>d</database></connection>",
    );
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].path, "connections/x_y.yaml");
    let msgs: Vec<&str> = r
        .entries()
        .iter()
        .filter(|e| e.code == Code::Skipped)
        .map(|e| e.message.as_str())
        .collect();
    assert_eq!(msgs.len(), 4, "{msgs:?}");
    assert!(msgs[0].contains("type \"ORACLE\""), "{}", msgs[0]);
    assert!(msgs[1].contains("through \"JNDI\""), "{}", msgs[1]);
    assert!(msgs[2].contains("names no database"), "{}", msgs[2]);
    assert!(msgs[3].contains("already becomes"), "{}", msgs[3]);
}

/// Declared connections are found by name from anywhere in the document.
#[test]
fn finds_declared() {
    let text =
        "<transformation><connection><name>a</name></connection><step><x/></step></transformation>";
    let doc = crate::xml::parse("t", text).expect("xml");
    let step = xml::child(doc.root_element(), "step").expect("step");
    assert!(declared(step, "a").is_some());
    assert!(declared(step, "b").is_none());
}
