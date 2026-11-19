//! Tests of the keyed runner: statements, key lists, picks.

use super::*;
use crate::nodes::db_source::LoginKeys;

/// A keyed config on table `t` keyed by `id`, writing `name`.
fn keyed(action: Action) -> Keyed {
    let login = LoginKeys {
        host: Some("db"),
        database: Some("d"),
        user: Some("u"),
        ..LoginKeys::default()
    };
    let mut k = Keyed::check(
        None,
        login,
        None,
        "t".to_owned(),
        vec![FieldColumn {
            name: "id".to_owned(),
            column: None,
        }],
        None,
        action,
    )
    .expect("keyed");
    k.keys = Vec::new();
    k
}

/// Each action makes its own clauses; the source keeps the last
/// record per key.
#[test]
fn merge_statements() {
    let names = Names::new(&["id".to_owned(), "name".to_owned()], 1);
    let head = "MERGE INTO \"t\" AS t USING (SELECT DISTINCT ON (\"id\") * FROM \
                \"smeltd_stage\" ORDER BY \"id\", \"smeltd_seq\" DESC) AS s ON t.\"id\" = s.\"id\" ";
    let insert = "WHEN NOT MATCHED THEN INSERT (\"id\", \"name\") VALUES (s.\"id\", s.\"name\")";
    let m = |a| merge(&keyed(a), &names);
    assert_eq!(
        m(Action::Upsert { update: true }),
        format!("{head}WHEN MATCHED THEN UPDATE SET \"name\" = s.\"name\" {insert}")
    );
    assert_eq!(
        m(Action::Upsert { update: false }),
        format!("{head}{insert}")
    );
    assert_eq!(
        m(Action::Update(Missing::Ignore)),
        format!("{head}WHEN MATCHED THEN UPDATE SET \"name\" = s.\"name\"")
    );
    assert_eq!(
        m(Action::Delete(Missing::Fail)),
        format!("{head}WHEN MATCHED THEN DELETE")
    );
    let only_keys = Names::new(&["a".to_owned(), "b".to_owned()], 2);
    assert_eq!(only_keys.on(), "t.\"a\" = s.\"a\" AND t.\"b\" = s.\"b\"");
    assert!(
        merge(&keyed(Action::Upsert { update: true }), &only_keys)
            .ends_with("WHEN NOT MATCHED THEN INSERT (\"a\", \"b\") VALUES (s.\"a\", s.\"b\")")
    );
}

/// Keys must be listed, and fields can't write a key column again.
#[test]
fn checks_key_lists() {
    let fc = |n: &str, c: Option<&str>| FieldColumn {
        name: n.to_owned(),
        column: c.map(str::to_owned),
    };
    let path = |d: Diagnostic| d.location.path.expect("path").to_string();
    assert_eq!(path(check_keys(&[], None).expect_err("empty")), "keys");
    assert_eq!(
        path(check_keys(&[fc("", None)], None).expect_err("blank")),
        "keys[0].name"
    );
    let d = check_keys(&[fc("id", None)], Some(&[fc("other", Some("id"))])).expect_err("twice");
    assert_eq!(d.summary, "Column \"id\" is written twice.");
    assert_eq!(path(d), "fields[0].column");
    assert!(check_keys(&[fc("id", None)], Some(&[fc("name", None)])).is_ok());
}

/// Delete stages only the keys; the others add listed fields or every
/// other incoming field.
#[test]
fn picks_per_action() {
    let mut c = keyed(Action::Delete(Missing::Ignore));
    c.keys = vec![FieldColumn {
        name: "id".to_owned(),
        column: None,
    }];
    c.fields = Some(vec![FieldColumn {
        name: "name".to_owned(),
        column: None,
    }]);
    let w = KeyedWriter::new(c);
    assert_eq!(w.picks.listed.len(), 1);
    assert!(w.picks.listed[0].key && !w.picks.rest);
    let mut c = w.config;
    c.action = Action::Update(Missing::Ignore);
    let w = KeyedWriter::new(c);
    assert_eq!(w.picks.listed.len(), 2);
    assert!(!w.picks.listed[1].key && !w.picks.rest);
    let mut c = w.config;
    c.fields = None;
    let w = KeyedWriter::new(c);
    assert!(w.picks.rest && w.picks.listed.len() == 1);
}
