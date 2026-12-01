//! Tests of the dialects: exact SQL per database.

use smeltd_core::ValueType;

use super::{ColumnSpec, Dialect};
use crate::connections::Driver;

/// Every dialect.
const ALL: [Dialect; 7] = [
    Dialect::Postgres,
    Dialect::Mysql,
    Dialect::Sqlite,
    Dialect::Sqlserver,
    Dialect::Clickhouse,
    Dialect::Snowflake,
    Dialect::Bigquery,
];

/// MySQL and MariaDB speak one SQL.
#[test]
fn maps_drivers() {
    assert_eq!(Dialect::from(Driver::Mariadb), Dialect::Mysql);
    assert_eq!(Dialect::from(Driver::Mysql), Dialect::Mysql);
    assert_eq!(Dialect::from(Driver::Postgres), Dialect::Postgres);
    assert_eq!(Dialect::from(Driver::Sqlite), Dialect::Sqlite);
    assert_eq!(Dialect::from(Driver::Sqlserver), Dialect::Sqlserver);
    assert_eq!(Dialect::from(Driver::Clickhouse), Dialect::Clickhouse);
    assert_eq!(Dialect::from(Driver::Snowflake), Dialect::Snowflake);
    assert_eq!(Dialect::from(Driver::Bigquery), Dialect::Bigquery);
}

/// Names keep their case; inner closing quotes are doubled.
#[test]
fn quotes_names() {
    let got: Vec<String> = ALL.iter().map(|d| d.quote("Or\"de`r]s")).collect();
    assert_eq!(
        got,
        [
            "\"Or\"\"de`r]s\"",
            "`Or\"de``r]s`",
            "\"Or\"\"de`r]s\"",
            "[Or\"de`r]]s]",
            "`Or\"de``r]s`",
            "\"Or\"\"de`r]s\"",
            "`Or\"de\\`r]s`"
        ]
    );
    assert_eq!(Dialect::Bigquery.quote("a\\b"), "`a\\\\b`");
    assert_eq!(Dialect::Mysql.table(Some("s"), "t"), "`s`.`t`");
    assert_eq!(Dialect::Sqlserver.table(None, "t"), "[t]");
}

/// Parameters per dialect.
#[test]
fn numbers_parameters() {
    let got: Vec<String> = ALL.iter().map(|d| d.placeholder(3)).collect();
    assert_eq!(got, ["$3", "?", "?", "@P3", "{p3:String}", "?", "?"]);
}

/// Pages: `LIMIT`/`OFFSET`, or `OFFSET ... FETCH` for SQL Server; a
/// trailing `;` is dropped.
#[test]
fn paginates() {
    let sql = "SELECT a FROM t ORDER BY a; ";
    assert_eq!(
        Dialect::Postgres.paginate(sql, 10, 20),
        "SELECT a FROM t ORDER BY a LIMIT 10 OFFSET 20"
    );
    assert_eq!(
        Dialect::Sqlserver.paginate(sql, 10, 0),
        "SELECT a FROM t ORDER BY a OFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY"
    );
}

/// A first look at a table: `TOP` for SQL Server, `LIMIT` elsewhere.
#[test]
fn selects_first_rows() {
    let got: Vec<String> = ALL.iter().map(|d| d.select_first("t", 5)).collect();
    assert_eq!(
        got,
        [
            "SELECT * FROM t LIMIT 5",
            "SELECT * FROM t LIMIT 5",
            "SELECT * FROM t LIMIT 5",
            "SELECT TOP (5) * FROM t",
            "SELECT * FROM t LIMIT 5",
            "SELECT * FROM t LIMIT 5",
            "SELECT * FROM t LIMIT 5",
        ]
    );
}

/// Upserts update the non-key columns.
#[test]
fn upserts() {
    let cols = ["id", "name", "qty"];
    assert_eq!(
        Dialect::Postgres.upsert("\"s\".\"t\"", &cols, &["id"]),
        "INSERT INTO \"s\".\"t\" (\"id\", \"name\", \"qty\") VALUES ($1, $2, $3) ON CONFLICT (\"id\") DO UPDATE SET \"name\" = \"excluded\".\"name\", \"qty\" = \"excluded\".\"qty\""
    );
    assert_eq!(
        Dialect::Sqlite.upsert("\"t\"", &cols, &["id"]),
        "INSERT INTO \"t\" (\"id\", \"name\", \"qty\") VALUES (?, ?, ?) ON CONFLICT (\"id\") DO UPDATE SET \"name\" = \"excluded\".\"name\", \"qty\" = \"excluded\".\"qty\""
    );
    let my = Dialect::Mysql.upsert("`t`", &cols, &["id"]);
    assert!(
        my.starts_with("INSERT INTO `t` (`id`, `name`, `qty`) VALUES (?, ?, ?) ON DUPLICATE KEY UPDATE `name` = VALUES(`name`)"),
        "{my}"
    );
    assert_eq!(
        Dialect::Sqlserver.upsert("[t]", &cols, &["id"]),
        "MERGE INTO [t] WITH (HOLDLOCK) AS t USING (VALUES (@P1, @P2, @P3)) AS s ([id], [name], [qty]) ON t.[id] = s.[id] WHEN MATCHED THEN UPDATE SET t.[name] = s.[name], t.[qty] = s.[qty] WHEN NOT MATCHED THEN INSERT ([id], [name], [qty]) VALUES (s.[id], s.[name], s.[qty]);"
    );
    assert_eq!(
        Dialect::Snowflake.upsert("\"t\"", &cols, &["id"]),
        "MERGE INTO \"t\" AS t USING (SELECT ? AS \"id\", ? AS \"name\", ? AS \"qty\") AS s ON t.\"id\" = s.\"id\" WHEN MATCHED THEN UPDATE SET t.\"name\" = s.\"name\", t.\"qty\" = s.\"qty\" WHEN NOT MATCHED THEN INSERT (\"id\", \"name\", \"qty\") VALUES (s.\"id\", s.\"name\", s.\"qty\")"
    );
    assert_eq!(
        Dialect::Bigquery.upsert("`t`", &cols, &["id"]),
        "MERGE INTO `t` AS t USING (SELECT ? AS `id`, ? AS `name`, ? AS `qty`) AS s ON t.`id` = s.`id` WHEN MATCHED THEN UPDATE SET t.`name` = s.`name`, t.`qty` = s.`qty` WHEN NOT MATCHED THEN INSERT (`id`, `name`, `qty`) VALUES (s.`id`, s.`name`, s.`qty`)"
    );
}

/// When every column is a key, existing rows are left alone.
#[test]
fn upserts_keys_only() {
    let pg = Dialect::Postgres.upsert("\"t\"", &["a", "b"], &["a", "b"]);
    assert!(
        pg.ends_with("ON CONFLICT (\"a\", \"b\") DO NOTHING"),
        "{pg}"
    );
    let ms = Dialect::Sqlserver.upsert("[t]", &["a"], &["a"]);
    assert!(!ms.contains("WHEN MATCHED"), "{ms}");
    assert!(ms.contains("ON t.[a] = s.[a] WHEN NOT MATCHED"), "{ms}");
}

/// Upserts need a key that is a column.
#[test]
#[should_panic(expected = "upsert needs a key")]
fn upsert_needs_a_key() {
    let _ = Dialect::Postgres.upsert("t", &["a"], &[]);
}

/// Keys must be columns.
#[test]
#[should_panic(expected = "keys must be columns")]
fn upsert_keys_are_columns() {
    let _ = Dialect::Mysql.upsert("t", &["a"], &["b"]);
}

/// The columns of a test table.
fn columns() -> Vec<ColumnSpec<'static>> {
    let c = |name, value_type, nullable| ColumnSpec {
        name,
        value_type,
        nullable,
    };
    vec![
        c("id", ValueType::String, true),
        c("total", ValueType::BigNumber, true),
        c("at", ValueType::Timestamp, false),
    ]
}

/// `CREATE TABLE` per dialect, keys bounded and not null.
#[test]
fn creates_tables() {
    assert_eq!(
        Dialect::Postgres.create_table(Some("s"), "t", &columns(), &["id"]),
        "CREATE TABLE \"s\".\"t\" ( \"id\" TEXT NOT NULL, \"total\" DECIMAL(38, 10) NULL, \"at\" TIMESTAMPTZ NOT NULL, PRIMARY KEY (\"id\") )"
    );
    let my = Dialect::Mysql.create_table(None, "t", &columns(), &["id"]);
    assert!(my.contains("`id` VARCHAR(255) NOT NULL"), "{my}");
    assert!(my.contains("`at` DATETIME(6) NOT NULL"), "{my}");
    assert!(my.contains("PRIMARY KEY (`id`)"), "{my}");
    let lite = Dialect::Sqlite.create_table(None, "t", &columns(), &[]);
    assert!(lite.contains("\"id\" TEXT NULL"), "{lite}");
    assert!(!lite.contains("PRIMARY KEY"), "{lite}");
    assert_eq!(
        Dialect::Sqlserver.create_table(Some("dbo"), "t", &columns(), &["id"]),
        "CREATE TABLE [dbo].[t] ([id] NVARCHAR(450) NOT NULL, [total] DECIMAL(38, 10) NULL, [at] DATETIMEOFFSET NOT NULL, PRIMARY KEY ([id]))"
    );
    let ms = Dialect::Sqlserver.create_table(None, "t", &columns(), &[]);
    assert!(
        ms.contains("[id] NVARCHAR(MAX) NULL") && !ms.contains("PRIMARY"),
        "{ms}"
    );
    let ch = Dialect::Clickhouse.create_table(Some("db"), "t", &columns(), &["id"]);
    assert!(
        ch.starts_with("CREATE TABLE `db`.`t` (`id` String, "),
        "{ch}"
    );
    assert!(ch.contains("`total` Nullable("), "{ch}");
    assert!(!ch.contains("`at` Nullable"), "{ch}");
    assert!(ch.ends_with("ENGINE = MergeTree ORDER BY (`id`)"), "{ch}");
    let ch = Dialect::Clickhouse.create_table(None, "t", &columns(), &[]);
    assert!(ch.ends_with("ORDER BY tuple()"), "{ch}");
    assert_eq!(
        Dialect::Snowflake.create_table(Some("s"), "t", &columns(), &["id"]),
        "CREATE TABLE \"s\".\"t\" ( \"id\" TEXT NOT NULL, \"total\" NUMBER(38, 10) NULL, \"at\" TIMESTAMP_TZ(6) NOT NULL, PRIMARY KEY (\"id\") )"
    );
    assert_eq!(
        Dialect::Bigquery.create_table(Some("s"), "t", &columns(), &["id"]),
        "CREATE TABLE `s`.`t` (`id` STRING NOT NULL, `total` BIGNUMERIC(38, 10), `at` TIMESTAMP NOT NULL, PRIMARY KEY (`id`) NOT ENFORCED)"
    );
    let bq = Dialect::Bigquery.create_table(None, "t", &columns(), &[]);
    assert!(!bq.contains("PRIMARY"), "{bq}");
}

/// Every smeltd type has a column type in every dialect, which reads
/// back as the same smeltd type (JSON stored as text in SQLite and SQL
/// Server reads back as string).
#[test]
fn types_round_trip() {
    let all = [
        ValueType::String,
        ValueType::Integer,
        ValueType::Number,
        ValueType::BigNumber,
        ValueType::Boolean,
        ValueType::Date,
        ValueType::Timestamp,
        ValueType::Binary,
        ValueType::Json,
    ];
    for d in ALL {
        for t in all {
            for key in [false, true] {
                let col = d.column_type(t, key);
                let back = d.value_type(&col);
                let want = match (d, t) {
                    (Dialect::Sqlite | Dialect::Sqlserver, ValueType::Json)
                    | (Dialect::Clickhouse, ValueType::Binary) => ValueType::String,
                    _ => t,
                };
                assert_eq!(back, Some(want), "{d:?} {t:?} {col}");
            }
        }
    }
}

/// Database types as drivers name them.
#[test]
fn reads_driver_types() {
    let m = Dialect::Mysql;
    assert_eq!(m.value_type("INT UNSIGNED"), Some(ValueType::Integer));
    assert_eq!(m.value_type("boolean"), Some(ValueType::Boolean));
    assert_eq!(m.value_type("varchar(20)"), Some(ValueType::String));
    assert_eq!(m.value_type("GEOMETRY"), None);
    assert_eq!(
        Dialect::Sqlserver.value_type("BIT"),
        Some(ValueType::Boolean)
    );
    assert_eq!(
        Dialect::Sqlserver.value_type("money"),
        Some(ValueType::BigNumber)
    );
    assert_eq!(
        Dialect::Postgres.value_type("INT4"),
        Some(ValueType::Integer)
    );
    assert_eq!(Dialect::Postgres.value_type("BIT"), None);
    assert_eq!(Dialect::Sqlite.value_type("NULL"), None);
    let s = Dialect::Snowflake;
    assert_eq!(s.value_type("NUMBER(38,0)"), Some(ValueType::Integer));
    assert_eq!(s.value_type("NUMBER"), Some(ValueType::Integer));
    assert_eq!(s.value_type("number(10, 2)"), Some(ValueType::BigNumber));
    assert_eq!(s.value_type("TIMESTAMP_NTZ"), Some(ValueType::Timestamp));
    assert_eq!(s.value_type("OBJECT"), Some(ValueType::Json));
    assert_eq!(s.value_type("TIME"), Some(ValueType::String));
    assert_eq!(s.value_type("VARBINARY"), Some(ValueType::Binary));
    assert_eq!(s.value_type("GEOGRAPHY"), None);
    let b = Dialect::Bigquery;
    assert_eq!(b.value_type("INTEGER"), Some(ValueType::Integer));
    assert_eq!(b.value_type("float"), Some(ValueType::Number));
    assert_eq!(b.value_type("NUMERIC(10, 2)"), Some(ValueType::BigNumber));
    assert_eq!(b.value_type("BOOLEAN"), Some(ValueType::Boolean));
    assert_eq!(b.value_type("DATETIME"), Some(ValueType::Timestamp));
    assert_eq!(b.value_type("ARRAY<INT64>"), Some(ValueType::Json));
    assert_eq!(b.value_type("RECORD"), Some(ValueType::Json));
    assert_eq!(b.value_type("STRING(20)"), Some(ValueType::String));
    assert_eq!(b.value_type("TIME"), Some(ValueType::String));
    assert_eq!(b.value_type("BYTES"), Some(ValueType::Binary));
    assert_eq!(b.value_type("RANGE<DATE>"), None);
}
