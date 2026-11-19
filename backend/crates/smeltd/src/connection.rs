//! `smeltd connection`: checks a connection of the project answers, and
//! lists the tables and columns it holds, without running a pipeline.

use std::io::Write;

use smeltd_core::{Diagnostic, Diagnostics};
use smeltd_engine::connections::ColumnInfo;

use crate::cli::ConnectionCommand;
use crate::commands::RunOptions;
use crate::exit::{Exit, Failure};
use crate::render;

/// Runs one `smeltd connection` action with the values of `opts`.
///
/// # Errors
/// The connection file has problems (exit 2), or the database can't be
/// reached or refuses (exit 1); secret values are hidden.
pub(crate) async fn run(
    cmd: ConnectionCommand,
    opts: &RunOptions,
    out: &mut impl Write,
    err: &mut impl Write,
) -> anyhow::Result<()> {
    let (name, schema) = match &cmd {
        ConnectionCommand::Test { name, .. } => (name.as_str(), false),
        ConnectionCommand::Schema { name, .. } => (name.as_str(), true),
    };
    let ctx = opts.context_or_fail(err)?;
    let file = smeltd_engine::connections::file(&opts.project_dir(), name);
    let opened = ctx
        .open_connection(name)
        .map_err(|ds| invalid(&file, &ds, err))?;
    let db = &opened.database;
    let result = if schema {
        db.columns().await.map(|cols| print_columns(&cols, out))
    } else {
        db.version().await.map(|v| {
            writeln!(out, "{} works ({}): {v}", db.label, db.address).map_err(anyhow::Error::from)
        })
    };
    db.close().await;
    match result {
        Ok(printed) => printed,
        Err(d) => Err(failed(opened.hide(d))),
    }
}

/// Reports every problem of the connection file and fails with exit 2.
fn invalid(file: &std::path::Path, ds: &Diagnostics, err: &mut impl Write) -> anyhow::Error {
    if let Err(e) = render::issues(file, ds, err) {
        return e.into();
    }
    Failure::error(
        Exit::Invalid,
        format!("{} can't be used: {}", file.display(), render::counts(ds)),
    )
}

/// The error for a database that failed: its summary, with the driver's
/// words after it.
fn failed(d: Diagnostic) -> anyhow::Error {
    let msg = match &d.detail {
        Some(detail) => format!("{} {detail}", d.summary),
        None => d.summary.clone(),
    };
    Failure::error(Exit::Failed, msg)
}

/// Prints `cols` grouped by table: the table on its own line, then one
/// indented line per column with its database type and smeltd type.
fn print_columns(cols: &[ColumnInfo], out: &mut impl Write) -> anyhow::Result<()> {
    let mut last: Option<(&str, &str)> = None;
    for c in cols {
        if last != Some((&c.schema, &c.table)) {
            if c.schema.is_empty() {
                writeln!(out, "{}", c.table)?;
            } else {
                writeln!(out, "{}.{}", c.schema, c.table)?;
            }
            last = Some((&c.schema, &c.table));
        }
        let ty = c
            .value_type
            .map_or("(can't be read)", smeltd_engine::types::type_name);
        writeln!(out, "  {}\t{}\t{ty}", c.column, c.type_name.to_lowercase())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::*;
    use crate::cli::{Command, ConnectionArgs};
    use crate::exit::code;
    use smeltd_engine::secrets::StoreLocation;

    /// A project folder with `connections/<name>.yaml` holding `text`.
    fn project(tag: &str, name: &str, text: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("smeltd-cli-conn-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("connections")).expect("mkdir");
        std::fs::write(dir.join("connections").join(format!("{name}.yaml")), text).expect("write");
        dir
    }

    /// Runs `smeltd connection <test|schema> NAME --project DIR`, returning
    /// the result, stdout and stderr.
    async fn call(schema: bool, name: &str, dir: &Path) -> (anyhow::Result<()>, String, String) {
        let args = ConnectionArgs {
            params: vec![("FILE".into(), "shop.db".into())],
            env: None,
            project: dir.to_path_buf(),
        };
        let name = name.to_owned();
        let cmd = if schema {
            ConnectionCommand::Schema { name, args }
        } else {
            ConnectionCommand::Test { name, args }
        };
        let store = StoreLocation {
            file: dir.join("secrets.json"),
            key_file: dir.join("master.key"),
            key: None,
        };
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let r = crate::commands::dispatch(
            Command::Connection(cmd),
            &store,
            &mut &b""[..],
            &mut out,
            &mut err,
        )
        .await;
        (
            r,
            String::from_utf8(out).expect("utf8"),
            String::from_utf8(err).expect("utf8"),
        )
    }

    /// `test` prints the server version; `schema` lists tables and columns.
    #[tokio::test]
    async fn tests_and_lists_a_sqlite_file() {
        let dir = project("ok", "shop", "type: sqlite\ndatabase: ${FILE}\n");
        let db = dir.join("shop.db");
        let pool = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&db)
                .create_if_missing(true),
        )
        .await
        .expect("pool");
        sqlx::raw_sql(sqlx::AssertSqlSafe(
            "CREATE TABLE orders (id INTEGER, total DECIMAL(10,2), note)",
        ))
        .execute(&pool)
        .await
        .expect("table");
        pool.close().await;
        let (r, out, _) = call(false, "shop", &dir).await;
        r.expect("test");
        assert!(out.starts_with("connection \"shop\" works ("), "{out}");
        assert!(
            out.trim_end().ends_with(|c: char| c.is_ascii_digit()),
            "{out}"
        );
        let (r, out, _) = call(true, "shop", &dir).await;
        r.expect("schema");
        assert_eq!(
            out,
            "orders\n  id\tinteger\tinteger\n  total\tdecimal(10,2)\tbig_number\n  note\t\t(can't be read)\n"
        );
        std::fs::remove_dir_all(&dir).expect("clean");
    }

    /// A bad file exits 2 with its problems on stderr; a database that
    /// can't be reached exits 1.
    #[tokio::test]
    async fn reports_bad_files_and_dead_servers() {
        let dir = project(
            "bad",
            "pg",
            "type: postgres\nhost: 127.0.0.1\nport: 1\ndatabase: d\nuser: u\npool:\n  acquire_timeout: 2\n",
        );
        let (r, _, err) = call(false, "gone", &dir).await;
        assert_eq!(code(&r), 2);
        assert!(err.contains("gone"), "{err}");
        let (r, _, _) = call(true, "pg", &dir).await;
        assert_eq!(code(&r), 1);
        let msg = r.expect_err("dead").to_string();
        assert!(
            msg.starts_with("Could not connect to the database"),
            "{msg}"
        );
        std::fs::remove_dir_all(&dir).expect("clean");
    }

    /// Columns of named schemas print as `schema.table`.
    #[test]
    fn prints_schema_names() {
        let col = |table: &str, column: &str| ColumnInfo {
            schema: "public".into(),
            table: table.into(),
            column: column.into(),
            type_name: "INT4".into(),
            value_type: Some(smeltd_core::ValueType::Integer),
        };
        let mut out = Vec::new();
        print_columns(&[col("a", "x"), col("a", "y"), col("b", "z")], &mut out).expect("print");
        assert_eq!(
            String::from_utf8(out).expect("utf8"),
            "public.a\n  x\tint4\tinteger\n  y\tint4\tinteger\npublic.b\n  z\tint4\tinteger\n"
        );
    }
}
