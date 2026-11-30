//! ClickHouse connections: the official client over the HTTP interface,
//! which keeps its own pool of keep-alive HTTP connections.

use smeltd_core::Diagnostic;

use super::config::{Connection, SslMode};
use super::database::unknown_option;

/// The client for `c`. `sslmode` picks the scheme: `disable`, `allow` and
/// `prefer` speak plain HTTP, `require` and `verify-*` HTTPS (the
/// certificate is always checked: the TLS stack has no unchecked mode).
/// Every option is a ClickHouse setting sent with each query
/// (`max_execution_time: "60"`). Nothing connects yet.
///
/// # Errors
/// An option name that isn't a plain word: settings go into the URL.
pub fn client(c: &Connection) -> Result<clickhouse::Client, Diagnostic> {
    let scheme = match c.sslmode {
        SslMode::Disable | SslMode::Allow | SslMode::Prefer => "http",
        SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull => "https",
    };
    let host = c.host.as_deref().unwrap_or_default();
    let host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    };
    let mut client = clickhouse::Client::default()
        .with_url(format!("{scheme}://{host}:{}", c.port.unwrap_or(8123)))
        .with_database(&c.database)
        .with_user(c.user.as_deref().unwrap_or_default())
        .with_product_info("smeltd", env!("CARGO_PKG_VERSION"))
        // Reads come back as Arrow: plain strings, no compression.
        .with_setting("output_format_arrow_string_as_string", "1")
        .with_setting("output_format_arrow_low_cardinality_as_dictionary", "0")
        // A null sent for a column that can't hold one is an error, not
        // the column's default.
        .with_setting("input_format_null_as_default", "0");
    if let Some(p) = &c.password {
        client = client.with_password(p);
    }
    for (k, v) in &c.options {
        if k.is_empty() || !k.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '_') {
            return Err(unknown_option(
                c,
                k,
                "ClickHouse settings such as max_execution_time",
            ));
        }
        client = client.with_setting(k, v);
    }
    Ok(client)
}

/// Whether `e` means the server couldn't be reached at all, rather than
/// that it answered with an error.
pub(crate) const fn unreachable(e: &clickhouse::error::Error) -> bool {
    matches!(
        e,
        clickhouse::error::Error::Network(_) | clickhouse::error::Error::TimedOut
    )
}

/// `sql` (sent as written, `?` included) with server parameters
/// `{p1:...}`, `{p2:...}`... set to `params` in order (`None` is null).
pub(crate) fn query(
    client: &clickhouse::Client,
    sql: &str,
    params: &[Option<String>],
) -> clickhouse::query::Query {
    let mut q = client.query_raw(sql);
    for (i, p) in params.iter().enumerate() {
        q = q.param(&format!("p{}", i + 1), p.as_deref());
    }
    q
}

/// The rows of `sql` with `params`, each its first `width` values as text
/// (null as empty, numbers as written).
///
/// # Errors
/// The server can't be reached or refuses the query, or answers with
/// something that isn't one JSON array per row.
pub(crate) async fn text_rows(
    client: &clickhouse::Client,
    sql: &str,
    params: &[Option<String>],
    width: usize,
) -> Result<Vec<Vec<String>>, clickhouse::error::Error> {
    let body = query(client, sql, params)
        .fetch_bytes("JSONCompactEachRow")?
        .collect()
        .await?;
    parse_rows(&body, width)
}

/// The rows of a `JSONCompactEachRow` answer, each its first `width`
/// values as text.
///
/// # Errors
/// A line isn't a JSON array.
fn parse_rows(body: &[u8], width: usize) -> Result<Vec<Vec<String>>, clickhouse::error::Error> {
    body.split(|b| *b == b'\n')
        .filter(|l| !l.iter().all(u8::is_ascii_whitespace))
        .map(|line| {
            let row: Vec<serde_json::Value> = serde_json::from_slice(line)
                .map_err(|e| clickhouse::error::Error::DataFormat(Box::new(e)))?;
            Ok(row
                .into_iter()
                .take(width)
                .map(|v| match v {
                    serde_json::Value::Null => String::new(),
                    serde_json::Value::String(s) => s,
                    other => other.to_string(),
                })
                .collect())
        })
        .collect()
}

/// Runs `sql`, one statement, to its end and returns the rows it wrote
/// (as the server counts them: inserted rows; 0 for mutations, which
/// don't report).
///
/// # Errors
/// The server can't be reached or refuses the statement.
pub(crate) async fn execute(
    client: &clickhouse::Client,
    sql: &str,
) -> Result<u64, clickhouse::error::Error> {
    let mut cursor = client
        .query_raw(sql)
        // The summary header only counts every row once the statement
        // has ended before the answer starts.
        .with_setting("wait_end_of_query", "1")
        .fetch_bytes("Null")?;
    while cursor.next().await?.is_some() {}
    Ok(cursor
        .summary()
        .and_then(clickhouse::QuerySummary::written_rows)
        .unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows read as text: null empty, numbers and strings as written,
    /// blank lines skipped, extra values cut; a bad line fails.
    #[test]
    fn parses_compact_rows() {
        let body = b"[\"a\",1,null,\"x\"]\n\n[\"b\",2.5,true]\n";
        assert_eq!(
            parse_rows(body, 3).expect("test value"),
            [vec!["a", "1", ""], vec!["b", "2.5", "true"]]
        );
        assert!(parse_rows(b"", 2).expect("test value").is_empty());
        assert!(parse_rows(b"{}\n", 1).is_err());
    }

    /// Only network failures and timeouts count as unreachable.
    #[test]
    fn tells_unreachable() {
        use clickhouse::error::Error;
        assert!(unreachable(&Error::TimedOut));
        assert!(unreachable(&Error::Network("down".into())));
        assert!(!unreachable(&Error::BadResponse("Code: 60".into())));
    }
}
