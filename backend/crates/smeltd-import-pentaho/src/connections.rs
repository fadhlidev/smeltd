//! Database connections declared in a source file become project
//! connection files, `connections/<name>.yaml`, which nodes reference as
//! `connection: <name>`. Passwords never travel: each becomes a
//! `${secret:<NAME>_PASSWORD}` reference the user stores once.

use std::collections::BTreeSet;

use roxmltree::Node;
use serde::Serialize;
use serde_json::Value;

use crate::output::{FileKind, OutputFile};
use crate::report::{Code, Entry, Level, Report};
use crate::{ids, vars, xml};

/// Folder of a project holding the connection files.
const DIR: &str = smeltd_spec::connection::DIR;

/// Prefix the source writes before an obfuscated password.
const ENCRYPTED: &str = "Encrypted";

/// The file name (without `.yaml`) a connection named `name` in the source
/// gets: a valid connection name, the same for every node using it.
pub fn file_name(name: &str) -> String {
    ids::slug(name)
}

/// Secret holding the password of the connection file `file`.
pub fn secret_name(file: &str) -> String {
    format!("{}_PASSWORD", file.to_ascii_uppercase())
}

/// Smeltd database type of a source connection `type`, `None` when Smeltd
/// can't reach that database.
pub fn driver(source_type: &str) -> Option<&'static str> {
    match source_type.trim().to_ascii_uppercase().as_str() {
        "POSTGRESQL" => Some("postgres"),
        "MYSQL" => Some("mysql"),
        "MARIADB" => Some("mariadb"),
        "SQLITE" => Some("sqlite"),
        "MSSQL" | "MSSQLNATIVE" => Some("sqlserver"),
        _ => None,
    }
}

/// The `<connection>` declared at the top of the document holding `at`
/// under the source name `name`.
pub fn declared<'a, 'i>(at: Node<'a, 'i>, name: &str) -> Option<Node<'a, 'i>> {
    let root = at.document().root_element();
    xml::children(root, "connection").find(|c| xml::trimmed(*c, "name") == Some(name))
}

/// What a connection file holds, in the order a person writes it.
#[derive(Debug, Serialize)]
struct ConnectionFile {
    /// Database type.
    #[serde(rename = "type")]
    driver: &'static str,
    /// Server host.
    #[serde(skip_serializing_if = "Option::is_none")]
    host: Option<String>,
    /// Server port: a number, or text holding a `${...}` reference.
    #[serde(skip_serializing_if = "Option::is_none")]
    port: Option<Value>,
    /// Database name (the file for SQLite).
    database: String,
    /// User to log in as.
    #[serde(skip_serializing_if = "Option::is_none")]
    user: Option<String>,
    /// `${secret:...}` reference of the password.
    #[serde(skip_serializing_if = "Option::is_none")]
    password: Option<String>,
}

/// Every `<connection>` under `root` read from `source` as a connection
/// file. What could not be converted, and every secret to store, goes to
/// `report`.
pub fn convert(source: &str, root: Node<'_, '_>, report: &mut Report) -> Vec<OutputFile> {
    let mut out = Vec::new();
    let mut taken = BTreeSet::new();
    for conn in xml::children(root, "connection") {
        let Some(name) = xml::trimmed(conn, "name") else {
            continue;
        };
        let file = file_name(name);
        let path = format!("{DIR}/{file}.yaml");
        let skip = |report: &mut Report, why: String, detail: Option<&str>| {
            let mut e = Entry::new(
                Level::Error,
                Code::Skipped,
                source,
                format!("Connection \"{name}\" was not converted: {why}"),
            );
            e.detail = detail.map(str::to_owned);
            report.push(e);
        };
        if !taken.insert(file.clone()) {
            skip(
                report,
                format!("another connection already becomes {path}."),
                None,
            );
            continue;
        }
        let raw_type = xml::trimmed(conn, "type").unwrap_or_default();
        let Some(driver) = driver(raw_type) else {
            skip(
                report,
                format!(
                    "Smeltd can't reach a database of type \"{raw_type}\". Write {path} by hand for the nodes using it."
                ),
                Some(raw_type),
            );
            continue;
        };
        let access = xml::trimmed(conn, "access").unwrap_or("Native");
        if !access.eq_ignore_ascii_case("native") {
            skip(
                report,
                format!(
                    "it connects through \"{access}\"; only direct connections convert. Write {path} by hand."
                ),
                Some(access),
            );
            continue;
        }
        let Some(database) = xml::trimmed(conn, "database").map(vars::rewrite) else {
            skip(
                report,
                format!("it names no database. Write {path} by hand."),
                None,
            );
            continue;
        };
        let server = driver != "sqlite";
        let host = xml::trimmed(conn, "server")
            .filter(|_| server)
            .map(vars::rewrite);
        let port = xml::trimmed(conn, "port")
            .filter(|_| server)
            .and_then(|p| port(p, name, source, report));
        let user = xml::trimmed(conn, "username")
            .filter(|_| server)
            .map(vars::rewrite);
        let password = has_password(xml::text(conn, "password")).then(|| {
            let secret = secret_name(&file);
            report.push(
                Entry::new(
                    Level::Warning,
                    Code::SecretReference,
                    source,
                    format!(
                        "The password of connection \"{name}\" was replaced by ${{secret:{secret}}}. Store it with: smeltd secret set {secret}"
                    ),
                )
                .detail(path.clone()),
            );
            format!("${{secret:{secret}}}")
        });
        if has_extra_options(conn) {
            report.push(Entry::new(
                Level::Warning,
                Code::DroppedSetting,
                source,
                format!(
                    "Connection \"{name}\": its extra driver options were left out; add them under \"options\" in {path}."
                ),
            ));
        }
        let content = ConnectionFile {
            driver,
            host,
            port,
            database,
            user,
            password,
        };
        let Ok(content) = serde_saphyr::to_string(&content) else {
            // Plain strings and numbers always serialise; kept total anyway.
            skip(report, "it could not be written.".to_owned(), None);
            continue;
        };
        report.push(
            Entry::new(
                Level::Info,
                Code::Converted,
                source,
                format!("Connection \"{name}\" became {path}."),
            )
            .detail(raw_type),
        );
        out.push(OutputFile {
            path,
            kind: FileKind::Connection,
            source: source.to_owned(),
            content,
        });
    }
    out
}

/// The port `raw`: a number, or text holding a reference. Anything else is
/// reported and left out (the usual port of the type is used).
fn port(raw: &str, name: &str, source: &str, report: &mut Report) -> Option<Value> {
    if let Ok(n) = raw.parse::<u16>() {
        return Some(n.into());
    }
    if raw.contains("${") || raw.contains("%%") {
        return Some(vars::rewrite(raw).into());
    }
    report.push(
        Entry::new(
            Level::Warning,
            Code::ChangedSetting,
            source,
            format!(
                "Connection \"{name}\": port \"{raw}\" is not a number, so the usual port of the database is used."
            ),
        )
        .detail(format!("source value: {raw}")),
    );
    None
}

/// True when the source `<password>` holds a password: plain text, or the
/// obfuscated form with something after its prefix.
fn has_password(raw: Option<&str>) -> bool {
    let Some(raw) = raw.map(str::trim) else {
        return false;
    };
    let rest = raw.strip_prefix(ENCRYPTED).unwrap_or(raw);
    !rest.trim().is_empty()
}

/// True when the connection carries extra driver options.
fn has_extra_options(conn: Node<'_, '_>) -> bool {
    xml::child(conn, "attributes").is_some_and(|a| {
        xml::children(a, "attribute")
            .any(|at| xml::trimmed(at, "code").is_some_and(|c| c.starts_with("EXTRA_OPTION_")))
    })
}

#[cfg(test)]
mod tests;
