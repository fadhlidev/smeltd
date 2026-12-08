//! Database bulk load workflow tasks:
//! `bulk_load_into_mysql`, `bulk_load_from_mysql_into_file`,
//! `bulk_load_into_mssql`, `bulk_load_into_amazon_redshift`, and
//! `bulk_load_into_azure_sql_db`.

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::database::{check_connection, open};
use super::handed_on;
use crate::connections::ConnectionRef;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Escapes single quotes inside a SQL string literal (`'` → `''`).
fn sql_lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Validates that a required config field is non-blank.
fn require_non_blank(val: &str, field: &str) -> Result<(), Diagnostic> {
    if val.trim().is_empty() {
        return Err(Diagnostic::error(format!("`{field}` must not be blank."))
            .at_path(KeyPath::root().key(field)));
    }
    Ok(())
}

/// Executes a bulk SQL statement against the configured database connection.
async fn run_bulk_sql(conn: &ConnectionRef, sql: &str) -> Result<(), Diagnostic> {
    let db = open(conn)?;
    let res = db.run_script(sql, false).await;
    db.close().await;
    res.map(|_| ())
}

/// Default comma field delimiter `","`.
fn default_comma() -> String {
    ",".to_string()
}

/// Default newline row terminator `"\n"`.
fn default_newline() -> String {
    "\\n".to_string()
}

/// Default `true`.
fn default_true() -> bool {
    true
}

/// Default Azure COPY file format `"CSV"`.
fn default_csv_format() -> String {
    "CSV".to_string()
}

// =========================================================================
// 1. bulk_load_into_mysql
// =========================================================================

/// `bulk_load_into_mysql`: loads a delimited file into a MySQL table via `LOAD DATA [LOCAL] INFILE`.
pub struct BulkLoadIntoMysql;

/// Config of [`BulkLoadIntoMysql`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BulkLoadIntoMysqlConfig {
    /// MySQL project connection.
    pub connection: ConnectionRef,
    /// Target table name (optionally schema-qualified).
    pub table: String,
    /// Path to the delimited input file.
    pub file: String,
    /// Use `LOCAL INFILE` (default `true`).
    #[serde(default = "default_true")]
    pub local: bool,
    /// Field delimiter (default `","`).
    #[serde(default = "default_comma")]
    pub delimiter: String,
    /// Optional field enclosure character (e.g. `"`).
    #[serde(default)]
    pub enclosure: Option<String>,
    /// Line terminator (default `"\\n"`).
    #[serde(default = "default_newline")]
    pub line_terminator: String,
    /// Number of header lines to ignore (default `0`).
    #[serde(default)]
    pub ignore_lines: u32,
    /// Optional target column list.
    #[serde(default)]
    pub columns: Vec<String>,
    /// Replace duplicate rows instead of ignoring or failing (`REPLACE` keyword).
    #[serde(default)]
    pub replace_data: bool,
}

/// Builds the MySQL `LOAD DATA INFILE` SQL statement.
pub(crate) fn build_mysql_load_sql(c: &BulkLoadIntoMysqlConfig, file: &str) -> String {
    let local = if c.local { "LOCAL " } else { "" };
    let conflict = if c.replace_data { "REPLACE " } else { "" };
    let enclosed = c
        .enclosure
        .as_deref()
        .filter(|e| !e.is_empty())
        .map(|e| format!(" OPTIONALLY ENCLOSED BY {}", sql_lit(e)))
        .unwrap_or_default();
    let ignore = if c.ignore_lines > 0 {
        format!(" IGNORE {} LINES", c.ignore_lines)
    } else {
        String::new()
    };
    let cols = if c.columns.is_empty() {
        String::new()
    } else {
        format!(" ({})", c.columns.join(", "))
    };
    format!(
        "LOAD DATA {local}INFILE {} {conflict}INTO TABLE {} FIELDS TERMINATED BY {}{enclosed} LINES TERMINATED BY {}{ignore}{cols}",
        sql_lit(file),
        c.table.trim(),
        sql_lit(&c.delimiter),
        sql_lit(&c.line_terminator),
    )
}

impl TaskSpec for BulkLoadIntoMysql {
    const TYPE: &'static str = "bulk_load_into_mysql";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "database-zap";
    type Config = BulkLoadIntoMysqlConfig;
    const DESCRIPTION: &'static str =
        "Bulk-loads a delimited file into a MySQL table using LOAD DATA INFILE.";
    const EXAMPLE: &'static str = r#"- id: load_mysql
  type: bulk_load_into_mysql
  connection: mysql_prod
  table: orders
  file: data/orders.csv
  ignore_lines: 1
"#;

    /// Validates connection, `table`, and `file`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        require_non_blank(&c.table, "table")?;
        require_non_blank(&c.file, "file")?;
        Ok(Box::new(MysqlLoadRunner(c)))
    }
}

/// Runnable form of [`BulkLoadIntoMysql`].
struct MysqlLoadRunner(BulkLoadIntoMysqlConfig);

impl Task for MysqlLoadRunner {
    /// Resolves file path and executes `LOAD DATA INFILE`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let file = cx.vars.place(&cfg.file, None)?.shown();
            let sql = build_mysql_load_sql(&cfg, &file);
            run_bulk_sql(&cfg.connection, &sql).await?;
            Ok(handed_on(&cx))
        })
    }
}

// =========================================================================
// 2. bulk_load_from_mysql_into_file
// =========================================================================

/// `bulk_load_from_mysql_into_file`: exports a MySQL table to a file via `SELECT ... INTO OUTFILE`.
pub struct BulkLoadFromMysqlIntoFile;

/// Config of [`BulkLoadFromMysqlIntoFile`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BulkLoadFromMysqlIntoFileConfig {
    /// MySQL project connection.
    pub connection: ConnectionRef,
    /// Source table name.
    pub table: String,
    /// Destination file path on the MySQL server host.
    pub file: String,
    /// Optional column list to export (defaults to `*`).
    #[serde(default)]
    pub columns: Vec<String>,
    /// Field delimiter (default `","`).
    #[serde(default = "default_comma")]
    pub delimiter: String,
    /// Optional field enclosure character (e.g. `"`).
    #[serde(default)]
    pub enclosure: Option<String>,
    /// Line terminator (default `"\\n"`).
    #[serde(default = "default_newline")]
    pub line_terminator: String,
}

/// Builds the MySQL `SELECT ... INTO OUTFILE` SQL statement.
pub(crate) fn build_mysql_outfile_sql(c: &BulkLoadFromMysqlIntoFileConfig, file: &str) -> String {
    let cols = if c.columns.is_empty() {
        "*".to_string()
    } else {
        c.columns.join(", ")
    };
    let enclosed = c
        .enclosure
        .as_deref()
        .filter(|e| !e.is_empty())
        .map(|e| format!(" OPTIONALLY ENCLOSED BY {}", sql_lit(e)))
        .unwrap_or_default();
    format!(
        "SELECT {cols} FROM {} INTO OUTFILE {} FIELDS TERMINATED BY {}{enclosed} LINES TERMINATED BY {}",
        c.table.trim(),
        sql_lit(file),
        sql_lit(&c.delimiter),
        sql_lit(&c.line_terminator),
    )
}

impl TaskSpec for BulkLoadFromMysqlIntoFile {
    const TYPE: &'static str = "bulk_load_from_mysql_into_file";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "file-down";
    type Config = BulkLoadFromMysqlIntoFileConfig;
    const DESCRIPTION: &'static str =
        "Exports rows from a MySQL table directly to a file using SELECT INTO OUTFILE.";
    const EXAMPLE: &'static str = r#"- id: export_mysql
  type: bulk_load_from_mysql_into_file
  connection: mysql_prod
  table: orders
  file: /var/lib/mysql-files/orders.csv
"#;

    /// Validates connection, `table`, and `file`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        require_non_blank(&c.table, "table")?;
        require_non_blank(&c.file, "file")?;
        Ok(Box::new(MysqlOutfileRunner(c)))
    }
}

/// Runnable form of [`BulkLoadFromMysqlIntoFile`].
struct MysqlOutfileRunner(BulkLoadFromMysqlIntoFileConfig);

impl Task for MysqlOutfileRunner {
    /// Resolves file path and executes `SELECT ... INTO OUTFILE`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let file = cx.vars.place(&cfg.file, None)?.shown();
            let sql = build_mysql_outfile_sql(&cfg, &file);
            run_bulk_sql(&cfg.connection, &sql).await?;
            Ok(handed_on(&cx))
        })
    }
}

// =========================================================================
// 3. bulk_load_into_mssql
// =========================================================================

/// `bulk_load_into_mssql`: bulk-loads a file into SQL Server via `BULK INSERT`.
pub struct BulkLoadIntoMssql;

/// Config of [`BulkLoadIntoMssql`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BulkLoadIntoMssqlConfig {
    /// SQL Server project connection.
    pub connection: ConnectionRef,
    /// Target table name (optionally schema-qualified).
    pub table: String,
    /// Input data file path visible to SQL Server.
    pub file: String,
    /// Field terminator (default `","`).
    #[serde(default = "default_comma")]
    pub field_terminator: String,
    /// Row terminator (default `"\\n"`).
    #[serde(default = "default_newline")]
    pub row_terminator: String,
    /// 1-based first row to load (e.g. `2` to skip header; default `1`).
    #[serde(default = "default_first_row")]
    pub first_row: u32,
    /// Optional batch size (`BATCHSIZE`).
    #[serde(default)]
    pub batch_size: Option<u32>,
    /// Optional `FORMAT = 'CSV'` or similar format hint.
    #[serde(default)]
    pub format: Option<String>,
}

/// Default first row `1`.
fn default_first_row() -> u32 {
    1
}

/// Builds the SQL Server `BULK INSERT` statement.
pub(crate) fn build_mssql_bulk_sql(c: &BulkLoadIntoMssqlConfig, file: &str) -> String {
    let mut opts = vec![
        format!("FIELDTERMINATOR = {}", sql_lit(&c.field_terminator)),
        format!("ROWTERMINATOR = {}", sql_lit(&c.row_terminator)),
        format!("FIRSTROW = {}", c.first_row.max(1)),
    ];
    if let Some(bs) = c.batch_size.filter(|&n| n > 0) {
        opts.push(format!("BATCHSIZE = {bs}"));
    }
    if let Some(fmt) = c.format.as_deref().filter(|s| !s.trim().is_empty()) {
        opts.push(format!("FORMAT = {}", sql_lit(fmt.trim())));
    }
    format!(
        "BULK INSERT {} FROM {} WITH ({})",
        c.table.trim(),
        sql_lit(file),
        opts.join(", "),
    )
}

impl TaskSpec for BulkLoadIntoMssql {
    const TYPE: &'static str = "bulk_load_into_mssql";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "database-zap";
    type Config = BulkLoadIntoMssqlConfig;
    const DESCRIPTION: &'static str =
        "Bulk-loads a delimited file into a Microsoft SQL Server table using BULK INSERT.";
    const EXAMPLE: &'static str = r#"- id: load_mssql
  type: bulk_load_into_mssql
  connection: mssql_prod
  table: dbo.orders
  file: /data/orders.csv
  first_row: 2
"#;

    /// Validates connection, `table`, and `file`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        require_non_blank(&c.table, "table")?;
        require_non_blank(&c.file, "file")?;
        Ok(Box::new(MssqlBulkRunner(c)))
    }
}

/// Runnable form of [`BulkLoadIntoMssql`].
struct MssqlBulkRunner(BulkLoadIntoMssqlConfig);

impl Task for MssqlBulkRunner {
    /// Resolves file path and executes `BULK INSERT`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let file = cx.vars.place(&cfg.file, None)?.shown();
            let sql = build_mssql_bulk_sql(&cfg, &file);
            run_bulk_sql(&cfg.connection, &sql).await?;
            Ok(handed_on(&cx))
        })
    }
}

// =========================================================================
// 4. bulk_load_into_amazon_redshift
// =========================================================================

/// `bulk_load_into_amazon_redshift`: loads staged S3 data into Amazon Redshift via `COPY`.
pub struct BulkLoadIntoAmazonRedshift;

/// Config of [`BulkLoadIntoAmazonRedshift`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BulkLoadIntoAmazonRedshiftConfig {
    /// Redshift (PostgreSQL-compatible) project connection.
    pub connection: ConnectionRef,
    /// Target Redshift table name.
    pub table: String,
    /// S3 URI to load from (e.g. `s3://bucket/prefix/`).
    pub s3_uri: String,
    /// IAM Role ARN authorized to read from S3.
    pub iam_role: String,
    /// Optional AWS region (e.g. `us-east-1`).
    #[serde(default)]
    pub region: Option<String>,
    /// Data format (`CSV`, `JSON`, `PARQUET`, `AVRO`; default `"CSV"`).
    #[serde(default = "default_csv_format")]
    pub format: String,
    /// Field delimiter for CSV format (default `","`).
    #[serde(default = "default_comma")]
    pub delimiter: String,
    /// Header rows to skip for CSV format (default `1`).
    #[serde(default = "default_first_row")]
    pub ignore_header: u32,
}

/// Builds the Amazon Redshift `COPY` SQL statement.
pub(crate) fn build_redshift_copy_sql(c: &BulkLoadIntoAmazonRedshiftConfig) -> String {
    let fmt = c.format.trim().to_uppercase();
    let mut clauses = vec![format!("IAM_ROLE {}", sql_lit(c.iam_role.trim()))];
    if let Some(region) = c.region.as_deref().filter(|s| !s.trim().is_empty()) {
        clauses.push(format!("REGION {}", sql_lit(region.trim())));
    }
    match fmt.as_str() {
        "PARQUET" => clauses.push("FORMAT AS PARQUET".to_string()),
        "JSON" => clauses.push("FORMAT AS JSON 'auto'".to_string()),
        "AVRO" => clauses.push("FORMAT AS AVRO 'auto'".to_string()),
        _ => {
            clauses.push("CSV".to_string());
            clauses.push(format!("DELIMITER {}", sql_lit(&c.delimiter)));
            if c.ignore_header > 0 {
                clauses.push(format!("IGNOREHEADER {}", c.ignore_header));
            }
        }
    }
    format!(
        "COPY {} FROM {} {}",
        c.table.trim(),
        sql_lit(c.s3_uri.trim()),
        clauses.join(" "),
    )
}

impl TaskSpec for BulkLoadIntoAmazonRedshift {
    const TYPE: &'static str = "bulk_load_into_amazon_redshift";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "cloud-upload";
    type Config = BulkLoadIntoAmazonRedshiftConfig;
    const DESCRIPTION: &'static str =
        "Bulk-loads staged S3 data into an Amazon Redshift table using the COPY command.";
    const EXAMPLE: &'static str = r#"- id: load_redshift
  type: bulk_load_into_amazon_redshift
  connection: redshift_prod
  table: analytics.events
  s3_uri: s3://my-bucket/events/
  iam_role: arn:aws:iam::123456789012:role/RedshiftLoad
"#;

    /// Validates connection, `table`, `s3_uri`, and `iam_role`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        require_non_blank(&c.table, "table")?;
        require_non_blank(&c.s3_uri, "s3_uri")?;
        require_non_blank(&c.iam_role, "iam_role")?;
        Ok(Box::new(RedshiftCopyRunner(c)))
    }
}

/// Runnable form of [`BulkLoadIntoAmazonRedshift`].
struct RedshiftCopyRunner(BulkLoadIntoAmazonRedshiftConfig);

impl Task for RedshiftCopyRunner {
    /// Executes the Redshift `COPY` statement.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let sql = build_redshift_copy_sql(&cfg);
            run_bulk_sql(&cfg.connection, &sql).await?;
            Ok(handed_on(&cx))
        })
    }
}

// =========================================================================
// 5. bulk_load_into_azure_sql_db
// =========================================================================

/// `bulk_load_into_azure_sql_db`: bulk-loads cloud storage files into Azure SQL / Synapse via `COPY INTO`.
pub struct BulkLoadIntoAzureSqlDb;

/// Config of [`BulkLoadIntoAzureSqlDb`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BulkLoadIntoAzureSqlDbConfig {
    /// Azure SQL / Synapse project connection.
    pub connection: ConnectionRef,
    /// Target table name.
    pub table: String,
    /// Azure Blob / ADLS Gen2 source URI.
    pub source_uri: String,
    /// File type (`CSV`, `PARQUET`, `ORC`; default `"CSV"`).
    #[serde(default = "default_csv_format")]
    pub file_type: String,
    /// Optional credential identity (e.g. `Shared Access Signature`, `Managed Identity`).
    #[serde(default)]
    pub credential_identity: Option<String>,
    /// Optional credential secret (e.g. SAS token `${secret:AZURE_SAS}`).
    #[serde(default)]
    pub credential_secret: Option<String>,
    /// 1-based first row for CSV files (default `2` to skip header).
    #[serde(default = "default_azure_first_row")]
    pub first_row: u32,
    /// Field terminator for CSV files (default `","`).
    #[serde(default = "default_comma")]
    pub field_terminator: String,
}

/// Default Azure CSV first row `2`.
fn default_azure_first_row() -> u32 {
    2
}

/// Builds the Azure SQL / Synapse `COPY INTO` statement.
pub(crate) fn build_azure_copy_sql(c: &BulkLoadIntoAzureSqlDbConfig) -> String {
    let ft = c.file_type.trim().to_uppercase();
    let mut opts = vec![format!("FILE_TYPE = {}", sql_lit(&ft))];
    if ft == "CSV" {
        opts.push(format!("FIRSTROW = {}", c.first_row.max(1)));
        opts.push(format!(
            "FIELDTERMINATOR = {}",
            sql_lit(&c.field_terminator)
        ));
    }
    if let Some(id) = c
        .credential_identity
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        if let Some(sec) = c
            .credential_secret
            .as_deref()
            .filter(|s| !s.trim().is_empty())
        {
            opts.push(format!(
                "CREDENTIAL = (IDENTITY = {}, SECRET = {})",
                sql_lit(id.trim()),
                sql_lit(sec.trim())
            ));
        } else {
            opts.push(format!("CREDENTIAL = (IDENTITY = {})", sql_lit(id.trim())));
        }
    }
    format!(
        "COPY INTO {} FROM {} WITH ({})",
        c.table.trim(),
        sql_lit(c.source_uri.trim()),
        opts.join(", "),
    )
}

impl TaskSpec for BulkLoadIntoAzureSqlDb {
    const TYPE: &'static str = "bulk_load_into_azure_sql_db";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "cloud-upload";
    type Config = BulkLoadIntoAzureSqlDbConfig;
    const DESCRIPTION: &'static str =
        "Bulk-loads staged Azure Blob or ADLS files into Azure SQL or Synapse using COPY INTO.";
    const EXAMPLE: &'static str = r#"- id: load_azure
  type: bulk_load_into_azure_sql_db
  connection: azure_sql
  table: dbo.orders
  source_uri: https://acct.blob.core.windows.net/data/orders.csv
  file_type: CSV
"#;

    /// Validates connection, `table`, and `source_uri`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        require_non_blank(&c.table, "table")?;
        require_non_blank(&c.source_uri, "source_uri")?;
        Ok(Box::new(AzureCopyRunner(c)))
    }
}

/// Runnable form of [`BulkLoadIntoAzureSqlDb`].
struct AzureCopyRunner(BulkLoadIntoAzureSqlDbConfig);

impl Task for AzureCopyRunner {
    /// Executes the Azure `COPY INTO` statement.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let sql = build_azure_copy_sql(&cfg);
            run_bulk_sql(&cfg.connection, &sql).await?;
            Ok(handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connections::ConnectionRef;

    #[test]
    fn mysql_load_and_outfile_sql_generation() {
        let load = BulkLoadIntoMysqlConfig {
            connection: ConnectionRef::Named("mysql".into()),
            table: "orders".into(),
            file: "/tmp/orders.csv".into(),
            local: true,
            delimiter: ",".into(),
            enclosure: Some("\"".into()),
            line_terminator: "\\n".into(),
            ignore_lines: 1,
            columns: vec!["id".into(), "amount".into()],
            replace_data: true,
        };
        let sql = build_mysql_load_sql(&load, "/tmp/orders.csv");
        assert!(
            sql.starts_with("LOAD DATA LOCAL INFILE '/tmp/orders.csv' REPLACE INTO TABLE orders")
        );
        assert!(sql.contains("OPTIONALLY ENCLOSED BY '\"'"));
        assert!(sql.contains("IGNORE 1 LINES (id, amount)"));

        let out = BulkLoadFromMysqlIntoFileConfig {
            connection: ConnectionRef::Named("mysql".into()),
            table: "orders".into(),
            file: "/tmp/out.csv".into(),
            columns: vec!["id".into()],
            delimiter: "|".into(),
            enclosure: None,
            line_terminator: "\\n".into(),
        };
        let out_sql = build_mysql_outfile_sql(&out, "/tmp/out.csv");
        assert!(out_sql.starts_with("SELECT id FROM orders INTO OUTFILE '/tmp/out.csv'"));
        assert!(out_sql.contains("FIELDS TERMINATED BY '|'"));
    }

    #[test]
    fn mssql_redshift_azure_sql_generation() {
        let ms = BulkLoadIntoMssqlConfig {
            connection: ConnectionRef::Named("ms".into()),
            table: "dbo.orders".into(),
            file: "/data/o.csv".into(),
            field_terminator: ",".into(),
            row_terminator: "\\n".into(),
            first_row: 2,
            batch_size: Some(5000),
            format: Some("CSV".into()),
        };
        let ms_sql = build_mssql_bulk_sql(&ms, "/data/o.csv");
        assert!(ms_sql.contains("BULK INSERT dbo.orders FROM '/data/o.csv'"));
        assert!(ms_sql.contains("FIRSTROW = 2"));
        assert!(ms_sql.contains("BATCHSIZE = 5000"));

        let rs = BulkLoadIntoAmazonRedshiftConfig {
            connection: ConnectionRef::Named("rs".into()),
            table: "events".into(),
            s3_uri: "s3://b/events/".into(),
            iam_role: "arn:aws:iam::123:role/rs".into(),
            region: Some("us-east-1".into()),
            format: "PARQUET".into(),
            delimiter: ",".into(),
            ignore_header: 1,
        };
        let rs_sql = build_redshift_copy_sql(&rs);
        assert!(rs_sql.contains("COPY events FROM 's3://b/events/'"));
        assert!(rs_sql.contains("FORMAT AS PARQUET"));

        let az = BulkLoadIntoAzureSqlDbConfig {
            connection: ConnectionRef::Named("az".into()),
            table: "dbo.events".into(),
            source_uri: "https://a.blob.core.windows.net/c/f.csv".into(),
            file_type: "CSV".into(),
            credential_identity: Some("Shared Access Signature".into()),
            credential_secret: Some("sv=2023".into()),
            first_row: 2,
            field_terminator: ",".into(),
        };
        let az_sql = build_azure_copy_sql(&az);
        assert!(
            az_sql.contains("COPY INTO dbo.events FROM 'https://a.blob.core.windows.net/c/f.csv'")
        );
        assert!(
            az_sql.contains(
                "CREDENTIAL = (IDENTITY = 'Shared Access Signature', SECRET = 'sv=2023')"
            )
        );
    }

    #[test]
    fn validation_rejects_blank_fields() {
        assert!(
            BulkLoadIntoMysql::build(BulkLoadIntoMysqlConfig {
                connection: ConnectionRef::Named("db".into()),
                table: " ".into(),
                file: "a.csv".into(),
                local: true,
                delimiter: ",".into(),
                enclosure: None,
                line_terminator: "\\n".into(),
                ignore_lines: 0,
                columns: vec![],
                replace_data: false,
            })
            .is_err()
        );
        assert!(
            BulkLoadIntoAmazonRedshift::build(BulkLoadIntoAmazonRedshiftConfig {
                connection: ConnectionRef::Named("rs".into()),
                table: "t".into(),
                s3_uri: "s3://b/p".into(),
                iam_role: "".into(),
                region: None,
                format: "CSV".into(),
                delimiter: ",".into(),
                ignore_header: 1,
            })
            .is_err()
        );
    }
}
