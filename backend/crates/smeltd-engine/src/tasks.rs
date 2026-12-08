//! Built-in workflow task types.

mod bulk_load_snowflake;
mod columns_exist;
mod database;
mod file_mgmt;
mod file_transfer;
mod files_exist;
mod files_metrics;
mod folder_empty;
pub(crate) mod get_mails;
mod http;
mod javascript;
mod mail;
mod p3_bulk_cloud;
mod p3_bulk_db;
mod p3_files;
mod p3_ftps_lock;
mod p3_ops_util;
mod p3_snowflake;
mod p3_xml_syslog;
mod pgp;
#[cfg(test)]
mod phase3_e2e_tests;
mod run_pipeline;
mod run_workflow;
mod set_variables;
mod shell;
mod simple_evaluation;
mod sql;
#[cfg(test)]
pub(crate) mod testing;
mod utility;
mod wait_for;
mod webservice_available;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

pub use bulk_load_snowflake::{BulkLoadIntoSnowflake, BulkLoadIntoSnowflakeConfig};
pub use columns_exist::{ColumnsExistInTable, ColumnsExistInTableConfig};
pub use database::{
    CheckConnections, CheckConnectionsConfig, EvaluateRecordsNumber, EvaluateRecordsNumberConfig,
    TableExists, TableExistsConfig,
};
pub use file_mgmt::{
    AddFilenamesToResult, AddFilenamesToResultConfig, CopyFiles, CopyFilesConfig, CreateFile,
    CreateFileConfig, CreateFolder, CreateFolderConfig, DeleteFile, DeleteFileConfig, DeleteFiles,
    DeleteFilesConfig, DeleteFolders, DeleteFoldersConfig, MoveFiles, MoveFilesConfig,
    ProcessResultFilenames, ProcessResultFilenamesConfig, UnzipFile, UnzipFileConfig, WaitForFile,
    WaitForFileConfig, WriteToFile, WriteToFileConfig, ZipFileTask, ZipFileTaskConfig,
};
pub use file_transfer::{
    GetFileWithFtp, GetFileWithSftp, PutFileWithFtp, PutFileWithSftp, RemoteTransferConfig,
};
pub use files_exist::{FileExists, FileExistsConfig, FilesExist, FilesExistConfig};
pub use files_metrics::{EvaluateFilesMetrics, EvaluateFilesMetricsConfig};
pub use folder_empty::{CheckIfFolderIsEmpty, CheckIfFolderIsEmptyConfig};
pub use get_mails::{GetMailsPop3Imap, GetMailsPop3ImapConfig};
pub use http::{HttpTask, HttpTaskConfig};
pub use javascript::{JavaScriptTask, JavaScriptTaskConfig};
pub use mail::{Mail, MailConfig, Security, SmtpServer, send_mail};
pub use p3_bulk_cloud::{
    BulkLoadIntoDatabricks, BulkLoadIntoDatabricksConfig, GoogleBigqueryLoader,
    GoogleBigqueryLoaderConfig,
};
pub use p3_bulk_db::{
    BulkLoadFromMysqlIntoFile, BulkLoadFromMysqlIntoFileConfig, BulkLoadIntoAmazonRedshift,
    BulkLoadIntoAmazonRedshiftConfig, BulkLoadIntoAzureSqlDb, BulkLoadIntoAzureSqlDbConfig,
    BulkLoadIntoMssql, BulkLoadIntoMssqlConfig, BulkLoadIntoMysql, BulkLoadIntoMysqlConfig,
};
pub use p3_files::{
    CompareFolders, CompareFoldersConfig, ConvertFileBetweenWindowsAndUnix,
    ConvertFileBetweenWindowsAndUnixConfig, DeleteFilenamesFromResult,
    DeleteFilenamesFromResultConfig, FileCompare, FileCompareConfig, LineEndingTarget,
};
pub use p3_ftps_lock::{
    CheckFilesLocked, CheckFilesLockedConfig, FtpDelete, FtpDeleteConfig, FtpsTransferConfig,
    GetAFileWithFtps, UploadFilesToFtps,
};
pub use p3_ops_util::{
    CopyOrMoveResultFilenames, CopyOrMoveResultFilenamesConfig, DisplayMsgboxInfo,
    DisplayMsgboxInfoConfig, KafkaOffset, KafkaOffsetConfig, KafkaOffsetTarget, MailValidatorTask,
    MailValidatorTaskConfig, ResultFileAction, SendNagiosPassiveCheck,
    SendNagiosPassiveCheckConfig, SendSnmpTrap, SendSnmpTrapConfig,
};
pub use p3_snowflake::{
    CreateSnowflakeWarehouse, CreateSnowflakeWarehouseConfig, DeleteSnowflakeWarehouse,
    DeleteSnowflakeWarehouseConfig, ModifySnowflakeWarehouse, ModifySnowflakeWarehouseConfig,
    SnowflakeWarehouseActionConfig, StartSnowflakeWarehouse, StopSnowflakeWarehouse,
};
pub use p3_xml_syslog::{
    CheckIfXmlFileIsWellFormed, CheckIfXmlFileIsWellFormedConfig, SendInformationUsingSyslog,
    SendInformationUsingSyslogConfig,
};
pub use pgp::{
    DecryptFilesWithPgp, DecryptFilesWithPgpConfig, EncryptFilesWithPgp, EncryptFilesWithPgpConfig,
    VerifyFileSignatureWithPgp, VerifyFileSignatureWithPgpConfig,
};
pub use run_pipeline::{RunPipeline, RunPipelineConfig};
pub use run_workflow::{RunWorkflow, RunWorkflowConfig};
pub use set_variables::{SetVariables, SetVariablesConfig, Variable};
pub use shell::{Shell, ShellConfig};
pub use simple_evaluation::{SimpleEvaluation, SimpleEvaluationConfig};
pub use sql::{Sql, SqlConfig};
pub use utility::{
    PingHost, PingHostConfig, TruncateTables, TruncateTablesConfig, WaitForSql, WaitForSqlConfig,
};
pub use wait_for::{WaitFor, WaitForConfig};
pub use webservice_available::{CheckWebserviceAvailability, CheckWebserviceAvailabilityConfig};

use crate::registry::{Category, Registry, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture, TaskResult};

/// `start`: where a workflow begins. Hands on what the workflow was given
/// (a workflow run by `run_workflow` gets the caller's previous result).
pub struct Start;

/// `success`: marks a branch as finished well. Hands the previous result on,
/// so a child workflow ending here still returns its records.
pub struct Success;

/// Config of tasks that take no settings.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NoConfig {}

impl TaskSpec for Start {
    const TYPE: &'static str = "start";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "play";
    type Config = NoConfig;
    const DESCRIPTION: &'static str = "Where a workflow begins. Hands on what the workflow was given (a workflow run by `run_workflow` gets the caller's previous result).";
    const EXAMPLE: &'static str = r#"- id: start
  type: start
"#;

    /// Nothing to set up.
    fn build(_: NoConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(PassOn))
    }
}

impl TaskSpec for Success {
    const TYPE: &'static str = "success";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "circle-check";
    type Config = NoConfig;
    const DESCRIPTION: &'static str = "Marks a branch as finished well. Hands the previous result on, so a child workflow ending here still returns its records.";
    const EXAMPLE: &'static str = r#"- id: done
  type: success
"#;

    /// Nothing to set up.
    fn build(_: NoConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(PassOn))
    }
}

/// `dummy`: does nothing and hands the previous result on, e.g. to join
/// branches or hold a place while designing.
pub struct Dummy;

/// Runnable form of tasks that only hand the previous result on
/// ([`Start`], [`Success`], [`Dummy`]).
struct PassOn;

impl Task for PassOn {
    /// Succeeds at once, handing the previous result on.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        Box::pin(async move { Ok(handed_on(&cx)) })
    }
}

impl TaskSpec for Dummy {
    const TYPE: &'static str = "dummy";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "circle-dashed";
    type Config = NoConfig;
    const DESCRIPTION: &'static str = "Does nothing and hands the previous result on, e.g. to join branches or hold a place while designing.";
    const EXAMPLE: &'static str = r#"- id: join
  type: dummy
"#;

    /// Nothing to set up.
    fn build(_: NoConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(PassOn))
    }
}

/// Bytes read from a file at a time by [`read_bytes`].
const READ_CHUNK: usize = 64 * 1024;

/// The whole content of `place` (`file` is the name as written), read
/// through the same storage layer as the file nodes. For small files
/// tasks need whole: scripts, mail attachments. `.gz` files are
/// decompressed unless `raw`.
///
/// # Errors
/// The file is missing, a folder, unreadable, or broken compressed data.
async fn read_bytes(
    file: &str,
    place: &crate::vfs::Place,
    raw: bool,
) -> Result<Vec<u8>, Diagnostic> {
    use crate::nodes::file_read;
    let mut chunks = if raw {
        file_read::open_raw(file, place, READ_CHUNK).await?
    } else {
        file_read::open(file, place, READ_CHUNK).await?
    };
    let mut bytes = Vec::new();
    while let Some(b) = chunks.next().await? {
        bytes.extend_from_slice(&b.to_bytes());
    }
    Ok(bytes)
}

/// The previous task's records and files, as the result of a task that only
/// passes them on (with `for_each_record`, just the one record). Counters
/// stay zero: the task read and wrote nothing itself.
fn handed_on(cx: &TaskContext) -> TaskResult {
    TaskResult {
        records: cx
            .record
            .clone()
            .map_or_else(|| cx.previous.records.clone(), |r| vec![r]),
        files: cx.previous.files.clone(),
        ..TaskResult::default()
    }
}

/// `abort`: stops the whole workflow as failed.
pub struct Abort;

/// Config of [`Abort`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AbortConfig {
    /// Why the workflow stopped, shown in the run report.
    #[serde(default)]
    pub message: Option<String>,
}

/// Runnable [`Abort`]: fails with its message and stops the workflow.
struct Aborting(String);

impl Task for Aborting {
    /// Fails with the configured message.
    fn run(&self, _: TaskContext) -> TaskFuture {
        let message = self.0.clone();
        Box::pin(async move { Err(Diagnostic::error(message).with_detail("workflow aborted")) })
    }

    /// An abort ends the workflow; no edge is followed.
    fn aborts(&self) -> bool {
        true
    }
}

impl TaskSpec for Abort {
    const TYPE: &'static str = "abort";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "octagon-x";
    type Config = AbortConfig;
    const DESCRIPTION: &'static str = "Stops the whole workflow as failed.";
    const EXAMPLE: &'static str = r#"- id: stop
  type: abort
  message: The input file is missing.
"#;

    /// Keeps the message, with a default when none is given.
    fn build(c: AbortConfig) -> Result<Box<dyn Task>, Diagnostic> {
        let message = c
            .message
            .unwrap_or_else(|| "The workflow was stopped by this task.".to_owned());
        Ok(Box::new(Aborting(message)))
    }
}

/// Adds every built-in task type to `r`.
pub(crate) fn register(r: &mut Registry) {
    r.register_task::<Abort>()
        .register_task::<AddFilenamesToResult>()
        .register_task::<BulkLoadIntoSnowflake>()
        .register_task::<CheckConnections>()
        .register_task::<CheckIfFolderIsEmpty>()
        .register_task::<CheckWebserviceAvailability>()
        .register_task::<ColumnsExistInTable>()
        .register_task::<CopyFiles>()
        .register_task::<CreateFile>()
        .register_task::<CreateFolder>()
        .register_task::<DecryptFilesWithPgp>()
        .register_task::<DeleteFile>()
        .register_task::<DeleteFiles>()
        .register_task::<DeleteFolders>()
        .register_task::<Dummy>()
        .register_task::<EncryptFilesWithPgp>()
        .register_task::<EvaluateFilesMetrics>()
        .register_task::<EvaluateRecordsNumber>()
        .register_task::<FileExists>()
        .register_task::<FilesExist>()
        .register_task::<GetFileWithFtp>()
        .register_task::<GetFileWithSftp>()
        .register_task::<GetMailsPop3Imap>()
        .register_task::<HttpTask>()
        .register_task::<JavaScriptTask>()
        .register_task::<Mail>()
        .register_task::<MoveFiles>()
        .register_task::<PingHost>()
        .register_task::<ProcessResultFilenames>()
        .register_task::<PutFileWithFtp>()
        .register_task::<PutFileWithSftp>()
        .register_task::<RunPipeline>()
        .register_task::<RunWorkflow>()
        .register_task::<SetVariables>()
        .register_task::<Shell>()
        .register_task::<SimpleEvaluation>()
        .register_task::<Sql>()
        .register_task::<Start>()
        .register_task::<Success>()
        .register_task::<TableExists>()
        .register_task::<TruncateTables>()
        .register_task::<UnzipFile>()
        .register_task::<WaitFor>()
        .register_task::<WaitForFile>()
        .register_task::<WaitForSql>()
        .register_task::<crate::plugins::WasmTask>()
        .register_task::<WriteToFile>()
        .register_task::<CheckIfXmlFileIsWellFormed>()
        .register_task::<CompareFolders>()
        .register_task::<ConvertFileBetweenWindowsAndUnix>()
        .register_task::<DeleteFilenamesFromResult>()
        .register_task::<FileCompare>()
        .register_task::<SendInformationUsingSyslog>()
        .register_task::<CheckFilesLocked>()
        .register_task::<CreateSnowflakeWarehouse>()
        .register_task::<DeleteSnowflakeWarehouse>()
        .register_task::<FtpDelete>()
        .register_task::<GetAFileWithFtps>()
        .register_task::<ModifySnowflakeWarehouse>()
        .register_task::<StartSnowflakeWarehouse>()
        .register_task::<StopSnowflakeWarehouse>()
        .register_task::<UploadFilesToFtps>()
        .register_task::<BulkLoadFromMysqlIntoFile>()
        .register_task::<BulkLoadIntoAmazonRedshift>()
        .register_task::<BulkLoadIntoAzureSqlDb>()
        .register_task::<BulkLoadIntoDatabricks>()
        .register_task::<BulkLoadIntoMssql>()
        .register_task::<BulkLoadIntoMysql>()
        .register_task::<GoogleBigqueryLoader>()
        .register_task::<CopyOrMoveResultFilenames>()
        .register_task::<DisplayMsgboxInfo>()
        .register_task::<KafkaOffset>()
        .register_task::<MailValidatorTask>()
        .register_task::<SendNagiosPassiveCheck>()
        .register_task::<SendSnmpTrap>()
        .register_task::<VerifyFileSignatureWithPgp>()
        .register_task::<ZipFileTask>();
}
