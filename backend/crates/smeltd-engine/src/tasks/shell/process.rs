//! Running one `shell` process: own process group (job object on
//! Windows), output lines to the log, the tail of stderr kept for the
//! problem, killed as a group on timeout or when dropped.

use std::collections::{BTreeMap, VecDeque};
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::{ExitStatus, Stdio};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use process_wrap::tokio::{ChildWrapper, CommandWrap, KillOnDrop};
use smeltd_core::Diagnostic;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::task::JoinHandle;

/// Lines of stderr kept for the problem of a failed run.
const TAIL_LINES: usize = 20;

/// How long output readers may go on after the process ended (a child
/// left running in the background can hold the pipes open).
const DRAIN: Duration = Duration::from_millis(500);

/// One process to run.
pub(super) struct Run<'a> {
    /// Program to start.
    pub program: &'a str,
    /// Its arguments.
    pub args: Vec<OsString>,
    /// Working folder (default: ours).
    pub dir: Option<PathBuf>,
    /// Extra environment.
    pub env: &'a BTreeMap<String, String>,
    /// Kill after this long.
    pub timeout: Option<Duration>,
}

/// Last lines of stderr, shared with its reader.
type Tail = Arc<Mutex<VecDeque<String>>>;

/// Kills the process group when dropped before the process was waited
/// for: the run was stopped while the task ran.
struct Group(Box<dyn ChildWrapper>, bool);

impl Drop for Group {
    /// Kills the whole group unless the process already ended.
    fn drop(&mut self) {
        if !self.1 {
            let _ = self.0.start_kill();
        }
    }
}

impl Run<'_> {
    /// Runs the process to its end.
    ///
    /// # Errors
    /// It can't start, times out, or exits with a code other than 0.
    pub(super) async fn go(self) -> Result<(), Diagnostic> {
        let mut cmd = CommandWrap::with_new(self.program, |c| {
            c.args(&self.args)
                .envs(self.env)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            if let Some(d) = &self.dir {
                c.current_dir(d);
            }
        });
        #[cfg(unix)]
        cmd.wrap(process_wrap::tokio::ProcessGroup::leader());
        #[cfg(windows)]
        cmd.wrap(process_wrap::tokio::JobObject);
        cmd.wrap(KillOnDrop);
        let child = cmd.spawn().map_err(|e| {
            Diagnostic::error(format!("Could not start \"{}\".", self.program))
                .with_detail(e.to_string())
        })?;
        let mut group = Group(child, false);
        let tail: Tail = Arc::default();
        let readers = [
            group.0.stdout().take().map(|o| read(o, "stdout", None)),
            group
                .0
                .stderr()
                .take()
                .map(|e| read(e, "stderr", Some(Arc::clone(&tail)))),
        ];
        let status = match self.timeout {
            None => group.0.wait().await,
            Some(t) => match tokio::time::timeout(t, group.0.wait()).await {
                Ok(s) => s,
                Err(_) => {
                    let _ = group.0.start_kill();
                    let _ = group.0.wait().await;
                    group.1 = true;
                    drain(readers).await;
                    return Err(Diagnostic::error(format!(
                        "The script didn't end within {} seconds; it was stopped.",
                        t.as_secs_f64()
                    ))
                    .with_detail(lines(&tail)));
                }
            },
        };
        group.1 = true;
        let status = status.map_err(|e| {
            Diagnostic::error("Lost track of the script.").with_detail(e.to_string())
        })?;
        drain(readers).await;
        if status.success() {
            return Ok(());
        }
        Err(Diagnostic::error(failure(status)).with_detail(lines(&tail)))
    }
}

/// The problem summary for a process that ended with `status`.
fn failure(status: ExitStatus) -> String {
    if let Some(code) = status.code() {
        return format!("The script failed with exit code {code}.");
    }
    #[cfg(unix)]
    if let Some(sig) = std::os::unix::process::ExitStatusExt::signal(&status) {
        return format!("The script was killed by signal {sig}.");
    }
    "The script failed.".to_owned()
}

/// Reads `pipe` line by line into the debug log, keeping the last lines
/// in `tail` when given.
fn read<R: AsyncRead + Unpin + Send + 'static>(
    pipe: R,
    stream: &'static str,
    tail: Option<Tail>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut lines = BufReader::new(pipe).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            tracing::debug!(stream, "{line}");
            if let Some(t) = &tail {
                let mut t = t.lock().unwrap_or_else(PoisonError::into_inner);
                if t.len() == TAIL_LINES {
                    t.pop_front();
                }
                t.push_back(line);
            }
        }
    })
}

/// Waits a little for the output readers, then drops what is left.
async fn drain(readers: [Option<JoinHandle<()>>; 2]) {
    for r in readers.into_iter().flatten() {
        let abort = r.abort_handle();
        if tokio::time::timeout(DRAIN, r).await.is_err() {
            abort.abort();
        }
    }
}

/// The kept stderr lines as one text.
fn lines(tail: &Tail) -> String {
    let t = tail.lock().unwrap_or_else(PoisonError::into_inner);
    if t.is_empty() {
        return "(nothing on stderr)".to_owned();
    }
    t.iter().map(String::as_str).collect::<Vec<_>>().join("\n")
}
