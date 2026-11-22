//! Run history, kept in the project folder under `.smeltd/runs/<id>/`:
//!
//! - `run.json`: the run as `GET /runs/{id}` shows it, plus what it was
//!   asked with (`path`, `env`, `params`). Written when the run starts and
//!   again when it ends.
//! - `definition.yaml`: the definition exactly as it ran.
//! - `logs.jsonl`: its log lines, one JSON object per line, at most
//!   [`LOG_LINES`] (a last line says how many were left out).
//!
//! The server lists stored runs at startup, so they survive restarts. A run
//! still marked running then was cut off by the server stopping and shows
//! as `error`. [`expired`] picks the runs retention drops. The folder
//! starts with `.`, so the file API and git never touch it.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use super::view::Summary;

/// Folder holding all runs, relative to the project root.
pub const DIR: &str = ".smeltd/runs";
/// Most log lines stored per run.
pub const LOG_LINES: u64 = 100_000;
/// Error shown for a run the server stopped in the middle of.
pub const CUT_OFF: &str = "The server stopped while this run was going.";

/// How many runs to keep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    /// Newest finished runs kept; older ones are deleted. 0 keeps none.
    pub keep: usize,
    /// Finished runs older than this many days are deleted; 0 = no limit.
    pub max_age_days: u32,
}

impl Default for Retention {
    /// 1000 runs, 30 days.
    fn default() -> Self {
        Self {
            keep: 1000,
            max_age_days: 30,
        }
    }
}

/// Stored runs of one project.
#[derive(Debug, Clone)]
pub struct History {
    /// `<project>/.smeltd/runs`.
    dir: PathBuf,
}

/// Appends a run's log lines to its `logs.jsonl`, up to [`LOG_LINES`].
#[derive(Debug)]
pub struct LogFile {
    /// Buffered file.
    out: BufWriter<File>,
    /// Lines written or left out so far.
    lines: u64,
}

impl LogFile {
    /// Writes one JSON line; past the cap only counts it. A write error
    /// (disk full) stops the file but never the run.
    pub fn write(&mut self, json: &str) {
        self.lines += 1;
        if self.lines <= LOG_LINES {
            let _ = writeln!(self.out, "{json}");
        }
    }

    /// Notes how many lines were left out, then flushes.
    pub fn close(mut self) {
        if self.lines > LOG_LINES {
            let note = serde_json::json!({
                "level": "WARN",
                "message": format!("{} more log lines were not stored.", self.lines - LOG_LINES),
            });
            let _ = writeln!(self.out, "{note}");
        }
        let _ = self.out.flush();
    }
}

/// The run id `id` as a folder name, if it is a UUID; anything else can't
/// name a stored run (and can't escape the folder).
fn checked(id: &str) -> Option<String> {
    Uuid::parse_str(id).ok().map(|u| u.hyphenated().to_string())
}

/// Writes `bytes` to `path` through a temporary file, so a crash leaves the
/// old content or the new one, never half of it.
fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, path)
}

/// Days since the UUID v7 `id` was made, from its timestamp.
fn age_days(id: &str, now_ms: u64) -> Option<u64> {
    let (secs, nanos) = Uuid::parse_str(id).ok()?.get_timestamp()?.to_unix();
    let ms = secs * 1000 + u64::from(nanos) / 1_000_000;
    Some(now_ms.saturating_sub(ms) / 86_400_000)
}

/// Milliseconds since the Unix epoch now.
fn now_ms() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0)
}

impl History {
    /// History in `project`'s `.smeltd/runs`; the folder is made on the
    /// first run.
    pub fn new(project: &Path) -> Self {
        Self {
            dir: project.join(DIR),
        }
    }

    /// Folder of run `id` (already checked).
    fn run_dir(&self, id: &str) -> PathBuf {
        self.dir.join(id)
    }

    /// Reads every stored run's summary, by id. Runs left `running` by a
    /// stopped server are rewritten as `error` with [`CUT_OFF`]. Folders
    /// that aren't runs or can't be read are skipped with a warning.
    ///
    /// # Errors
    /// The folder exists but can't be listed.
    pub fn load(&self) -> std::io::Result<BTreeMap<String, Summary>> {
        let mut out = BTreeMap::new();
        let entries = match std::fs::read_dir(&self.dir) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(out),
            Err(e) => return Err(e),
        };
        for entry in entries {
            let name = entry?.file_name().to_string_lossy().into_owned();
            let Some(id) = checked(&name).filter(|id| *id == name) else {
                continue;
            };
            match self.read_summary(&id) {
                Ok(s) => {
                    out.insert(id, s);
                }
                Err(e) => {
                    tracing::warn!(run_id = %id, error = %e, "skipping unreadable stored run")
                }
            }
        }
        Ok(out)
    }

    /// The summary of stored run `id`, closing it first if it was cut off.
    fn read_summary(&self, id: &str) -> std::io::Result<Summary> {
        let path = self.run_dir(id).join("run.json");
        let mut v: Value = serde_json::from_slice(&std::fs::read(&path)?)?;
        if matches!(
            v["status"].as_str(),
            Some("queued" | "running" | "cancelling")
        ) {
            v["status"] = "error".into();
            v["error"] = CUT_OFF.into();
            write_atomic(&path, &serde_json::to_vec(&v)?)?;
        }
        Ok(serde_json::from_value(v)?)
    }

    /// Records the start of run `id`: its definition `src` and `run`
    /// (usually the `running` detail). Returns the log file to fill.
    ///
    /// # Errors
    /// The folder or files can't be written.
    pub fn start(&self, id: &str, src: &str, run: &impl Serialize) -> std::io::Result<LogFile> {
        let dir = self.run_dir(id);
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join("definition.yaml"), src)?;
        write_atomic(&dir.join("run.json"), &serde_json::to_vec(run)?)?;
        let out = BufWriter::new(File::create(dir.join("logs.jsonl"))?);
        Ok(LogFile { out, lines: 0 })
    }

    /// Stores the final state `run` of run `id`.
    ///
    /// # Errors
    /// The file can't be written.
    pub fn finish(&self, id: &str, run: &impl Serialize) -> std::io::Result<()> {
        write_atomic(
            &self.run_dir(id).join("run.json"),
            &serde_json::to_vec(run)?,
        )
    }

    /// The stored `run.json` of run `id`, if there is one.
    pub fn detail(&self, id: &str) -> Option<Value> {
        let bytes = std::fs::read(self.run_dir(&checked(id)?).join("run.json")).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    /// The definition run `id` ran, if stored.
    pub fn definition(&self, id: &str) -> Option<String> {
        std::fs::read_to_string(self.run_dir(&checked(id)?).join("definition.yaml")).ok()
    }

    /// The stored log lines of run `id`, oldest first; `None` when the run
    /// has no log file. Lines that aren't JSON (a torn last line after a
    /// crash) are skipped.
    pub fn logs(&self, id: &str) -> Option<Vec<Value>> {
        let file = File::open(self.run_dir(&checked(id)?).join("logs.jsonl")).ok()?;
        let lines = BufReader::new(file)
            .lines()
            .map_while(Result::ok)
            .filter_map(|l| serde_json::from_str(&l).ok())
            .collect();
        Some(lines)
    }

    /// Deletes stored run `id`; a run that isn't stored is fine.
    pub fn remove(&self, id: &str) {
        let Some(id) = checked(id) else { return };
        if let Err(e) = std::fs::remove_dir_all(self.run_dir(&id))
            && e.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(run_id = %id, error = %e, "can't delete an old run");
        }
    }
}

/// The finished runs `ids` (oldest first, as UUID v7 ids sort) that
/// retention `r` drops: all but the newest [`Retention::keep`], and those
/// older than [`Retention::max_age_days`].
pub fn expired<'a>(ids: impl ExactSizeIterator<Item = &'a String>, r: Retention) -> Vec<String> {
    expired_at(ids, r, now_ms())
}

/// [`expired`] as of `now` (ms since the epoch).
fn expired_at<'a>(
    ids: impl ExactSizeIterator<Item = &'a String>,
    r: Retention,
    now: u64,
) -> Vec<String> {
    let max_age = u64::from(r.max_age_days);
    let over = ids.len().saturating_sub(r.keep);
    ids.enumerate()
        .filter(|(i, id)| {
            *i < over || (max_age > 0 && age_days(id, now).is_some_and(|d| d >= max_age))
        })
        .map(|(_, id)| id.clone())
        .collect()
}

#[cfg(test)]
mod tests;
