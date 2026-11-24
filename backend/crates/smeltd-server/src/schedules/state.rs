//! What each schedule last did, kept in the project folder under
//! `.smeltd/schedules/<name>.json`, so a restart knows which fires it
//! already handled and which it missed.
//!
//! The folder is a dot folder: the file API, git and the explorer leave it
//! out.

use std::path::{Path, PathBuf};

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Folder of schedule states in a project.
pub const DIR: &str = ".smeltd/schedules";

/// What a schedule last did.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LastFire {
    /// Fire time handled last (RFC 3339 UTC): fires up to it are done,
    /// skipped or waiting; later ones are still to come.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fired_at: Option<String>,
    /// Run started by the last fire that started one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// What happened at `fired_at`: `started`, `queued` (waits for the
    /// previous run), `skipped` (the previous run still went), `missed`
    /// (fires dropped by the misfire policy), `disabled` (the schedule was
    /// off) or `failed` (the run couldn't start, see `error`); absent
    /// before the first fire.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    /// Why the run couldn't start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Cron pattern and time zone `fired_at` was counted on; a schedule
    /// whose pattern changed starts counting afresh instead of catching up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
}

impl LastFire {
    /// [`LastFire::fired_at`] as an instant; `None` when unset or unreadable.
    pub fn fired(&self) -> Option<Timestamp> {
        self.fired_at.as_deref()?.parse().ok()
    }
}

/// The schedule states of one project.
#[derive(Debug, Clone)]
pub struct States {
    /// `<project>/.smeltd/schedules`.
    dir: PathBuf,
}

impl States {
    /// States of the project in `project`; the folder is made on the first
    /// write.
    pub fn new(project: &Path) -> Self {
        Self {
            dir: project.join(DIR),
        }
    }

    /// File of the schedule `name` (a checked name, so no path tricks).
    fn file(&self, name: &str) -> PathBuf {
        self.dir.join(format!("{name}.json"))
    }

    /// The state of `name`; empty when there is none yet or the file can't
    /// be read (it is rewritten on the next fire).
    pub fn read(&self, name: &str) -> LastFire {
        std::fs::read(self.file(name))
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    }

    /// Stores `state` for `name` through a temporary file, so a crash
    /// leaves the old state or the new one.
    ///
    /// # Errors
    /// The folder or file can't be written.
    pub fn write(&self, name: &str, state: &LastFire) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let file = self.file(name);
        let tmp = file.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(state)?)?;
        std::fs::rename(&tmp, file)
    }

    /// Forgets `name`, e.g. when its file is deleted.
    pub fn remove(&self, name: &str) {
        let _ = std::fs::remove_file(self.file(name));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::temp_dir;

    /// States round-trip, unknown or broken ones read as empty, and
    /// removed ones are gone.
    #[test]
    fn stores_states() {
        let dir = temp_dir("schedule-states");
        let states = States::new(&dir);
        assert_eq!(states.read("a"), LastFire::default());
        let s = LastFire {
            fired_at: Some("2026-01-01T02:00:00Z".into()),
            run_id: Some("r1".into()),
            outcome: Some("started".into()),
            error: None,
            pattern: Some("* * * * * UTC".into()),
        };
        states.write("a", &s).expect("write");
        assert_eq!(states.read("a"), s);
        assert_eq!(s.fired(), Some("2026-01-01T02:00:00Z".parse().expect("ts")));
        std::fs::write(dir.join(DIR).join("b.json"), "{").expect("broken");
        assert_eq!(states.read("b"), LastFire::default());
        states.remove("a");
        states.remove("none");
        assert_eq!(states.read("a"), LastFire::default());
        let bad = LastFire {
            fired_at: Some("yesterday".into()),
            ..LastFire::default()
        };
        assert_eq!(bad.fired(), None);
    }
}
