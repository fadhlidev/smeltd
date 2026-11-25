//! What each notification last sent, kept under
//! `.smeltd/notifications/<name>.json` (a dot folder the file API, git and
//! the explorer leave out), so Studio can show whether it works.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Folder of delivery states in a project.
pub const DIR: &str = ".smeltd/notifications";

/// The last time a notification was sent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LastSent {
    /// When it was sent (RFC 3339 UTC); absent before the first time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent_at: Option<String>,
    /// Run it was about.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// How that run ended: `succeeded`, `failed` or `cancelled`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    /// Whether the server or service took it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ok: Option<bool>,
    /// Why it couldn't be sent, secrets shown as `***`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// The delivery states of one project.
#[derive(Debug, Clone)]
pub struct Deliveries {
    /// `<project>/.smeltd/notifications`.
    dir: PathBuf,
}

impl Deliveries {
    /// States of the project in `project`; the folder is made on the first
    /// write.
    pub fn new(project: &Path) -> Self {
        Self {
            dir: project.join(DIR),
        }
    }

    /// File of notification `name` (a checked name, so no path tricks).
    fn file(&self, name: &str) -> PathBuf {
        self.dir.join(format!("{name}.json"))
    }

    /// The state of `name`; empty when there is none or it can't be read.
    pub fn read(&self, name: &str) -> LastSent {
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
    pub fn write(&self, name: &str, state: &LastSent) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let file = self.file(name);
        let tmp = file.with_extension(format!("{}.tmp", std::process::id()));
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

    /// States round-trip, missing or broken ones read as empty, removed
    /// ones are gone, and a blocked folder fails the write.
    #[test]
    fn stores_states() {
        let dir = temp_dir("notification-states");
        let d = Deliveries::new(&dir);
        assert_eq!(d.read("a"), LastSent::default());
        let s = LastSent {
            sent_at: Some("2026-01-01T00:00:00Z".into()),
            run_id: Some("r1".into()),
            event: Some("failed".into()),
            ok: Some(false),
            error: Some("down".into()),
        };
        d.write("a", &s).expect("write");
        assert_eq!(d.read("a"), s);
        std::fs::write(dir.join(DIR).join("b.json"), "{").expect("broken");
        assert_eq!(d.read("b"), LastSent::default());
        d.remove("a");
        d.remove("none");
        assert_eq!(d.read("a"), LastSent::default());
        let blocked = temp_dir("notification-states-blocked");
        std::fs::write(blocked.join(".smeltd"), "file").expect("block");
        assert!(Deliveries::new(&blocked).write("a", &s).is_err());
    }
}
