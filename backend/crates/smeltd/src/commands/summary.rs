//! Text tables for people at a terminal: the run summary of `smeltd run`
//! and listings. Built with comfy-table so columns line up whatever the
//! width of ids and numbers.

use comfy_table::{CellAlignment, Table, presets};
use smeltd_engine::RunReport;

/// A borderless table with `header`, numbers right-aligned in the columns
/// listed in `numeric`.
pub(super) fn table(header: &[&str], numeric: &[usize]) -> Table {
    let mut t = Table::new();
    t.load_preset(presets::NOTHING).set_header(header.to_vec());
    for &i in numeric {
        if let Some(c) = t.column_mut(i) {
            c.set_cell_alignment(CellAlignment::Right);
        }
    }
    t
}

/// `t` as text without trailing spaces or the blank first column the
/// borderless preset leaves.
pub(super) fn text(t: &Table) -> String {
    t.lines()
        .map(|l| l.strip_prefix(' ').unwrap_or(&l).trim_end().to_owned())
        .collect::<Vec<_>>()
        .join("\n")
}

/// One line per step (status, records in/out/error, time) and a closing
/// line with the run's status, id and wall time.
pub(super) fn report(r: &RunReport) -> String {
    let mut t = table(
        &["STEP", "TYPE", "STATUS", "IN", "OUT", "ERROR", "TIME"],
        &[3, 4, 5, 6],
    );
    for s in &r.steps {
        t.add_row(vec![
            s.id.clone(),
            s.step_type.clone(),
            s.status.as_str().to_owned(),
            s.records_in.to_string(),
            s.records_out.to_string(),
            s.records_error.to_string(),
            millis(s.duration_ms),
        ]);
    }
    format!(
        "{}\n\n{} {} {} in {} (run {})",
        text(&t),
        r.kind,
        r.name,
        r.status.as_str(),
        millis(r.duration_ms),
        r.run_id
    )
}

/// Wall time for people: `850ms`, `2.4s`, `3m 05s`.
fn millis(ms: u64) -> String {
    match ms {
        0..1_000 => format!("{ms}ms"),
        1_000..60_000 => format!("{}.{}s", ms / 1_000, ms % 1_000 / 100),
        _ => format!("{}m {:02}s", ms / 60_000, ms % 60_000 / 1_000),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use smeltd_engine::report::{RunStatus, StepReport, StepStatus};

    /// Times read naturally at each scale.
    #[test]
    fn formats_durations() {
        assert_eq!(millis(0), "0ms");
        assert_eq!(millis(999), "999ms");
        assert_eq!(millis(2_450), "2.4s");
        assert_eq!(millis(185_000), "3m 05s");
    }

    /// The summary lists each step and ends with the run's outcome.
    #[test]
    fn summarises_a_report() {
        let step = StepReport {
            id: "gen".into(),
            step_type: "generate_records".into(),
            status: StepStatus::Succeeded,
            records_in: 0,
            records_out: 12_000,
            records_error: 0,
            records_per_sec: 0.0,
            duration_ms: 12,
            runs: None,
            error: None,
            retries: Vec::new(),
            children: None,
        };
        let r = RunReport {
            run_id: "id-1".into(),
            name: "p".into(),
            kind: "pipeline",
            status: RunStatus::Succeeded,
            duration_ms: 1_500,
            steps: vec![step],
        };
        let text = report(&r);
        let lines: Vec<_> = text.lines().collect();
        assert!(lines[0].starts_with("STEP"), "{text}");
        assert!(lines[1].starts_with("gen"), "{text}");
        assert!(lines[1].contains("succeeded") && lines[1].contains("12000"));
        assert_eq!(lines[3], "pipeline p succeeded in 1.5s (run id-1)");
        assert!(text.lines().all(|l| l == l.trim_end()));
    }
}
