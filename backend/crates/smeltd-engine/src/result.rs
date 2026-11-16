//! What a step hands to the next workflow task: records and file names.
//!
//! A workflow task returns a [`TaskResult`]. A pipeline run by a task gets a
//! [`ResultIo`]: its nodes read the previous task's result from it and add
//! the records and files that become this task's result.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;

/// What one run of a task produced. The next task (along the edge that
/// fired) receives it as [`TaskContext::previous`](crate::workflow::TaskContext::previous).
#[derive(Debug, Clone, Default)]
pub struct TaskResult {
    /// Records handed to the next task (e.g. for `for_each_record`).
    pub records: Vec<RecordBatch>,
    /// Files the task wrote or found, for the next task to use.
    pub files: Vec<PathBuf>,
    /// Records the task read.
    pub records_in: u64,
    /// Records the task wrote.
    pub records_out: u64,
    /// Records the task rejected.
    pub records_error: u64,
}

impl TaskResult {
    /// Appends `other`'s records and files and adds up its counters; used to
    /// combine the runs of a `for_each_record` task.
    pub fn append(&mut self, other: Self) {
        self.records.extend(other.records);
        self.files.extend(other.files);
        self.records_in += other.records_in;
        self.records_out += other.records_out;
        self.records_error += other.records_error;
    }
}

/// The result side of one pipeline run, shared by all its nodes (and all
/// their copies). Nodes touch it once per batch at most, never per record.
#[derive(Debug, Default)]
pub struct ResultIo {
    /// The previous task's records and files (empty outside workflows).
    previous: Arc<TaskResult>,
    /// Records and files added by this run's nodes, in arrival order.
    added: Mutex<(Vec<RecordBatch>, Vec<PathBuf>)>,
}

impl ResultIo {
    /// A result side that starts from `previous`.
    pub fn new(previous: Arc<TaskResult>) -> Self {
        Self {
            previous,
            added: Mutex::default(),
        }
    }

    /// Records of the previous task's result.
    pub fn previous_records(&self) -> &[RecordBatch] {
        &self.previous.records
    }

    /// Files of the previous task's result.
    pub fn previous_files(&self) -> &[PathBuf] {
        &self.previous.files
    }

    /// Adds a batch to this run's result. Empty batches are skipped.
    pub fn add_records(&self, batch: RecordBatch) {
        if batch.num_rows() > 0 {
            self.lock().0.push(batch);
        }
    }

    /// Adds a file to this run's result.
    pub fn add_file(&self, path: impl Into<PathBuf>) {
        self.lock().1.push(path.into());
    }

    /// Takes everything added so far, leaving the result empty.
    pub fn take(&self) -> (Vec<RecordBatch>, Vec<PathBuf>) {
        std::mem::take(&mut *self.lock())
    }

    /// The added records and files. A node that panicked while holding the
    /// lock left only whole pushes behind, so a poisoned lock is still fine.
    fn lock(&self) -> std::sync::MutexGuard<'_, (Vec<RecordBatch>, Vec<PathBuf>)> {
        self.added.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One-column batch with `n` rows.
    fn batch(n: i64) -> RecordBatch {
        RecordBatch::try_from_iter([(
            "n",
            Arc::new(arrow_array::Int64Array::from_iter_values(0..n)) as arrow_array::ArrayRef,
        )])
        .expect("batch")
    }

    /// Previous values are readable; added ones come back in order, once.
    #[test]
    fn keeps_previous_and_added() {
        let prev = TaskResult {
            records: vec![batch(2)],
            files: vec!["a".into()],
            ..TaskResult::default()
        };
        let io = ResultIo::new(Arc::new(prev));
        assert_eq!(io.previous_records()[0].num_rows(), 2);
        assert_eq!(io.previous_files(), [PathBuf::from("a")]);
        io.add_records(batch(1));
        io.add_records(batch(0));
        io.add_records(batch(3));
        io.add_file("b");
        let (records, files) = io.take();
        let rows: Vec<_> = records.iter().map(RecordBatch::num_rows).collect();
        assert_eq!((rows, files), (vec![1, 3], vec![PathBuf::from("b")]));
        assert_eq!(io.take().0.len(), 0);
    }

    /// The default result side is empty.
    #[test]
    fn default_is_empty() {
        let io = ResultIo::default();
        assert!(io.previous_records().is_empty() && io.previous_files().is_empty());
    }

    /// A lock poisoned by a panicking node still works.
    #[test]
    fn survives_a_poisoned_lock() {
        let io = Arc::new(ResultIo::default());
        let held = Arc::clone(&io);
        let _ = std::thread::spawn(move || {
            let _guard = held.lock();
            panic!("node panicked");
        })
        .join();
        io.add_file("x");
        assert_eq!(io.take().1.len(), 1);
    }

    /// Appending adds up records, files and counters.
    #[test]
    fn appends_results() {
        let mut a = TaskResult {
            records: vec![batch(1)],
            files: vec!["a".into()],
            records_in: 1,
            records_out: 2,
            records_error: 3,
        };
        a.append(a.clone());
        assert_eq!((a.records.len(), a.files.len()), (2, 2));
        assert_eq!((a.records_in, a.records_out, a.records_error), (2, 4, 6));
    }
}
