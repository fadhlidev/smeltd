//! Checks that an input really is sorted on its keys, as the merge join
//! needs: a join over unsorted input would silently miss matches.

use arrow_array::RecordBatch;
use arrow_schema::SortOptions;
use smeltd_core::{Diagnostic, KeyPath};

use crate::nodes::keys::KeyRows;

/// Order the inputs must be in: ascending, nulls last (`sort`'s default).
pub(super) const ORDER: SortOptions = SortOptions {
    descending: false,
    nulls_first: false,
};

/// Remembers the last key of one side and checks every key that follows.
pub(super) struct Sorted {
    /// Encodes the key fields so bytes compare like the values.
    keys: KeyRows,
    /// Key of the last record seen (reused buffer), if any.
    last: Option<Vec<u8>>,
    /// Input name, for messages.
    side: &'static str,
}

impl Sorted {
    /// Checker of the `side` input keyed on `names`, written at `at`.
    pub(super) fn new(side: &'static str, names: &[String], at: KeyPath) -> Self {
        Self {
            keys: KeyRows::new(Some(names.to_vec()), at).ordered(ORDER),
            last: None,
            side,
        }
    }

    /// Checks the keys of `b` go up (or stay) from the last record seen.
    ///
    /// # Errors
    /// A key smaller than the one before it, naming the record.
    pub(super) fn check(&mut self, b: &RecordBatch) -> Result<(), Diagnostic> {
        let (rows, _) = self.keys.encode(b)?;
        let n = rows.num_rows();
        if n == 0 {
            return Ok(());
        }
        let first = rows.row(0);
        if self.last.as_deref().is_some_and(|p| first.as_ref() < p) {
            return Err(self.unsorted(1));
        }
        for i in 1..n {
            if rows.row(i) < rows.row(i - 1) {
                return Err(self.unsorted(i + 1));
            }
        }
        let last = self.last.get_or_insert_with(Vec::new);
        last.clear();
        last.extend_from_slice(rows.row(n - 1).as_ref());
        Ok(())
    }

    /// The error for record `nth` (1-based) of a batch out of order.
    fn unsorted(&self, nth: usize) -> Diagnostic {
        Diagnostic::error(format!(
            "The {} input is not sorted on its keys (record {nth} of a batch comes before the one ahead of it). Sort it ascending with nulls last first.",
            self.side
        ))
    }
}
