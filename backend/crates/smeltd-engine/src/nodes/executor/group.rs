//! Cuts the incoming records into the groups an executor runs its child
//! for: a fixed number of records each, or a run of records sharing the
//! value of one field.

use arrow_array::RecordBatch;
use smeltd_core::{Diagnostic, KeyPath};

use crate::nodes::keys::KeyRows;

/// How records are grouped, from the `group_size` and `group_field` keys
/// both executors share.
#[derive(Debug, Default, Clone)]
pub struct Grouping {
    /// Records per child run; 1 when neither key is set.
    pub group_size: Option<usize>,
    /// Field whose change of value starts a new child run.
    pub group_field: Option<String>,
}

/// One group: the record slices of one child run, in arrival order.
pub type Group = Vec<RecordBatch>;

/// Turns batches into groups as they arrive.
pub struct Grouper {
    /// How groups end.
    by: By,
    /// Slices of the group being filled.
    pending: Group,
    /// Records in `pending`.
    rows: usize,
}

/// What ends a group.
enum By {
    /// This many records.
    Size(usize),
    /// A change of key; the encoder and the last key seen.
    Key(Box<KeyRows>, Vec<u8>),
}

impl Grouper {
    /// A grouper for `g`.
    ///
    /// # Errors
    /// A zero size, an empty field name, or both a size and a field.
    pub fn new(g: &Grouping) -> Result<Self, Diagnostic> {
        let by = match (g.group_size, &g.group_field) {
            (Some(_), Some(_)) => {
                return Err(Diagnostic::error(
                    "Group by \"group_size\" or by \"group_field\", not both.",
                )
                .at_path(KeyPath::root().key("group_field")));
            }
            (Some(0), None) => {
                return Err(Diagnostic::error("\"group_size\" must be at least 1.")
                    .at_path(KeyPath::root().key("group_size")));
            }
            (size, None) => By::Size(size.unwrap_or(1)),
            (None, Some(f)) if f.trim().is_empty() => {
                return Err(Diagnostic::error("Say which field to group on.")
                    .at_path(KeyPath::root().key("group_field")));
            }
            (None, Some(f)) => By::Key(
                Box::new(KeyRows::new(
                    Some(vec![f.clone()]),
                    KeyPath::root().key("group_field"),
                )),
                Vec::new(),
            ),
        };
        Ok(Self {
            by,
            pending: Vec::new(),
            rows: 0,
        })
    }

    /// Adds `batch` and returns the groups it completes, in order.
    ///
    /// # Errors
    /// The group field is missing from the batch.
    pub fn push(&mut self, batch: &RecordBatch) -> Result<Vec<Group>, Diagnostic> {
        let mut done = Vec::new();
        let n = batch.num_rows();
        match &mut self.by {
            By::Size(size) => {
                let size = *size;
                let mut off = 0;
                while off < n {
                    let take = (size - self.rows).min(n - off);
                    self.pending.push(batch.slice(off, take));
                    self.rows += take;
                    off += take;
                    if self.rows == size {
                        done.push(std::mem::take(&mut self.pending));
                        self.rows = 0;
                    }
                }
            }
            By::Key(keys, last) => {
                if n == 0 {
                    return Ok(done);
                }
                let (rows, fresh) = keys.encode(batch)?;
                let mut start = 0;
                for i in 0..n {
                    let new_group = if i == 0 {
                        self.rows > 0 && (fresh || rows.row(0).as_ref() != last.as_slice())
                    } else {
                        rows.row(i) != rows.row(i - 1)
                    };
                    if new_group {
                        if i > start {
                            self.pending.push(batch.slice(start, i - start));
                        }
                        done.push(std::mem::take(&mut self.pending));
                        self.rows = 0;
                        start = i;
                    }
                }
                self.pending.push(batch.slice(start, n - start));
                self.rows += n - start;
                last.clear();
                last.extend_from_slice(rows.row(n - 1).as_ref());
            }
        }
        Ok(done)
    }

    /// The last, unfinished group, if it holds any record.
    pub fn finish(self) -> Option<Group> {
        (self.rows > 0).then_some(self.pending)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{ArrayRef, Int64Array, StringArray};

    use super::*;

    /// Batch of `id` with the given `k` values, ids from `first`.
    fn batch(k: &[Option<&str>], first: i64) -> RecordBatch {
        let id: ArrayRef = Arc::new(Int64Array::from_iter_values((first..).take(k.len())));
        let k: ArrayRef = Arc::new(StringArray::from(k.to_vec()));
        RecordBatch::try_from_iter([("id", id), ("k", k)]).expect("batch")
    }

    /// Ids of every group, flattened per group.
    fn ids(groups: &[Group]) -> Vec<Vec<i64>> {
        groups
            .iter()
            .map(|g| {
                g.iter()
                    .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
                    .collect()
            })
            .collect()
    }

    /// Pushes every batch, then finishes.
    fn all(g: &Grouping, batches: &[RecordBatch]) -> Vec<Group> {
        let mut gr = Grouper::new(g).expect("grouper");
        let mut out = Vec::new();
        for b in batches {
            out.extend(gr.push(b).expect("push"));
        }
        out.extend(gr.finish());
        out
    }

    /// The default is one record per group.
    #[test]
    fn one_per_record_by_default() {
        let got = all(
            &Grouping::default(),
            &[batch(&[None, None], 0), batch(&[], 9)],
        );
        assert_eq!(ids(&got), [vec![0], vec![1]]);
    }

    /// Sizes span batches; the remainder is the last group.
    #[test]
    fn by_size_across_batches() {
        let g = Grouping {
            group_size: Some(3),
            group_field: None,
        };
        let got = all(&g, &[batch(&[None; 2], 0), batch(&[None; 5], 2)]);
        assert_eq!(ids(&got), [vec![0, 1, 2], vec![3, 4, 5], vec![6]]);
        assert!(all(&g, &[]).is_empty());
    }

    /// A change of value starts a group, also across batches; nulls are a
    /// value of their own.
    #[test]
    fn by_field_changes() {
        let g = Grouping {
            group_size: None,
            group_field: Some("k".into()),
        };
        let got = all(
            &g,
            &[
                batch(&[Some("a"), Some("a"), Some("b")], 0),
                batch(&[Some("b"), None], 3),
                batch(&[], 5),
                batch(&[None, Some("é")], 5),
            ],
        );
        assert_eq!(ids(&got), [vec![0, 1], vec![2, 3], vec![4, 5], vec![6]]);
    }

    /// Bad settings and a missing field are refused.
    #[test]
    fn errors() {
        let bad = |s, f: Option<&str>| {
            Grouper::new(&Grouping {
                group_size: s,
                group_field: f.map(Into::into),
            })
            .err()
            .expect("bad")
            .summary
        };
        assert!(bad(Some(1), Some("k")).contains("not both"));
        assert_eq!(bad(Some(0), None), "\"group_size\" must be at least 1.");
        assert_eq!(bad(None, Some(" ")), "Say which field to group on.");
        let mut g = Grouper::new(&Grouping {
            group_size: None,
            group_field: Some("nope".into()),
        })
        .expect("grouper");
        assert!(g.push(&batch(&[None], 0)).is_err());
    }
}
