//! The diff itself: both inputs are walked like a zipper on their keys,
//! each record flagged as it is passed, so memory holds only the current
//! batch of each side and the outgoing one.

use std::cmp::Ordering;

use arrow_array::RecordBatch;
use smeltd_core::Diagnostic;

use super::layout::{Flag, Layout};
use super::side::Side;
use super::{MergeDiffConfig, REFERENCE};
use crate::pipeline::{BATCH_ROWS, NodeIo, Output};

/// Which side's record goes out next, with its flag.
enum Step {
    /// Both sides are done.
    End,
    /// The main record goes out; `both` when the reference one is passed
    /// too (same key).
    Main(Flag, bool),
    /// The reference record goes out, flagged `deleted`.
    Reference,
}

/// Records picked for the outgoing batch, with their flags.
struct Pending {
    /// `(0, row)` from the main batch, `(1, row)` from the reference one.
    picks: Vec<(usize, usize)>,
    /// Flag of each pick.
    flags: Vec<Flag>,
    /// True once a batch went out.
    sent: bool,
}

impl Pending {
    /// Sends the picked records, if any, and clears them. Returns false
    /// once nobody reads the output.
    ///
    /// # Errors
    /// Arrow refusing the columns; not expected.
    async fn flush(
        &mut self,
        output: &mut Output,
        layout: &Layout,
        main: &Side,
        reference: &Side,
    ) -> Result<bool, Diagnostic> {
        if self.picks.is_empty() {
            return Ok(true);
        }
        let b = layout.build(
            main.columns(),
            reference.columns(),
            &self.picks,
            &self.flags,
        )?;
        self.picks.clear();
        self.flags.clear();
        self.sent = true;
        Ok(output.send(b).await)
    }
}

/// Compares the main input of `io` with its `reference` input per `config`
/// and sends every record once, flagged.
///
/// # Errors
/// A key or value names no field, the inputs have different fields, an
/// input is out of order or repeats a key.
pub(super) async fn diff(io: NodeIo, config: &MergeDiffConfig) -> Result<(), Diagnostic> {
    let NodeIo {
        input: mut main_in,
        mut info,
        mut output,
        ..
    } = io;
    let mut reference_in = info.take(REFERENCE);
    // Both at once: a node feeding both sides may fill one link first.
    let (m, r) = tokio::join!(main_in.recv(), reference_in.recv());
    let Some(base) = m.as_ref().or(r.as_ref()).map(RecordBatch::schema) else {
        return Ok(());
    };
    let layout = Layout::new(&base, config)?;
    let mut main = Side::new(main_in, "main", m, &layout);
    let mut reference = Side::new(reference_in, REFERENCE, r, &layout);
    let mut out = Pending {
        picks: Vec::with_capacity(BATCH_ROWS),
        flags: Vec::with_capacity(BATCH_ROWS),
        sent: false,
    };
    loop {
        if !main.ready() || !reference.ready() {
            if !out.flush(&mut output, &layout, &main, &reference).await? {
                return Ok(());
            }
            match (main.ready(), reference.ready()) {
                (false, false) => {
                    let (a, b) = tokio::join!(main.fill(&layout), reference.fill(&layout));
                    a?;
                    b?;
                }
                (false, true) => main.fill(&layout).await?,
                _ => reference.fill(&layout).await?,
            }
            continue;
        }
        match step(&main, &reference) {
            Step::End => break,
            Step::Main(flag, both) => {
                out.picks.push((0, main.pos()));
                out.flags.push(flag);
                main.advance();
                if both {
                    reference.advance();
                }
            }
            Step::Reference => {
                out.picks.push((1, reference.pos()));
                out.flags.push(Flag::Deleted);
                reference.advance();
            }
        }
        if out.picks.len() == BATCH_ROWS
            && !out.flush(&mut output, &layout, &main, &reference).await?
        {
            return Ok(());
        }
    }
    if !out.flush(&mut output, &layout, &main, &reference).await? {
        return Ok(());
    }
    if !out.sent {
        // Fields are known but no record came: still tell what goes out.
        output
            .send(RecordBatch::new_empty(layout.out().clone()))
            .await;
    }
    Ok(())
}

/// What to do with the current records of both (ready) sides.
fn step(main: &Side, reference: &Side) -> Step {
    match (main.key(), reference.key()) {
        (None, None) => Step::End,
        (Some(_), None) => Step::Main(Flag::New, false),
        (None, Some(_)) => Step::Reference,
        (Some(m), Some(r)) => match m.cmp(&r) {
            Ordering::Less => Step::Main(Flag::New, false),
            Ordering::Greater => Step::Reference,
            Ordering::Equal => {
                let flag = if main.values() == reference.values() {
                    Flag::Identical
                } else {
                    Flag::Changed
                };
                Step::Main(flag, true)
            }
        },
    }
}
