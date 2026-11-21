//! Hand-written baseline for the `csv_filter_csv` end-to-end bench: the same
//! job written straight on the `csv` crate, no engine. `benches/e2e/run.sh`
//! times it next to the pipeline and reports the pipeline's speed as a share
//! of it.
//!
//! ```text
//! cargo run --release -p smeltd-engine --example csv_baseline -- typed IN OUT
//! ```
//!
//! Modes:
//! - `typed`: the pipeline's work. Reads `name,price,id,qty`, parses the
//!   numbers, keeps records with `qty > 4` and writes the parsed values back
//!   as text (floats with `ryu`, integers with `itoa`, as Arrow does). Its
//!   output is byte for byte the pipeline's.
//! - `copy`: the floor. Parses the same numbers but writes the kept records'
//!   original bytes, so no value is formatted again.

use std::fs::File;
use std::io::{BufWriter, Write};
use std::process::ExitCode;

/// Field the filter reads (`qty`), by position in the bench file.
const QTY: usize = 3;

/// Writer buffer size; the same order as the engine's write chunks.
const BUFFER: usize = 64 * 1024;

/// Reads the arguments and runs the chosen mode, printing the error on
/// failure so a broken bench shows why.
fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [mode, input, output] = args.as_slice() else {
        eprintln!("usage: csv_baseline typed|copy IN OUT");
        return ExitCode::from(2);
    };
    let typed = match mode.as_str() {
        "typed" => true,
        "copy" => false,
        other => {
            eprintln!("unknown mode {other:?}: use typed or copy");
            return ExitCode::from(2);
        }
    };
    match run(typed, input, output) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("csv_baseline: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Filters `input` into `output`; `typed` re-formats the parsed values,
/// otherwise the original bytes are copied.
///
/// # Errors
/// Unreadable or malformed input, or the output failing to write.
fn run(typed: bool, input: &str, output: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut reader = csv::Reader::from_path(input)?;
    let file = BufWriter::with_capacity(BUFFER, File::create(output)?);
    let mut writer = csv::Writer::from_writer(file);
    writer.write_byte_record(reader.byte_headers()?)?;
    let mut record = csv::ByteRecord::new();
    let (mut ints, mut floats) = (itoa::Buffer::new(), ryu::Buffer::new());
    while reader.read_byte_record(&mut record)? {
        let price: f64 = field(&record, 1)?.parse()?;
        let id: i64 = field(&record, 2)?.parse()?;
        let qty: i64 = field(&record, QTY)?.parse()?;
        if qty <= 4 {
            continue;
        }
        if typed {
            writer.write_field(field(&record, 0)?)?;
            writer.write_field(floats.format(price))?;
            writer.write_field(ints.format(id))?;
            writer.write_field(ints.format(qty))?;
            writer.write_record(None::<&[u8]>)?;
        } else {
            writer.write_byte_record(&record)?;
        }
    }
    writer.into_inner().map_err(|e| e.into_error())?.flush()?;
    Ok(())
}

/// Field `i` of `record` as text.
///
/// # Errors
/// A missing field or one that isn't UTF-8.
fn field(record: &csv::ByteRecord, i: usize) -> Result<&str, Box<dyn std::error::Error>> {
    let bytes = record
        .get(i)
        .ok_or_else(|| format!("record {:?} has no field {i}", record.position()))?;
    Ok(std::str::from_utf8(bytes)?)
}
