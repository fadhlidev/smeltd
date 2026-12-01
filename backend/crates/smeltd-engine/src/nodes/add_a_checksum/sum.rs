//! The checksums `add_a_checksum` offers, computed a column at a time.
//!
//! Each one is a mature crate: `crc32fast` (zlib CRC-32), `adler2`
//! (Adler-32), and the RustCrypto `md-5`, `sha1` and `sha2`.

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::builder::{Int64Builder, StringBuilder};
use arrow_schema::DataType;
use schemars::JsonSchema;
use serde::Deserialize;
use sha2::Digest;
use sha2::digest::FixedOutputReset;

use super::bytes;

/// Checksum to compute.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Algorithm {
    /// CRC-32 (as in zip and gzip), a whole number.
    Crc32,
    /// Adler-32 (as in zlib), a whole number.
    Adler32,
    /// MD5, 32 hex characters.
    Md5,
    /// SHA-1, 40 hex characters.
    Sha1,
    /// SHA-256, 64 hex characters.
    #[default]
    Sha256,
}

impl Algorithm {
    /// Arrow type of the checksum field.
    pub(crate) fn data_type(self) -> DataType {
        match self {
            Self::Crc32 | Self::Adler32 => DataType::Int64,
            Self::Md5 | Self::Sha1 | Self::Sha256 => DataType::Utf8,
        }
    }

    /// Checksum of every one of `rows` records over `columns` (text or
    /// binary arrays), the values of a record joined with nothing between.
    pub(crate) fn column(self, columns: &[ArrayRef], rows: usize) -> ArrayRef {
        match self {
            Self::Crc32 => numbers::<crc32fast::Hasher>(columns, rows),
            Self::Adler32 => numbers::<adler2::Adler32>(columns, rows),
            Self::Md5 => digests::<md5::Md5>(columns, rows),
            Self::Sha1 => digests::<sha1::Sha1>(columns, rows),
            Self::Sha256 => digests::<sha2::Sha256>(columns, rows),
        }
    }
}

/// Values of record `row` across `columns`, as bytes.
fn parts(columns: &[ArrayRef], row: usize) -> impl Iterator<Item = &[u8]> {
    columns.iter().map(move |c| bytes(c.as_ref(), row))
}

/// A 32-bit checksum, so both kinds share one loop (statically dispatched).
trait Sum32: Default {
    /// Feeds `bytes`.
    fn feed(&mut self, bytes: &[u8]);
    /// The checksum of everything fed.
    fn sum(self) -> u32;
}

impl Sum32 for crc32fast::Hasher {
    /// Feeds `bytes` to the CRC.
    fn feed(&mut self, bytes: &[u8]) {
        self.update(bytes);
    }
    /// The CRC-32.
    fn sum(self) -> u32 {
        self.finalize()
    }
}

impl Sum32 for adler2::Adler32 {
    /// Feeds `bytes` to the running sums.
    fn feed(&mut self, bytes: &[u8]) {
        self.write_slice(bytes);
    }
    /// The Adler-32.
    fn sum(self) -> u32 {
        self.checksum()
    }
}

/// 32-bit checksums as whole numbers (never negative, so they fit `Int64`).
fn numbers<S: Sum32>(columns: &[ArrayRef], rows: usize) -> ArrayRef {
    let mut out = Int64Builder::with_capacity(rows);
    for row in 0..rows {
        let mut s = S::default();
        for p in parts(columns, row) {
            s.feed(p);
        }
        out.append_value(i64::from(s.sum()));
    }
    Arc::new(out.finish())
}

/// Digests as lowercase hex text. The hasher is reset and reused, and the
/// hex is written into one buffer, so a record costs no allocation.
fn digests<D: Digest + FixedOutputReset>(columns: &[ArrayRef], rows: usize) -> ArrayRef {
    let width = 2 * <D as Digest>::output_size();
    let mut out = StringBuilder::with_capacity(rows, rows * width);
    let mut hasher = D::new();
    // Twice the largest output (SHA-256, 32 bytes).
    let mut hex = [0u8; 64];
    for row in 0..rows {
        for p in parts(columns, row) {
            Digest::update(&mut hasher, p);
        }
        let sum = Digest::finalize_reset(&mut hasher);
        // The slice is exactly twice the digest length and hex is ASCII, so
        // neither step can fail; the fallback is never taken.
        let text = hex::encode_to_slice(sum.as_slice(), &mut hex[..width])
            .ok()
            .and_then(|()| std::str::from_utf8(&hex[..width]).ok())
            .unwrap_or_default();
        out.append_value(text);
    }
    Arc::new(out.finish())
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{BinaryArray, StringArray};

    use super::*;

    /// One text column holding `values`.
    fn text(values: &[Option<&str>]) -> Vec<ArrayRef> {
        vec![Arc::new(StringArray::from(values.to_vec())) as ArrayRef]
    }

    /// Checksums of `values` with `a`, written as text.
    fn sums(a: Algorithm, columns: &[ArrayRef]) -> Vec<String> {
        let rows = columns.first().map_or(0, |c| c.len());
        let out = a.column(columns, rows);
        match a.data_type() {
            DataType::Int64 => out
                .as_primitive::<Int64Type>()
                .values()
                .iter()
                .map(i64::to_string)
                .collect(),
            _ => out
                .as_string::<i32>()
                .iter()
                .map(|v| v.unwrap_or("null").to_owned())
                .collect(),
        }
    }

    /// Published check values for "abc" and the empty input.
    #[test]
    fn known_values() {
        let c = text(&[Some("abc"), Some("")]);
        assert_eq!(sums(Algorithm::Crc32, &c), ["891568578", "0"]);
        assert_eq!(sums(Algorithm::Adler32, &c), ["38600999", "1"]);
        assert_eq!(
            sums(Algorithm::Md5, &c),
            [
                "900150983cd24fb0d6963f7d28e17f72",
                "d41d8cd98f00b204e9800998ecf8427e"
            ]
        );
        assert_eq!(
            sums(Algorithm::Sha1, &c),
            [
                "a9993e364706816aba3e25717850c26c9cd0d89d",
                "da39a3ee5e6b4b0d3255bfef95601890afd80709"
            ]
        );
        assert_eq!(
            sums(Algorithm::Sha256, &c),
            [
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
            ]
        );
    }

    /// Values are joined with nothing between, null is empty, and the
    /// hasher reused across records doesn't leak one record into the next.
    #[test]
    fn joins_and_nulls() {
        let a: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None, Some("ab")]));
        let b: ArrayRef = Arc::new(BinaryArray::from(vec![
            Some(b"bc".as_ref()),
            Some(b"abc"),
            None,
        ]));
        let c: ArrayRef = Arc::new(StringArray::from(vec![Some(""), Some(""), Some("c")]));
        let cols = [a, b, c];
        for alg in [
            Algorithm::Crc32,
            Algorithm::Adler32,
            Algorithm::Md5,
            Algorithm::Sha1,
            Algorithm::Sha256,
        ] {
            let got = sums(alg, &cols);
            let abc = sums(alg, &text(&[Some("abc")])).remove(0);
            assert_eq!(got, [abc.clone(), abc.clone(), abc], "{alg:?}");
        }
    }

    /// No records, no checksums; no columns checksum empty input.
    #[test]
    fn empty_inputs() {
        assert_eq!(Algorithm::Sha256.column(&text(&[]), 0).len(), 0);
        let out = Algorithm::Crc32.column(&[], 2);
        assert_eq!(out.as_primitive::<Int64Type>().values().as_ref(), [0, 0]);
    }

    /// The largest CRC-32 stays positive as a whole number.
    #[test]
    fn crc_is_never_negative() {
        let c = text(&[Some("\u{ff}\u{ff}\u{ff}\u{ff}")]);
        let n: i64 = sums(Algorithm::Crc32, &c)[0].parse().expect("number");
        assert!((0..=i64::from(u32::MAX)).contains(&n));
    }

    /// Output types follow the algorithm; sha256 is the default.
    #[test]
    fn types_and_default() {
        assert_eq!(Algorithm::default(), Algorithm::Sha256);
        assert_eq!(Algorithm::Adler32.data_type(), DataType::Int64);
        assert_eq!(Algorithm::Md5.data_type(), DataType::Utf8);
    }
}
