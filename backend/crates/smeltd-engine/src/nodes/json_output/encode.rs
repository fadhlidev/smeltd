//! Records to JSON with arrow-json's encoders: one object per record,
//! framed by the caller (array, lines, or one value per record).

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch, StringArray, StructArray};
use arrow_json::writer::{Encoder, EncoderFactory, EncoderOptions, NullableEncoder, make_encoder};
use arrow_schema::{ArrowError, DataType, Field, FieldRef};
use smeltd_core::Diagnostic;

use crate::types::TYPE_KEY;

/// Writes `json` fields as the JSON they hold instead of as strings.
#[derive(Debug)]
struct JsonText;

impl EncoderFactory for JsonText {
    /// Takes over text columns tagged `json`; everything else keeps
    /// arrow-json's own encoder.
    fn make_default_encoder<'a>(
        &self,
        field: &'a FieldRef,
        array: &'a dyn Array,
        _options: &'a EncoderOptions,
    ) -> Result<Option<NullableEncoder<'a>>, ArrowError> {
        let tagged = field.metadata().get(TYPE_KEY).map(String::as_str) == Some("json");
        if !tagged || *array.data_type() != DataType::Utf8 {
            return Ok(None);
        }
        let text = array.as_string::<i32>();
        Ok(Some(NullableEncoder::new(
            Box::new(Raw(text)),
            text.nulls().cloned(),
        )))
    }
}

/// Encoder copying JSON text as is. The `json` type only ever holds
/// checked JSON, so the output stays valid.
struct Raw<'a>(&'a StringArray);

impl Encoder for Raw<'_> {
    /// Appends the text of record `idx`.
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        out.extend_from_slice(self.0.value(idx).as_bytes());
    }
}

/// How records are turned into JSON objects.
pub(super) struct Objects {
    /// arrow-json settings.
    options: EncoderOptions,
}

impl Objects {
    /// Encoder writing missing values as `null` when `nulls`, else leaving
    /// the key out.
    pub(super) fn new(nulls: bool) -> Self {
        Self {
            options: EncoderOptions::default()
                .with_explicit_nulls(nulls)
                .with_encoder_factory(Arc::new(JsonText)),
        }
    }

    /// Appends every record of `batch` to `out` as one JSON object;
    /// `before(i, out)` runs before record `i` and once more with
    /// `i == rows` after the last, to add separators or note offsets.
    ///
    /// # Errors
    /// A field type JSON can't hold.
    pub(super) fn encode(
        &self,
        batch: &RecordBatch,
        out: &mut Vec<u8>,
        mut before: impl FnMut(usize, &mut Vec<u8>),
    ) -> Result<(), Diagnostic> {
        let rows = batch.num_rows();
        let root: FieldRef = Arc::new(Field::new_struct(
            "",
            batch.schema().fields().clone(),
            false,
        ));
        let array = StructArray::from(batch.clone());
        let mut encoder = make_encoder(&root, &array, &self.options).map_err(|e| {
            Diagnostic::error("Some fields can't be written as JSON.").with_detail(e.to_string())
        })?;
        for i in 0..rows {
            before(i, out);
            encoder.encode(i, out);
        }
        before(rows, out);
        Ok(())
    }

    /// One JSON object text per record of `batch`.
    ///
    /// # Errors
    /// See [`Objects::encode`].
    pub(super) fn texts(
        &self,
        batch: &RecordBatch,
        buf: &mut Vec<u8>,
    ) -> Result<StringArray, Diagnostic> {
        buf.clear();
        let mut ends = Vec::with_capacity(batch.num_rows() + 1);
        self.encode(batch, buf, |_, out| ends.push(out.len()))?;
        let mut texts =
            arrow_array::builder::StringBuilder::with_capacity(batch.num_rows(), buf.len());
        for w in ends.windows(2) {
            texts.append_value(as_text(&buf[w[0]..w[1]])?);
        }
        Ok(texts.finish())
    }
}

/// Encoder output as text (arrow-json only writes UTF-8).
pub(super) fn as_text(buf: &[u8]) -> Result<&str, Diagnostic> {
    std::str::from_utf8(buf).map_err(|e| {
        Diagnostic::error("Encoded records aren't valid text.").with_detail(e.to_string())
    })
}
