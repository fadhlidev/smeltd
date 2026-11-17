//! Turning a file's bytes into text: gzip, then the character set.

use std::io::Write;

use encoding_rs::{Decoder, DecoderResult, Encoding};
use flate2::write::MultiGzDecoder;
use smeltd_core::Diagnostic;

/// Incremental bytes-to-text conversion of one file. Buffers are reused
/// from chunk to chunk.
pub(super) struct Unpack {
    /// File, for messages.
    file: String,
    /// Gzip decoder writing into a reused buffer, when compressed.
    gzip: Option<MultiGzDecoder<Vec<u8>>>,
    /// Character set decoder (drops a byte order mark).
    decoder: Decoder,
    /// Character set, for messages.
    encoding: &'static Encoding,
    /// Text of the latest chunk.
    text: String,
}

impl Unpack {
    /// Converter for `file` in `encoding`, gzip-compressed when `gzip`.
    pub(super) fn new(file: String, encoding: &'static Encoding, gzip: bool) -> Self {
        Self {
            file,
            gzip: gzip.then(|| MultiGzDecoder::new(Vec::new())),
            decoder: encoding.new_decoder_with_bom_removal(),
            encoding,
            text: String::new(),
        }
    }

    /// Text of the next chunk of the file. `last` marks the end of the
    /// file (`bytes` may then be empty), so cut-off data is an error.
    ///
    /// # Errors
    /// Broken gzip data, or bytes that don't fit the character set.
    pub(super) fn push(&mut self, bytes: &[u8], last: bool) -> Result<&str, Diagnostic> {
        self.text.clear();
        match &mut self.gzip {
            None => decode(&mut self.decoder, &mut self.text, bytes, last),
            Some(gz) => {
                let bad = |e: std::io::Error| {
                    Diagnostic::error(format!("\"{}\" isn't valid gzip data.", self.file))
                        .with_detail(e.to_string())
                };
                gz.write_all(bytes).map_err(bad)?;
                if last {
                    gz.try_finish().map_err(bad)?;
                }
                let out = gz.get_mut();
                let r = decode(&mut self.decoder, &mut self.text, out, last);
                out.clear();
                r
            }
        }
        .map_err(|()| {
            Diagnostic::error(format!(
                "\"{}\" isn't valid {} text.",
                self.file,
                self.encoding.name()
            ))
            .with_detail("check the file's character set (`encoding`)")
        })?;
        Ok(&self.text)
    }
}

/// Decodes `src` onto `text`. `Err` on bytes that don't fit the set.
fn decode(decoder: &mut Decoder, text: &mut String, mut src: &[u8], last: bool) -> Result<(), ()> {
    loop {
        let room = decoder
            .max_utf8_buffer_length_without_replacement(src.len())
            .unwrap_or(src.len());
        text.reserve(room);
        let (result, read) = decoder.decode_to_string_without_replacement(src, text, last);
        src = &src[read..];
        match result {
            DecoderResult::InputEmpty => return Ok(()),
            DecoderResult::OutputFull => {}
            DecoderResult::Malformed(..) => return Err(()),
        }
    }
}
