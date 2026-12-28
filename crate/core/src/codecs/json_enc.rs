//! JSON string-content escaping codec, built on the [`json_escape`] crate.
//!
//! The input must be valid UTF-8, and the output is the escaped string
//! content, without the quotes around it.
//!
//! This codec belongs in its own crate eventually. See the crate
//! docs' note on why it lives here for now.
//!
//! Behind the `json` feature flag.
//!
//! # Errors
//!
//! - The input is not valid UTF-8: [`ErrorKind::CorruptStream`] with the
//!   subcode [`SUBCODE_INVALID_UTF8`]. The `consumed` field counts the
//!   invalid bytes. The next `process` call works with the input after
//!   `consumed`.
//! - The input ends in the middle of a character: `finish` fails with
//!   [`ErrorKind::CorruptStream`] and the subcode
//!   [`SUBCODE_INCOMPLETE_UTF8`]. The codec drops the incomplete
//!   character, and the next `finish` call ends the stream.
//! - After `finish`, `process` and `flush` fail with
//!   [`ErrorKind::ContractViolation`].
//!
//! The codec reports an error after it writes the output from before
//! the error. If `output` becomes full first, the call reports
//! `OutputFilled`, and a later call reports the error with `consumed` 0.

use json_escape::explicit::escape_str;

use crate::unit_codec_base::{
    utf8_start, StagedProgress, StepProgress, UnitAlignedInner, UnitCodecBase, Utf8Start,
};
use crate::{
    BoundaryAwareCodecAsCodec, Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress,
};

/// The input is not valid UTF-8.
pub const SUBCODE_INVALID_UTF8: usize = 1;
/// The input ended in the middle of a UTF-8 character.
pub const SUBCODE_INCOMPLETE_UTF8: usize = 2;

// The codec has atomic units. An input unit is one UTF-8 character. An
// output unit is the character itself, or its escape sequence, such as
// `\n` or `\u0001`. The codec uses `UnitCodecBase` to accept input
// and output that are split at any byte.

/// The longest UTF-8 character, in bytes.
const MAX_UTF8_CHAR_LEN: usize = 4;

/// The longest output unit: an escape sequence such as `\u0001`.
const MAX_ESCAPE_LEN: usize = 6;

/// The inner codec of [`JsonEnc`]: it escapes whole characters.
#[derive(Debug, Clone)]
struct JsonEncInner;

/// The result of [`JsonEncInner::escape`].
struct Escaped {
    consumed: usize,
    written: usize,
    /// The length of the character that does not fit.
    deferred: usize,
}

impl From<Escaped> for StepProgress {
    fn from(e: Escaped) -> Self {
        StepProgress::Converted {
            consumed: e.consumed,
            written: e.written,
            deferred: e.deferred,
        }
    }
}

impl JsonEncInner {
    /// Escape `text` into `output`, while the output fits. It defers
    /// the character that does not fit.
    fn escape(text: &str, output: &mut [u8]) -> Escaped {
        let mut consumed = 0;
        let mut written = 0;
        for chunk in escape_str(text) {
            //
            // Write the literal part, at least up to a character boundary
            //
            let literal = chunk.literal();
            let room = output.len() - written;
            if literal.len() > room {
                let n = literal.floor_char_boundary(room);
                output[written..written + n].copy_from_slice(&literal.as_bytes()[..n]);
                let next = literal[n..].chars().next().map_or(0, char::len_utf8);
                return Escaped {
                    consumed: consumed + n,
                    written: written + n,
                    deferred: next,
                };
            }
            output[written..written + literal.len()].copy_from_slice(literal.as_bytes());
            consumed += literal.len();
            written += literal.len();

            //
            // Write the escape sequence as a whole
            //
            let Some(escaped) = chunk.escaped() else {
                continue;
            };
            // `json_escape` escapes only ASCII characters: one byte.
            if escaped.len() > output.len() - written {
                return Escaped {
                    consumed,
                    written,
                    deferred: 1,
                };
            }
            output[written..written + escaped.len()].copy_from_slice(escaped.as_bytes());
            written += escaped.len();
            consumed += 1;
        }
        Escaped {
            consumed,
            written,
            deferred: 0,
        }
    }

    fn invalid(consumed: usize) -> Error {
        Error {
            kind: ErrorKind::CorruptStream,
            codec_subcode: SUBCODE_INVALID_UTF8,
            consumed,
            written: 0,
        }
    }
}

impl UnitAlignedInner for JsonEncInner {
    fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error> {
        // Check only the input that can fit into `output`: each input
        // byte makes one or more output bytes.
        match utf8_start(input, output.len()) {
            Utf8Start::Text(text) => Ok(Self::escape(text, output).into()),
            Utf8Start::Incomplete => Ok(StepProgress::Converted {
                consumed: 0,
                written: 0,
                deferred: input.len(),
            }),
            Utf8Start::Invalid(n) => Err(Self::invalid(n)),
        }
    }

    /// Escape one character.
    fn step_staged(&mut self, staged: &[u8], output: &mut [u8]) -> Result<StagedProgress, Error> {
        match utf8_start(staged, MAX_UTF8_CHAR_LEN) {
            Utf8Start::Text(text) => {
                let first = text.chars().next().map_or(0, char::len_utf8);
                let progress = Self::escape(&text[..first], output);
                Ok(StagedProgress::Done {
                    consumed: progress.consumed,
                    written: progress.written,
                })
            }
            Utf8Start::Incomplete => Ok(StagedProgress::NeedMore),
            Utf8Start::Invalid(n) => Err(Self::invalid(n)),
        }
    }

    /// Fail on an incomplete character. JSON escaping has no last
    /// bytes.
    fn end(&mut self, partial: &[u8], _output: &mut [u8]) -> Result<usize, Error> {
        if !partial.is_empty() {
            return Err(Error {
                kind: ErrorKind::CorruptStream,
                codec_subcode: SUBCODE_INCOMPLETE_UTF8,
                consumed: 0,
                written: 0,
            });
        }
        Ok(0)
    }
}

/// Escapes UTF-8 text into JSON string content.
#[derive(Debug, Clone)]
pub struct JsonEnc(
    BoundaryAwareCodecAsCodec<UnitCodecBase<JsonEncInner, MAX_UTF8_CHAR_LEN, MAX_ESCAPE_LEN>>,
);

impl Default for JsonEnc {
    fn default() -> Self {
        Self(BoundaryAwareCodecAsCodec::new(UnitCodecBase::new(
            JsonEncInner,
        )))
    }
}

impl DrainCodec for JsonEnc {
    /// Write the rest of an escape sequence that did not fit into an
    /// earlier `output`. An incomplete character stays: only more
    /// input completes it.
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.flush(output)
    }

    /// Write the rest of an escape sequence, and end the stream.
    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.finish(output)
    }
}

impl Codec for JsonEnc {
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        self.0.process(input, output)
    }
}

/// Build a [`JsonEnc`] codec.
pub fn json_enc() -> JsonEnc {
    JsonEnc::default()
}

#[cfg(all(test, feature = "alloc"))]
mod tests {
    use alloc::{vec, vec::Vec};

    use super::{escape_str, json_enc, SUBCODE_INCOMPLETE_UTF8, SUBCODE_INVALID_UTF8};
    use crate::sources_and_sinks::vec::encode_string;
    use crate::{Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress};

    #[test]
    fn round_trip() {
        let input = "He said \"hi\"\n\tBack\\slash\x01\x1f\x7f\u{e9}";
        let escaped = "He said \\\"hi\\\"\\n\\tBack\\\\slash\\u0001\\u001f\x7f\u{e9}";
        assert_eq!(encode_string(json_enc(), input).unwrap(), escaped);
    }

    #[test]
    fn passes_through_plain_bytes_unchanged() {
        assert_eq!(
            encode_string(json_enc(), "plain text 123").unwrap(),
            "plain text 123"
        );
    }

    #[test]
    fn rejects_invalid_utf8_and_continues_after_it() {
        // "\xff" is never valid UTF-8. The error counts it as consumed,
        // and the next call continues after it.
        let mut codec = json_enc();
        let mut output = [0u8; 16];
        let error = codec.process(b"a\xff\n", &mut output).unwrap_err();
        assert_eq!(
            error,
            Error {
                kind: ErrorKind::CorruptStream,
                codec_subcode: SUBCODE_INVALID_UTF8,
                consumed: 2,
                written: 1,
            }
        );
        assert_eq!(&output[..1], b"a");
        let progress = codec.process(b"\n", &mut output).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 2 });
        assert_eq!(&output[..2], b"\\n");
    }

    #[test]
    fn rejects_an_incomplete_character_at_finish() {
        // "\xe2\x82" is the start of "€" (E2 82 AC). The codec keeps it
        // until `finish`, which fails.
        let mut codec = json_enc();
        let mut output = [0u8; 16];
        let progress = codec.process(b"a\xe2\x82", &mut output).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 1 });
        let error = codec.finish(&mut output).unwrap_err();
        assert_eq!(error.kind, ErrorKind::CorruptStream);
        assert_eq!(error.codec_subcode, SUBCODE_INCOMPLETE_UTF8);
    }

    /// The output of one non-streaming call to `escape_str`.
    fn one_shot_escape(text: &str) -> Vec<u8> {
        escape_str(text)
            .flat_map(|chunk| {
                let mut v = chunk.literal().as_bytes().to_vec();
                if let Some(s) = chunk.escaped() {
                    v.extend_from_slice(s.as_bytes());
                }
                v
            })
            .collect()
    }

    /// Feed `input` to a new codec in pieces of `in_chunk` bytes, with
    /// an output of `out_chunk` bytes. Return all output.
    fn escape_in_pieces(input: &[u8], in_chunk: usize, out_chunk: usize) -> Vec<u8> {
        let mut codec = json_enc();
        let mut collected = Vec::new();
        let mut out = vec![0u8; out_chunk];
        for piece in input.chunks(in_chunk) {
            let mut pos = 0;
            loop {
                match codec.process(&piece[pos..], &mut out).unwrap() {
                    Progress::InputConsumed { written } => {
                        collected.extend_from_slice(&out[..written]);
                        break;
                    }
                    Progress::OutputFilled { consumed } => {
                        collected.extend_from_slice(&out);
                        pos += consumed;
                    }
                }
            }
        }
        loop {
            match codec.finish(&mut out).unwrap() {
                DrainProgress::OutputFilled => collected.extend_from_slice(&out),
                DrainProgress::Done { written } => {
                    collected.extend_from_slice(&out[..written]);
                    return collected;
                }
            }
        }
    }

    #[test]
    fn matches_one_shot_escape_for_any_split() {
        // Every kind of transition: literal -> escape, escape ->
        // escape, escape -> literal. Escapes of 2 and 6 bytes, and
        // characters of 2 to 4 bytes.
        let text = "AAAAA\n\"BBB\u{1}C\\日DDDD€😀\u{1f}x";
        let input = text.as_bytes();
        let expected = one_shot_escape(text);
        for in_chunk in 1..=9 {
            for out_chunk in 1..=9 {
                let output = escape_in_pieces(input, in_chunk, out_chunk);
                assert_eq!(output, expected, "in {in_chunk} out {out_chunk}");
            }
        }
    }
}
