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

use crate::atomic_unit_carry::{
    split_utf8, AtomicUnitCarry, Tail, UnitAlignedCodec, UnitAlignedProgress,
};
use crate::{Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress};

/// The input is not valid UTF-8.
pub const SUBCODE_INVALID_UTF8: usize = 1;
/// The input ended in the middle of a UTF-8 character.
pub const SUBCODE_INCOMPLETE_UTF8: usize = 2;

// The codec has atomic units. An input unit is one UTF-8 character. An
// output unit is the character itself, or its escape sequence, such as
// `\n` or `\u0001`. The codec uses `AtomicUnitCarry` to accept input
// and output that are split at any byte.

/// The longest UTF-8 character, in bytes.
const MAX_UTF8_CHAR_LEN: usize = 4;

/// The longest output unit: an escape sequence such as `\u0001`.
const MAX_ESCAPE_LEN: usize = 6;

/// The inner codec of [`JsonEnc`]: it escapes whole characters.
#[derive(Debug, Clone)]
struct JsonEncInner;

impl UnitAlignedCodec for JsonEncInner {
    type Input = str;

    const SUBCODE_INVALID: usize = SUBCODE_INVALID_UTF8;

    fn split<'a>(&self, bytes: &'a [u8]) -> (&'a str, Tail<'a>) {
        split_utf8(bytes)
    }

    fn step(&mut self, src: &str, dst: &mut [u8]) -> Result<UnitAlignedProgress, Error> {
        // Scan only the input that can fit into `dst`: each input byte
        // makes one or more output bytes. Otherwise, each call with a
        // small output scans the full remaining input for the next
        // escape, and the total time is quadratic.
        let window = &src[..src.ceil_char_boundary(dst.len().min(src.len()))];

        let mut consumed = 0;
        let mut written = 0;
        for chunk in escape_str(window) {
            //
            // Write the literal part, at least up to a character boundary
            //
            let literal = chunk.literal();
            let room = dst.len() - written;
            if literal.len() > room {
                let n = literal.floor_char_boundary(room);
                dst[written..written + n].copy_from_slice(&literal.as_bytes()[..n]);
                return Ok(UnitAlignedProgress::NextDoesNotFit {
                    consumed: consumed + n,
                    written: written + n,
                });
            }
            dst[written..written + literal.len()].copy_from_slice(literal.as_bytes());
            consumed += literal.len();
            written += literal.len();

            //
            // Write the escape sequence as a whole
            //
            let Some(escaped) = chunk.escaped() else {
                continue;
            };
            if escaped.len() > dst.len() - written {
                return Ok(UnitAlignedProgress::NextDoesNotFit { consumed, written });
            }
            dst[written..written + escaped.len()].copy_from_slice(escaped.as_bytes());
            written += escaped.len();
            // `json_escape` escapes only ASCII characters: one byte.
            consumed += 1;
        }

        // The window is converted. If input is left, `dst` is full: the
        // window has at least `dst.len()` bytes.
        if consumed == src.len() {
            Ok(UnitAlignedProgress::InputConsumed { written })
        } else {
            Ok(UnitAlignedProgress::NextDoesNotFit { consumed, written })
        }
    }

    /// Fail on an incomplete character. JSON escaping has no last
    /// bytes.
    fn end(&mut self, partial: &[u8], _dst: &mut [u8]) -> Result<UnitAlignedProgress, Error> {
        if !partial.is_empty() {
            return Err(Error {
                kind: ErrorKind::CorruptStream,
                codec_subcode: SUBCODE_INCOMPLETE_UTF8,
                consumed: 0,
                written: 0,
            });
        }
        Ok(UnitAlignedProgress::InputConsumed { written: 0 })
    }
}

/// Escapes UTF-8 text into JSON string content.
#[derive(Debug, Clone)]
pub struct JsonEnc(AtomicUnitCarry<JsonEncInner, MAX_UTF8_CHAR_LEN, MAX_ESCAPE_LEN>);

impl Default for JsonEnc {
    fn default() -> Self {
        Self(AtomicUnitCarry::new(JsonEncInner))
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

#[cfg(all(test, feature = "std"))]
mod tests {
    use std::io::{Cursor, Read, Write};

    use super::{escape_str, json_enc, SUBCODE_INCOMPLETE_UTF8, SUBCODE_INVALID_UTF8};
    use crate::sources_and_sinks::std_io::{CodecReader, CodecWriter};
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
        // until `finish`, which fails. The next `finish` ends the
        // stream.
        let mut codec = json_enc();
        let mut output = [0u8; 16];
        let progress = codec.process(b"a\xe2\x82", &mut output).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 1 });
        let error = codec.finish(&mut output).unwrap_err();
        assert_eq!(error.kind, ErrorKind::CorruptStream);
        assert_eq!(error.codec_subcode, SUBCODE_INCOMPLETE_UTF8);
        assert_eq!(
            codec.finish(&mut output).unwrap(),
            DrainProgress::Done { written: 0 }
        );
    }

    /// Input with every kind of transition: literal -> escape, escape
    /// -> escape, escape -> literal, a multibyte character, and a
    /// literal run longer than any output buffer. Paired with the
    /// expected output from one non-streaming call to `escape_str`.
    fn escape_transitions_fixture() -> (Vec<u8>, Vec<u8>) {
        let mut input = String::new();
        input.push_str("AAAAA"); // long literal run
        input.push('\n'); // 2-byte escape, right after a literal
        input.push('"'); // 2-byte escape, right after another escape
        input.push_str("BBB"); // literal run right after an escape
        input.push('\u{1}'); // 6-byte \u escape
        input.push('C'); // literal right after a \u escape
        input.push('\\'); // 2-byte escape
        input.push('日'); // 3-byte character, right after an escape
        input.push_str(&"D".repeat(4000)); // literal run longer than any output buffer

        let expected = escape_str(&input)
            .flat_map(|chunk| {
                let mut v = chunk.literal().as_bytes().to_vec();
                if let Some(s) = chunk.escaped() {
                    v.extend_from_slice(s.as_bytes());
                }
                v
            })
            .collect();

        (input.into_bytes(), expected)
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
        let (mut input, _) = escape_transitions_fixture();
        input.truncate(40);
        input.extend_from_slice("€😀\u{1f}x".as_bytes());
        let text = core::str::from_utf8(&input).unwrap();
        let expected: Vec<u8> = escape_str(text)
            .flat_map(|chunk| {
                let mut v = chunk.literal().as_bytes().to_vec();
                if let Some(s) = chunk.escaped() {
                    v.extend_from_slice(s.as_bytes());
                }
                v
            })
            .collect();
        for in_chunk in 1..=9 {
            for out_chunk in 1..=9 {
                let output = escape_in_pieces(&input, in_chunk, out_chunk);
                assert_eq!(output, expected, "in {in_chunk} out {out_chunk}");
            }
        }
    }

    #[test]
    fn reader_matches_one_shot_escape_through_the_minimum_output_buffer() {
        // 6 bytes: the smallest buffer that can always fit an escape
        // sequence atomically, so every pending-state transition in
        // `escape_transitions_fixture` gets forced to actually happen.
        let (input, expected) = escape_transitions_fixture();

        let mut reader = CodecReader::new(Cursor::new(input), json_enc(), vec![0u8; 6]).unwrap();
        let mut via_reader = Vec::new();
        let mut buf = [0u8; 6];
        loop {
            let n = reader.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            via_reader.extend_from_slice(&buf[..n]);
        }
        assert_eq!(via_reader, expected);
    }

    #[test]
    fn writer_matches_one_shot_escape_fed_one_byte_at_a_time() {
        let (input, expected) = escape_transitions_fixture();

        let mut writer = CodecWriter::new(Vec::new(), json_enc(), vec![0u8; 64]).unwrap();
        for chunk in input.chunks(1) {
            writer.write_all(chunk).unwrap();
        }
        let (via_writer, _) = writer.finish().unwrap();
        assert_eq!(via_writer, expected);
    }

    #[test]
    fn escape_spans_a_below_minimum_output_buffer() {
        // A 1-byte output buffer can never fit a whole escape sequence.
        // The carry stages the sequence and writes it over as many
        // calls as necessary.
        let mut writer = CodecWriter::new(Vec::new(), json_enc(), vec![0u8; 1]).unwrap();
        writer.write_all(b"\x01").unwrap();
        let (out, _) = writer.finish().unwrap();
        assert_eq!(out, b"\\u0001");
    }

    #[test]
    fn finish_after_output_filled_does_not_need_the_rest_of_the_input() {
        // The 2-byte output takes "AA". The codec does not consume the
        // third "A" and "\n", and it keeps no state for them. So
        // `finish` ends the stream with no error.
        let mut codec = json_enc();
        let mut output = [0u8; 2];
        let progress = codec.process(b"AAA\n", &mut output).unwrap();
        assert_eq!(progress, Progress::OutputFilled { consumed: 2 });
        assert_eq!(&output, b"AA");

        let mut finish_output = [0u8; 16];
        assert_eq!(
            codec.finish(&mut finish_output).unwrap(),
            DrainProgress::Done { written: 0 }
        );
    }

    #[test]
    fn writer_splits_a_multibyte_character_one_byte_at_a_time() {
        // \xf0\x9f\x98\x80 (😀), fed one byte per write: no stitching is
        // needed, each byte is just an untouched literal.
        let mut writer = CodecWriter::new(Vec::new(), json_enc(), vec![0u8; 64]).unwrap();
        for &b in b"\xf0\x9f\x98\x80" {
            writer.write_all(&[b]).unwrap();
        }
        let (out, _) = writer.finish().unwrap();
        assert_eq!(out, b"\xf0\x9f\x98\x80");
    }

    #[test]
    fn finish_is_idempotent_once_done() {
        let mut codec = json_enc();
        let mut output = [0u8; 16];
        assert_eq!(
            codec.process(b"hi", &mut output).unwrap(),
            Progress::InputConsumed { written: 2 }
        );
        assert_eq!(
            codec.finish(&mut output).unwrap(),
            DrainProgress::Done { written: 0 }
        );
        assert_eq!(
            codec.finish(&mut output).unwrap(),
            DrainProgress::Done { written: 0 }
        );
    }

    #[test]
    fn flush_writes_the_rest_of_a_started_escape() {
        // "\n" escapes to two bytes. A 1-byte output takes only the
        // backslash. The codec holds "n".
        let mut enc = json_enc();
        let mut out = [0u8; 1];
        let progress = enc.process(b"\n", &mut out).unwrap();
        assert_eq!(progress, Progress::OutputFilled { consumed: 1 });
        assert_eq!(&out, b"\\");

        let drained = enc.flush(&mut []).unwrap();
        assert_eq!(drained, DrainProgress::OutputFilled);
        let drained = enc.flush(&mut out).unwrap();
        assert_eq!(drained, DrainProgress::Done { written: 1 });
        assert_eq!(&out, b"n");
    }

    #[test]
    fn flush_writes_nothing_for_unconsumed_input() {
        // A 1-byte output takes only "a". The codec did not consume
        // "b", so it holds no output for "b".
        let mut enc = json_enc();
        let mut out = [0u8; 8];
        let progress = enc.process(b"ab", &mut out[..1]).unwrap();
        assert_eq!(progress, Progress::OutputFilled { consumed: 1 });

        let drained = enc.flush(&mut out).unwrap();
        assert_eq!(drained, DrainProgress::Done { written: 0 });
    }
}
