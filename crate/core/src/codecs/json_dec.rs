//! JSON string-content unescaping codec, built on the [`json_escape`]
//! crate.
//!
//! The input is the escaped string content, without the quotes around
//! it. The output is the unescaped content. The codec checks only the
//! escape sequences, as `json_escape` does. It copies the other bytes
//! without a check.
//!
//! This codec belongs in its own crate eventually. See the crate
//! docs' note on why it lives here for now.
//!
//! Behind the `json` feature flag.
//!
//! # Errors
//!
//! - A bad escape sequence, such as `\x`, `\u12Z4` or a lone surrogate:
//!   [`ErrorKind::CorruptStream`] with the subcode
//!   [`SUBCODE_INVALID_ESCAPE`]. The `consumed` bytes end where
//!   `json_escape` found the error (`UnescapeError::offset`). The next
//!   `process` call works with the input after `consumed`.
//! - The input ends in the middle of an escape sequence: `finish` fails
//!   with [`ErrorKind::CorruptStream`] and the subcode
//!   [`SUBCODE_UNEXPECTED_END`]. The codec drops the incomplete escape
//!   sequence, and the next `finish` call ends the stream.

use json_escape::token::{unescape, UnescapedToken};
use json_escape::UnescapeErrorKind;

use crate::unit_codec_base::{
    error, Converted, StagedProgress, StepProgress, UnitAlignedInner, UnitCodecBase,
};
use crate::{
    BoundaryAwareCodecAsCodec, Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress,
};

/// The input has a bad escape sequence.
pub const SUBCODE_INVALID_ESCAPE: usize = 1;
/// The input ended in the middle of an escape sequence.
pub const SUBCODE_UNEXPECTED_END: usize = 2;

/// The longest escape sequence: a surrogate pair, `\uD83D\uDE00`.
const MAX_ESCAPE_LEN: usize = 12;

/// The longest output of one escape sequence: a 4-byte UTF-8
/// character.
const MAX_CHAR_LEN: usize = 4;

/// The inner codec of [`JsonDec`]. An input unit is one byte, or one
/// escape sequence.
#[derive(Debug, Clone)]
struct JsonDecInner;

fn invalid(consumed: usize, written: usize) -> Error {
    error(
        ErrorKind::CorruptStream,
        SUBCODE_INVALID_ESCAPE,
        consumed,
        written,
    )
}

impl UnitAlignedInner for JsonDecInner {
    /// Unescape the input while the output fits. Defer the escape
    /// sequence that does not fit, or that the input cuts.
    fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error> {
        // Give `json_escape` only the input that can fit into `output`,
        // and one escape sequence more: each output byte comes from at
        // least one input byte.
        let window = &input[..input.len().min(output.len() + MAX_ESCAPE_LEN)];
        let mut tokens = unescape(window);
        let mut written = 0;
        loop {
            let consumed = window.len() - tokens.remnant().len();
            let stop = |written, stage_next_unit| {
                Ok(StepProgress::Converted(Converted {
                    consumed,
                    written,
                    stage_next_unit,
                }))
            };
            let Some(token) = tokens.next() else {
                return stop(written, false);
            };
            match token {
                Ok(UnescapedToken::Literal(literal)) => {
                    let n = literal.len().min(output.len() - written);
                    output[written..written + n].copy_from_slice(&literal[..n]);
                    written += n;
                    if n < literal.len() {
                        return Ok(StepProgress::Converted(Converted {
                            consumed: consumed + n,
                            written,
                            stage_next_unit: false,
                        }));
                    }
                }
                Ok(UnescapedToken::Unescaped(ch)) => {
                    if ch.len_utf8() > output.len() - written {
                        return stop(written, true);
                    }
                    written += ch.encode_utf8(&mut output[written..]).len();
                }
                // The escape sequence is cut. If the window cut it, stop:
                // the next call gives the whole sequence.
                Err(e) if e.kind() == UnescapeErrorKind::UnexpectedEof => {
                    return stop(written, window.len() == input.len());
                }
                Err(e) => return Err(invalid(consumed + usize::from(e.offset()), written)),
            }
        }
    }

    /// Unescape one escape sequence. The staged input can also start
    /// with a literal byte, after an error inside a longer sequence.
    fn step_staged(&mut self, staged: &[u8], output: &mut [u8]) -> Result<StagedProgress, Error> {
        let mut tokens = unescape(staged);
        match tokens.next() {
            Some(Ok(UnescapedToken::Literal(literal))) => {
                let n = literal.len().min(output.len());
                output[..n].copy_from_slice(&literal[..n]);
                Ok(StagedProgress::Done {
                    consumed: n,
                    written: n,
                })
            }
            Some(Ok(UnescapedToken::Unescaped(ch))) => Ok(StagedProgress::Done {
                consumed: staged.len() - tokens.remnant().len(),
                written: ch.encode_utf8(output).len(),
            }),
            Some(Err(e)) if e.kind() == UnescapeErrorKind::UnexpectedEof => {
                Ok(StagedProgress::NeedMore)
            }
            Some(Err(e)) => Err(invalid(usize::from(e.offset()), 0)),
            // Not reached: `staged` is not empty.
            None => Ok(StagedProgress::NeedMore),
        }
    }

    /// Fail on an incomplete escape sequence. JSON unescaping has no
    /// last bytes.
    fn end(&mut self, partial: &[u8], _output: &mut [u8]) -> Result<usize, Error> {
        if partial.is_empty() {
            return Ok(0);
        }
        Err(error(
            ErrorKind::CorruptStream,
            SUBCODE_UNEXPECTED_END,
            0,
            0,
        ))
    }
}

/// Unescapes JSON string content.
#[derive(Debug, Clone)]
pub struct JsonDec(
    BoundaryAwareCodecAsCodec<UnitCodecBase<JsonDecInner, MAX_ESCAPE_LEN, MAX_CHAR_LEN>>,
);

impl Default for JsonDec {
    fn default() -> Self {
        Self(BoundaryAwareCodecAsCodec::new(UnitCodecBase::new(
            JsonDecInner,
        )))
    }
}

impl DrainCodec for JsonDec {
    /// Write the rest of a character that did not fit into an earlier
    /// `output`. An incomplete escape sequence stays: only more input
    /// completes it.
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.flush(output)
    }

    /// Write the rest of a character, and end the stream.
    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.finish(output)
    }
}

impl Codec for JsonDec {
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        self.0.process(input, output)
    }
}

/// Build a [`JsonDec`] codec.
pub fn json_dec() -> JsonDec {
    JsonDec::default()
}

#[cfg(all(test, feature = "alloc"))]
mod tests {
    use alloc::{vec, vec::Vec};

    use super::{
        json_dec, unescape, UnescapedToken, SUBCODE_INVALID_ESCAPE, SUBCODE_UNEXPECTED_END,
    };
    use crate::codecs::json_enc::json_enc;
    use crate::sources_and_sinks::vec::encode_string;
    use crate::{Codec, DrainCodec, DrainProgress, ErrorKind, Progress};

    /// The output of one non-streaming call to `unescape`.
    fn one_shot_unescape(input: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        for token in unescape(input) {
            match token.unwrap() {
                UnescapedToken::Literal(literal) => out.extend_from_slice(literal),
                UnescapedToken::Unescaped(ch) => {
                    out.extend_from_slice(ch.encode_utf8(&mut [0; 4]).as_bytes());
                }
            }
        }
        out
    }

    /// Feed `input` to a new codec in pieces of `in_chunk` bytes, with
    /// an output of `out_chunk` bytes. After an error, continue after
    /// the consumed bytes. Return all output, and each error as its
    /// position in `input` and its subcode.
    fn decode_in_pieces(
        input: &[u8],
        in_chunk: usize,
        out_chunk: usize,
    ) -> (Vec<u8>, Vec<(usize, usize)>) {
        let mut codec = json_dec();
        let mut decoded = Vec::new();
        let mut errors = Vec::new();
        let mut out = vec![0u8; out_chunk];
        let mut offset = 0;
        for piece in input.chunks(in_chunk) {
            let mut pos = 0;
            loop {
                match codec.process(&piece[pos..], &mut out) {
                    Ok(Progress::InputConsumed { written }) => {
                        decoded.extend_from_slice(&out[..written]);
                        break;
                    }
                    Ok(Progress::OutputFilled { consumed }) => {
                        decoded.extend_from_slice(&out);
                        pos += consumed;
                    }
                    Err(e) => {
                        assert_eq!(e.kind, ErrorKind::CorruptStream);
                        decoded.extend_from_slice(&out[..e.written]);
                        pos += e.consumed;
                        errors.push((offset + pos, e.codec_subcode));
                    }
                }
            }
            offset += piece.len();
        }
        loop {
            match codec.finish(&mut out) {
                Ok(DrainProgress::Done { written }) => {
                    decoded.extend_from_slice(&out[..written]);
                    return (decoded, errors);
                }
                Ok(DrainProgress::OutputFilled) => decoded.extend_from_slice(&out),
                Err(e) => {
                    decoded.extend_from_slice(&out[..e.written]);
                    errors.push((input.len(), e.codec_subcode));
                }
            }
        }
    }

    /// Check that each split of `input` gives `expected` and `errors`.
    fn check_any_split(input: &[u8], expected: &[u8], errors: &[(usize, usize)]) {
        for in_chunk in 1..=input.len() {
            for out_chunk in 1..=9 {
                let (decoded, got) = decode_in_pieces(input, in_chunk, out_chunk);
                let context = format_args!("{input:?}, in {in_chunk}, out {out_chunk}");
                assert_eq!(decoded, expected, "{context}");
                assert_eq!(got, errors, "{context}");
            }
        }
    }

    #[test]
    fn round_trip() {
        let text = "He said \"hi\"\n\tBack\\slash\u{1}\u{1f}\u{7f}é€😀/";
        let escaped = encode_string(json_enc(), text).unwrap();
        assert_eq!(encode_string(json_dec(), &escaped).unwrap(), text);
    }

    #[test]
    fn matches_one_shot_unescape_for_any_split() {
        // Escapes of 2, 6 and 12 bytes, with outputs of 1 to 4 bytes,
        // next to each other and next to literal text.
        let input = r#"AAA\n\"B\u00e9C\\\u20ac\uD83D\uDE00D日\/\t"#.as_bytes();
        check_any_split(input, &one_shot_unescape(input), &[]);
    }

    #[test]
    fn bad_escape_is_consumed_up_to_the_error_offset() {
        // `json_escape` finds the error at "x". The next call reads "x"
        // as content.
        check_any_split(br"a\xb", b"axb", &[(2, SUBCODE_INVALID_ESCAPE)]);
        // The error is at "Z".
        check_any_split(br"\u12Z4", b"Z4", &[(4, SUBCODE_INVALID_ESCAPE)]);
    }

    #[test]
    fn rejects_lone_surrogates() {
        // The offset of a lone surrogate is after "\uXXXX".
        check_any_split(br"\uD83Dx", b"x", &[(6, SUBCODE_INVALID_ESCAPE)]);
        check_any_split(br"\uDE00y", b"y", &[(6, SUBCODE_INVALID_ESCAPE)]);
    }

    #[test]
    fn lone_surrogate_found_late_keeps_the_output() {
        // `json_escape` finds the lone surrogate only at the last byte,
        // and reports offset 6. The base gives back only the bytes of
        // the current call. If earlier calls gave the bytes after the
        // offset, the error comes later in the input. The output does
        // not depend on the split.
        let input = br"\uD83D\u0041";
        let (decoded, errors) = decode_in_pieces(input, input.len(), 16);
        assert_eq!(decoded, b"A");
        assert_eq!(errors, [(6, SUBCODE_INVALID_ESCAPE)]);
        for in_chunk in 1..=input.len() {
            for out_chunk in 1..=9 {
                let (decoded, errors) = decode_in_pieces(input, in_chunk, out_chunk);
                let context = format_args!("in {in_chunk}, out {out_chunk}");
                assert_eq!(decoded, b"A", "{context}");
                assert_eq!(errors.len(), 1, "{context}");
                assert_eq!(errors[0].1, SUBCODE_INVALID_ESCAPE, "{context}");
            }
        }
    }

    #[test]
    fn rejects_an_incomplete_escape_at_finish() {
        check_any_split(br"ab\u12", b"ab", &[(6, SUBCODE_UNEXPECTED_END)]);
        check_any_split(br"\uD83D", b"", &[(6, SUBCODE_UNEXPECTED_END)]);
        check_any_split(br"\", b"", &[(1, SUBCODE_UNEXPECTED_END)]);
    }

    #[test]
    fn copies_other_bytes_without_a_check() {
        // Invalid UTF-8 and a raw control character pass through, as
        // in `json_escape`.
        check_any_split(b"a\xff\n\"b", b"a\xff\n\"b", &[]);
    }
}
