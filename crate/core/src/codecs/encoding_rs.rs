//! `encoding_rs` decoders and encoders as [`Codec`]s.
//!
//! - `encoding_rs` crate: <https://crates.io/crates/encoding_rs>
//! - documentation: <https://docs.rs/encoding_rs>
//! - source: <https://github.com/hsivonen/encoding_rs>
//!
//! Behind the `encoding_rs` feature flag.
//!
//! # Example
//!
//! Convert Russian text from IBM866 (DOS) to windows-1251. A
//! [`Chain`](crate::Chain) of two adapters does it: the decoder
//! converts IBM866 to UTF-8, and the encoder converts UTF-8 to
//! windows-1251.
//!
//! ```
//! # #[cfg(feature = "alloc")]
//! # {
//! use encoding_rs::{IBM866, WINDOWS_1251};
//! use rust_codecs_core::encoding_rs::{ErrorMode, FromUtf8AsCodec, ToUtf8AsCodec};
//! use rust_codecs_core::sources_and_sinks::slice::SliceSource;
//! use rust_codecs_core::sources_and_sinks::vec::VecSink;
//! use rust_codecs_core::{stream_to_stream, Chain};
//!
//! // "Привет, мир!" ("Hello, world!") in IBM866.
//! let ibm866 = b"\x8F\xE0\xA8\xA2\xA5\xE2, \xAC\xA8\xE0!";
//!
//! let chain = Chain::new(
//!     ToUtf8AsCodec::new(IBM866.new_decoder(), ErrorMode::Fatal),
//!     FromUtf8AsCodec::new(WINDOWS_1251.new_encoder(), ErrorMode::Fatal),
//!     vec![0u8; 4096],
//! )
//! .unwrap();
//!
//! let mut source = SliceSource::new(ibm866);
//! let mut sink = VecSink::default();
//! stream_to_stream(&mut source, chain, &mut sink).unwrap();
//!
//! // "Привет, мир!" in windows-1251.
//! assert_eq!(sink.into_inner(), b"\xCF\xF0\xE8\xE2\xE5\xF2, \xEC\xE8\xF0!");
//! # }
//! ```

use ::encoding_rs::{CoderResult, Decoder, DecoderResult, Encoder, EncoderResult, Encoding};

#[cfg(test)]
use crate::atomic_unit_carry::error;
use crate::atomic_unit_carry::{
    split_utf8, AtomicUnitCarry, Tail, UnitAlignedCodec, UnitAlignedProgress,
};
use crate::{Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress};

// The adapters are codecs with atomic units. An input unit is the byte
// sequence of one character. An output unit is the bytes that the
// `encoding_rs` decoder or encoder writes as a whole: a character, a
// numeric character reference, or an escape sequence. The adapters use
// `AtomicUnitCarry` to accept input and output that are split at any
// byte. See `crate::atomic_unit_carry` for how it works.
//
// - The encoder adapter keeps an incomplete UTF-8 character as the
//   partial unit of the carry.
// - The decoder adapter keeps no partial unit. The `encoding_rs`
//   decoder keeps it itself.

// ----
// Error modes and subcodes
// ----

// ----
// Error modes and subcodes
// ----

/// What the adapter does with input that the inner codec cannot convert.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorMode {
    /// Replace the input and continue.
    ///
    /// A decoder writes U+FFFD REPLACEMENT CHARACTER for each malformed
    /// byte sequence. An encoder writes an HTML numeric character
    /// reference, such as `&#8364;`, for each unmappable character.
    /// This is the behavior of the WHATWG Encoding Standard.
    Replace,
    /// Stop with an error.
    ///
    /// A decoder fails with [`ErrorKind::CorruptStream`]. An encoder
    /// fails with [`ErrorKind::Unsupported`].
    Fatal,
}

/// The decoder found a malformed byte sequence. Only in
/// [`ErrorMode::Fatal`].
pub const SUBCODE_MALFORMED: usize = 1;
/// The encoder found a character that the encoding cannot represent.
/// Only in [`ErrorMode::Fatal`].
pub const SUBCODE_UNMAPPABLE: usize = 2;
/// The input of the encoder is not valid UTF-8.
pub const SUBCODE_INVALID_UTF8: usize = 3;
/// The input of the encoder ended in the middle of a UTF-8 character.
pub const SUBCODE_INCOMPLETE_UTF8: usize = 4;

// ----
// Carry sizes
// ----

/// The size of the staging buffer.
///
/// If an output unit does not fit into `output`, the carry writes it
/// into the staging buffer first. One step of the inner codec must fit
/// into this buffer.
///
/// The worst case is an encoder in [`ErrorMode::Replace`]: it needs
/// room for a numeric character reference (10 bytes) and a character
/// (4 bytes for GB18030), and ISO-2022-JP adds an escape sequence
/// (3 bytes). That is 17 bytes. The size has room to spare.
const STAGING_LEN: usize = 48;

/// The longest UTF-8 character, in bytes. The partial unit is an
/// incomplete UTF-8 character, so it always fits.
const MAX_UTF8_CHAR_LEN: usize = 4;

/// The carry of an adapter.
type Carry<C> = AtomicUnitCarry<C, MAX_UTF8_CHAR_LEN, STAGING_LEN>;

// ----
// Decoder
// ----

/// An `encoding_rs::Decoder` with its error mode.
#[derive(Debug)]
struct ToUtf8Inner {
    decoder: Decoder,
    mode: ErrorMode,
    had_replacements: bool,
}

impl ToUtf8Inner {
    /// Call the decoder once. `last` marks the end of the stream.
    fn decode(
        &mut self,
        src: &[u8],
        dst: &mut [u8],
        last: bool,
    ) -> Result<UnitAlignedProgress, Error> {
        match self.mode {
            ErrorMode::Replace => {
                let (result, read, written, replaced) = self.decoder.decode_to_utf8(src, dst, last);
                self.had_replacements |= replaced;
                match result {
                    CoderResult::InputEmpty => Ok(UnitAlignedProgress::InputConsumed { written }),
                    CoderResult::OutputFull => Ok(UnitAlignedProgress::NextDoesNotFit {
                        consumed: read,
                        written,
                    }),
                }
            }
            ErrorMode::Fatal => {
                let (result, read, written) = self
                    .decoder
                    .decode_to_utf8_without_replacement(src, dst, last);
                match result {
                    DecoderResult::InputEmpty => Ok(UnitAlignedProgress::InputConsumed { written }),
                    DecoderResult::OutputFull => Ok(UnitAlignedProgress::NextDoesNotFit {
                        consumed: read,
                        written,
                    }),
                    DecoderResult::Malformed(_, _) => Err(Error {
                        kind: ErrorKind::CorruptStream,
                        codec_subcode: SUBCODE_MALFORMED,
                        consumed: read,
                        written,
                    }),
                }
            }
        }
    }
}

impl UnitAlignedCodec for ToUtf8Inner {
    type Input = [u8];

    // `split` gives no `Invalid` tail. The decoder reports malformed
    // input itself.
    const SUBCODE_INVALID: usize = SUBCODE_MALFORMED;

    /// A decoder reads any bytes. It keeps a partial unit itself.
    fn split<'a>(&self, bytes: &'a [u8]) -> (&'a [u8], Tail<'a>) {
        (bytes, Tail::Empty)
    }

    fn step(&mut self, src: &[u8], dst: &mut [u8]) -> Result<UnitAlignedProgress, Error> {
        self.decode(src, dst, false)
    }

    /// The carry keeps no partial unit for a decoder, so `partial` is
    /// empty. The decoder fails on its own partial unit.
    fn end(&mut self, partial: &[u8], dst: &mut [u8]) -> Result<UnitAlignedProgress, Error> {
        self.decode(partial, dst, true)
    }
}

/// An `encoding_rs::Decoder` as a [`Codec`].
///
/// The input is bytes in the encoding of the decoder. The output is
/// UTF-8.
///
/// ```
/// # use rust_codecs_core::encoding_rs::{ToUtf8AsCodec, ErrorMode};
/// let codec = ToUtf8AsCodec::new(
///     encoding_rs::SHIFT_JIS.new_decoder_with_bom_removal(),
///     ErrorMode::Replace,
/// );
/// ```
///
/// # Errors
///
/// The adapter reports an error after it writes the output from before
/// the error. If `output` becomes full first, the call reports
/// `OutputFilled`, and a later call reports the error with `consumed` 0.
///
/// The adapter reports these errors:
///
/// - In [`ErrorMode::Fatal`], a malformed byte sequence:
///   [`ErrorKind::CorruptStream`] with the subcode
///   [`SUBCODE_MALFORMED`]. The `consumed` field counts the bytes up to
///   the end of the malformed sequence. It can also count a few bytes
///   after the sequence, because the decoder already read them. The
///   next `process` call works with the input after `consumed`.
/// - In [`ErrorMode::Fatal`], the input ends in the middle of a
///   sequence: `finish` fails with [`ErrorKind::CorruptStream`] and the
///   subcode [`SUBCODE_MALFORMED`].
/// - After `finish` ends the stream of the inner decoder, `process` and
///   `flush` fail with [`ErrorKind::ContractViolation`]. `encoding_rs`
///   panics if a decoder is used after the end of its stream, and this
///   error prevents that.
#[derive(Debug)]
pub struct ToUtf8AsCodec(Carry<ToUtf8Inner>);

impl ToUtf8AsCodec {
    /// A decoder adapter for `inner`.
    pub fn new(inner: Decoder, mode: ErrorMode) -> Self {
        Self(Carry::new(ToUtf8Inner {
            decoder: inner,
            mode,
            had_replacements: false,
        }))
    }

    /// The inner decoder.
    pub fn get_ref(&self) -> &Decoder {
        &self.0.get_ref().decoder
    }

    // `ToUtf8AsCodec` and `FromUtf8AsCodec` have no `get_mut` method. Do
    // not add one. Each `&mut` method of `encoding_rs::Decoder` and
    // `encoding_rs::Encoder` decodes or encodes. If outside code calls
    // such a method, the state of the adapter becomes wrong: the staged
    // bytes, the partial unit and the phase. No check finds this error.

    /// The inner decoder, by value. The adapter loses the output that it
    /// did not write yet.
    pub fn into_inner(self) -> Decoder {
        self.0.into_inner().decoder
    }

    /// The encoding of the decoder. BOM sniffing can change it after
    /// the first bytes of input.
    pub fn encoding(&self) -> &'static Encoding {
        self.0.get_ref().decoder.encoding()
    }

    /// The error mode.
    pub fn mode(&self) -> ErrorMode {
        self.0.get_ref().mode
    }

    /// Whether the decoder wrote U+FFFD for malformed input. Only in
    /// [`ErrorMode::Replace`]. The value stays until
    /// [`clear_had_replacements`](Self::clear_had_replacements).
    pub fn had_replacements(&self) -> bool {
        self.0.get_ref().had_replacements
    }

    /// Reset [`had_replacements`](Self::had_replacements) to `false`.
    pub fn clear_had_replacements(&mut self) {
        self.0.get_mut().had_replacements = false;
    }
}

impl DrainCodec for ToUtf8AsCodec {
    /// Write the output that did not fit into an earlier `output`. A
    /// partial character stays in the inner decoder.
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.flush(output)
    }

    /// Write the output that did not fit into an earlier `output`, and
    /// end the stream of the inner decoder.
    ///
    /// Afterwards, `process` and `flush` fail with
    /// [`ErrorKind::ContractViolation`].
    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.finish(output)
    }
}

impl Codec for ToUtf8AsCodec {
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        self.0.process(input, output)
    }
}

// ----
// Encoder
// ----

/// An `encoding_rs::Encoder` with its error mode.
#[derive(Debug)]
struct FromUtf8Inner {
    encoder: Encoder,
    mode: ErrorMode,
    had_unmappables: bool,
    /// The character of the last unmappable error.
    unmappable: Option<char>,
}

impl FromUtf8Inner {
    /// Call the encoder once. `last` marks the end of the stream.
    fn encode(
        &mut self,
        src: &str,
        dst: &mut [u8],
        last: bool,
    ) -> Result<UnitAlignedProgress, Error> {
        match self.mode {
            ErrorMode::Replace => {
                let (result, read, written, replaced) =
                    self.encoder.encode_from_utf8(src, dst, last);
                self.had_unmappables |= replaced;
                match result {
                    CoderResult::InputEmpty => Ok(UnitAlignedProgress::InputConsumed { written }),
                    CoderResult::OutputFull => Ok(UnitAlignedProgress::NextDoesNotFit {
                        consumed: read,
                        written,
                    }),
                }
            }
            ErrorMode::Fatal => {
                let (result, read, written) = self
                    .encoder
                    .encode_from_utf8_without_replacement(src, dst, last);
                match result {
                    EncoderResult::InputEmpty => Ok(UnitAlignedProgress::InputConsumed { written }),
                    EncoderResult::OutputFull => Ok(UnitAlignedProgress::NextDoesNotFit {
                        consumed: read,
                        written,
                    }),
                    EncoderResult::Unmappable(c) => {
                        self.unmappable = Some(c);
                        Err(Error {
                            kind: ErrorKind::Unsupported,
                            codec_subcode: SUBCODE_UNMAPPABLE,
                            consumed: read,
                            written,
                        })
                    }
                }
            }
        }
    }
}

impl UnitAlignedCodec for FromUtf8Inner {
    type Input = str;

    const SUBCODE_INVALID: usize = SUBCODE_INVALID_UTF8;

    fn split<'a>(&self, bytes: &'a [u8]) -> (&'a str, Tail<'a>) {
        split_utf8(bytes)
    }

    fn step(&mut self, src: &str, dst: &mut [u8]) -> Result<UnitAlignedProgress, Error> {
        self.encode(src, dst, false)
    }

    /// Fail on an incomplete character, and do not call the encoder.
    /// The next `finish` call ends the stream of the encoder.
    fn end(&mut self, partial: &[u8], dst: &mut [u8]) -> Result<UnitAlignedProgress, Error> {
        if !partial.is_empty() {
            return Err(Error {
                kind: ErrorKind::CorruptStream,
                codec_subcode: SUBCODE_INCOMPLETE_UTF8,
                consumed: 0,
                written: 0,
            });
        }
        self.encode("", dst, true)
    }
}

/// An `encoding_rs::Encoder` as a [`Codec`].
///
/// The input is UTF-8. The output is bytes in the encoding of the
/// encoder.
///
/// ```
/// # use rust_codecs_core::encoding_rs::{FromUtf8AsCodec, ErrorMode};
/// let codec = FromUtf8AsCodec::new(
///     encoding_rs::SHIFT_JIS.new_encoder(),
///     ErrorMode::Fatal,
/// );
/// ```
///
/// # Errors
///
/// The adapter reports an error after it writes the output from before
/// the error. If `output` becomes full first, the call reports
/// `OutputFilled`, and a later call reports the error with `consumed` 0.
///
/// The adapter reports these errors:
///
/// - The input is not valid UTF-8: [`ErrorKind::CorruptStream`] with
///   the subcode [`SUBCODE_INVALID_UTF8`]. The `consumed` field counts
///   the invalid bytes. The next `process` call works with the input
///   after `consumed`. This error does not depend on the mode.
/// - The input ends in the middle of a character: `finish` fails with
///   [`ErrorKind::CorruptStream`] and the subcode
///   [`SUBCODE_INCOMPLETE_UTF8`]. The adapter drops the incomplete
///   character, and the next `finish` call ends the stream.
/// - In [`ErrorMode::Fatal`], an unmappable character:
///   [`ErrorKind::Unsupported`] with the subcode [`SUBCODE_UNMAPPABLE`].
///   The `consumed` field counts the character. Call
///   [`unmappable`](Self::unmappable) to get it. The next `process`
///   call works with the input after `consumed`.
/// - After `finish` ends the stream of the inner encoder, `process` and
///   `flush` fail with [`ErrorKind::ContractViolation`]. `encoding_rs`
///   panics if an encoder is used after the end of its stream, and this
///   error prevents that.
#[derive(Debug)]
pub struct FromUtf8AsCodec(Carry<FromUtf8Inner>);

impl FromUtf8AsCodec {
    /// An encoder adapter for `inner`.
    pub fn new(inner: Encoder, mode: ErrorMode) -> Self {
        Self(Carry::new(FromUtf8Inner {
            encoder: inner,
            mode,
            had_unmappables: false,
            unmappable: None,
        }))
    }

    /// The inner encoder.
    pub fn get_ref(&self) -> &Encoder {
        &self.0.get_ref().encoder
    }

    // Do not add `get_mut`. See the comment in `ToUtf8AsCodec`.

    /// The inner encoder, by value. The adapter loses the output that it
    /// did not write yet, and a partial character.
    pub fn into_inner(self) -> Encoder {
        self.0.into_inner().encoder
    }

    /// The encoding of the encoder.
    pub fn encoding(&self) -> &'static Encoding {
        self.0.get_ref().encoder.encoding()
    }

    /// The error mode.
    pub fn mode(&self) -> ErrorMode {
        self.0.get_ref().mode
    }

    /// Whether the encoder wrote a numeric character reference for an
    /// unmappable character. Only in [`ErrorMode::Replace`]. The value
    /// stays until [`clear_had_unmappables`](Self::clear_had_unmappables).
    pub fn had_unmappables(&self) -> bool {
        self.0.get_ref().had_unmappables
    }

    /// Reset [`had_unmappables`](Self::had_unmappables) to `false`.
    pub fn clear_had_unmappables(&mut self) {
        self.0.get_mut().had_unmappables = false;
    }

    /// The character of the last unmappable error. Only in
    /// [`ErrorMode::Fatal`]. The value stays until the next unmappable
    /// error or [`clear_unmappable`](Self::clear_unmappable).
    pub fn unmappable(&self) -> Option<char> {
        self.0.get_ref().unmappable
    }

    /// Reset [`unmappable`](Self::unmappable) to `None`.
    pub fn clear_unmappable(&mut self) {
        self.0.get_mut().unmappable = None;
    }
}

impl DrainCodec for FromUtf8AsCodec {
    /// Write the output that did not fit into an earlier `output`. A
    /// partial character stays: only more input completes it.
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.flush(output)
    }

    /// Write the output that did not fit into an earlier `output`, and
    /// end the stream of the inner encoder.
    ///
    /// Afterwards, `process` and `flush` fail with
    /// [`ErrorKind::ContractViolation`].
    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.finish(output)
    }
}

impl Codec for FromUtf8AsCodec {
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        self.0.process(input, output)
    }
}

// ----
// Tests
// ----

#[cfg(all(test, feature = "alloc"))]
mod tests {
    use alloc::string::String;
    use alloc::vec::Vec;
    use core::num::NonZeroUsize;

    use ::encoding_rs::{BIG5, EUC_JP, EUC_KR, GB18030, ISO_2022_JP, SHIFT_JIS, UTF_8};

    use super::*;
    use crate::sources_and_sinks::vec::VecSink;
    use crate::stream_to_stream;
    use crate::test_support::{OneByteAtATimeSink, SplitSource};

    const TEXT: &str = "Hello, 日本語のテキスト, 中文, 한국어, ascii again. ";

    /// The chunk sizes for the input and for the output.
    const CHUNK_SIZES: [usize; 5] = [1, 2, 3, 7, 4096];

    /// Run `codec` over `input` with `stream_to_stream`. The source
    /// gives at most `in_chunk` bytes at a time. The sink offers at most
    /// `out_chunk` bytes at a time.
    fn run(codec: &mut dyn Codec, input: &[u8], in_chunk: usize, out_chunk: usize) -> Vec<u8> {
        let mut source = SplitSource {
            bytes: input,
            pos: 0,
            chunk_size: in_chunk,
        };
        if out_chunk == 1 {
            let mut sink = OneByteAtATimeSink::new();
            stream_to_stream(&mut source, codec, &mut sink).unwrap();
            return sink.bytes;
        }
        let mut sink = VecSink::with_max_window(Vec::new(), NonZeroUsize::new(out_chunk).unwrap());
        stream_to_stream(&mut source, codec, &mut sink).unwrap();
        sink.into_inner()
    }

    fn text(repeat: usize) -> String {
        TEXT.repeat(repeat)
    }

    const GRUESS_LATIN1: &[u8] = b"gr\xFC\xDF";
    const GRUESS_UTF8: &[u8] = b"gr\xC3\xBC\xC3\x9F";

    #[test]
    fn sanity_decode_latin1_to_utf8() {
        let mut dec = ToUtf8AsCodec::new(
            Encoding::for_label(b"latin1").unwrap().new_decoder(),
            ErrorMode::Fatal,
        );
        const OUT_LEN: usize = GRUESS_UTF8.len();
        let mut out = [0u8; 16];
        let progress = dec.process(GRUESS_LATIN1, &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: OUT_LEN });
        let progress = dec.finish(&mut out[OUT_LEN..]).unwrap();
        assert_eq!(progress, DrainProgress::Done { written: 0 });
        assert_eq!(&out[..OUT_LEN], GRUESS_UTF8);
    }

    #[test]
    fn sanity_encode_utf8_to_latin1() {
        let mut enc = FromUtf8AsCodec::new(
            Encoding::for_label(b"latin1").unwrap().new_encoder(),
            ErrorMode::Fatal,
        );
        const OUT_LEN: usize = GRUESS_LATIN1.len();
        let mut out = [0u8; 16];
        let progress = enc.process(GRUESS_UTF8, &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: OUT_LEN });
        let progress = enc.finish(&mut out[OUT_LEN..]).unwrap();
        assert_eq!(progress, DrainProgress::Done { written: 0 });
        assert_eq!(&out[..OUT_LEN], GRUESS_LATIN1);
    }

    #[test]
    fn sanity_encoder_rejects_input_that_is_not_utf8() {
        // Latin-1 bytes are not valid UTF-8: 0xFC is not followed by
        // continuation bytes.
        let mut enc = FromUtf8AsCodec::new(
            Encoding::for_label(b"latin1").unwrap().new_encoder(),
            ErrorMode::Fatal,
        );
        let mut out = [0u8; 16];
        let e = enc.process(GRUESS_LATIN1, &mut out).unwrap_err();
        assert_eq!(
            e,
            error(ErrorKind::CorruptStream, SUBCODE_INVALID_UTF8, 3, 2)
        );
        assert_eq!(&out[..2], b"gr");
    }

    #[test]
    fn decode_matches_one_shot_decode() {
        let text = text(50);
        for encoding in [SHIFT_JIS, EUC_JP, ISO_2022_JP, GB18030, BIG5, EUC_KR, UTF_8] {
            let (bytes, _, _) = encoding.encode(&text);
            let (expected, _) = encoding.decode_without_bom_handling(&bytes);
            for in_chunk in CHUNK_SIZES {
                for out_chunk in CHUNK_SIZES {
                    let mut codec = ToUtf8AsCodec::new(
                        encoding.new_decoder_without_bom_handling(),
                        ErrorMode::Replace,
                    );
                    let output = run(&mut codec, &bytes, in_chunk, out_chunk);
                    assert_eq!(
                        output,
                        expected.as_bytes(),
                        "{} in {in_chunk} out {out_chunk}",
                        encoding.name()
                    );
                    assert!(!codec.had_replacements());
                }
            }
        }
    }

    #[test]
    fn encode_matches_one_shot_encode() {
        let text = text(50);
        for encoding in [
            SHIFT_JIS,
            EUC_JP,
            ISO_2022_JP,
            GB18030,
            BIG5,
            EUC_KR,
            Encoding::for_label(b"latin1").unwrap(),
        ] {
            let (expected, _, _) = encoding.encode(&text);
            for in_chunk in CHUNK_SIZES {
                for out_chunk in CHUNK_SIZES {
                    let mut codec =
                        FromUtf8AsCodec::new(encoding.new_encoder(), ErrorMode::Replace);
                    let output = run(&mut codec, text.as_bytes(), in_chunk, out_chunk);
                    assert_eq!(
                        output,
                        &expected[..],
                        "{} in {in_chunk} out {out_chunk}",
                        encoding.name()
                    );
                }
            }
        }
    }

    #[test]
    fn replace_mode_reports_replacements() {
        let mut dec =
            ToUtf8AsCodec::new(UTF_8.new_decoder_without_bom_handling(), ErrorMode::Replace);
        assert_eq!(run(&mut dec, b"a\xFFb", 1, 1), "a\u{FFFD}b".as_bytes());
        assert!(dec.had_replacements());

        let mut enc = FromUtf8AsCodec::new(
            Encoding::for_label(b"latin1").unwrap().new_encoder(),
            ErrorMode::Replace,
        );
        assert_eq!(run(&mut enc, "a日b".as_bytes(), 1, 1), b"a&#26085;b");
        assert!(enc.had_unmappables());
    }

    #[test]
    fn fatal_decoder_reports_malformed_input() {
        let mut dec =
            ToUtf8AsCodec::new(UTF_8.new_decoder_without_bom_handling(), ErrorMode::Fatal);
        let mut out = [0u8; 64];
        let input = b"ab\xFFcd";
        let e = dec.process(input, &mut out).unwrap_err();
        assert_eq!(e, error(ErrorKind::CorruptStream, SUBCODE_MALFORMED, 3, 2));
        assert_eq!(&out[..2], b"ab");

        // Continue after the error.
        let progress = dec.process(&input[e.consumed..], &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 2 });
        assert_eq!(&out[..2], b"cd");
    }

    #[test]
    fn fatal_decoder_rejects_a_truncated_sequence_at_finish() {
        let mut dec =
            ToUtf8AsCodec::new(UTF_8.new_decoder_without_bom_handling(), ErrorMode::Fatal);
        let mut out = [0u8; 16];
        // 0xE6 starts a 3-byte sequence.
        assert_eq!(
            dec.process(b"a\xE6", &mut out),
            Ok(Progress::InputConsumed { written: 1 })
        );
        assert_eq!(
            dec.finish(&mut out),
            Err(error(ErrorKind::CorruptStream, SUBCODE_MALFORMED, 0, 0))
        );
    }

    #[test]
    fn fatal_encoder_reports_the_unmappable_character() {
        let mut enc = FromUtf8AsCodec::new(
            Encoding::for_label(b"latin1").unwrap().new_encoder(),
            ErrorMode::Fatal,
        );
        let mut out = [0u8; 64];
        let input = "ab日cd".as_bytes();
        let e = enc.process(input, &mut out).unwrap_err();
        assert_eq!(e.kind, ErrorKind::Unsupported);
        assert_eq!(e.codec_subcode, SUBCODE_UNMAPPABLE);
        assert_eq!(e.consumed, 5);
        assert_eq!(&out[..e.written], b"ab");
        assert_eq!(enc.unmappable(), Some('日'));

        let progress = enc.process(&input[e.consumed..], &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 2 });
        assert_eq!(&out[..2], b"cd");
        assert_eq!(enc.unmappable(), Some('日'));
    }

    #[test]
    fn fatal_encoder_reports_an_unmappable_split_character() {
        let mut enc = FromUtf8AsCodec::new(
            Encoding::for_label(b"latin1").unwrap().new_encoder(),
            ErrorMode::Fatal,
        );
        let mut out = [0u8; 64];
        let input = "a日".as_bytes();
        assert_eq!(
            enc.process(&input[..2], &mut out),
            Ok(Progress::InputConsumed { written: 1 })
        );
        let e = enc.process(&input[2..], &mut out).unwrap_err();
        assert_eq!(e.kind, ErrorKind::Unsupported);
        assert_eq!(e.consumed, 2);
        assert_eq!(enc.unmappable(), Some('日'));
    }

    #[test]
    fn decoder_reports_an_error_after_the_output_before_it() {
        let mut dec =
            ToUtf8AsCodec::new(UTF_8.new_decoder_without_bom_handling(), ErrorMode::Fatal);
        // "ü" is 0xC3 0xBC, and 0xFF is malformed. "ü" does not fit into
        // the output, so it goes into the staging buffer, and then the
        // decoder fails.
        let mut out = [0u8; 1];
        assert_eq!(
            dec.process(b"\xC3\xBC\xFF", &mut out),
            Ok(Progress::OutputFilled { consumed: 3 })
        );
        assert_eq!(out[0], 0xC3);

        let mut out = [0u8; 16];
        assert_eq!(
            dec.process(&[], &mut out),
            Err(error(ErrorKind::CorruptStream, SUBCODE_MALFORMED, 0, 1))
        );
        assert_eq!(out[0], 0xBC);
    }

    #[test]
    fn encoder_reports_an_unmappable_character_after_the_output_before_it() {
        let mut enc = FromUtf8AsCodec::new(SHIFT_JIS.new_encoder(), ErrorMode::Fatal);
        // "日" is 0x93 0xFA in Shift_JIS, and "€" is unmappable. "日" does
        // not fit into the output, so it goes into the staging buffer, and
        // then the encoder fails.
        let mut out = [0u8; 1];
        assert_eq!(
            enc.process("日€".as_bytes(), &mut out),
            Ok(Progress::OutputFilled { consumed: 6 })
        );
        assert_eq!(out[0], 0x93);

        let mut out = [0u8; 16];
        assert_eq!(
            enc.flush(&mut out),
            Err(error(ErrorKind::Unsupported, SUBCODE_UNMAPPABLE, 0, 1))
        );
        assert_eq!(out[0], 0xFA);
        assert_eq!(enc.unmappable(), Some('€'));
    }

    #[test]
    fn encoder_rejects_invalid_utf8_in_a_partial_character() {
        let mut enc = FromUtf8AsCodec::new(
            Encoding::for_label(b"latin1").unwrap().new_encoder(),
            ErrorMode::Fatal,
        );
        let mut out = [0u8; 64];
        assert_eq!(
            enc.process(b"a\xE6", &mut out),
            Ok(Progress::InputConsumed { written: 1 })
        );
        let e = enc.process(b"\x97x", &mut out).unwrap_err();
        assert_eq!(e.kind, ErrorKind::CorruptStream);
        assert_eq!(e.codec_subcode, SUBCODE_INVALID_UTF8);
        assert_eq!(e.consumed, 1);
        assert_eq!(e.written, 0);
    }

    #[test]
    fn encoder_continues_after_invalid_utf8() {
        let mut enc = FromUtf8AsCodec::new(SHIFT_JIS.new_encoder(), ErrorMode::Fatal);
        let mut out = [0u8; 64];
        let input = b"ab\xFFcd";
        assert_eq!(
            enc.process(input, &mut out),
            Err(error(ErrorKind::CorruptStream, SUBCODE_INVALID_UTF8, 3, 2))
        );
        assert_eq!(&out[..2], b"ab");
        assert_eq!(
            enc.process(&input[3..], &mut out),
            Ok(Progress::InputConsumed { written: 2 })
        );
        assert_eq!(&out[..2], b"cd");
    }

    #[test]
    fn encoder_drops_an_incomplete_character_at_finish() {
        let mut enc = FromUtf8AsCodec::new(
            Encoding::for_label(b"latin1").unwrap().new_encoder(),
            ErrorMode::Replace,
        );
        let mut out = [0u8; 64];
        assert_eq!(
            enc.process(b"\xE6", &mut out),
            Ok(Progress::InputConsumed { written: 0 })
        );
        assert_eq!(
            enc.finish(&mut out),
            Err(error(
                ErrorKind::CorruptStream,
                SUBCODE_INCOMPLETE_UTF8,
                0,
                0,
            ))
        );
        assert_eq!(enc.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));
    }

    #[test]
    fn finish_can_write_output() {
        // Test the case in which `finish` has output to write. After
        // Japanese text, the ISO-2022-JP encoder writes ESC ( B at the
        // end of the stream to go back to ASCII. A 1-byte output makes
        // `finish` write these 3 bytes over several calls.
        let mut enc = FromUtf8AsCodec::new(ISO_2022_JP.new_encoder(), ErrorMode::Fatal);
        let (expected, _, _) = ISO_2022_JP.encode("日");
        assert!(expected.ends_with(b"\x1B(B"));
        assert_eq!(run(&mut enc, "日".as_bytes(), 1, 1), &expected[..]);
    }

    #[test]
    fn calls_after_finish_do_not_reach_the_inner_codec() {
        let after_finish = error(
            ErrorKind::ContractViolation,
            Error::SUBCODE_AFTER_FINISH,
            0,
            0,
        );
        let mut out = [0u8; 16];

        let mut dec = ToUtf8AsCodec::new(
            Encoding::for_label(b"latin1").unwrap().new_decoder(),
            ErrorMode::Replace,
        );
        assert_eq!(dec.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));
        assert_eq!(dec.process(b"x", &mut out), Err(after_finish));
        assert_eq!(dec.flush(&mut out), Err(after_finish));
        assert_eq!(dec.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));

        let mut enc = FromUtf8AsCodec::new(
            Encoding::for_label(b"latin1").unwrap().new_encoder(),
            ErrorMode::Replace,
        );
        assert_eq!(enc.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));
        assert_eq!(enc.process(b"x", &mut out), Err(after_finish));
        assert_eq!(enc.flush(&mut out), Err(after_finish));
        assert_eq!(enc.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));
    }
}
