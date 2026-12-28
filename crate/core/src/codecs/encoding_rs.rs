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
use crate::unit_codec_base::error;
use crate::unit_codec_base::{
    utf8_start, StagedProgress, StepProgress, UnitAlignedInner, UnitCodecBase, Utf8Start,
};
use crate::{
    BoundaryAwareCodecAsCodec, Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress,
};

// The adapters are codecs with atomic units. An input unit is the byte
// sequence of one character. An output unit is the bytes that the
// `encoding_rs` decoder or encoder writes as a whole: a character, a
// numeric character reference, or an escape sequence. The adapters use
// `UnitCodecBase` to accept input and output that are split at any
// byte. See `crate::unit_codec_base` for how it works.
//
// - The encoder adapter keeps an incomplete UTF-8 character as staged
//   input of the base.
// - The `encoding_rs` decoder keeps its partial unit itself. The
//   base keeps one byte for the decoder adapter only when the next
//   output of the decoder does not fit into the output.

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
// Buffer sizes
// ----

/// The size of the staging buffer.
///
/// If an output unit does not fit into `output`, the base writes it
/// into the staging buffer first. One step of the inner codec must fit
/// into this buffer.
///
/// The worst case is an encoder in [`ErrorMode::Replace`]: it needs
/// room for a numeric character reference (10 bytes) and a character
/// (4 bytes for GB18030), and ISO-2022-JP adds an escape sequence
/// (3 bytes). That is 17 bytes. The size has room to spare.
const STAGING_LEN: usize = 48;

/// The longest UTF-8 character, in bytes. The staged input is one UTF-8
/// character or a part of it, so it always fits.
const MAX_UTF8_CHAR_LEN: usize = 4;

/// The base of an adapter.
type Base<C> = BoundaryAwareCodecAsCodec<UnitCodecBase<C, MAX_UTF8_CHAR_LEN, STAGING_LEN>>;

/// The result of one call of an `encoding_rs` decoder or encoder.
struct Coded {
    read: usize,
    written: usize,
    /// The next output does not fit into the rest of the output.
    output_full: bool,
}

/// The final output of the inner codec did not fit into the staging
/// buffer. This is a bug: [`STAGING_LEN`] is too small.
fn final_output_too_long() -> Error {
    Error {
        kind: ErrorKind::ContractViolation,
        codec_subcode: 0,
        consumed: 0,
        written: 0,
    }
}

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
    fn decode(&mut self, src: &[u8], dst: &mut [u8], last: bool) -> Result<Coded, Error> {
        match self.mode {
            ErrorMode::Replace => {
                let (result, read, written, replaced) = self.decoder.decode_to_utf8(src, dst, last);
                self.had_replacements |= replaced;
                let output_full = match result {
                    CoderResult::InputEmpty => false,
                    CoderResult::OutputFull => true,
                };
                Ok(Coded {
                    read,
                    written,
                    output_full,
                })
            }
            ErrorMode::Fatal => {
                let (result, read, written) = self
                    .decoder
                    .decode_to_utf8_without_replacement(src, dst, last);
                match result {
                    DecoderResult::InputEmpty => Ok(Coded {
                        read,
                        written,
                        output_full: false,
                    }),
                    DecoderResult::OutputFull => Ok(Coded {
                        read,
                        written,
                        output_full: true,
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

impl UnitAlignedInner for ToUtf8Inner {
    /// The decoder reads any bytes, and keeps its partial unit itself.
    /// Thus it does not know where its units end. When its next output
    /// does not fit, it defers one byte.
    fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error> {
        let coded = self.decode(input, output, false)?;
        let deferred = usize::from(coded.output_full && coded.read < input.len());
        Ok(StepProgress::Converted {
            consumed: coded.read,
            written: coded.written,
            deferred,
        })
    }

    /// `staged` is one byte.
    fn step_staged(&mut self, staged: &[u8], output: &mut [u8]) -> Result<StagedProgress, Error> {
        let coded = self.decode(staged, output, false)?;
        Ok(StagedProgress::Done {
            consumed: coded.read,
            written: coded.written,
        })
    }

    /// The slow path converts all staged input, so `partial` is empty.
    /// The decoder fails on its own partial unit.
    fn end(&mut self, partial: &[u8], output: &mut [u8]) -> Result<usize, Error> {
        let coded = self.decode(partial, output, true)?;
        if coded.output_full {
            return Err(final_output_too_long());
        }
        Ok(coded.written)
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
pub struct ToUtf8AsCodec(Base<ToUtf8Inner>);

impl ToUtf8AsCodec {
    /// A decoder adapter for `inner`.
    pub fn new(inner: Decoder, mode: ErrorMode) -> Self {
        Self(Base::new(UnitCodecBase::new(ToUtf8Inner {
            decoder: inner,
            mode,
            had_replacements: false,
        })))
    }

    /// The inner decoder.
    pub fn get_ref(&self) -> &Decoder {
        &self.0.get_ref().get_ref().decoder
    }

    // `ToUtf8AsCodec` and `FromUtf8AsCodec` have no `get_mut` method. Do
    // not add one. Each `&mut` method of `encoding_rs::Decoder` and
    // `encoding_rs::Encoder` decodes or encodes. If outside code calls
    // such a method, the state of the adapter becomes wrong: the staged
    // bytes, the staged input and the phase. No check finds this error.

    /// The inner decoder, by value. The adapter loses the output that it
    /// did not write yet.
    pub fn into_inner(self) -> Decoder {
        self.0.into_inner().into_inner().decoder
    }

    /// The encoding of the decoder. BOM sniffing can change it after
    /// the first bytes of input.
    pub fn encoding(&self) -> &'static Encoding {
        self.0.get_ref().get_ref().decoder.encoding()
    }

    /// The error mode.
    pub fn mode(&self) -> ErrorMode {
        self.0.get_ref().get_ref().mode
    }

    /// Whether the decoder wrote U+FFFD for malformed input. Only in
    /// [`ErrorMode::Replace`]. The value stays until
    /// [`clear_had_replacements`](Self::clear_had_replacements).
    pub fn had_replacements(&self) -> bool {
        self.0.get_ref().get_ref().had_replacements
    }

    /// Reset [`had_replacements`](Self::had_replacements) to `false`.
    pub fn clear_had_replacements(&mut self) {
        self.0.get_mut().get_mut().had_replacements = false;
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
    fn encode(&mut self, src: &str, dst: &mut [u8], last: bool) -> Result<Coded, Error> {
        match self.mode {
            ErrorMode::Replace => {
                let (result, read, written, replaced) =
                    self.encoder.encode_from_utf8(src, dst, last);
                self.had_unmappables |= replaced;
                let output_full = match result {
                    CoderResult::InputEmpty => false,
                    CoderResult::OutputFull => true,
                };
                Ok(Coded {
                    read,
                    written,
                    output_full,
                })
            }
            ErrorMode::Fatal => {
                let (result, read, written) = self
                    .encoder
                    .encode_from_utf8_without_replacement(src, dst, last);
                match result {
                    EncoderResult::InputEmpty => Ok(Coded {
                        read,
                        written,
                        output_full: false,
                    }),
                    EncoderResult::OutputFull => Ok(Coded {
                        read,
                        written,
                        output_full: true,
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

impl FromUtf8Inner {
    fn invalid(consumed: usize) -> Error {
        Error {
            kind: ErrorKind::CorruptStream,
            codec_subcode: SUBCODE_INVALID_UTF8,
            consumed,
            written: 0,
        }
    }
}

impl UnitAlignedInner for FromUtf8Inner {
    /// Encode the valid UTF-8 text at the start of `input`. It defers
    /// the character that does not fit, or a character that `input`
    /// cuts off.
    fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error> {
        // Check only about as much input as `output` can take.
        match utf8_start(input, output.len()) {
            Utf8Start::Text(text) => {
                let coded = self.encode(text, output, false)?;
                let deferred = if coded.output_full {
                    text[coded.read..].chars().next().map_or(0, char::len_utf8)
                } else {
                    0
                };
                Ok(StepProgress::Converted {
                    consumed: coded.read,
                    written: coded.written,
                    deferred,
                })
            }
            Utf8Start::Incomplete => Ok(StepProgress::Converted {
                consumed: 0,
                written: 0,
                deferred: input.len(),
            }),
            Utf8Start::Invalid(n) => Err(Self::invalid(n)),
        }
    }

    /// Encode one character.
    fn step_staged(&mut self, staged: &[u8], output: &mut [u8]) -> Result<StagedProgress, Error> {
        match utf8_start(staged, MAX_UTF8_CHAR_LEN) {
            Utf8Start::Text(text) => {
                let first = text.chars().next().map_or(0, char::len_utf8);
                let coded = self.encode(&text[..first], output, false)?;
                Ok(StagedProgress::Done {
                    consumed: coded.read,
                    written: coded.written,
                })
            }
            Utf8Start::Incomplete => Ok(StagedProgress::NeedMore),
            Utf8Start::Invalid(n) => Err(Self::invalid(n)),
        }
    }

    /// Fail on an incomplete character, and do not call the encoder.
    /// The next `finish` call ends the stream of the encoder.
    fn end(&mut self, partial: &[u8], output: &mut [u8]) -> Result<usize, Error> {
        if !partial.is_empty() {
            return Err(Error {
                kind: ErrorKind::CorruptStream,
                codec_subcode: SUBCODE_INCOMPLETE_UTF8,
                consumed: 0,
                written: 0,
            });
        }
        let coded = self.encode("", output, true)?;
        if coded.output_full {
            return Err(final_output_too_long());
        }
        Ok(coded.written)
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
pub struct FromUtf8AsCodec(Base<FromUtf8Inner>);

impl FromUtf8AsCodec {
    /// An encoder adapter for `inner`.
    pub fn new(inner: Encoder, mode: ErrorMode) -> Self {
        Self(Base::new(UnitCodecBase::new(FromUtf8Inner {
            encoder: inner,
            mode,
            had_unmappables: false,
            unmappable: None,
        })))
    }

    /// The inner encoder.
    pub fn get_ref(&self) -> &Encoder {
        &self.0.get_ref().get_ref().encoder
    }

    // Do not add `get_mut`. See the comment in `ToUtf8AsCodec`.

    /// The inner encoder, by value. The adapter loses the output that it
    /// did not write yet, and a partial character.
    pub fn into_inner(self) -> Encoder {
        self.0.into_inner().into_inner().encoder
    }

    /// The encoding of the encoder.
    pub fn encoding(&self) -> &'static Encoding {
        self.0.get_ref().get_ref().encoder.encoding()
    }

    /// The error mode.
    pub fn mode(&self) -> ErrorMode {
        self.0.get_ref().get_ref().mode
    }

    /// Whether the encoder wrote a numeric character reference for an
    /// unmappable character. Only in [`ErrorMode::Replace`]. The value
    /// stays until [`clear_had_unmappables`](Self::clear_had_unmappables).
    pub fn had_unmappables(&self) -> bool {
        self.0.get_ref().get_ref().had_unmappables
    }

    /// Reset [`had_unmappables`](Self::had_unmappables) to `false`.
    pub fn clear_had_unmappables(&mut self) {
        self.0.get_mut().get_mut().had_unmappables = false;
    }

    /// The character of the last unmappable error. Only in
    /// [`ErrorMode::Fatal`]. The value stays until the next unmappable
    /// error or [`clear_unmappable`](Self::clear_unmappable).
    pub fn unmappable(&self) -> Option<char> {
        self.0.get_ref().get_ref().unmappable
    }

    /// Reset [`unmappable`](Self::unmappable) to `None`.
    pub fn clear_unmappable(&mut self) {
        self.0.get_mut().get_mut().unmappable = None;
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
    fn encoder_rejects_an_incomplete_character_at_finish() {
        // Also in the replace mode.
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
    }
}
