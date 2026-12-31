//! Base64 decoding codec, built on the `base64` crate (<https://docs.rs/base64/>).
//!
//! This codec belongs in its own crate eventually. See the crate
//! docs' note on why it lives here for now.
//!
//! This file's code is mostly AI-generated.
//!
//! Behind the `base64` feature flag.
//!
//! An error counts the bad bytes as not consumed.

use base64::engine::general_purpose::{GeneralPurpose, STANDARD};
use base64::engine::Engine;
use base64::{DecodeError, DecodeSliceError};

use super::base64_shared::{ENCODED_GROUP, GROUP, SUBCODE_ENGINE_BUG, SUBCODE_UNEXPECTED_END};
use crate::unit_codec_base::{
    error, Converted, StagedProgress, StepProgress, UnitAlignedInner, UnitCodecBase,
};
use crate::{
    BoundaryAwareCodecAsCodec, Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress,
};

fn corrupt(consumed: usize, written: usize) -> Error {
    error(ErrorKind::CorruptStream, 0, consumed, written)
}

fn group_error(e: DecodeSliceError, corrupt_subcode: usize) -> Error {
    match e {
        DecodeSliceError::DecodeError(_) => error(ErrorKind::CorruptStream, corrupt_subcode, 0, 0),
        DecodeSliceError::OutputSliceTooSmall => {
            error(ErrorKind::ContractViolation, SUBCODE_ENGINE_BUG, 0, 0)
        }
    }
}

/// The inner codec of [`Base64Dec`]: it decodes whole groups.
#[derive(Clone)]
struct Base64DecInner<E> {
    engine: E,
    /// A group with padding was decoded. It ends the data: more input
    /// is an error.
    done: bool,
}

/// The start of the group with the bad byte, as the `base64` crate
/// reports it. At most `src_len`.
///
/// `InvalidPadding` has no offset. The `base64` crate finds bad
/// padding only in the last group, so the bad group is the last one.
fn bad_group_start(e: &DecodeSliceError, src_len: usize) -> Result<usize, Error> {
    let offset = match e {
        DecodeSliceError::DecodeError(
            DecodeError::InvalidByte(offset, _)
            | DecodeError::InvalidLength(offset)
            | DecodeError::InvalidLastSymbol { offset, .. },
        ) => *offset,
        DecodeSliceError::DecodeError(DecodeError::InvalidPadding) => {
            src_len.saturating_sub(ENCODED_GROUP)
        }
        DecodeSliceError::OutputSliceTooSmall => {
            return Err(error(
                ErrorKind::ContractViolation,
                SUBCODE_ENGINE_BUG,
                0,
                0,
            ));
        }
    };
    Ok(offset.min(src_len) / ENCODED_GROUP * ENCODED_GROUP)
}

impl<E: Engine> Base64DecInner<E> {
    /// Decode the whole groups of `src` into `dst`, which has room for
    /// all of them. A group with padding ends the data.
    fn decode_groups(&mut self, src: &[u8], dst: &mut [u8]) -> Result<usize, DecodeSliceError> {
        let written = self.engine.decode_slice(src, dst)?;
        self.done = written < src.len() / ENCODED_GROUP * GROUP;
        Ok(written)
    }
}

impl<E: Engine> UnitAlignedInner for Base64DecInner<E> {
    /// Decode the whole groups that fit. Defer the group that does
    /// not fit, the group with a bad byte, or the incomplete group at
    /// the end.
    fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error> {
        if self.done {
            return Err(corrupt(0, 0));
        }
        let groups = (input.len() / ENCODED_GROUP).min(output.len() / GROUP);
        let block = &input[..groups * ENCODED_GROUP];
        let (consumed, written) = match self.decode_groups(block, output) {
            Ok(written) => (block.len(), written),
            // Decode the groups before the bad byte. The slow path
            // decodes the group with the bad byte, and reports the
            // error.
            Err(e) => {
                let good = bad_group_start(&e, block.len())?;
                let written = self
                    .decode_groups(&block[..good], output)
                    .map_err(|_| error(ErrorKind::ContractViolation, SUBCODE_ENGINE_BUG, 0, 0))?;
                (good, written)
            }
        };
        if self.done && consumed < input.len() {
            return Err(corrupt(consumed, written));
        }
        Ok(StepProgress::Converted(Converted {
            consumed,
            written,
            stage_next_unit: consumed < input.len(),
        }))
    }

    fn step_staged(&mut self, staged: &[u8], output: &mut [u8]) -> Result<StagedProgress, Error> {
        if staged.len() < ENCODED_GROUP {
            return Ok(StagedProgress::NeedMore);
        }
        let written = self
            .decode_groups(staged, output)
            .map_err(|e| group_error(e, 0))?;
        Ok(StagedProgress::Done {
            consumed: ENCODED_GROUP,
            written,
        })
    }

    /// Decode the short final group. It is valid only for an engine
    /// that does not require padding.
    fn end(&mut self, partial: &[u8], output: &mut [u8]) -> Result<usize, Error> {
        if partial.is_empty() {
            return Ok(0);
        }
        self.engine
            .decode_slice(partial, output)
            .map_err(|e| group_error(e, SUBCODE_UNEXPECTED_END))
    }
}

/// Base64 decoder, parameterized over the [`Engine`] (alphabet and
/// padding behavior) it decodes with.
#[derive(Clone)]
pub struct Base64Dec<E: Engine = GeneralPurpose>(
    BoundaryAwareCodecAsCodec<UnitCodecBase<Base64DecInner<E>, ENCODED_GROUP, GROUP>>,
);

/// It shows the engine's config and the number of pending bytes, but
/// not the engine's tables.
impl<E: Engine> core::fmt::Debug for Base64Dec<E>
where
    E::Config: core::fmt::Debug,
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let inner = self.0.get_ref().get_ref();
        f.debug_struct("Base64Dec")
            .field("config", inner.engine.config())
            .field("pending_input", &self.0.get_ref().in_staged_len())
            .field("pending_output", &self.0.get_ref().out_staged_len())
            .field("done", &inner.done)
            .finish_non_exhaustive()
    }
}

impl<E: Engine> Base64Dec<E> {
    /// Build a [`Base64Dec`] that decodes with a caller-supplied `Engine`
    /// (e.g. `base64::engine::general_purpose::URL_SAFE_NO_PAD`).
    pub fn with_engine(engine: E) -> Self {
        Self(BoundaryAwareCodecAsCodec::new(UnitCodecBase::new(
            Base64DecInner {
                engine,
                done: false,
            },
        )))
    }
}

impl<E: Engine> DrainCodec for Base64Dec<E> {
    /// Write the pending output. A partial group of input stays
    /// pending: only `finish` can convert it.
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.flush(output)
    }

    /// Write the pending output, then decode a short final group. A
    /// short group is valid only for an engine that does not require
    /// padding, such as `URL_SAFE_NO_PAD`.
    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.finish(output)
    }
}

impl<E: Engine> Codec for Base64Dec<E> {
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        self.0.process(input, output)
    }
}

/// Build a [`Base64Dec`] codec using the standard base64 alphabet with
/// padding. For a different alphabet or padding behavior, use
/// [`Base64Dec::with_engine`].
pub fn base64_dec() -> Base64Dec {
    Base64Dec::with_engine(STANDARD)
}

#[cfg(all(test, feature = "alloc"))]
mod tests {
    use alloc::{vec, vec::Vec};

    use base64::engine::general_purpose::URL_SAFE_NO_PAD;

    use super::super::base64_shared::SUBCODE_UNEXPECTED_END;
    use super::{
        base64_dec, error, Base64Dec, Base64DecInner, UnitAlignedInner, SUBCODE_ENGINE_BUG,
    };
    use crate::codecs::base64_enc::{base64_enc, Base64Enc};
    use crate::sources_and_sinks::vec::encode_string;
    use crate::{Codec, DrainCodec, DrainProgress, ErrorKind, Progress};

    const INPUT: &str = "Hello, World! 123";
    const ENCODED: &str = "SGVsbG8sIFdvcmxkISAxMjM=";

    #[test]
    fn short_output_is_an_engine_bug_for_staged_and_final_groups() {
        let mut inner = Base64DecInner {
            engine: URL_SAFE_NO_PAD,
            done: false,
        };
        // Force OutputSliceTooSmall by bypassing the base's full-size buffer.
        let expected = error(ErrorKind::ContractViolation, SUBCODE_ENGINE_BUG, 0, 0);
        assert_eq!(inner.step_staged(b"YWJj", &mut []).unwrap_err(), expected);
        assert_eq!(inner.end(b"YQ", &mut []).unwrap_err(), expected);
    }

    #[test]
    fn round_trip() {
        let encoded = encode_string(base64_enc(), INPUT).unwrap();
        assert_eq!(encoded, ENCODED);
        let decoded = encode_string(base64_dec(), &encoded).unwrap();
        assert_eq!(decoded, INPUT);
    }

    #[test]
    fn round_trip_with_custom_engine() {
        // URL_SAFE_NO_PAD drops the trailing '=' that STANDARD adds,
        // proving with_engine actually swaps the engine rather than
        // silently falling back to STANDARD.
        let encoded = encode_string(Base64Enc::with_engine(URL_SAFE_NO_PAD), INPUT).unwrap();
        assert_eq!(encoded, ENCODED.strip_suffix('=').unwrap());
        let decoded = encode_string(Base64Dec::with_engine(URL_SAFE_NO_PAD), &encoded).unwrap();
        assert_eq!(decoded, INPUT);
    }

    #[test]
    fn decode_truncated_padded_stream_errors() {
        // finish() decodes a short trailing group instead of always
        // erroring (so no-pad engines' final 2-3 char group works),
        // but STANDARD requires padding and must still reject a
        // stream cut off mid-symbol. That's the stream ending too
        // early, not malformed data, so the subcode is
        // UNEXPECTED_END.
        let truncated = &ENCODED[..ENCODED.len() - 2];
        let mut dec = base64_dec();
        let mut out = [0u8; 32];
        dec.process(truncated.as_bytes(), &mut out).unwrap();
        let error = dec.finish(&mut out).unwrap_err();
        assert_eq!(error.kind, ErrorKind::CorruptStream);
        assert_eq!(error.codec_subcode, SUBCODE_UNEXPECTED_END);
    }

    #[test]
    fn decode_misplaced_padding_is_corrupt_not_unexpected_end() {
        // "A=BC" is a full 4-byte group with padding in the wrong
        // position -- genuine corruption, not a stream cut short.
        let mut dec = base64_dec();
        let mut out = [0u8; 32];
        let error = dec.process(b"A=BC", &mut out).unwrap_err();
        assert_eq!(error.kind, ErrorKind::CorruptStream);
        assert_eq!(error.codec_subcode, 0);
    }

    #[test]
    fn decode_rejects_padding_before_end_in_one_call() {
        // "QQ==" ("A") followed by more encoded data is corrupt: padding
        // is only valid in the true last group of the stream.
        assert!(encode_string(base64_dec(), "QQ==QQ==").is_err());
    }

    #[test]
    fn decode_rejects_padding_before_end_split_across_calls() {
        // Same corrupt input as above, but fed as two process() calls
        // that each happen to align exactly on the padded group's
        // boundary. The first call's padded group must not be trusted
        // as final until a later call proves no more input follows, or
        // this slips through as "AA" instead of being rejected.
        let mut dec = base64_dec();
        let mut out = [0u8; 16];
        dec.process(b"QQ==", &mut out).unwrap();
        assert!(dec.process(b"QQ==", &mut out).is_err());
    }

    #[test]
    fn decode_accepts_padded_final_group_as_sole_input() {
        // A legitimate padded final group handed to `process` on its
        // own (not preceded by any other group in the same call)
        // decodes right away; finish() then has nothing left to do.
        let mut dec = base64_dec();
        let mut out = [0u8; 16];
        let outcome = dec.process(b"QQ==", &mut out).unwrap();
        assert_eq!(outcome, Progress::InputConsumed { written: 1 });
        assert_eq!(&out[..1], b"A");
        let drain = dec.finish(&mut out).unwrap();
        assert_eq!(drain, DrainProgress::Done { written: 0 });
    }

    #[test]
    fn decode_latches_done_after_padding_split_across_calls() {
        // "QQ==" is split inside the group.
        let mut dec = base64_dec();
        let mut out = [0u8; 16];
        let outcome = dec.process(b"Q", &mut out).unwrap();
        assert_eq!(outcome, Progress::InputConsumed { written: 0 });
        let outcome = dec.process(b"Q==", &mut out).unwrap();
        assert_eq!(outcome, Progress::InputConsumed { written: 1 });
        assert_eq!(&out[..1], b"A");
        assert!(dec.process(b"more", &mut out).is_err());
    }

    #[test]
    fn decode_padded_group_at_the_end_of_a_call_latches_done() {
        // "SGVsbG8=" is two groups, the second one with padding. The
        // data after it comes in the next call.
        let mut dec = base64_dec();
        let mut out = [0u8; 16];
        let outcome = dec.process(b"SGVsbG8=", &mut out).unwrap();
        assert_eq!(outcome, Progress::InputConsumed { written: 5 });
        assert_eq!(&out[..5], b"Hello");
        assert!(dec.process(b"IFdvcmxkIQ==", &mut out).is_err());
    }

    #[test]
    fn decode_padded_group_rejects_trailing_input_same_call() {
        // As above, but the data after the padding is in the same call.
        assert!(encode_string(base64_dec(), "SGVsbG8=IFdvcmxkIQ==").is_err());
    }

    #[test]
    fn decode_staged_padded_group_latches_done() {
        // The output has room for one decoded group only. The padded
        // group "bG8=" goes through the staging buffer.
        let mut dec = base64_dec();
        let mut out = [0u8; 4];
        let outcome = dec.process(b"SGVsbG8=", &mut out).unwrap();
        assert_eq!(outcome, Progress::OutputFilled { consumed: 8 });
        assert_eq!(&out[..4], b"Hell");
        let mut out = [0u8; 16];
        let outcome = dec.process(&[], &mut out).unwrap();
        assert_eq!(outcome, Progress::InputConsumed { written: 1 });
        assert_eq!(&out[..1], b"o");
        assert!(dec.process(b"more", &mut out).is_err());
    }

    #[test]
    fn decode_staged_padded_group_rejects_trailing_input_same_call() {
        // Same as above, but a further group follows the padded one
        // within the same call. The output is full before the decoder
        // writes "o". So it does not report the error yet. The next
        // call writes "o" and then reports the error.
        let mut dec = base64_dec();
        let mut out = [0u8; 4];
        let outcome = dec.process(b"SGVsbG8=SGVs", &mut out).unwrap();
        assert_eq!(outcome, Progress::OutputFilled { consumed: 8 });
        assert_eq!(&out[..4], b"Hell");
        let mut out = [0u8; 16];
        let error = dec.process(b"SGVs", &mut out).unwrap_err();
        assert_eq!(error.kind, ErrorKind::CorruptStream);
        assert_eq!(error.codec_subcode, 0);
        assert_eq!(error.consumed, 0);
        assert_eq!(error.written, 1);
        assert_eq!(&out[..1], b"o");
    }

    /// Feed `chunks` to `dec` with an output of `out_size` bytes. Call
    /// `process` again while the output fills. Stop at the first
    /// error. Return the output before the error and the error
    /// position in the whole input.
    fn decode_until_error(
        mut dec: impl Codec,
        chunks: &[&[u8]],
        out_size: usize,
    ) -> (Vec<u8>, usize) {
        let mut decoded = Vec::new();
        let mut out = vec![0u8; out_size];
        let mut offset = 0;
        for chunk in chunks {
            let mut pos = 0;
            loop {
                match dec.process(&chunk[pos..], &mut out) {
                    Ok(Progress::OutputFilled { consumed }) => {
                        decoded.extend_from_slice(&out);
                        pos += consumed;
                    }
                    Ok(Progress::InputConsumed { written }) => {
                        decoded.extend_from_slice(&out[..written]);
                        break;
                    }
                    Err(error) => {
                        assert_eq!(error.kind, ErrorKind::CorruptStream);
                        assert_eq!(error.codec_subcode, 0);
                        decoded.extend_from_slice(&out[..error.written]);
                        return (decoded, offset + pos + error.consumed);
                    }
                }
            }
            offset += chunk.len();
        }
        panic!("no error for {chunks:?}");
    }

    #[test]
    fn output_before_trailing_input_error_does_not_depend_on_output_size() {
        // "QUI=" decodes to "AB" and ends the stream. "QUJD" after it
        // is corrupt. The decoder must write "AB" and then report the
        // error at position 4, for each output size and each split of
        // the input.
        let splits: [&[&[u8]]; 4] = [
            &[b"QUI=QUJD"],
            &[b"QU", b"I=QUJD"],
            &[b"QUI=", b"QUJD"],
            &[b"QUI=Q", b"UJD"],
        ];
        for chunks in splits {
            for out_size in 1..=8 {
                let (decoded, position) = decode_until_error(base64_dec(), chunks, out_size);
                assert_eq!(decoded, b"AB", "chunks {chunks:?}, output size {out_size}");
                assert_eq!(position, 4, "chunks {chunks:?}, output size {out_size}");
            }
        }
    }

    #[test]
    fn corrupt_group_error_is_at_the_group_or_at_the_split() {
        // "YWJj" decodes to "abc". Then "QU=!" is a corrupt group. The
        // decoder must write "abc" and then report the error, for each
        // output size. The error is at the start of the group. If an
        // earlier call took a part of the group, the error is at the
        // start of the call that completes the group.
        let cases: [(&[&[u8]], usize); 5] = [
            (&[b"YWJjQU=!"], 4),
            (&[b"YWJjQU", b"=!"], 6),
            (&[b"YWJjQU", b"=!xx"], 6),
            (&[b"YWJjQU=", b"!"], 7),
            (&[b"YW", b"JjQ", b"U=!"], 5),
        ];
        for (chunks, expected) in cases {
            for out_size in 1..=8 {
                let (decoded, position) = decode_until_error(base64_dec(), chunks, out_size);
                assert_eq!(decoded, b"abc", "chunks {chunks:?}, output size {out_size}");
                assert_eq!(
                    position, expected,
                    "chunks {chunks:?}, output size {out_size}"
                );
            }
        }
    }

    #[test]
    fn rejects_whitespace() {
        // "YWJj" decodes to "abc". Then "\nZGV" is a corrupt group.
        let mut dec = base64_dec();
        let mut out = [0u8; 8];
        let error = dec.process(b"YWJj\nZGVm", &mut out).unwrap_err();
        assert_eq!(error.kind, ErrorKind::CorruptStream);
        assert_eq!(error.codec_subcode, 0);
        assert_eq!(error.consumed, 4);
        assert_eq!(error.written, 3);
        assert_eq!(&out[..3], b"abc");
    }

    #[test]
    fn keeps_the_rest_of_a_group_when_output_fills() {
        // "YWJjZGVm" is "abc" and "def". A 4-byte output takes "abc"
        // and "d". The decoder consumes both groups, and keeps "ef".
        let mut dec = base64_dec();
        let mut out = [0u8; 8];
        let progress = dec.process(b"YWJjZGVm", &mut out[..4]).unwrap();
        assert_eq!(progress, Progress::OutputFilled { consumed: 8 });
        assert_eq!(&out[..4], b"abcd");
        let drained = dec.finish(&mut out).unwrap();
        assert_eq!(drained, DrainProgress::Done { written: 2 });
        assert_eq!(&out[..2], b"ef");
    }
}
