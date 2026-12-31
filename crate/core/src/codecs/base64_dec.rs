//! Base64 decoding codec, built on the `base64` crate (<https://docs.rs/base64/>).
//!
//! This codec belongs in its own crate eventually. See the crate
//! docs' note on why it lives here for now.
//!
//! This file's code is mostly AI-generated.
//!
//! Behind the `base64` feature flag.
//!
//! The decoder ignores ASCII whitespace in the input (see
//! [`u8::is_ascii_whitespace`]). So it accepts the output of the
//! `base64` tool, and MIME and PEM data with line breaks.
//!
//! An error counts the bad bytes as consumed: the corrupt group, or
//! the first byte of data after the padding.

use base64::engine::general_purpose::{GeneralPurpose, STANDARD};
use base64::engine::Engine;

use super::base64_shared::{ENCODED_GROUP, GROUP, SUBCODE_UNEXPECTED_END};
use crate::unit_codec_base::{
    error, Converted, StagedProgress, StepProgress, UnitAlignedInner, UnitCodecBase,
};
use crate::{
    BoundaryAwareCodecAsCodec, Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress,
};

fn corrupt(consumed: usize, written: usize) -> Error {
    error(ErrorKind::CorruptStream, 0, consumed, written)
}

/// The inner codec of [`Base64Dec`].
///
/// It keeps the start of a group itself, because whitespace can split
/// a group. The base stages only the output.
#[derive(Clone)]
struct Base64DecInner<E> {
    engine: E,
    /// The start of a group, without whitespace.
    group: [u8; ENCODED_GROUP],
    group_len: usize,
    /// A group with padding was decoded. It ends the data: more data
    /// is an error.
    done: bool,
}

impl<E: Engine> Base64DecInner<E> {
    /// Decode the whole groups of `src` into `dst`, which has room for
    /// all of them. Stop before a corrupt group, or after a group with
    /// padding. Return the counts of the decoded groups.
    fn decode_groups(&mut self, src: &[u8], dst: &mut [u8]) -> (usize, usize) {
        // One call for all groups is fast. If it fails, decode the
        // groups one by one, to find where to stop.
        if let Ok(written) = self.engine.decode_slice(src, dst) {
            self.done = written < src.len() / ENCODED_GROUP * GROUP;
            return (src.len(), written);
        }
        let mut consumed = 0;
        let mut written = 0;
        for group in src.as_chunks::<ENCODED_GROUP>().0 {
            let Ok(n) = self.engine.decode_slice(group, &mut dst[written..]) else {
                break;
            };
            consumed += ENCODED_GROUP;
            written += n;
            if n < GROUP {
                self.done = true;
                break;
            }
        }
        (consumed, written)
    }

    /// Decode `input` into `output`. Stop when a group does not fit
    /// into the rest of `output`.
    fn decode(&mut self, input: &[u8], output: &mut [u8]) -> Result<Converted, Error> {
        let mut consumed = 0;
        let mut written = 0;
        while let Some(&byte) = input.get(consumed) {
            if byte.is_ascii_whitespace() {
                consumed += 1;
                continue;
            }
            if self.done {
                return Err(corrupt(consumed + 1, written));
            }
            let room = output.len() - written;
            if room < GROUP {
                return Ok(Converted {
                    consumed,
                    written,
                    stage_next_unit: true,
                });
            }

            //
            // Fast: decode the whole groups before the next whitespace
            //
            if self.group_len == 0 {
                let rest = &input[consumed..];
                let max_len = rest.len().min(room / GROUP * ENCODED_GROUP);
                let run_len = rest[..max_len]
                    .iter()
                    .position(u8::is_ascii_whitespace)
                    .unwrap_or(max_len);
                let groups_len = run_len / ENCODED_GROUP * ENCODED_GROUP;
                if groups_len > 0 {
                    let (c, w) = self.decode_groups(&rest[..groups_len], &mut output[written..]);
                    consumed += c;
                    written += w;
                    if c < groups_len && !self.done {
                        return Err(corrupt(consumed + ENCODED_GROUP, written));
                    }
                    continue;
                }
            }

            //
            // Slow: collect a group byte by byte
            //
            self.group[self.group_len] = byte;
            self.group_len += 1;
            consumed += 1;
            if self.group_len == ENCODED_GROUP {
                self.group_len = 0;
                let group = self.group;
                let (c, w) = self.decode_groups(&group, &mut output[written..]);
                written += w;
                if c == 0 {
                    return Err(corrupt(consumed, written));
                }
            }
        }
        Ok(Converted {
            consumed,
            written,
            stage_next_unit: false,
        })
    }
}

impl<E: Engine> UnitAlignedInner for Base64DecInner<E> {
    fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error> {
        Ok(StepProgress::Converted(self.decode(input, output)?))
    }

    /// `staged` is the first byte of a group that did not fit into the
    /// output of `step`. The staging buffer has room for a group.
    fn step_staged(&mut self, staged: &[u8], output: &mut [u8]) -> Result<StagedProgress, Error> {
        let converted = self.decode(staged, output)?;
        Ok(StagedProgress::Done {
            consumed: converted.consumed,
            written: converted.written,
        })
    }

    /// `step_staged` never needs more input, so `partial` is empty.
    /// Decode the short final group. It is valid only for an engine
    /// that does not require padding.
    fn end(&mut self, _partial: &[u8], output: &mut [u8]) -> Result<usize, Error> {
        let group_len = core::mem::take(&mut self.group_len);
        if group_len == 0 {
            return Ok(0);
        }
        // The error of the `base64` crate depends on the length of the
        // group, so do not look at it.
        self.engine
            .decode_slice(&self.group[..group_len], output)
            .map_err(|_| error(ErrorKind::CorruptStream, SUBCODE_UNEXPECTED_END, 0, 0))
    }
}

/// Base64 decoder, parameterized over the [`Engine`] (alphabet and
/// padding behavior) it decodes with.
#[derive(Clone)]
pub struct Base64Dec<E: Engine = GeneralPurpose>(
    BoundaryAwareCodecAsCodec<UnitCodecBase<Base64DecInner<E>, 1, GROUP>>,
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
            .field("pending_input", &inner.group_len)
            .field("pending_output", &self.0.get_ref().out_staged_len())
            .field("done", &inner.done)
            .finish_non_exhaustive()
    }
}

impl<E: Engine> Base64Dec<E> {
    /// Build a [`Base64Dec`] that decodes with a caller-supplied `Engine`
    /// (e.g. `base64::engine::general_purpose::URL_SAFE_NO_PAD`).
    ///
    /// The decoder ignores ASCII whitespace. Do not use an alphabet
    /// that contains a space.
    pub fn with_engine(engine: E) -> Self {
        Self(BoundaryAwareCodecAsCodec::new(UnitCodecBase::new(
            Base64DecInner {
                engine,
                group: [0; ENCODED_GROUP],
                group_len: 0,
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
    use super::{base64_dec, Base64Dec};
    use crate::codecs::base64_enc::{base64_enc, Base64Enc};
    use crate::sources_and_sinks::vec::encode_string;
    use crate::{Codec, DrainCodec, DrainProgress, ErrorKind, Progress};

    const INPUT: &str = "Hello, World! 123";
    const ENCODED: &str = "SGVsbG8sIFdvcmxkISAxMjM=";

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
        assert_eq!(error.consumed, 1);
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
        // error at position 5, after the first byte of "QUJD", for each
        // output size and each split of the input.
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
                assert_eq!(position, 5, "chunks {chunks:?}, output size {out_size}");
            }
        }
    }

    #[test]
    fn corrupt_group_error_does_not_depend_on_the_splits() {
        // "YWJj" decodes to "abc". Then "QU=!" is a corrupt group. The
        // decoder must write "abc" and then report the error after the
        // corrupt group, for each output size and each split of the
        // input. Whitespace inside the group does not change this.
        let splits: [&[&[u8]]; 6] = [
            &[b"YWJjQU=!"],
            &[b"YWJjQU", b"=!"],
            &[b"YWJjQU", b"=!xx"],
            &[b"YWJjQU=", b"!"],
            &[b"YW", b"JjQ", b"U=!"],
            &[b"YWJj\nQU", b"=\n!"],
        ];
        for chunks in splits {
            let total: usize = chunks.iter().map(|chunk| chunk.len()).sum();
            let ends_with_xx = chunks.last().unwrap().ends_with(b"xx");
            let expected = if ends_with_xx { total - 2 } else { total };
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
    fn skips_final_newline() {
        // The output of `echo hello | base64`.
        assert_eq!(
            encode_string(base64_dec(), "aGVsbG8K\n").unwrap(),
            "hello\n"
        );
    }

    #[test]
    fn skips_line_breaks_and_spaces() {
        let expected = "Hello, World! 123";
        for encoded in [
            "SGVs\nbG8s\nIFdv\ncmxk\nISAx\nMjM=\n",
            "SGVsbG8sIFdv\r\ncmxkISAxMjM=\r\n",
            "SG Vs\tbG8sIF\ndvcmxkISAxMjM=",
            "\n\n  SGVsbG8sIFdvcmxkISAxMjM=  \n\n",
        ] {
            assert_eq!(encode_string(base64_dec(), encoded).unwrap(), expected);
        }
    }

    #[test]
    fn skips_whitespace_inside_a_group_split_across_calls() {
        // "QQ==" is "A". The group is split by whitespace and by the
        // call boundaries.
        let mut dec = base64_dec();
        let mut out = [0u8; 8];
        let progress = dec.process(b"Q\n", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 0 });
        let progress = dec.process(b" Q=", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 0 });
        let progress = dec.process(b"\r\n=\n", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 1 });
        assert_eq!(out[0], b'A');
        let drained = dec.finish(&mut out).unwrap();
        assert_eq!(drained, DrainProgress::Done { written: 0 });
    }

    #[test]
    fn accepts_whitespace_after_padding_but_not_data() {
        let mut dec = base64_dec();
        let mut out = [0u8; 8];
        dec.process(b"QQ==", &mut out).unwrap();
        let progress = dec.process(b"\n \n", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 0 });
        let error = dec.process(b"\nQQ==", &mut out).unwrap_err();
        assert_eq!(error.kind, ErrorKind::CorruptStream);
        assert_eq!(error.codec_subcode, 0);
        assert_eq!(error.consumed, 2);
    }

    #[test]
    fn counts_whitespace_in_consumed_when_output_fills() {
        // "YWJj ZGVm" is "abc" and "def". A 4-byte output takes "abc"
        // and "d". The decoder consumes the first group, the space, and
        // the second group, and holds "ef".
        let mut dec = base64_dec();
        let mut out = [0u8; 8];
        let progress = dec.process(b"YWJj ZGVm", &mut out[..4]).unwrap();
        assert_eq!(progress, Progress::OutputFilled { consumed: 9 });
        assert_eq!(&out[..4], b"abcd");
        let drained = dec.finish(&mut out).unwrap();
        assert_eq!(drained, DrainProgress::Done { written: 2 });
        assert_eq!(&out[..2], b"ef");
    }
}
