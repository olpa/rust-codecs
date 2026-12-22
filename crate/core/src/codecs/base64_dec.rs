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

use base64::engine::general_purpose::{GeneralPurpose, STANDARD};
use base64::engine::Engine;

use super::base64_shared::{ENCODED_GROUP, GROUP, SUBCODE_UNEXPECTED_END};
use crate::atomic_unit_carry::{AtomicUnitCarry, Tail, UnitAlignedCodec, UnitAlignedProgress};
use crate::{Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress};

/// The padding byte of base64.
const PAD: u8 = b'=';

/// The inner codec of [`Base64Dec`]: it decodes whole groups.
#[derive(Clone)]
struct Base64DecInner<E> {
    engine: E,
    /// A group with padding was decoded. It ends the data: more input
    /// is an error.
    done: bool,
}

impl<E: Engine> Base64DecInner<E> {
    /// Decode the whole groups of `src` into `dst` one by one. Stop at
    /// the first corrupt group, or after a group with padding. `dst`
    /// must have room for all groups.
    ///
    /// Return the counts after the last good group, or the error.
    fn decode_group_by_group(
        &mut self,
        src: &[u8],
        dst: &mut [u8],
    ) -> Result<(usize, usize), Error> {
        let mut consumed = 0;
        let mut written = 0;
        for group in src.as_chunks::<ENCODED_GROUP>().0 {
            let Ok(n) = self
                .engine
                .decode_slice(group, &mut dst[written..written + GROUP])
            else {
                return Err(Error {
                    kind: ErrorKind::CorruptStream,
                    codec_subcode: 0,
                    consumed,
                    written,
                });
            };
            consumed += ENCODED_GROUP;
            written += n;
            if n < GROUP {
                self.done = true;
                break;
            }
        }
        Ok((consumed, written))
    }
}

impl<E: Engine> UnitAlignedCodec for Base64DecInner<E> {
    type Input = [u8];

    // `split` gives no `Invalid` tail. `step` finds corrupt groups.
    const SUBCODE_INVALID: usize = 0;

    /// The whole groups, then the incomplete group.
    ///
    /// A group with padding ends the data. If bytes come after such a
    /// group, or after the end of the data, all bytes go to `step`. It
    /// reports the bytes after the end as an error.
    fn split<'a>(&self, bytes: &'a [u8]) -> (&'a [u8], Tail<'a>) {
        if self.done {
            return (bytes, Tail::Empty);
        }
        if let Some(pad) = bytes.iter().position(|&b| b == PAD) {
            let padded_group_end = (pad / ENCODED_GROUP + 1) * ENCODED_GROUP;
            if bytes.len() > padded_group_end {
                return (bytes, Tail::Empty);
            }
        }
        let whole = bytes.len() / ENCODED_GROUP * ENCODED_GROUP;
        let (groups, rest) = bytes.split_at(whole);
        if rest.is_empty() {
            return (groups, Tail::Empty);
        }
        (groups, Tail::Incomplete(rest))
    }

    fn step(&mut self, src: &[u8], dst: &mut [u8]) -> Result<UnitAlignedProgress, Error> {
        if self.done {
            return Err(Error {
                kind: ErrorKind::CorruptStream,
                codec_subcode: 0,
                consumed: 0,
                written: 0,
            });
        }

        //
        // Decode as many whole groups as fit into `dst`
        //
        let groups = (src.len() / ENCODED_GROUP).min(dst.len() / GROUP);
        let block = &src[..groups * ENCODED_GROUP];
        let block_dst = &mut dst[..groups * GROUP];
        // Decode all groups as one block first. If the block is corrupt,
        // or has padding before its end, decode it again group by group:
        // the error must come at the corrupt group, after the output of
        // the good groups before it.
        let (consumed, written) = match self.engine.decode_slice(block, block_dst) {
            Ok(written) => {
                if written < block_dst.len() {
                    self.done = true;
                }
                (block.len(), written)
            }
            Err(_) => self.decode_group_by_group(block, block_dst)?,
        };

        //
        // Report why the step stopped
        //
        if consumed == src.len() {
            return Ok(UnitAlignedProgress::InputConsumed { written });
        }
        if self.done {
            // Input after the group with padding.
            return Err(Error {
                kind: ErrorKind::CorruptStream,
                codec_subcode: 0,
                consumed,
                written,
            });
        }
        Ok(UnitAlignedProgress::NextDoesNotFit { consumed, written })
    }

    /// Decode the short final group. It is valid only for an engine
    /// that does not require padding.
    fn end(&mut self, partial: &[u8], dst: &mut [u8]) -> Result<UnitAlignedProgress, Error> {
        if partial.is_empty() {
            return Ok(UnitAlignedProgress::InputConsumed { written: 0 });
        }
        match self.engine.decode_slice(partial, dst) {
            Ok(written) => Ok(UnitAlignedProgress::InputConsumed { written }),
            // The stream ended before the group is complete. The error
            // of the `base64` crate depends on the length of the group,
            // so do not look at it.
            Err(_) => Err(Error {
                kind: ErrorKind::CorruptStream,
                codec_subcode: SUBCODE_UNEXPECTED_END,
                consumed: 0,
                written: 0,
            }),
        }
    }
}

/// Base64 decoder, parameterized over the [`Engine`] (alphabet and
/// padding behavior) it decodes with.
#[derive(Clone)]
pub struct Base64Dec<E: Engine = GeneralPurpose>(
    AtomicUnitCarry<Base64DecInner<E>, ENCODED_GROUP, GROUP>,
);

/// It shows the engine's config and the number of pending bytes, but
/// not the engine's tables.
impl<E: Engine> core::fmt::Debug for Base64Dec<E>
where
    E::Config: core::fmt::Debug,
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let inner = self.0.get_ref();
        f.debug_struct("Base64Dec")
            .field("config", inner.engine.config())
            .field("pending_input", &self.0.in_partial_unit_len())
            .field("pending_output", &self.0.out_staged_len())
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
        Self(AtomicUnitCarry::new(Base64DecInner {
            engine,
            done: false,
        }))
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
    /// Split `input` into runs without whitespace, and decode each run
    /// with the carry. The whitespace bytes count as consumed.
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        let mut in_pos = 0;
        let mut out_pos = 0;
        loop {
            while in_pos < input.len() && input[in_pos].is_ascii_whitespace() {
                in_pos += 1;
            }
            // Scan only the input that the free output can take, plus
            // two groups for a partial group and pending output.
            // Otherwise, each call with a small output scans the full
            // remaining input, and the total time is quadratic. A run
            // that stops at the window end is not a problem: the next
            // loop iteration continues it.
            let window = ((output.len() - out_pos) / GROUP + 2).saturating_mul(ENCODED_GROUP);
            let scan_end = input.len().min(in_pos.saturating_add(window));
            let run_end = input[in_pos..scan_end]
                .iter()
                .position(u8::is_ascii_whitespace)
                .map_or(scan_end, |len| in_pos + len);
            // Call the carry also for an empty run. It writes the
            // pending output.
            match self
                .0
                .process(&input[in_pos..run_end], &mut output[out_pos..])
            {
                Ok(Progress::InputConsumed { written }) => {
                    out_pos += written;
                    in_pos = run_end;
                }
                Ok(Progress::OutputFilled { consumed }) => {
                    return Ok(Progress::OutputFilled {
                        consumed: in_pos + consumed,
                    });
                }
                Err(error) => {
                    return Err(Error {
                        consumed: in_pos + error.consumed,
                        written: out_pos + error.written,
                        ..error
                    });
                }
            }
            if in_pos == input.len() {
                return Ok(Progress::InputConsumed { written: out_pos });
            }
        }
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
    fn decode_latches_done_after_padding_seen_via_top_up() {
        // Exercise the top-up branch's padding check: "QQ==" split
        // across two process() calls that land mid-group.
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
    fn decode_bulk_batch_ending_on_padded_group_latches_done_across_calls() {
        // "SGVsbG8=" is a whole call's worth of input: two groups, the
        // second one padded, nothing else in this call. The bulk path
        // must not trust that padding as final until a later call
        // proves no more input follows.
        let mut dec = base64_dec();
        let mut out = [0u8; 16];
        let outcome = dec.process(b"SGVsbG8=", &mut out).unwrap();
        assert_eq!(outcome, Progress::InputConsumed { written: 5 });
        assert_eq!(&out[..5], b"Hello");
        assert!(dec.process(b"IFdvcmxkIQ==", &mut out).is_err());
    }

    #[test]
    fn decode_bulk_batch_ending_on_padded_group_rejects_trailing_input_same_call() {
        // Same padded-batch-boundary case, but the extra data arrives
        // in the same call right after the batch.
        assert!(encode_string(base64_dec(), "SGVsbG8=IFdvcmxkIQ==").is_err());
    }

    #[test]
    fn decode_tail_loop_padded_group_latches_done_across_calls() {
        // Output room for exactly one decoded group forces the bulk
        // step to handle only "SGVs", leaving the padded "bG8=" for
        // the tail loop to decode one group at a time.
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
    fn decode_tail_loop_padded_group_rejects_trailing_input_same_call() {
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
    fn corrupt_group_completed_in_a_later_call_is_not_consumed() {
        // "QU=!" is a corrupt group. The first call keeps "QU" as
        // pending input. The call that completes the group reports the
        // error at the start of the run of input that completes it, as
        // the other paths report it at the start of the corrupt
        // group. The call never reports the bytes of that run as
        // consumed. Whitespace before the run counts as consumed.
        for (completion, position) in [(&b"=!"[..], 0), (b"=!xx", 0), (b"\n=\n!\n", 3)] {
            let mut dec = base64_dec();
            let mut out = [0u8; 16];
            let progress = dec.process(b"QU", &mut out).unwrap();
            assert_eq!(progress, Progress::InputConsumed { written: 0 });
            let error = dec.process(completion, &mut out).unwrap_err();
            assert_eq!(error.kind, ErrorKind::CorruptStream);
            assert_eq!(error.codec_subcode, 0);
            assert_eq!(error.consumed, position, "completion {completion:?}");
            assert_eq!(error.written, 0, "completion {completion:?}");
        }
    }

    #[test]
    fn flush_writes_pending_output() {
        // "YWJj" decodes to "abc". A 1-byte output takes only "a". The
        // decoder holds "bc" as pending output.
        let mut dec = base64_dec();
        let mut out = [0u8; 8];
        let progress = dec.process(b"YWJj", &mut out[..1]).unwrap();
        assert_eq!(progress, Progress::OutputFilled { consumed: 4 });
        assert_eq!(out[0], b'a');

        let drained = dec.flush(&mut out).unwrap();
        assert_eq!(drained, DrainProgress::Done { written: 2 });
        assert_eq!(&out[..2], b"bc");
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
        assert_eq!(error.consumed, 1);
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

    #[test]
    fn error_counts_include_earlier_runs() {
        // "YWJj" decodes to "abc". Then "A=BC" is corrupt.
        let mut dec = base64_dec();
        let mut out = [0u8; 8];
        let error = dec.process(b"YWJj\nA=BC", &mut out).unwrap_err();
        assert_eq!(error.kind, ErrorKind::CorruptStream);
        assert_eq!(error.codec_subcode, 0);
        assert_eq!(error.consumed, 5);
        assert_eq!(error.written, 3);
    }

    #[test]
    fn error_counts_include_earlier_groups_of_the_same_run() {
        // "YWJj" decodes to "abc". Then "A=BC" is corrupt.
        // The decoder tries to decode both groups as one block. The error
        // must report the counts as close to the corrupt group as possible,
        // not the counts from before the block.
        let mut dec = base64_dec();
        let mut out = [0u8; 8];
        let error = dec.process(b"YWJjA=BC", &mut out).unwrap_err();
        assert_eq!(error.kind, ErrorKind::CorruptStream);
        assert_eq!(error.codec_subcode, 0);
        assert_eq!(error.consumed, 4);
        assert_eq!(error.written, 3);
        assert_eq!(&out[..3], b"abc");
    }
}
