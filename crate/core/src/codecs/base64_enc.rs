//! Base64 encoding codec, built on the `base64` crate (<https://docs.rs/base64/>).
//!
//! This codec belongs in its own crate eventually. See the crate
//! docs' note on why it lives here for now.
//!
//! This file's code is mostly AI-generated.
//!
//! Behind the `base64` feature flag.

use base64::engine::general_purpose::{GeneralPurpose, STANDARD};
use base64::engine::Engine;

use super::base64_shared::{ENCODED_GROUP, GROUP, SUBCODE_INTERNAL_BUFFER};
use crate::atomic_unit_carry::{AtomicUnitCarry, AtomicUnitConverter, ConvertStep, Tail};
use crate::{Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress};

/// The converter of [`Base64Enc`]: it encodes whole groups.
#[derive(Clone)]
struct Base64EncUnits<E> {
    engine: E,
}

impl<E: Engine> Base64EncUnits<E> {
    /// Encode `src` into the start of `dst`. `dst` must have room for
    /// the result.
    fn encode(&self, src: &[u8], dst: &mut [u8]) -> Result<usize, ConvertStep> {
        self.engine.encode_slice(src, dst).map_err(|_| {
            ConvertStep::failed(ErrorKind::ContractViolation, SUBCODE_INTERNAL_BUFFER, 0, 0)
        })
    }
}

impl<E: Engine> AtomicUnitConverter for Base64EncUnits<E> {
    type Input = [u8];

    // Any bytes are valid input.
    const SUBCODE_INVALID: usize = 0;

    /// The whole groups, then the incomplete group.
    fn split<'a>(&self, bytes: &'a [u8]) -> (&'a [u8], Tail<'a>) {
        let whole = bytes.len() / GROUP * GROUP;
        let (groups, rest) = bytes.split_at(whole);
        if rest.is_empty() {
            return (groups, Tail::Empty);
        }
        (groups, Tail::Incomplete(rest))
    }

    fn step(&mut self, src: &[u8], dst: &mut [u8]) -> ConvertStep {
        let groups = (src.len() / GROUP).min(dst.len() / ENCODED_GROUP);
        let consumed = groups * GROUP;
        let written = match self.encode(&src[..consumed], &mut dst[..groups * ENCODED_GROUP]) {
            Ok(written) => written,
            Err(step) => return step,
        };
        if consumed == src.len() {
            ConvertStep::input_empty(consumed, written)
        } else {
            ConvertStep::next_does_not_fit(consumed, written)
        }
    }

    /// Encode the short final group. The engine adds the padding, if
    /// its config asks for padding.
    fn end(&mut self, partial: &[u8], dst: &mut [u8]) -> ConvertStep {
        match self.encode(partial, dst) {
            Ok(written) => ConvertStep::input_empty(partial.len(), written),
            Err(step) => step,
        }
    }
}

/// Base64 encoder, parameterized over the [`Engine`] (alphabet and
/// padding behavior) it encodes with.
#[derive(Clone)]
pub struct Base64Enc<E: Engine = GeneralPurpose>(
    AtomicUnitCarry<Base64EncUnits<E>, GROUP, ENCODED_GROUP>,
);

/// It shows the engine's config and the number of pending bytes, but
/// not the engine's tables.
impl<E: Engine> core::fmt::Debug for Base64Enc<E>
where
    E::Config: core::fmt::Debug,
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Base64Enc")
            .field("config", self.0.converter().engine.config())
            .field("pending_input", &self.0.in_partial_unit_len())
            .field("pending_output", &self.0.out_staged_len())
            .finish_non_exhaustive()
    }
}

impl<E: Engine> Base64Enc<E> {
    /// Build a [`Base64Enc`] that encodes with a caller-supplied `Engine`
    /// (e.g. `base64::engine::general_purpose::URL_SAFE_NO_PAD`).
    pub fn with_engine(engine: E) -> Self {
        Self(AtomicUnitCarry::new(Base64EncUnits { engine }))
    }
}

impl<E: Engine> DrainCodec for Base64Enc<E> {
    /// Write the pending output. A partial group of input stays
    /// pending: only `finish` can convert it.
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.flush(output)
    }

    /// Write the pending output, then encode the short final group
    /// with padding.
    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.finish(output)
    }
}

impl<E: Engine> Codec for Base64Enc<E> {
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        self.0.process(input, output)
    }
}

/// Build a [`Base64Enc`] codec using the standard base64 alphabet with
/// padding. For a different alphabet or padding behavior, use
/// [`Base64Enc::with_engine`].
pub fn base64_enc() -> Base64Enc {
    Base64Enc::with_engine(STANDARD)
}

#[cfg(all(test, feature = "alloc"))]
mod tests {

    use super::base64_enc;
    use crate::{Codec, DrainCodec, DrainProgress, Progress};
    use alloc::vec::Vec;

    const INPUT: &str = "Hello, World! 123";
    const ENCODED: &str = "SGVsbG8sIFdvcmxkISAxMjM=";

    #[test]
    fn encode_into_one_byte_outputs() {
        // Drive process/finish by hand with a 1-byte output each call:
        // pending_output must dribble every 4-byte group out one byte
        // at a time, upholding fully-consume-or-fully-fill throughout.
        let input = INPUT.as_bytes();
        let mut enc = base64_enc();
        let mut collected = Vec::new();
        let mut in_pos = 0;
        while in_pos < input.len() {
            let mut out = [0u8; 1];
            match enc.process(&input[in_pos..], &mut out).unwrap() {
                Progress::InputConsumed { written } => {
                    collected.extend_from_slice(&out[..written]);
                    in_pos = input.len();
                }
                Progress::OutputFilled { consumed } => {
                    collected.extend_from_slice(&out);
                    in_pos += consumed;
                }
            }
        }
        loop {
            let mut out = [0u8; 1];
            match enc.finish(&mut out).unwrap() {
                DrainProgress::OutputFilled => collected.extend_from_slice(&out),
                DrainProgress::Done { written } => {
                    collected.extend_from_slice(&out[..written]);
                    break;
                }
            }
        }
        assert_eq!(collected, ENCODED.as_bytes());
    }

    #[test]
    fn flush_writes_pending_output() {
        // "abc" is one full group. A 1-byte output takes only "Y".
        // The encoder holds "WJj" as pending output.
        let mut enc = base64_enc();
        let mut out = [0u8; 2];
        // The call consumes all input and fills all output. The
        // `Progress` contract allows either variant, so ignore it.
        enc.process(b"abc", &mut out[..1]).unwrap();
        assert_eq!(out[0], b'Y');

        let drained = enc.flush(&mut out).unwrap();
        assert_eq!(drained, DrainProgress::OutputFilled);
        assert_eq!(&out, b"WJ");
        let drained = enc.flush(&mut out).unwrap();
        assert_eq!(drained, DrainProgress::Done { written: 1 });
        assert_eq!(&out[..1], b"j");
    }

    #[test]
    fn flush_keeps_a_partial_group() {
        // "d" is a partial group. Only `finish` can encode it, because
        // the encoding needs padding.
        let mut enc = base64_enc();
        let mut out = [0u8; 8];
        let progress = enc.process(b"abcd", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 4 });
        assert_eq!(&out[..4], b"YWJj");

        let drained = enc.flush(&mut out).unwrap();
        assert_eq!(drained, DrainProgress::Done { written: 0 });
        let drained = enc.finish(&mut out).unwrap();
        assert_eq!(drained, DrainProgress::Done { written: 4 });
        assert_eq!(&out[..4], b"ZA==");
    }
}
