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
use crate::unit_codec_base::{
    Converted, StagedProgress, StepProgress, UnitAlignedInner, UnitCodecBase,
};
use crate::{
    BoundaryAwareCodecAsCodec, Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress,
};

/// The inner codec of [`Base64Enc`]: it encodes whole groups.
#[derive(Clone)]
struct Base64EncInner<E> {
    engine: E,
}

impl<E: Engine> Base64EncInner<E> {
    /// Encode `src` into the start of `dst`. `dst` must have room for
    /// the result.
    fn encode(&self, src: &[u8], dst: &mut [u8]) -> Result<usize, Error> {
        self.engine.encode_slice(src, dst).map_err(|_| Error {
            kind: ErrorKind::ContractViolation,
            codec_subcode: SUBCODE_INTERNAL_BUFFER,
            consumed: 0,
            written: 0,
        })
    }
}

impl<E: Engine> UnitAlignedInner for Base64EncInner<E> {
    /// Encode the whole groups that fit. It defers the group that
    /// does not fit, or the incomplete group at the end.
    fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error> {
        let groups = (input.len() / GROUP).min(output.len() / ENCODED_GROUP);
        let consumed = groups * GROUP;
        let written = self.encode(&input[..consumed], &mut output[..groups * ENCODED_GROUP])?;
        Ok(StepProgress::Converted(Converted {
            consumed,
            written,
            stage_next_unit: consumed < input.len(),
        }))
    }

    fn step_staged(&mut self, staged: &[u8], output: &mut [u8]) -> Result<StagedProgress, Error> {
        if staged.len() < GROUP {
            return Ok(StagedProgress::NeedMore);
        }
        let written = self.encode(&staged[..GROUP], output)?;
        Ok(StagedProgress::Done {
            consumed: GROUP,
            written,
        })
    }

    /// Encode the short final group. The engine adds the padding, if
    /// its config asks for padding.
    fn end(&mut self, partial: &[u8], output: &mut [u8]) -> Result<usize, Error> {
        self.encode(partial, output)
    }
}

/// Base64 encoder, parameterized over the [`Engine`] (alphabet and
/// padding behavior) it encodes with.
#[derive(Clone)]
pub struct Base64Enc<E: Engine = GeneralPurpose>(
    BoundaryAwareCodecAsCodec<UnitCodecBase<Base64EncInner<E>, GROUP, ENCODED_GROUP>>,
);

/// It shows the engine's config and the number of pending bytes, but
/// not the engine's tables.
impl<E: Engine> core::fmt::Debug for Base64Enc<E>
where
    E::Config: core::fmt::Debug,
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Base64Enc")
            .field("config", self.0.get_ref().get_ref().engine.config())
            .field("pending_input", &self.0.get_ref().in_staged_len())
            .field("pending_output", &self.0.get_ref().out_staged_len())
            .finish_non_exhaustive()
    }
}

impl<E: Engine> Base64Enc<E> {
    /// Build a [`Base64Enc`] that encodes with a caller-supplied `Engine`
    /// (e.g. `base64::engine::general_purpose::URL_SAFE_NO_PAD`).
    pub fn with_engine(engine: E) -> Self {
        Self(BoundaryAwareCodecAsCodec::new(UnitCodecBase::new(
            Base64EncInner { engine },
        )))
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
