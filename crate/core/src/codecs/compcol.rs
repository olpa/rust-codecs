//! `compcol` encoders and decoders as [`BoundaryAwareCodec`]s.
//!
//! - `compcol` crate: <https://crates.io/crates/compcol>
//! - documentation: <https://docs.rs/compcol>
//! - source: <https://github.com/KarpelesLab/compcol>
//!
//! Behind the `compcol` feature flag.

use ::compcol::{
    Error as CompcolError, Flush as CompcolFlush, Progress as CompcolProgress,
    Status as CompcolStatus,
};

use crate::step::FinishPhase;
use crate::{
    BoundaryAwareCodec, BoundaryAwareProgress, DrainCodec, DrainProgress, Error, ErrorKind,
};

/// Return type of a single compcol `encode`/`decode`/`finish`/`flush` call.
pub(crate) type CompcolResult = Result<(CompcolProgress, CompcolStatus), CompcolError>;

/// What [`CompcolEncoderAsBoundaryAwareCodec`] does on [`DrainCodec::flush`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushMode {
    /// `flush` does not call the encoder.
    ///
    /// Use this mode when the driver calls `flush` too often. Each call
    /// of `compcol::Encoder::flush` not only writes the pending data, but
    /// also makes a sync point, which can be costly.
    Skip,
    /// `flush` calls `compcol::Encoder::flush` with this mode.
    Compcol(CompcolFlush),
}

/// The errors of the adapter. Private to this module.
impl Error {
    /// The compcol codec returned a status that its contract excludes.
    const SUBCODE_UNEXPECTED_STATUS: usize = 0x102;
    /// The compcol codec moved no bytes and did not end the work.
    const SUBCODE_NO_PROGRESS: usize = 0x103;

    /// Convert a compcol error.
    fn from_compcol(error: CompcolError, consumed: usize, written: usize) -> Self {
        let (kind, codec_subcode) = match error {
            CompcolError::Corrupt => (ErrorKind::CorruptStream, 1),
            CompcolError::UnexpectedEnd => (ErrorKind::CorruptStream, 2),
            CompcolError::OutputTooSmall => (ErrorKind::BehindLimits, 3),
            CompcolError::BadHeader => (ErrorKind::CorruptStream, 4),
            CompcolError::InvalidBlockType => (ErrorKind::CorruptStream, 5),
            CompcolError::InvalidHuffmanTree => (ErrorKind::CorruptStream, 6),
            CompcolError::InvalidDistance => (ErrorKind::CorruptStream, 7),
            CompcolError::ChecksumMismatch => (ErrorKind::CorruptStream, 8),
            CompcolError::TrailerMismatch => (ErrorKind::CorruptStream, 9),
            CompcolError::Unsupported => (ErrorKind::Unsupported, 10),
            CompcolError::OutputLimitExceeded => (ErrorKind::BehindLimits, 11),
            CompcolError::NeedDictionary => (ErrorKind::Unsupported, 12),
            // `CompcolError` is `#[non_exhaustive]`, so the compiler
            // requires this arm. It is for a variant that a later
            // compcol version adds.
            _ => (ErrorKind::ContractViolation, 0),
        };
        Self {
            kind,
            codec_subcode,
            consumed,
            written,
        }
    }

    /// An error of the kind `ContractViolation` that the adapter makes
    /// itself.
    fn contract_violation(codec_subcode: usize, consumed: usize, written: usize) -> Self {
        Self {
            kind: ErrorKind::ContractViolation,
            codec_subcode,
            consumed,
            written,
        }
    }

    /// The error for a compcol call that moved no bytes and did not end
    /// the work. compcol 0.7.8 codecs never cause it.
    fn no_progress(status: CompcolStatus, consumed: usize, written: usize) -> Self {
        let codec_subcode = if status == CompcolStatus::OutputFull {
            Self::SUBCODE_NO_PROGRESS
        } else {
            Self::SUBCODE_UNEXPECTED_STATUS
        };
        Self::contract_violation(codec_subcode, consumed, written)
    }

    /// The error for a compcol call that claims more bytes than it
    /// received.
    fn byte_count_claim(consumed: usize, written: usize) -> Self {
        Self::contract_violation(Self::SUBCODE_BYTE_COUNT_CLAIM, consumed, written)
    }
}

/// Fail if a compcol call claims more bytes than it received.
/// `consumed` and `written` are the counts before the call.
fn check_counts(
    progress: CompcolProgress,
    input_len: usize,
    output_len: usize,
    consumed: usize,
    written: usize,
) -> Result<(), Error> {
    if progress.consumed > input_len || progress.written > output_len {
        return Err(Error::byte_count_claim(consumed, written));
    }
    Ok(())
}

/// The latched error of the adapter.
///
/// After `Err`, compcol calls the inner codec poisoned. So the adapter
/// does not call it again. It returns this error instead.
#[derive(Debug, Clone, Copy)]
enum Failure {
    /// The inner codec returned this error.
    Compcol(CompcolError),
    /// The adapter made the error itself.
    Adapter {
        kind: ErrorKind,
        codec_subcode: usize,
    },
}

// ----
// Encoding and decoding kinds
// ----

mod sealed {
    use ::compcol::{Decoder, Encoder, Progress as CompcolProgress, Status as CompcolStatus};

    use super::{CompcolResult, FlushMode};

    /// What an encoder or a decoder adds to the adapter. The adapter
    /// calls the inner compcol codec only through this trait, so one
    /// adapter serves both.
    ///
    /// `Encoding` and `Decoding` implement it. The trait is sealed:
    /// other crates cannot name or implement it.
    pub trait CompcolKind<I> {
        /// `encode` or `decode`.
        fn step(&mut self, inner: &mut I, input: &[u8], output: &mut [u8]) -> CompcolResult;

        /// Write the output that the codec holds. If there is nothing to
        /// flush, write nothing and return `InputEmpty`.
        fn flush(&mut self, inner: &mut I, output: &mut [u8]) -> CompcolResult;

        fn finish(&mut self, inner: &mut I, output: &mut [u8]) -> CompcolResult;

        fn reset(&mut self, inner: &mut I);
    }

    /// The result of a flush that writes nothing. `drain_loop` turns it
    /// into `Done { written: 0 }`.
    const NOTHING_TO_FLUSH: CompcolResult = Ok((
        CompcolProgress {
            consumed: 0,
            written: 0,
        },
        CompcolStatus::InputEmpty,
    ));

    /// What an encoder adds to the adapter: its [`FlushMode`]. The kind of
    /// [`CompcolEncoderAsBoundaryAwareCodec`](super::CompcolEncoderAsBoundaryAwareCodec).
    #[derive(Debug, Clone)]
    pub struct Encoding {
        pub(super) flush_mode: FlushMode,
    }

    impl<E: Encoder> CompcolKind<E> for Encoding {
        fn step(&mut self, inner: &mut E, input: &[u8], output: &mut [u8]) -> CompcolResult {
            inner.encode(input, output)
        }

        fn flush(&mut self, inner: &mut E, output: &mut [u8]) -> CompcolResult {
            match self.flush_mode {
                FlushMode::Skip => NOTHING_TO_FLUSH,
                FlushMode::Compcol(mode) => inner.flush(output, mode),
            }
        }

        fn finish(&mut self, inner: &mut E, output: &mut [u8]) -> CompcolResult {
            inner.finish(output)
        }

        fn reset(&mut self, inner: &mut E) {
            inner.reset();
        }
    }

    /// What a decoder adds to the adapter: nothing. The kind of
    /// [`CompcolDecoderAsBoundaryAwareCodec`](super::CompcolDecoderAsBoundaryAwareCodec).
    #[derive(Debug, Clone)]
    pub struct Decoding;

    impl<D: Decoder> CompcolKind<D> for Decoding {
        fn step(&mut self, inner: &mut D, input: &[u8], output: &mut [u8]) -> CompcolResult {
            inner.decode(input, output)
        }

        /// compcol decoders have no flush method.
        fn flush(&mut self, _inner: &mut D, _output: &mut [u8]) -> CompcolResult {
            NOTHING_TO_FLUSH
        }

        fn finish(&mut self, inner: &mut D, output: &mut [u8]) -> CompcolResult {
            inner.finish(output)
        }

        fn reset(&mut self, inner: &mut D) {
            inner.reset();
        }
    }
}

use sealed::{CompcolKind, Decoding, Encoding};

// ----
// Generic adapter
// ----

/// The generic type behind [`CompcolEncoderAsBoundaryAwareCodec`] and
/// [`CompcolDecoderAsBoundaryAwareCodec`].
///
/// # Errors
///
/// After an error, compcol considers the inner codec poisoned, so the
/// adapter does not call it again.
///
/// Instead, the adapter latches the error: each later call of
/// `process_bounded`, `flush` and `finish` returns the same kind and
/// subcode, with `consumed` and `written` zero.
///
/// To remove the latched error, call [`reset`](Self::reset) or
/// [`clear_error`](Self::clear_error).
///
/// The subcode is opaque and not part of the API. To get the original
/// compcol error, call [`compcol_error`](Self::compcol_error).
#[derive(Debug, Clone)]
pub struct CompcolAsBoundaryAwareCodec<I, K> {
    inner: I,
    /// [`Encoding`] or [`Decoding`].
    kind: K,
    /// How far the adapter is in `finish`.
    finish_phase: FinishPhase,
    /// The latched error, if any.
    failure: Option<Failure>,
}

impl<I, K> CompcolAsBoundaryAwareCodec<I, K> {
    fn from_parts(inner: I, kind: K) -> Self {
        Self {
            inner,
            kind,
            finish_phase: FinishPhase::Open,
            failure: None,
        }
    }

    /// The inner compcol codec.
    ///
    /// Use this method to read the state of the codec. For example,
    /// after a zlib decoder returns `compcol::Error::NeedDictionary`,
    /// `get_ref().dictionary_id()` gives the ID of the dictionary that
    /// the decoder needs.
    pub fn get_ref(&self) -> &I {
        &self.inner
    }

    /// A mutable reference to the inner compcol codec, to configure it,
    /// for example to set a dictionary.
    ///
    /// Do not call `encode`, `decode`, `flush`, `finish` or `reset`. Do
    /// not replace the codec. The adapter keeps its own record of the
    /// codec state. To start a new stream, call
    /// [`reset`](Self::reset) of the adapter.
    pub fn get_mut(&mut self) -> &mut I {
        &mut self.inner
    }

    /// The inner compcol codec, by value.
    pub fn into_inner(self) -> I {
        self.inner
    }

    /// The compcol error, if any.
    ///
    /// The adapter can also make an error itself, not from compcol. For
    /// example, the inner codec does not obey its contract. For such an
    /// error, the method returns `None`.
    ///
    /// The adapter has no method that returns the latched error. The
    /// caller already has it from the call that failed.
    pub fn compcol_error(&self) -> Option<CompcolError> {
        match self.failure {
            Some(Failure::Compcol(error)) => Some(error),
            Some(Failure::Adapter { .. }) | None => None,
        }
    }

    /// Remove the latched error. Keep the state of the inner codec.
    ///
    /// Use this method as part of the recovery from a recoverable codec
    /// error, such as `compcol::Error::NeedDictionary`. Do not use
    /// `reset()` for the recovery, because it also resets the inner codec.
    pub fn clear_error(&mut self) {
        self.failure = None;
    }

    /// Return the latched error, if any, before a call to the inner
    /// codec.
    ///
    /// The counts are zero: the call that returns the error moves no
    /// bytes.
    fn check_not_failed(&self) -> Result<(), Error> {
        match self.failure {
            Some(Failure::Compcol(error)) => Err(Error::from_compcol(error, 0, 0)),
            Some(Failure::Adapter {
                kind,
                codec_subcode,
            }) => Err(Error {
                kind,
                codec_subcode,
                consumed: 0,
                written: 0,
            }),
            None => Ok(()),
        }
    }

    /// Convert a compcol error, latch it, and return it. Later calls
    /// return it and do not call the inner codec. `compcol_error()`
    /// gives the original compcol error.
    fn latch_compcol_error(
        &mut self,
        error: CompcolError,
        consumed: usize,
        written: usize,
    ) -> Error {
        self.failure = Some(Failure::Compcol(error));
        Error::from_compcol(error, consumed, written)
    }

    /// Latch an error that the adapter makes itself, and return it.
    /// Later calls return it and do not call the inner codec. No compcol
    /// error is behind it.
    fn latch_adapter_error(&mut self, error: Error) -> Error {
        self.failure = Some(Failure::Adapter {
            kind: error.kind,
            codec_subcode: error.codec_subcode,
        });
        error
    }
}

impl<I, K: CompcolKind<I>> CompcolAsBoundaryAwareCodec<I, K> {
    /// Reset the inner codec and the adapter for a new stream.
    pub fn reset(&mut self) {
        self.kind.reset(&mut self.inner);
        self.clear_error();
        self.finish_phase = FinishPhase::Open;
    }

    /// Repeat `step` (`encode` or `decode`) until `input` is consumed,
    /// `output` is full, or the stream ends. The stream end gives
    /// `Boundary`.
    fn transfer_loop(
        &mut self,
        input: &[u8],
        output: &mut [u8],
    ) -> Result<BoundaryAwareProgress, Error> {
        // An empty output is legal for our codecs: `Chain` and `Pump` pass
        // one when their output is full. Some compcol codecs fail on an
        // empty output (`lzx` gives `UnexpectedEnd` while it holds
        // decoded bytes), so do not call them. `OutputFilled` makes the
        // caller call again with room.
        if output.is_empty() {
            return Ok(BoundaryAwareProgress::OutputFilled { consumed: 0 });
        }
        let (mut consumed, mut written) = (0, 0);
        loop {
            let rest_in = &input[consumed..];
            let rest_out = &mut output[written..];
            let (in_len, out_len) = (rest_in.len(), rest_out.len());
            let (progress, status) = self
                .kind
                .step(&mut self.inner, rest_in, rest_out)
                .map_err(|error| self.latch_compcol_error(error, consumed, written))?;
            check_counts(progress, in_len, out_len, consumed, written)
                .map_err(|error| self.latch_adapter_error(error))?;
            consumed += progress.consumed;
            written += progress.written;

            if status == CompcolStatus::StreamEnd {
                return Ok(BoundaryAwareProgress::Boundary { consumed, written });
            }
            // The order of `OutputFilled` and `InputConsumed` is not
            // important.
            if written == output.len() {
                return Ok(BoundaryAwareProgress::OutputFilled { consumed });
            }
            if consumed == input.len() {
                return Ok(BoundaryAwareProgress::InputConsumed { written });
            }
            if progress.consumed == 0 && progress.written == 0 {
                return Err(self.latch_adapter_error(Error::no_progress(status, consumed, written)));
            }
        }
    }

    /// Repeat `step` (`flush` or `finish`) until it has no more output,
    /// or `output` is full.
    fn drain_loop(
        &mut self,
        output: &mut [u8],
        mut step: impl FnMut(&mut K, &mut I, &mut [u8]) -> CompcolResult,
    ) -> Result<DrainProgress, Error> {
        if output.is_empty() {
            return Ok(DrainProgress::OutputFilled);
        }
        let mut written = 0;
        loop {
            let rest_out = &mut output[written..];
            let out_len = rest_out.len();
            let (progress, status) = step(&mut self.kind, &mut self.inner, rest_out)
                .map_err(|error| self.latch_compcol_error(error, 0, written))?;
            check_counts(progress, 0, out_len, 0, written)
                .map_err(|error| self.latch_adapter_error(error))?;
            written += progress.written;

            if matches!(status, CompcolStatus::InputEmpty | CompcolStatus::StreamEnd) {
                return Ok(DrainProgress::Done { written });
            }
            if written == output.len() {
                return Ok(DrainProgress::OutputFilled);
            }
            if progress.written == 0 {
                return Err(self.latch_adapter_error(Error::no_progress(status, 0, written)));
            }
        }
    }
}

impl<I, K: CompcolKind<I>> DrainCodec for CompcolAsBoundaryAwareCodec<I, K> {
    /// After the first `finish` call, `flush` fails with
    /// [`ErrorKind::ContractViolation`]. To start a new stream, call
    /// [`reset`](Self::reset).
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.check_not_failed()?;
        self.finish_phase.check_open()?;
        self.drain_loop(output, K::flush)
    }

    /// If `finish` reported `Done`, a new call writes no bytes and
    /// reports `Done` again. It does not call the inner codec.
    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.check_not_failed()?;
        if self.finish_phase.is_finished() {
            return Ok(DrainProgress::Done { written: 0 });
        }
        self.finish_phase.start_finish();
        let progress = self.drain_loop(output, K::finish)?;
        if matches!(progress, DrainProgress::Done { .. }) {
            self.finish_phase.finish_done();
        }
        Ok(progress)
    }
}

impl<I, K: CompcolKind<I>> BoundaryAwareCodec for CompcolAsBoundaryAwareCodec<I, K> {
    /// This method can call `encode` or `decode` of the inner codec
    /// several times.
    fn process_bounded(
        &mut self,
        input: &[u8],
        output: &mut [u8],
    ) -> Result<BoundaryAwareProgress, Error> {
        self.check_not_failed()?;
        self.finish_phase.check_open()?;
        self.transfer_loop(input, output)
    }
}

// Lets a `&mut` adapter and a boxed adapter stand in anywhere a
// `BoundaryAwareCodec` is expected, so the caller keeps the adapter.
crate::forward_boundary_aware!([I, K: CompcolKind<I>] CompcolAsBoundaryAwareCodec<I, K>);

// ----
// Encoder and decoder aliases
// ----

/// A `compcol::Encoder` as a [`BoundaryAwareCodec`].
///
/// This type is [`CompcolAsBoundaryAwareCodec`] for an encoder.
///
/// ```
/// # use rust_codecs_core::compcol::{CompcolEncoderAsBoundaryAwareCodec, FlushMode};
/// let codec = CompcolEncoderAsBoundaryAwareCodec::new(
///     compcol::gzip::Encoder::new(),
///     FlushMode::Skip,
/// );
/// ```
///
/// To get a plain [`Codec`](crate::Codec), wrap `codec` in
/// [`BoundaryAwareCodecAsCodec`](crate::boundary_as_codec::BoundaryAwareCodecAsCodec).
pub type CompcolEncoderAsBoundaryAwareCodec<E> = CompcolAsBoundaryAwareCodec<E, Encoding>;

impl<E> CompcolEncoderAsBoundaryAwareCodec<E> {
    /// An encoder adapter for `inner`.
    ///
    /// `flush_mode` sets what [`DrainCodec::flush`] does.
    pub fn new(inner: E, flush_mode: FlushMode) -> Self {
        Self::from_parts(inner, Encoding { flush_mode })
    }

    /// The current flush mode.
    pub fn flush_mode(&self) -> FlushMode {
        self.kind.flush_mode
    }

    /// Set the flush mode. The next call of `flush` uses the new mode.
    pub fn set_flush_mode(&mut self, flush_mode: FlushMode) {
        self.kind.flush_mode = flush_mode;
    }
}

/// A `compcol::Decoder` as a [`BoundaryAwareCodec`].
///
/// This type is [`CompcolAsBoundaryAwareCodec`] for a decoder.
///
/// ```
/// # use rust_codecs_core::compcol::CompcolDecoderAsBoundaryAwareCodec;
/// let codec = CompcolDecoderAsBoundaryAwareCodec::new(
///     compcol::gzip::Decoder::new().with_multi_member(false),
/// );
/// ```
///
/// To get a plain [`Codec`](crate::Codec), wrap `codec` in
/// [`BoundaryAwareCodecAsCodec`](crate::boundary_as_codec::BoundaryAwareCodecAsCodec).
/// Warning: many compcol formats, such as zlib and brotli, mark the
/// end of the stream in the data. The decoder reports a boundary at
/// this mark, even when no data follows it. To use such a decoder as a
/// plain `Codec`, add your own logic for the boundary.
pub type CompcolDecoderAsBoundaryAwareCodec<D> = CompcolAsBoundaryAwareCodec<D, Decoding>;

impl<D> CompcolDecoderAsBoundaryAwareCodec<D> {
    /// A decoder adapter for `inner`.
    pub fn new(inner: D) -> Self {
        Self::from_parts(inner, Decoding)
    }
}

// ----
// Tests
// ----

#[cfg(all(test, feature = "alloc"))]
mod tests {
    use alloc::{boxed::Box, vec::Vec};

    use ::compcol::{gzip, zlib, Encoder, Flush};

    use super::*;
    use crate::sources_and_sinks::vec::VecSink;
    use crate::stream_to_stream;
    use crate::test_support::{OneByteAtATimeSink, SplitSource};
    use core::num::NonZeroUsize;

    fn sample() -> Vec<u8> {
        let mut data = Vec::new();
        for i in 0..2000u32 {
            data.extend_from_slice(b"compcol adapter ");
            // Vary the content, and add binary bytes, including zeros.
            data.extend_from_slice(&i.to_le_bytes());
        }
        data
    }

    /// Run `codec` over `input` with `stream_to_stream`. The source
    /// gives at most `chunk_size` bytes at a time. If `chunk_size` is 1,
    /// the sink also offers 1 byte at a time. Return the output and the
    /// number of consumed bytes.
    fn run(
        codec: &mut dyn BoundaryAwareCodec,
        input: &[u8],
        chunk_size: usize,
    ) -> (Vec<u8>, usize) {
        let mut source = SplitSource {
            bytes: input,
            pos: 0,
            chunk_size,
        };
        if chunk_size == 1 {
            let mut sink = OneByteAtATimeSink::new();
            let counts = stream_to_stream(&mut source, codec, &mut sink).unwrap();
            return (sink.bytes, counts.consumed);
        }
        let mut sink = VecSink::with_max_window(Vec::new(), NonZeroUsize::new(chunk_size).unwrap());
        let counts = stream_to_stream(&mut source, codec, &mut sink).unwrap();
        (sink.into_inner(), counts.consumed)
    }

    fn compress(encoder: impl Encoder, data: &[u8]) -> Vec<u8> {
        let mut codec = CompcolEncoderAsBoundaryAwareCodec::new(encoder, FlushMode::Skip);
        run(&mut codec, data, 4096).0
    }

    fn own_error(kind: ErrorKind, codec_subcode: usize, consumed: usize, written: usize) -> Error {
        Error {
            kind,
            codec_subcode,
            consumed,
            written,
        }
    }

    #[test]
    fn round_trip_with_small_and_large_chunks() {
        let data = sample();
        for chunk in [1, 7, 4096] {
            let mut enc =
                CompcolEncoderAsBoundaryAwareCodec::new(gzip::Encoder::new(), FlushMode::Skip);
            let (compressed, _) = run(&mut enc, &data, chunk);
            assert!(compressed.len() < data.len() / 4, "chunk {chunk}");

            let mut dec = CompcolDecoderAsBoundaryAwareCodec::new(gzip::Decoder::new());
            let (plain, _) = run(&mut dec, &compressed, chunk);
            assert_eq!(plain, data, "chunk {chunk}");
        }
    }

    #[test]
    fn boundary_aware_decoder_reads_members_one_by_one() {
        let mut input = compress(gzip::Encoder::new(), b"first member");
        input.extend(compress(gzip::Encoder::new(), b"second member"));
        input.extend(compress(gzip::Encoder::new(), b"third member"));

        for chunk in [1, 4096] {
            let mut codec = CompcolDecoderAsBoundaryAwareCodec::new(
                gzip::Decoder::new().with_multi_member(false),
            );
            let mut pos = 0;

            let (output, consumed) = run(&mut codec, &input[pos..], chunk);
            assert_eq!(output, b"first member", "chunk {chunk}");
            pos += consumed;

            codec.reset();

            let (output, consumed) = run(&mut codec, &input[pos..], chunk);
            assert_eq!(output, b"second member", "chunk {chunk}");
            pos += consumed;

            codec.reset();

            let (output, consumed) = run(&mut codec, &input[pos..], chunk);
            assert_eq!(output, b"third member", "chunk {chunk}");
            pos += consumed;

            assert_eq!(pos, input.len(), "chunk {chunk}");
        }
    }

    #[test]
    fn continue_after_a_recoverable_error() {
        let dictionary = b"a preset dictionary for zlib";
        let compressed = compress(
            zlib::Encoder::new().with_dictionary(dictionary),
            b"a preset dictionary helps",
        );

        let mut dec = CompcolDecoderAsBoundaryAwareCodec::new(zlib::Decoder::new());
        let mut out = [0u8; 64];
        let error = dec.process_bounded(&compressed, &mut out).unwrap_err();
        assert_eq!(error.kind, ErrorKind::Unsupported);
        assert_eq!(error.codec_subcode, 12);
        assert_eq!(dec.compcol_error(), Some(::compcol::Error::NeedDictionary));
        assert!(dec.get_ref().dictionary_id().is_some());

        dec.get_mut().set_dictionary(dictionary).unwrap();
        dec.clear_error();
        assert_eq!(dec.compcol_error(), None);

        let rest = &compressed[error.consumed..];
        let progress = dec.process_bounded(rest, &mut out).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::Boundary {
                consumed: rest.len(),
                written: 25
            }
        );
        assert_eq!(&out[..25], b"a preset dictionary helps");
    }

    #[test]
    fn calls_after_finish_fail_until_reset() {
        let after_finish = own_error(
            ErrorKind::ContractViolation,
            Error::SUBCODE_AFTER_FINISH,
            0,
            0,
        );
        let compressed = compress(gzip::Encoder::new(), b"once");
        let mut dec = CompcolDecoderAsBoundaryAwareCodec::new(gzip::Decoder::new());
        run(&mut dec, &compressed, 64);

        let mut out = [0u8; 64];
        assert_eq!(dec.process_bounded(b"x", &mut out), Err(after_finish));
        assert_eq!(dec.flush(&mut out), Err(after_finish));
        assert_eq!(dec.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));
        assert_eq!(dec.compcol_error(), None);

        dec.reset();
        assert_eq!(run(&mut dec, &compressed, 64).0, b"once");
    }

    #[test]
    fn flush_sync_is_passed_to_the_compcol_codec() {
        // The adapter passes `Flush::Sync` to compcol. A zlib encoder writes
        // bytes on each sync flush, so `written > 0` shows that the call
        // reached it.
        let mut enc = CompcolEncoderAsBoundaryAwareCodec::new(
            zlib::Encoder::new(),
            FlushMode::Compcol(Flush::Sync),
        );
        let mut buf = [0u8; 256];
        let mut pos = 0;

        let progress = enc.process_bounded(b"hello, ", &mut buf[pos..]).unwrap();
        let BoundaryAwareProgress::InputConsumed { written } = progress else {
            panic!("unexpected: {progress:?}");
        };
        pos += written;
        let progress = enc.flush(&mut buf[pos..]).unwrap();
        let DrainProgress::Done { written } = progress else {
            panic!("unexpected: {progress:?}");
        };
        assert!(written > 0, "the first flush wrote nothing");
        pos += written;

        let progress = enc.process_bounded(b"sync", &mut buf[pos..]).unwrap();
        let BoundaryAwareProgress::InputConsumed { written } = progress else {
            panic!("unexpected: {progress:?}");
        };
        pos += written;
        let progress = enc.flush(&mut buf[pos..]).unwrap();
        let DrainProgress::Done { written } = progress else {
            panic!("unexpected: {progress:?}");
        };
        assert!(written > 0, "the second flush wrote nothing");
        pos += written;

        let progress = enc.finish(&mut buf[pos..]).unwrap();
        let DrainProgress::Done { written } = progress else {
            panic!("unexpected: {progress:?}");
        };
        pos += written;

        let mut dec = CompcolDecoderAsBoundaryAwareCodec::new(zlib::Decoder::new());
        let (output, _) = run(&mut dec, &buf[..pos], 4096);
        assert_eq!(output, b"hello, sync");
    }

    #[test]
    fn stream_to_stream_takes_a_lent_adapter() {
        let dictionary = b"a preset dictionary for zlib";
        let compressed = compress(
            zlib::Encoder::new().with_dictionary(dictionary),
            b"a preset dictionary helps",
        );
        let mut dec = CompcolDecoderAsBoundaryAwareCodec::new(zlib::Decoder::new());
        let mut source = SplitSource {
            bytes: &compressed,
            pos: 0,
            chunk_size: 4096,
        };
        let mut sink = VecSink::new(Vec::new());

        let result = stream_to_stream(&mut source, &mut dec, &mut sink);

        // The caller still has the adapter and can ask for the cause.
        assert!(result.is_err());
        assert_eq!(dec.compcol_error(), Some(::compcol::Error::NeedDictionary));
    }

    #[test]
    fn stream_to_stream_takes_a_boxed_adapter() {
        let compressed = compress(gzip::Encoder::new(), b"boxed");
        let dec = Box::new(CompcolDecoderAsBoundaryAwareCodec::new(gzip::Decoder::new()));
        let mut source = SplitSource {
            bytes: &compressed,
            pos: 0,
            chunk_size: 4096,
        };
        let mut sink = VecSink::new(Vec::new());

        stream_to_stream(&mut source, dec, &mut sink).unwrap();

        assert_eq!(sink.into_inner(), b"boxed");
    }
}
