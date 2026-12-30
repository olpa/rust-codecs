//! Test doubles shared by more than one module of the crate.

use core::fmt::Debug;

use crate::unit_codec_base::{
    Converted, StagedProgress, StepProgress, UnitAlignedInner, UnitCodecBase,
};
use crate::{
    BoundaryAwareCodec, BoundaryAwareCodecAsCodec, BoundaryAwareProgress, Codec, DrainCodec,
    DrainProgress, DriveErrorKind, Error, ErrorKind, Progress, Source,
};

/// Check that `kind` is a latched codec error. A latched error has
/// the kind from `FailsAfterInner` and zero counts.
pub(crate) fn assert_latched<EI: Debug, EO: Debug>(kind: &DriveErrorKind<EI, EO>) {
    let latched = Error {
        kind: ErrorKind::CorruptStream,
        codec_subcode: 0,
        consumed: 0,
        written: 0,
    };
    assert!(
        matches!(kind, DriveErrorKind::Codec(e) if *e == latched),
        "expected the latched codec error, got {kind:?}",
    );
}

/// Check that `kind` is the error that replaces an overclaim:
/// the kind `ContractViolation` and zero counts.
pub(crate) fn assert_overclaim_rejected<EI: Debug, EO: Debug>(kind: &DriveErrorKind<EI, EO>) {
    let violation = Error {
        kind: ErrorKind::ContractViolation,
        codec_subcode: Error::SUBCODE_BYTE_COUNT_CLAIM,
        consumed: 0,
        written: 0,
    };
    assert!(
        matches!(kind, DriveErrorKind::Codec(e) if *e == violation),
        "expected the byte count claim error with zero counts, got {kind:?}",
    );
}

/// A codec that holds output:
/// - At the start, holds `held` of 'X'.
/// - For each input byte, adds `per_input` of 'X' to hold.
/// - Each call releases the held 'X's, as many as fit.
/// - Takes new input only after it releases all held 'X's.
///
/// `finish` first releases the held 'X's, then emits the trailer.
///
/// Counts its `flush` calls.
#[derive(Default)]
pub(crate) struct HoldsOutput {
    pub(crate) held: usize,
    pub(crate) per_input: usize,
    pub(crate) trailer: &'static [u8],
    pub(crate) trailer_written: usize,
    pub(crate) flush_calls: usize,
}

impl HoldsOutput {
    fn release_held(&mut self, output: &mut [u8]) -> usize {
        let n = self.held.min(output.len());
        output[..n].fill(b'X');
        self.held -= n;
        n
    }
}

impl DrainCodec for HoldsOutput {
    /// Releases the held 'X's. Does not emit the trailer.
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.flush_calls += 1;
        let n = self.release_held(output);
        if self.held > 0 {
            return Ok(DrainProgress::OutputFilled);
        }
        Ok(DrainProgress::Done { written: n })
    }

    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        let n = self.release_held(output);
        if self.held > 0 {
            return Ok(DrainProgress::OutputFilled);
        }
        let rest = &mut output[n..];
        let left = &self.trailer[self.trailer_written..];
        let m = left.len().min(rest.len());
        rest[..m].copy_from_slice(&left[..m]);
        self.trailer_written += m;
        if self.trailer_written == self.trailer.len() {
            Ok(DrainProgress::Done { written: n + m })
        } else {
            Ok(DrainProgress::OutputFilled)
        }
    }
}

impl Codec for HoldsOutput {
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        let n = self.release_held(output);
        if self.held > 0 {
            return Ok(Progress::OutputFilled { consumed: 0 });
        }
        self.held = self.per_input * input.len();
        Ok(Progress::InputConsumed { written: n })
    }
}

/// Adds an in-band end to a plain `Codec`:
/// - Passes input bytes to `inner` until it finds a `|`.
/// - Consumes the `|` and reports `Boundary`.
/// - `finish` calls `inner.finish`. Then `inner` writes its remaining
///   output.
///
/// Counts its `finish` calls.
#[derive(Default)]
pub(crate) struct EndsAtBar<C> {
    pub(crate) inner: C,
    pub(crate) finish_calls: usize,
}

impl<C: Codec> DrainCodec for EndsAtBar<C> {
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.inner.flush(output)
    }

    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.finish_calls += 1;
        self.inner.finish(output)
    }
}

impl<C: Codec> BoundaryAwareCodec for EndsAtBar<C> {
    fn process_bounded(
        &mut self,
        input: &[u8],
        output: &mut [u8],
    ) -> Result<BoundaryAwareProgress, Error> {
        let Some(marker) = input.iter().position(|&b| b == b'|') else {
            return self.inner.process(input, output).map(Into::into);
        };
        Ok(match self.inner.process(&input[..marker], output)? {
            Progress::InputConsumed { written } => BoundaryAwareProgress::Boundary {
                consumed: marker + 1,
                written,
            },
            Progress::OutputFilled { consumed } => BoundaryAwareProgress::OutputFilled { consumed },
        })
    }
}

/// Answers every `process` call with `process`, and every `finish`
/// call with `drain`. Does not check the buffers, so a test can make
/// it lie about its byte counts.
pub(crate) struct Scripted {
    pub(crate) process: BoundaryAwareProgress,
    pub(crate) drain: DrainProgress,
}

impl DrainCodec for Scripted {
    fn flush(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
        Ok(DrainProgress::Done { written: 0 })
    }

    fn finish(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
        Ok(self.drain)
    }
}

impl BoundaryAwareCodec for Scripted {
    fn process_bounded(
        &mut self,
        _input: &[u8],
        _output: &mut [u8],
    ) -> Result<BoundaryAwareProgress, Error> {
        Ok(self.process)
    }
}

/// Fails every call. The error claims more bytes than the buffers of
/// the call hold:
/// - `process` claims 1 byte more than the input and 1 byte more
///   than the output.
/// - `flush` and `finish` claim 1 byte more than the output.
///
/// A driver must replace this error with the error of the kind
/// `ContractViolation`.
pub(crate) struct FailsWithOverclaim;

impl DrainCodec for FailsWithOverclaim {
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        Err(Error {
            kind: ErrorKind::CorruptStream,
            codec_subcode: 0,
            consumed: 0,
            written: output.len() + 1,
        })
    }

    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        Err(Error {
            kind: ErrorKind::CorruptStream,
            codec_subcode: 0,
            consumed: 0,
            written: output.len() + 1,
        })
    }
}

impl Codec for FailsWithOverclaim {
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        Err(Error {
            kind: ErrorKind::CorruptStream,
            codec_subcode: 0,
            consumed: input.len() + 1,
            written: output.len() + 1,
        })
    }
}

/// Runs `inner`, then turns its result into an error. The error
/// carries the counts of the result, so the bytes that `inner` wrote
/// still count.
///
/// The first `ok_calls` calls return the result of `inner` without
/// change. Then every `process`, `flush` and `finish` call fails. The
/// error has the kind `CorruptStream` and the subcode `codec_subcode`.
///
/// Counts its calls.
#[derive(Default)]
pub(crate) struct FailsAfterInner<C> {
    pub(crate) inner: C,
    pub(crate) ok_calls: usize,
    pub(crate) calls: usize,
    pub(crate) codec_subcode: usize,
}

impl<C> FailsAfterInner<C> {
    fn fail_drain(
        &mut self,
        output_len: usize,
        result: Result<DrainProgress, Error>,
    ) -> Result<DrainProgress, Error> {
        self.calls += 1;
        if self.calls <= self.ok_calls {
            return result;
        }
        let written = match result? {
            DrainProgress::Done { written } => written,
            DrainProgress::OutputFilled => output_len,
        };
        Err(Error {
            kind: ErrorKind::CorruptStream,
            codec_subcode: self.codec_subcode,
            consumed: 0,
            written,
        })
    }
}

impl<C: Codec> DrainCodec for FailsAfterInner<C> {
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        let result = self.inner.flush(output);
        self.fail_drain(output.len(), result)
    }

    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        let result = self.inner.finish(output);
        self.fail_drain(output.len(), result)
    }
}

impl<C: Codec> Codec for FailsAfterInner<C> {
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        self.calls += 1;
        let result = self.inner.process(input, output);
        if self.calls <= self.ok_calls {
            return result;
        }
        let (consumed, written) = match result? {
            Progress::InputConsumed { written } => (input.len(), written),
            Progress::OutputFilled { consumed } => (consumed, output.len()),
        };
        Err(Error {
            kind: ErrorKind::CorruptStream,
            codec_subcode: self.codec_subcode,
            consumed,
            written,
        })
    }
}

/// Consumes everything and writes nothing, like a checksum pass with
/// no output stream.
pub(crate) struct DropEverything;

impl DrainCodec for DropEverything {
    fn flush(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
        Ok(DrainProgress::Done { written: 0 })
    }

    fn finish(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
        Ok(DrainProgress::Done { written: 0 })
    }
}

impl Codec for DropEverything {
    fn process(&mut self, _input: &[u8], _output: &mut [u8]) -> Result<Progress, Error> {
        Ok(Progress::InputConsumed { written: 0 })
    }
}

/// A `Source` that gives a maximum of `chunk_size` bytes in each
/// chunk.
pub(crate) struct SplitSource<'a> {
    pub(crate) bytes: &'a [u8],
    pub(crate) pos: usize,
    pub(crate) chunk_size: usize,
}

impl Source for SplitSource<'_> {
    type Error = core::convert::Infallible;

    fn chunk(&mut self) -> Result<Option<&[u8]>, Self::Error> {
        let end = (self.pos + self.chunk_size).min(self.bytes.len());
        Ok((self.pos < self.bytes.len()).then_some(&self.bytes[self.pos..end]))
    }

    fn consume(&mut self, amount: usize) {
        self.pos += amount;
    }
}

/// A `Sink` that never offers more than one byte of spare room per
/// call, unlike `VecSink`, whose growth is capacity-driven and can
/// jump to many bytes at once.
#[cfg(feature = "alloc")]
pub(crate) struct OneByteAtATimeSink {
    pub(crate) bytes: alloc::vec::Vec<u8>,
    slot: [u8; 1],
}

#[cfg(feature = "alloc")]
impl OneByteAtATimeSink {
    pub(crate) fn new() -> Self {
        Self {
            bytes: alloc::vec::Vec::new(),
            slot: [0],
        }
    }
}

#[cfg(feature = "alloc")]
impl crate::Sink for OneByteAtATimeSink {
    type Error = core::convert::Infallible;

    fn spare(&mut self) -> Result<Option<&mut [u8]>, Self::Error> {
        Ok(Some(&mut self.slot))
    }

    fn commit(&mut self, amount: usize) -> Result<(), crate::CommitError<Self::Error>> {
        if amount > 0 {
            self.bytes.push(self.slot[0]);
        }
        Ok(())
    }
}

/// Collects bytes in a fixed array. It replaces `Vec`, so the tests
/// do not need `alloc`.
pub(crate) struct Collected {
    bytes: [u8; 1024],
    len: usize,
}

impl Collected {
    pub(crate) fn new() -> Self {
        Self {
            bytes: [0; 1024],
            len: 0,
        }
    }

    pub(crate) fn extend_from_slice(&mut self, data: &[u8]) {
        self.bytes[self.len..self.len + data.len()].copy_from_slice(data);
        self.len += data.len();
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

/// A writer that takes `budget` bytes, then fails with one stall
/// error. It does this `stalls` times. Then it takes all bytes. It
/// records the bytes that it takes.
///
/// It implements the writer traits of `std`, `embedded_io` and
/// [`EintrWrite`](crate::sources_and_sinks::shared_io::EintrWrite).
/// The stall error is `WouldBlock` for `std`, `TimedOut` for
/// `embedded_io`, and `"would-block"` for `EintrWrite`. `embedded_io`
/// has no `WouldBlock`, and a caller recovers from `TimedOut` in the
/// same way.
pub(crate) struct Stalls {
    received: Collected,
    budget: usize,
    left: usize,
    stalls: usize,
}

impl Stalls {
    pub(crate) fn new(budget: usize, stalls: usize) -> Self {
        Self {
            received: Collected::new(),
            budget,
            left: budget,
            stalls,
        }
    }

    /// A writer that never stalls.
    pub(crate) fn never() -> Self {
        Self::new(0, 0)
    }

    pub(crate) fn received(&self) -> &[u8] {
        self.received.as_slice()
    }

    /// Take some bytes of `buf`, and return their count. Return `None`
    /// for a stall.
    fn take(&mut self, buf: &[u8]) -> Option<usize> {
        if self.stalls == 0 {
            self.received.extend_from_slice(buf);
            return Some(buf.len());
        }
        if self.left == 0 {
            self.stalls -= 1;
            self.left = self.budget;
            return None;
        }
        let n = buf.len().min(self.left);
        self.left -= n;
        self.received.extend_from_slice(&buf[..n]);
        Some(n)
    }
}

impl Debug for Stalls {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Stalls")
            .field("received", &self.received())
            .finish_non_exhaustive()
    }
}

impl crate::sources_and_sinks::shared_io::EintrWrite for Stalls {
    type Error = &'static str;

    fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
        self.take(buf).ok_or("would-block")
    }

    fn is_interrupted(_err: &Self::Error) -> bool {
        false
    }

    fn zero_write_error() -> Self::Error {
        "zero-write"
    }
}

#[cfg(feature = "std")]
impl std::io::Write for Stalls {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.take(buf)
            .ok_or_else(|| std::io::ErrorKind::WouldBlock.into())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(feature = "embedded-io")]
impl embedded_io::ErrorType for Stalls {
    type Error = embedded_io::ErrorKind;
}

#[cfg(feature = "embedded-io")]
impl embedded_io::Write for Stalls {
    fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
        self.take(buf).ok_or(embedded_io::ErrorKind::TimedOut)
    }

    fn flush(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
}

/// A toy encoder with atomic units, on [`UnitCodecBase`]. It has the unit
/// sizes of Base64, but the output is easy to read:
/// - Each group of 3 input bytes becomes the same 3 bytes and a `.`.
///   For example, `abc` becomes `abc.`.
/// - At the end of the stream, a short group of 1 or 2 bytes gets `_`
///   bytes to fill it up to 3 bytes, then a `.`. For example, `ab`
///   becomes `ab_.`.
/// - The last byte of the stream is a `$`. For example, `abcd`
///   becomes `abc.d__.$`, and an empty input becomes `$`.
///
/// Any bytes are valid input.
pub(crate) struct DotGroupEnc(
    BoundaryAwareCodecAsCodec<
        UnitCodecBase<DotGroupEncInner, { DotGroupEnc::IN_GROUP_LEN }, { DotGroupEnc::END_LEN }>,
    >,
);

impl DotGroupEnc {
    pub(crate) const IN_GROUP_LEN: usize = 3;
    pub(crate) const OUT_GROUP_LEN: usize = 4;
    /// The end of the stream: the short final group and the `$`.
    pub(crate) const END_LEN: usize = Self::OUT_GROUP_LEN + 1;

    pub(crate) fn new() -> Self {
        Self(BoundaryAwareCodecAsCodec::new(UnitCodecBase::new(
            DotGroupEncInner,
        )))
    }
}

impl DrainCodec for DotGroupEnc {
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.flush(output)
    }

    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.finish(output)
    }
}

impl Codec for DotGroupEnc {
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        self.0.process(input, output)
    }
}

/// The inner codec of [`DotGroupEnc`]: it encodes whole groups.
pub(crate) struct DotGroupEncInner;

impl DotGroupEncInner {
    /// Encode `group` into the start of `dst`. `group` has 1 to 3
    /// bytes. `dst` must have room for one output unit.
    fn encode_group(group: &[u8], dst: &mut [u8]) {
        let (data, dot) = dst[..DotGroupEnc::OUT_GROUP_LEN].split_at_mut(DotGroupEnc::IN_GROUP_LEN);
        data.fill(b'_');
        data[..group.len()].copy_from_slice(group);
        dot[0] = b'.';
    }
}

impl UnitAlignedInner for DotGroupEncInner {
    /// Encode the whole groups that fit. It defers the group that
    /// does not fit, or the incomplete group at the end.
    fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error> {
        let groups = (input.len() / DotGroupEnc::IN_GROUP_LEN)
            .min(output.len() / DotGroupEnc::OUT_GROUP_LEN);
        let consumed = groups * DotGroupEnc::IN_GROUP_LEN;
        let written = groups * DotGroupEnc::OUT_GROUP_LEN;
        let (groups_in, _) = input[..consumed].as_chunks::<{ DotGroupEnc::IN_GROUP_LEN }>();
        let (groups_out, _) = output[..written].as_chunks_mut::<{ DotGroupEnc::OUT_GROUP_LEN }>();
        for (group, out) in groups_in.iter().zip(groups_out) {
            Self::encode_group(group, out);
        }
        Ok(StepProgress::Converted(Converted {
            consumed,
            written,
            stage_next_unit: consumed < input.len(),
        }))
    }

    fn step_staged(&mut self, staged: &[u8], output: &mut [u8]) -> Result<StagedProgress, Error> {
        if staged.len() < DotGroupEnc::IN_GROUP_LEN {
            return Ok(StagedProgress::NeedMore);
        }
        Self::encode_group(&staged[..DotGroupEnc::IN_GROUP_LEN], output);
        Ok(StagedProgress::Done {
            consumed: DotGroupEnc::IN_GROUP_LEN,
            written: DotGroupEnc::OUT_GROUP_LEN,
        })
    }

    /// Encode the short final group, if there is one. Then write the
    /// `$`.
    fn end(&mut self, partial: &[u8], output: &mut [u8]) -> Result<usize, Error> {
        let mut written = 0;
        if !partial.is_empty() {
            Self::encode_group(partial, output);
            written = DotGroupEnc::OUT_GROUP_LEN;
        }
        output[written] = b'$';
        Ok(written + 1)
    }
}
