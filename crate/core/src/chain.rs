//! [`Chain`]: compose two codecs into one codec.

use crate::boundary_as_codec::BoundaryAwareCodecAsCodec;
use crate::protocol::forward_boundary_aware;
use crate::step::{boundary_aware_step, codec_step, finish_step, flush_step};
use crate::{
    BoundaryAwareCodec, BoundaryAwareProgress, Codec, DrainCodec, DrainProgress, EmptyBufferError,
    Error, ErrorKind, TransferCounts,
};

/// Compose two codecs into a single codec.
///
/// Bytes flow `first` -> staging buffer -> `second`.
///
/// `Chain` is itself a `BoundaryAwareCodec`, so chains of chains work.
///
/// When `first` reports a boundary, the chain reports it at once,
/// with the input that `first` consumed. The staging buffer can still
/// hold bytes. `finish` sends them through `second`.
///
/// When `first` and `second` are plain `Codec`s, the chain never
/// reports a boundary. Then [`Chain::into_plain_codec`] makes it a
/// plain [`Codec`].
///
/// # `Chain` vs. wrapping `first` and `second` separately
///
/// Prefer [`stream_to_stream`](crate::stream_to_stream) in library code.
///
/// ```text
/// let chain = Chain::new(first, second, staging).unwrap();
/// stream_to_stream(input, chain, output);
/// ```
///
/// and
///
/// ```text
/// let mut reader = CodecReader::new(input, first, inbuf);
/// let mut writer = CodecWriter::new(output, second, outbuf);
/// io::copy(&mut reader, &mut writer);
/// // reader.finish(); automatically on eof
/// writer.finish();
/// ```
///
/// do the same work, but `stream_to_stream` calls `finish` automatically.
///
/// Also, the first form needs no I/O backend at all. Its parameters
/// are the [`Source`](crate::Source) and [`Sink`](crate::Sink) traits,
/// not `std::io` or `embedded_io`.
/// `CodecReader` and `CodecWriter` exist for those two backends, but a
/// custom `Source`/`Sink` implementation might not have one.
pub struct Chain<A, B, S> {
    first: A,
    second: B,
    staging: S,
    /// Bytes in `staging[stage_start..stage_end]` are valid: produced
    /// by `first`, not drained by `second`.
    stage_start: usize,
    stage_end: usize,
    /// How far the chain is in its stream.
    phase: ChainPhase,
    /// Set when `first.flush` reports `Done`. Then the next `flush`
    /// calls skip `first`. Cleared when the chain's `flush` reports
    /// `Done` or fails, and by `process_bounded`.
    ///
    /// This flag is not a part of `phase`. A flush cycle can run in
    /// more than one phase: in `Open` and in `AtBoundary`.
    first_flushed: bool,
    /// The error of the chain, pending or latched. To see when and
    /// how the chain reports it, refer to `deliver_error_if_due`.
    failure: Option<Failure>,
}

/// The state of an error in the chain. To see what each state means
/// and how the chain changes it, refer to `Chain::deliver_error_if_due`.
#[derive(Clone, Copy, Debug)]
enum Failure {
    FirstPending {
        kind: ErrorKind,
        codec_subcode: usize,
    },
    LatchedFromFirst {
        kind: ErrorKind,
        codec_subcode: usize,
    },
    LatchedFromSecond {
        kind: ErrorKind,
        codec_subcode: usize,
    },
    LatchedFromBoth {
        first_kind: ErrorKind,
        first_codec_subcode: usize,
        second_kind: ErrorKind,
        second_codec_subcode: usize,
    },
}

/// How far the chain is in its stream. It moves only forward:
/// `Open` -> `AtBoundary` (optional) -> `FinishingFirst` ->
/// `FinishingSecond` -> `Finished`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChainPhase {
    /// The chain takes input.
    Open,
    /// `first` reported a boundary. Only `flush` and `finish` can
    /// follow.
    AtBoundary,
    /// `finish` was called. `first.finish` did not report `Done` yet.
    FinishingFirst,
    /// `first.finish` reported `Done`. The chain's `finish` did not
    /// report `Done` yet.
    FinishingSecond,
    /// The chain's `finish` reported `Done`.
    Finished,
}

impl ChainPhase {
    /// Fail if the chain must not take input. Call it before
    /// `process_bounded`.
    ///
    /// The counts of the error are zero: the call moves no bytes.
    fn check_input(self) -> Result<(), Error> {
        match self {
            Self::Open => Ok(()),
            Self::AtBoundary => Err(contract_violation(Error::SUBCODE_AFTER_BOUNDARY)),
            Self::FinishingFirst | Self::FinishingSecond | Self::Finished => {
                Err(contract_violation(Error::SUBCODE_AFTER_FINISH))
            }
        }
    }

    /// Fail if the chain must not flush. Call it before `flush`.
    ///
    /// The counts of the error are zero: the call moves no bytes.
    fn check_flush(self) -> Result<(), Error> {
        match self {
            Self::Open | Self::AtBoundary => Ok(()),
            Self::FinishingFirst | Self::FinishingSecond | Self::Finished => {
                Err(contract_violation(Error::SUBCODE_AFTER_FINISH))
            }
        }
    }
}

/// An error of the kind `ContractViolation` with zero counts.
fn contract_violation(codec_subcode: usize) -> Error {
    Error {
        kind: ErrorKind::ContractViolation,
        codec_subcode,
        consumed: 0,
        written: 0,
    }
}

/// It shows the number of staged bytes, but not the bytes.
impl<A: core::fmt::Debug, B: core::fmt::Debug, S> core::fmt::Debug for Chain<A, B, S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Chain")
            .field("first", &self.first)
            .field("second", &self.second)
            .field("staged", &(self.stage_end - self.stage_start))
            .field("phase", &self.phase)
            .field("first_flushed", &self.first_flushed)
            .field("failure", &self.failure)
            .finish_non_exhaustive()
    }
}

/// Result of `Chain::deliver_error_if_due`.
enum ErrorDelivery {
    NotDue,
    /// `first` failed, and `second` still has bytes to output, but
    /// `output` is full.
    OutputFilled,
    /// Return this error to the caller.
    Report(Error),
}

impl<A: BoundaryAwareCodec, B: Codec, S: AsMut<[u8]>> Chain<A, B, S> {
    /// Build a `Chain`.
    ///
    /// # Errors
    ///
    /// Fails on an empty `staging` buffer.
    pub fn new(first: A, second: B, mut staging: S) -> Result<Self, EmptyBufferError> {
        if staging.as_mut().is_empty() {
            return Err(EmptyBufferError);
        }
        Ok(Self {
            first,
            second,
            staging,
            stage_start: 0,
            stage_end: 0,
            phase: ChainPhase::Open,
            first_flushed: false,
            failure: None,
        })
    }

    /// Get references to the two codecs, as `(first, second)`.
    pub fn get_ref(&self) -> (&A, &B) {
        (&self.first, &self.second)
    }

    /// Get mutable references to the two codecs, as `(first, second)`.
    ///
    /// Use this method to read or change the state of a codec. For
    /// example, set a counter to zero, or change a setting between
    /// two records.
    ///
    /// Do not call `process`, `process_bounded`, `flush` or `finish` of
    /// the codecs. Do not replace a codec. The chain keeps its own
    /// state: the staged bytes, and a record that `first` finished,
    /// ended or failed. If you do these things, this state is not
    /// correct for the codecs.
    pub fn get_mut(&mut self) -> (&mut A, &mut B) {
        (&mut self.first, &mut self.second)
    }

    /// Reclaim both codecs and the staging buffer. If the buffer
    /// holds undrained bytes, treat them as lost.
    pub fn into_parts(self) -> (A, B, S) {
        (self.first, self.second, self.staging)
    }

    /// Get the errors of `first` and `second`, as `(first, second)`.
    ///
    /// Each error has the kind and the subcode that the codec returned.
    /// `consumed` and `written` are zero.
    ///
    /// There is one exception. If `first` or `second` does not follow
    /// the contract, the slot has an error of the kind
    /// [`crate::ErrorKind::ContractViolation`] that the core made,
    /// not the error that the codec returned.
    pub fn failures(&self) -> (Option<Error>, Option<Error>) {
        match self.failure {
            None => (None, None),
            Some(
                Failure::FirstPending {
                    kind,
                    codec_subcode,
                }
                | Failure::LatchedFromFirst {
                    kind,
                    codec_subcode,
                },
            ) => (
                Some(Error {
                    kind,
                    codec_subcode,
                    consumed: 0,
                    written: 0,
                }),
                None,
            ),
            Some(Failure::LatchedFromSecond {
                kind,
                codec_subcode,
            }) => (
                None,
                Some(Error {
                    kind,
                    codec_subcode,
                    consumed: 0,
                    written: 0,
                }),
            ),
            Some(Failure::LatchedFromBoth {
                first_kind,
                first_codec_subcode,
                second_kind,
                second_codec_subcode,
            }) => (
                Some(Error {
                    kind: first_kind,
                    codec_subcode: first_codec_subcode,
                    consumed: 0,
                    written: 0,
                }),
                Some(Error {
                    kind: second_kind,
                    codec_subcode: second_codec_subcode,
                    consumed: 0,
                    written: 0,
                }),
            ),
        }
    }

    /// Report the error of the chain when it is due.
    ///
    /// The states of `Failure`:
    /// - `FirstPending`: `first` failed, and the chain did not return
    ///   the error yet.
    /// - `LatchedFromFirst`: the chain returned the error of `first`.
    /// - `LatchedFromSecond`: the chain returned the error of `second`.
    /// - `LatchedFromBoth`: the chain returned the error of `first`.
    ///   `second` also failed, and the chain keeps this error too.
    ///
    /// When this function reports a `FirstPending` error, it changes
    /// the state to `LatchedFromFirst` or `LatchedFromBoth`.
    ///
    /// A latched error is always due. The chain returns the kind and the
    /// subcode of the reported error. `consumed` and `written` are zero:
    /// a repeated error moves no bytes.
    ///
    /// A `FirstPending` error is due when these two conditions are true:
    /// - `first` failed.
    /// - `second` took all the valid bytes that `first` wrote before
    ///   the failure.
    ///
    /// `second` took all these bytes when these two conditions are true:
    /// - `staging` is empty.
    /// - `second` is flushed: it has no more output for these bytes.
    ///
    /// If the flush fails, this function reports the error of `first`,
    /// because `first` failed first.
    fn deliver_error_if_due(
        &mut self,
        output: &mut [u8],
        out_pos: usize,
        consumed: usize,
    ) -> ErrorDelivery {
        let (kind, codec_subcode) = match self.failure {
            None => return ErrorDelivery::NotDue,
            Some(
                Failure::LatchedFromFirst {
                    kind,
                    codec_subcode,
                }
                | Failure::LatchedFromSecond {
                    kind,
                    codec_subcode,
                }
                | Failure::LatchedFromBoth {
                    first_kind: kind,
                    first_codec_subcode: codec_subcode,
                    ..
                },
            ) => {
                return ErrorDelivery::Report(Error {
                    kind,
                    codec_subcode,
                    consumed: 0,
                    written: 0,
                });
            }
            Some(Failure::FirstPending {
                kind,
                codec_subcode,
            }) => (kind, codec_subcode),
        };
        // Here the state is `FirstPending`. `second` must take all the
        // valid bytes in `staging` first.
        if !self.is_staging_empty() {
            return ErrorDelivery::NotDue;
        }
        // Not `finish`: the stream has an error, so no trailer.
        let (written, second_error) = match flush_step(&mut self.second, &mut output[out_pos..]) {
            Ok(DrainProgress::OutputFilled) => return ErrorDelivery::OutputFilled,
            Ok(DrainProgress::Done { written }) => (written, None),
            // Keep the bytes that `second` wrote before it failed.
            Err(error) => {
                let error = error
                    .validated(0, output.len() - out_pos)
                    .unwrap_or_else(|violation| violation);
                (error.written, Some(error))
            }
        };
        self.failure = Some(match second_error {
            None => Failure::LatchedFromFirst {
                kind,
                codec_subcode,
            },
            Some(second) => Failure::LatchedFromBoth {
                first_kind: kind,
                first_codec_subcode: codec_subcode,
                second_kind: second.kind,
                second_codec_subcode: second.codec_subcode,
            },
        });
        ErrorDelivery::Report(Error {
            kind,
            codec_subcode,
            consumed,
            written: out_pos + written,
        })
    }

    /// Latch an error of `second`. Return the error to report. If
    /// `first` failed earlier, this is its error, with the counts of
    /// `rebased`.
    fn latch_second(&mut self, error: Error, rebased: Error) -> Error {
        match self.failure {
            Some(Failure::FirstPending {
                kind,
                codec_subcode,
            }) => {
                self.failure = Some(Failure::LatchedFromBoth {
                    first_kind: kind,
                    first_codec_subcode: codec_subcode,
                    second_kind: error.kind,
                    second_codec_subcode: error.codec_subcode,
                });
                Error {
                    kind,
                    codec_subcode,
                    ..rebased
                }
            }
            None => {
                self.failure = Some(Failure::LatchedFromSecond {
                    kind: error.kind,
                    codec_subcode: error.codec_subcode,
                });
                rebased
            }
            // This case does not happen. `process` and `drain_through`
            // return a latched error before they call `second`. If it
            // happens, keep the latched error. Do not overwrite it.
            Some(
                Failure::LatchedFromFirst { .. }
                | Failure::LatchedFromSecond { .. }
                | Failure::LatchedFromBoth { .. },
            ) => rebased,
        }
    }

    /// Rebase a validated error of `second` onto the position of the
    /// chain before the step. `pre_out_pos` grows by the bytes that
    /// `second` wrote. `consumed` stays the same: `second` consumed
    /// bytes from `staging`, not from `input`.
    fn rebase_second_failed(error: Error, consumed: usize, pre_out_pos: usize) -> Error {
        Error {
            consumed,
            written: pre_out_pos + error.written,
            ..error
        }
    }

    fn is_staging_empty(&self) -> bool {
        self.stage_start == self.stage_end
    }

    /// Drop the first `consumed` valid bytes of `staging`. If none are
    /// left, reset both indexes to 0. `consumed` must not be more than
    /// the number of valid bytes.
    fn drop_staged(&mut self, consumed: usize) {
        self.stage_start += consumed;
        debug_assert!(self.stage_start <= self.stage_end);
        if self.stage_start == self.stage_end {
            self.stage_start = 0;
            self.stage_end = 0;
        }
    }

    /// Convert as much data as possible from `staging` to `output`.
    /// Keep the remaining bytes where they are. The next pass or the
    /// next call drains them before `first` runs again.
    /// Return the number of bytes written to `output`.
    /// Do nothing if `staging` is empty.
    /// `caller_consumed_so_far` is used for the error position rebasing.
    ///
    /// Postcondition: `staging` ends up empty, or `output[out_pos..]`
    /// ends up completely filled. This follows from
    /// [`Codec::process`]'s contract.
    fn drain_staging_into(
        &mut self,
        output: &mut [u8],
        out_pos: usize,
        caller_consumed_so_far: usize,
    ) -> Result<usize, Error> {
        if self.is_staging_empty() {
            return Ok(0);
        }
        let staging = self.staging.as_mut();
        let staged_len = self.stage_end - self.stage_start;
        let output_len = output.len() - out_pos;
        let moved = match codec_step(
            &mut self.second,
            &staging[self.stage_start..self.stage_end],
            &mut output[out_pos..],
        ) {
            Ok(moved) => moved,
            Err(error) => {
                let error = error
                    .validated(staged_len, output_len)
                    .unwrap_or_else(|violation| violation);
                self.drop_staged(error.consumed);
                let rebased = Self::rebase_second_failed(error, caller_consumed_so_far, out_pos);
                // If `first` failed earlier, its error wins. The bytes
                // that `second` wrote before it failed stay in `written`.
                return Err(self.latch_second(error, rebased));
            }
        };
        self.drop_staged(moved.consumed);
        Ok(moved.written)
    }

    /// Engine behind `flush` and `finish`.
    ///
    /// Finishing the chain means finishing both inner codecs, in
    /// pipeline order. Each one may still hold buffered bytes after
    /// the caller stops feeding input. So this drains `staging` into
    /// `second`. Then it finishes `first` into the empty `staging`.
    /// It repeats these steps. It runs the finish of `second` only
    /// when `first` and `staging` are both empty. `second` must not
    /// finish while data is still upstream of it.
    ///
    /// Flushing the chain follows the same order, with `flush` instead
    /// of `finish`.
    ///
    /// The chain handles errors as in `process`: it passes through as
    /// many bytes as possible and postpones the report of the error.
    /// See the doc comment of `process`.
    fn drain_through(
        &mut self,
        output: &mut [u8],
        mode: DrainMode,
    ) -> Result<DrainProgress, Error> {
        let mut out_pos = 0;
        // Return a latched error before any call to `second`.
        match self.deliver_error_if_due(output, out_pos, 0) {
            ErrorDelivery::NotDue => {}
            ErrorDelivery::OutputFilled => return Ok(DrainProgress::OutputFilled),
            ErrorDelivery::Report(error) => return Err(error),
        }
        let mut first_done = match mode {
            DrainMode::Flush => self.first_flushed,
            DrainMode::Finish => self.phase == ChainPhase::FinishingSecond,
        };

        loop {
            //
            // Drain `staging` into `output`.
            //
            // A drain has no input, so the input consumed so far is 0.
            out_pos += self.drain_staging_into(output, out_pos, 0)?;

            // Return the error of `first` when it is due. Before this, the
            // helper flushes `second`, and this flush can fill `output`.
            match self.deliver_error_if_due(output, out_pos, 0) {
                ErrorDelivery::NotDue => {}
                ErrorDelivery::OutputFilled => return Ok(DrainProgress::OutputFilled),
                ErrorDelivery::Report(error) => return Err(error),
            }

            if first_done && self.is_staging_empty() {
                //
                // At this point, `first` is done and `staging` is empty.
                // Drain `second`.
                //
                let moved = match mode.step(&mut self.second, &mut output[out_pos..]) {
                    Ok(moved) => moved,
                    Err(error) => {
                        let error = error
                            .validated(0, output.len() - out_pos)
                            .unwrap_or_else(|violation| violation);
                        let rebased = Self::rebase_second_failed(error, 0, out_pos);
                        return Err(self.latch_second(error, rebased));
                    }
                };
                return Ok(match moved {
                    DrainProgress::OutputFilled => DrainProgress::OutputFilled,
                    DrainProgress::Done { written } => DrainProgress::Done {
                        written: out_pos + written,
                    },
                });
            }

            if out_pos == output.len() && !self.is_staging_empty() {
                return Ok(DrainProgress::OutputFilled);
            }
            // `staging` is empty here. There are two cases:
            // - `out_pos != output.len()`. Then the postcondition of
            //   `drain_staging_into` says that `staging` is empty.
            // - `out_pos == output.len()`. Then the check above did not
            //   return, so `staging` was already empty.
            // `first` is not done yet.
            debug_assert_eq!(self.stage_start, 0);
            debug_assert_eq!(self.stage_end, 0);

            //
            // Drain `first` into `staging`.
            //
            let staging = self.staging.as_mut();
            let moved = match mode.step(&mut self.first, staging) {
                Ok(moved) => moved,
                Err(error) => {
                    let error = error
                        .validated(0, staging.len())
                        .unwrap_or_else(|violation| violation);
                    // The next pass drains the bytes of `first`. Then
                    // it returns the error.
                    self.stage_end = error.written;
                    self.failure = Some(Failure::FirstPending {
                        kind: error.kind,
                        codec_subcode: error.codec_subcode,
                    });
                    continue;
                }
            };
            match moved {
                DrainProgress::OutputFilled => self.stage_end = staging.len(),
                DrainProgress::Done { written } => {
                    self.stage_end = written;
                    first_done = true;
                    match mode {
                        DrainMode::Flush => self.first_flushed = true,
                        DrainMode::Finish => self.phase = ChainPhase::FinishingSecond,
                    }
                }
            }
        }
    }
}

impl<A: Codec, B: Codec, S: AsMut<[u8]>> Chain<A, B, S> {
    /// Wrap the chain as a plain [`Codec`], for use where a plain `Codec`
    /// is necessary, such as `CodecWriter`, `encode_str` or the `second`
    /// codec of another chain. `first` is a plain `Codec`, so the chain
    /// never reports a boundary.
    pub fn into_plain_codec(self) -> BoundaryAwareCodecAsCodec<Self> {
        BoundaryAwareCodecAsCodec::new(self)
    }
}

/// Selects the `DrainCodec` method that `Chain::drain_through` calls.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DrainMode {
    Flush,
    Finish,
}

impl DrainMode {
    fn step<C: DrainCodec>(self, codec: &mut C, output: &mut [u8]) -> Result<DrainProgress, Error> {
        match self {
            DrainMode::Flush => flush_step(codec, output),
            DrainMode::Finish => finish_step(codec, output),
        }
    }
}

impl<A: BoundaryAwareCodec, B: Codec, S: AsMut<[u8]>> DrainCodec for Chain<A, B, S> {
    /// Flush `first` through `staging` to `second`, then flush
    /// `second`.
    ///
    /// The chain handles errors as in
    /// [`Chain::process_bounded`](BoundaryAwareCodec::process_bounded).
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.phase.check_flush()?;
        let progress = self.drain_through(output, DrainMode::Flush);
        // When the flush cycle ends, the next `flush` starts a new cycle
        // and flushes `first` again.
        match progress {
            // The cycle continues.
            Ok(DrainProgress::OutputFilled) => {}
            // The cycle ends.
            Ok(DrainProgress::Done { .. }) => self.first_flushed = false,
            Err(_) => self.first_flushed = false,
        }
        progress
    }

    /// Finish `first` through `staging` to `second`, then finish
    /// `second`.
    ///
    /// The chain handles errors in the same way as
    /// [`Chain::process_bounded`](BoundaryAwareCodec::process_bounded).
    /// But if `finish` reported `Done`, a new call of `finish` is not an
    /// error. It writes no bytes and reports `Done` again.
    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        match self.phase {
            ChainPhase::Open | ChainPhase::AtBoundary => self.phase = ChainPhase::FinishingFirst,
            ChainPhase::FinishingFirst | ChainPhase::FinishingSecond => {}
            ChainPhase::Finished => return Ok(DrainProgress::Done { written: 0 }),
        }
        let progress = self.drain_through(output, DrainMode::Finish)?;
        if let DrainProgress::Done { .. } = progress {
            self.phase = ChainPhase::Finished;
        }
        Ok(progress)
    }
}

impl<A: BoundaryAwareCodec, B: Codec, S: AsMut<[u8]>> BoundaryAwareCodec for Chain<A, B, S> {
    /// Push `input` through the chain into `output`.
    ///
    /// Repeat these steps:
    ///
    /// 1. Drain `staging` through `second` into `output`.
    /// 2. Push `input` through `first` into the empty `staging`.
    ///
    /// `second` sets the pace: `first` runs only after `second` has
    /// taken all the bytes in `staging`.
    ///
    /// # Boundary
    ///
    /// When `first` reports a boundary, the chain reports it in the
    /// same call. `consumed` is the input that the chain consumed up to
    /// and with the boundary. `staging` can still hold bytes, and
    /// `first` and `second` can still hold output. The chain does not
    /// drain them here: [`finish`](DrainCodec::finish) sends all of
    /// them to `output`.
    ///
    /// After a boundary, `process_bounded` returns `Err` with the kind
    /// [`crate::ErrorKind::ContractViolation`]. It does not call `first`
    /// again. `flush` and `finish` work as usual.
    ///
    /// # Errors
    ///
    /// On an error, the chain delivers as many bytes as possible
    /// before it reports the error. When `first` fails, the chain
    /// sends the bytes that `first` wrote through `second` into
    /// `output`. `second` can hold output for these bytes, so the chain
    /// then flushes `second`. If `second` also fails on these bytes or
    /// in this flush, the chain reports the error of `first`, because
    /// `first` failed first in time.
    ///
    /// The contract of [`BoundaryAwareCodec`] does not say what a call
    /// does after `finish` or after an error. This implementation
    /// defines both cases:
    ///
    /// After `finish`, `process_bounded` returns `Err` with the kind
    /// [`crate::ErrorKind::ContractViolation`].
    ///
    /// The chain latches the error that it returns. A later call of
    /// `process_bounded`, `flush` or `finish` returns the same error
    /// kind and subcode. For a latched error, `consumed` and `written`
    /// are zero.
    ///
    /// See also [`Chain::failures`].
    fn process_bounded(
        &mut self,
        input: &[u8],
        output: &mut [u8],
    ) -> Result<BoundaryAwareProgress, Error> {
        self.phase.check_input()?;
        // New input starts a new flush cycle.
        self.first_flushed = false;
        let mut in_pos = 0;
        let mut out_pos = 0;

        // Return a latched error before any call to `second`.
        match self.deliver_error_if_due(output, out_pos, in_pos) {
            ErrorDelivery::NotDue => {}
            ErrorDelivery::OutputFilled => {
                return Ok(BoundaryAwareProgress::OutputFilled { consumed: in_pos })
            }
            ErrorDelivery::Report(error) => return Err(error),
        }

        // A pass drains `staging` first. The loop stops when all of
        // `input` is consumed or `output` is full. If not, `first`
        // runs, and the loop starts a new pass.
        loop {
            //
            // Drain `staging` into `output`.
            //
            out_pos += self.drain_staging_into(output, out_pos, in_pos)?;

            // Return the error of `first` when it is due. Before this, the
            // helper flushes `second`, and this flush can fill `output`.
            match self.deliver_error_if_due(output, out_pos, in_pos) {
                ErrorDelivery::NotDue => {}
                ErrorDelivery::OutputFilled => {
                    return Ok(BoundaryAwareProgress::OutputFilled { consumed: in_pos })
                }
                ErrorDelivery::Report(error) => return Err(error),
            }
            // Case: input fully consumed, and nothing is left waiting
            // in staging for `second`.
            if in_pos == input.len() && self.is_staging_empty() {
                return Ok(BoundaryAwareProgress::InputConsumed { written: out_pos });
            }
            // Case: output fully filled, and `second` still has bytes
            // waiting in staging.
            if out_pos == output.len() && !self.is_staging_empty() {
                return Ok(BoundaryAwareProgress::OutputFilled { consumed: in_pos });
            }
            // `staging` is empty here. There are two cases:
            // - `out_pos != output.len()`. Then the postcondition of
            //   `drain_staging_into` says that `staging` is empty.
            // - `out_pos == output.len()`. Then the check above did
            //   not return, so `staging` was already empty.
            // The check for consumed input did not return either, so
            // `input` is not finished.
            //
            // With a full `output`, `first` still runs. The bytes
            // that it writes into `staging` go to `second` in the next
            // pass. `second` may take them without producing output.
            debug_assert_eq!(self.stage_start, 0);
            debug_assert_eq!(self.stage_end, 0);

            //
            // Push `input` through `first` into `staging`.
            //
            let staging = self.staging.as_mut();
            let input_len = input.len() - in_pos;
            let output_len = staging.len();
            let progress = match boundary_aware_step(&mut self.first, &input[in_pos..], staging) {
                Ok(progress) => progress,
                Err(error) => {
                    let error = error
                        .validated(input_len, output_len)
                        .unwrap_or_else(|violation| violation);
                    // The next pass drains the bytes of `first`. Then
                    // it returns the error. The error reports the
                    // input that `first` consumed.
                    self.stage_end = error.written;
                    self.failure = Some(Failure::FirstPending {
                        kind: error.kind,
                        codec_subcode: error.codec_subcode,
                    });
                    in_pos += error.consumed;
                    continue;
                }
            };
            let moved = match progress {
                BoundaryAwareProgress::InputConsumed { written } => TransferCounts {
                    consumed: input_len,
                    written,
                },
                BoundaryAwareProgress::OutputFilled { consumed } => TransferCounts {
                    consumed,
                    written: output_len,
                },
                BoundaryAwareProgress::Boundary { consumed, written } => {
                    // Report the boundary at once. `finish` drains
                    // `staging` later.
                    self.stage_end = written;
                    self.phase = ChainPhase::AtBoundary;
                    return Ok(BoundaryAwareProgress::Boundary {
                        consumed: in_pos + consumed,
                        written: out_pos,
                    });
                }
            };
            in_pos += moved.consumed;
            self.stage_end = moved.written;
        }
    }
}

// Lets a `&mut Chain` and a `Box<Chain>` stand in anywhere a
// `BoundaryAwareCodec` is expected, so the caller keeps the chain.
forward_boundary_aware!([A: BoundaryAwareCodec, B: Codec, S: AsMut<[u8]>] Chain<A, B, S>);

#[cfg(all(test, feature = "alloc", feature = "base64"))]
mod tests {
    use core::convert::Infallible;

    use alloc::{boxed::Box, vec, vec::Vec};

    use super::{Chain, DrainMode};
    use crate::base64_dec::base64_dec;
    use crate::base64_enc::base64_enc;
    use crate::identity::{identity, Identity};
    use crate::rot13::rot13;
    use crate::sources_and_sinks::slice::{SliceSink, SliceSource};
    use crate::sources_and_sinks::vec::{encode_string, EncodeError, VecSink};
    use crate::test_support::{
        DropEverything, EndsAtBar, FailsWithOverclaim, HoldsOutput, OneByteAtATimeSink, SplitSource,
    };
    use crate::{
        stream_to_stream, BoundaryAwareCodec, BoundaryAwareProgress, Codec, DrainCodec,
        DrainProgress, DriveError, DriveErrorKind, EmptyBufferError, Error, ErrorKind, Progress,
        Pump, StreamError, StreamErrorKind, TransferCounts,
    };

    /// A subcode that is not zero, so a test can see when a latch drops
    /// the subcode.
    const DISTINCT_SUBCODE: usize = 0x1234;

    const INPUT: &str = "Hello, World! 123";
    // rot13(base64_enc(INPUT)): $ echo -n "Hello, World! 123" | base64 | rot13
    const ROT13_OF_BASE64_INPUT: &str = "FTIfoT8fVSqipzkxVFNkZwZ=";

    // ----
    // Round-trip basics
    // ----

    #[test]
    fn smoke_test_using_rot13() {
        // rot13 then rot13 is identity.
        let chain = Chain::new(rot13(), rot13(), vec![0u8; 64]).unwrap();
        assert_eq!(
            encode_string(chain.into_plain_codec(), INPUT).unwrap(),
            INPUT
        );
    }

    #[test]
    fn base64_round_trip_through_one_byte_staging() {
        // Even base64's 4-byte groups fit through a 1-byte staging
        // buffer, thanks to the internal buffer of the codec
        let chain = Chain::new(base64_enc(), base64_dec(), vec![0u8; 1]).unwrap();
        assert_eq!(
            encode_string(chain.into_plain_codec(), INPUT).unwrap(),
            INPUT
        );
    }

    #[test]
    fn nested_chain_three_codecs() {
        // rot13 ∘ rot13 ∘ identity == identity, stacked three deep.
        let inner = Chain::new(rot13(), identity(), vec![0u8; 32]).unwrap();
        let outer = Chain::new(rot13(), inner.into_plain_codec(), vec![0u8; 32]).unwrap();
        assert_eq!(
            encode_string(outer.into_plain_codec(), INPUT).unwrap(),
            INPUT
        );
    }

    #[test]
    fn dyn_composition_compiles_and_runs() {
        // Identity logic is already covered by `smoke_test_using_rot13`;
        // this test exists only to check that `Chain` accepts `Box<dyn Codec>`.
        let first: Box<dyn Codec> = Box::new(rot13());
        let second: Box<dyn Codec> = Box::new(rot13());
        let chain: Chain<Box<dyn Codec>, Box<dyn Codec>, Vec<u8>> =
            Chain::new(first, second, vec![0u8; 64]).unwrap();
        encode_string(chain.into_plain_codec(), INPUT).unwrap();
    }

    #[test]
    fn finish_drains_first_through_second() {
        // base64_enc's finish() emits padding `=`; chained into rot13,
        // that padding must come out rot13'd too, not appended raw.
        let chain = Chain::new(base64_enc(), rot13(), vec![0u8; 64]).unwrap();
        assert_eq!(
            encode_string(chain.into_plain_codec(), INPUT).unwrap(),
            ROT13_OF_BASE64_INPUT
        );
    }

    // ----
    // Buffer-size edge cases
    // ----

    #[test]
    fn tiny_staging_buffer_forces_partial_progress() {
        // A 1-byte staging buffer forces `first` and `second` to
        // hand off one byte at a time internally.
        let chain = Chain::new(rot13(), rot13(), vec![0u8; 1]).unwrap();
        assert_eq!(
            encode_string(chain.into_plain_codec(), INPUT).unwrap(),
            INPUT
        );
    }

    #[test]
    fn tiny_output_buffer_forces_partial_progress() {
        let mut chain = Chain::new(rot13(), rot13(), vec![0u8; 8]).unwrap();
        let mut out = [0u8; 1];
        let outcome = chain.process_bounded(INPUT.as_bytes(), &mut out).unwrap();
        // 8-byte staging caps `first` at 8 bytes consumed, even though
        // `output` only fits 1 of those through `second`.
        assert_eq!(outcome, BoundaryAwareProgress::OutputFilled { consumed: 8 });
        assert_eq!(out[0], INPUT.as_bytes()[0]);
    }

    #[test]
    fn return_clean_no_hoarding_across_calls() {
        // With generous room on both sides, every byte `second` can
        // produce must come out of this call — nothing held back for
        // later.
        let mut chain = Chain::new(rot13(), rot13(), vec![0u8; 64]).unwrap();
        let mut out = [0u8; 64];
        let outcome = chain.process_bounded(INPUT.as_bytes(), &mut out).unwrap();
        assert_eq!(
            outcome,
            BoundaryAwareProgress::InputConsumed {
                written: INPUT.len()
            }
        );
        assert_eq!(&out[..INPUT.len()], INPUT.as_bytes());
    }

    #[test]
    fn repeated_one_byte_output_calls_drive_to_completion() {
        // Chain state must survive un-normalized across calls: drive
        // it through a sink that only ever offers one byte at a time.
        let chain = Chain::new(base64_enc(), rot13(), vec![0u8; 4]).unwrap();
        let mut input = SliceSource::new(INPUT.as_bytes());
        let mut output = OneByteAtATimeSink::new();
        stream_to_stream(&mut input, chain, &mut output).unwrap();
        assert_eq!(output.bytes, ROT13_OF_BASE64_INPUT.as_bytes());
    }

    // ----
    // `finish` draining
    // ----

    /// A block-buffering codec: hoards all input and emits it only on
    /// `finish`.
    #[derive(Default)]
    struct Hoarder {
        buf: Vec<u8>,
    }

    impl DrainCodec for Hoarder {
        fn flush(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
            Ok(DrainProgress::Done { written: 0 })
        }

        fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
            let n = self.buf.len().min(output.len());
            output[..n].copy_from_slice(&self.buf[..n]);
            self.buf.drain(..n);
            if self.buf.is_empty() {
                Ok(DrainProgress::Done { written: n })
            } else {
                Ok(DrainProgress::OutputFilled)
            }
        }
    }

    impl Codec for Hoarder {
        fn process(&mut self, input: &[u8], _output: &mut [u8]) -> Result<Progress, Error> {
            self.buf.extend_from_slice(input);
            Ok(Progress::InputConsumed { written: 0 })
        }
    }

    #[test]
    fn finish_drains_a_hoarding_first_through_second() {
        // `first` withholds everything until finished; `Chain::finish`
        // must pull it out through `second` so the bytes arrive
        // transformed.
        let expected = encode_string(rot13(), INPUT).unwrap();
        let mut chain = Chain::new(Hoarder::default(), rot13(), vec![0u8; 4]).unwrap();
        let mut out = [0u8; 64];
        let outcome = chain.process_bounded(INPUT.as_bytes(), &mut out).unwrap();
        assert_eq!(outcome, BoundaryAwareProgress::InputConsumed { written: 0 });
        let drain = chain.finish(&mut out).unwrap();
        assert_eq!(
            drain,
            DrainProgress::Done {
                written: expected.len()
            }
        );
        assert_eq!(&out[..expected.len()], expected.as_bytes());
    }

    #[test]
    fn finish_drains_a_hoarding_second() {
        // `second` withholds; `Chain::finish` must invoke `second`'s
        // own finish after `first`'s.
        let expected = encode_string(rot13(), INPUT).unwrap();
        let mut chain = Chain::new(rot13(), Hoarder::default(), vec![0u8; 64]).unwrap();
        let mut out = [0u8; 64];
        let outcome = chain.process_bounded(INPUT.as_bytes(), &mut out).unwrap();
        assert_eq!(outcome, BoundaryAwareProgress::InputConsumed { written: 0 });
        let drain = chain.finish(&mut out).unwrap();
        assert_eq!(
            drain,
            DrainProgress::Done {
                written: expected.len()
            }
        );
        assert_eq!(&out[..expected.len()], expected.as_bytes());
    }

    #[derive(Default)]
    struct CountingFinisher {
        inner: Identity,
        finish_calls: usize,
    }

    impl DrainCodec for CountingFinisher {
        fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
            self.inner.flush(output)
        }

        fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
            self.finish_calls += 1;
            self.inner.finish(output)
        }
    }

    impl Codec for CountingFinisher {
        fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
            self.inner.process(input, output)
        }
    }

    #[test]
    fn finish_does_not_call_a_completed_first_codec_again() {
        let mut chain = Chain::new(
            CountingFinisher::default(),
            Hoarder::default(),
            vec![0u8; 8],
        )
        .unwrap();
        let mut output = [0u8; 8];

        let outcome = chain
            .process_bounded(INPUT.as_bytes(), &mut output)
            .unwrap();
        assert_eq!(outcome, BoundaryAwareProgress::InputConsumed { written: 0 });

        let mut small_output = [0u8; 1];
        let mut outer_finish_calls = 0;
        loop {
            outer_finish_calls += 1;
            match chain.finish(&mut small_output).unwrap() {
                DrainProgress::OutputFilled => continue,
                DrainProgress::Done { .. } => break,
            }
        }
        assert!(
            outer_finish_calls > 1,
            "the test setup must force several outer finish calls, or it does not exercise the latch"
        );

        let (first, _second, _staging) = chain.into_parts();
        assert_eq!(
            first.finish_calls, 1,
            "first's finish must run exactly once, no matter how many outer finish calls it took"
        );
    }

    #[test]
    fn process_and_flush_fail_after_finish_is_done() {
        let mut chain = Chain::new(identity(), identity(), vec![0u8; 16]).unwrap();
        let mut output = [0u8; 8];
        let progress = chain.finish(&mut output).unwrap();
        assert_eq!(progress, DrainProgress::Done { written: 0 });

        let after_finish = Error {
            kind: ErrorKind::ContractViolation,
            codec_subcode: Error::SUBCODE_AFTER_FINISH,
            consumed: 0,
            written: 0,
        };
        assert_eq!(chain.process_bounded(b"b", &mut output), Err(after_finish));
        assert_eq!(chain.flush(&mut output), Err(after_finish));
    }

    // ----
    // `flush` draining
    // ----

    /// Call `flush` with a 1-byte output until it reports `Done`.
    /// Return the collected output.
    fn flush_one_byte_at_a_time(codec: &mut impl DrainCodec) -> Vec<u8> {
        let mut collected = Vec::new();
        loop {
            let mut out = [0u8; 1];
            match codec.flush(&mut out).unwrap() {
                DrainProgress::OutputFilled => collected.push(out[0]),
                DrainProgress::Done { written } => {
                    collected.extend_from_slice(&out[..written]);
                    return collected;
                }
            }
        }
    }

    #[test]
    fn flush_drains_a_holding_first_through_second() {
        // `first` holds "XXX", and rot13 turns each 'X' into 'K'.
        //
        // `flush` and `finish` share one drain loop. In that loop, it
        // is not immediately clear when it calls `finish`. If `Chain`
        // calls `finish` on `first` by mistake, the output also gets
        // the trailer "T".
        let first = HoldsOutput {
            held: 3,
            trailer: b"T",
            ..Default::default()
        };
        let mut chain = Chain::new(first, rot13(), vec![0u8; 1]).unwrap();
        assert_eq!(flush_one_byte_at_a_time(&mut chain), b"KKK");
    }

    #[test]
    fn flush_drains_a_holding_second() {
        // The same as `flush_drains_a_holding_first_through_second`,
        // but here `second` holds the output: "XX".
        let second = HoldsOutput {
            held: 2,
            trailer: b"T",
            ..Default::default()
        };
        let mut chain = Chain::new(identity(), second, vec![0u8; 1]).unwrap();
        assert_eq!(flush_one_byte_at_a_time(&mut chain), b"XX");
    }

    #[test]
    fn flush_does_not_flush_a_flushed_first_again() {
        // `first` reports `Done` on the first call, but `staging` holds
        // "XXX" and the output takes 1 byte per call. The next calls
        // must drain `staging`, not flush `first` again.
        let first = HoldsOutput {
            held: 3,
            ..Default::default()
        };
        let mut chain = Chain::new(first, identity(), vec![0u8; 16]).unwrap();
        assert_eq!(flush_one_byte_at_a_time(&mut chain), b"XXX");

        let (first, _second, _staging) = chain.into_parts();
        assert_eq!(first.flush_calls, 1);
    }

    #[test]
    fn flush_does_not_flush_first_again_while_second_flushes() {
        // `first` holds nothing. `second` holds "XXX", and with a 1-byte
        // output its `flush` reports `OutputFilled` two times. Meanwhile,
        // the chain must not flush `first` again.
        let second = HoldsOutput {
            held: 3,
            ..Default::default()
        };
        let mut chain = Chain::new(HoldsOutput::default(), second, vec![0u8; 16]).unwrap();
        assert_eq!(flush_one_byte_at_a_time(&mut chain), b"XXX");

        let (first, _second, _staging) = chain.into_parts();
        assert_eq!(first.flush_calls, 1);
    }

    #[test]
    fn each_flush_cycle_flushes_first_once() {
        // After a flush reports `Done`, the next flush is a new cycle
        // and flushes `first` again. The same holds after new input.
        let first = HoldsOutput {
            held: 2,
            per_input: 1,
            ..Default::default()
        };
        let mut chain = Chain::new(first, identity(), vec![0u8; 16]).unwrap();

        assert_eq!(flush_one_byte_at_a_time(&mut chain), b"XX");
        assert_eq!(flush_one_byte_at_a_time(&mut chain), b"");

        // `first` holds one 'X' for each input byte.
        let mut output = [0u8; 8];
        let outcome = chain.process_bounded(b"ab", &mut output).unwrap();
        assert_eq!(outcome, BoundaryAwareProgress::InputConsumed { written: 0 });
        assert_eq!(flush_one_byte_at_a_time(&mut chain), b"XX");

        let (first, _second, _staging) = chain.into_parts();
        assert_eq!(first.flush_calls, 3);
    }

    // ----
    // Error handling
    // ----

    /// Claims to consume more input than it was given.
    struct Overclaimer;

    impl DrainCodec for Overclaimer {
        fn flush(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
            Ok(DrainProgress::Done { written: 0 })
        }

        fn finish(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
            Ok(DrainProgress::Done { written: 0 })
        }
    }

    impl Codec for Overclaimer {
        fn process(&mut self, input: &[u8], _output: &mut [u8]) -> Result<Progress, Error> {
            Ok(Progress::OutputFilled {
                consumed: input.len() + 1,
            })
        }
    }

    #[test]
    fn lying_inner_codec_is_an_error_not_index_corruption() {
        // Unchecked, the overclaimed count would push the staging
        // indices out of bounds. Validation turns it into a
        // byte count claim error instead.
        let chain = Chain::new(rot13(), Overclaimer, vec![0u8; 8]).unwrap();
        match encode_string(chain.into_plain_codec(), INPUT).unwrap_err() {
            EncodeError::Stream(StreamError {
                kind: StreamErrorKind::Codec(error),
                ..
            }) => {
                // The counts are not part of this test.
                assert_eq!(error.kind, ErrorKind::ContractViolation);
                assert_eq!(error.codec_subcode, Error::SUBCODE_BYTE_COUNT_CLAIM);
            }
            other => panic!("expected a codec error, got {other:?}"),
        }
    }

    /// Claims to have written more than the buffer it was handed.
    struct DrainOverclaimer;

    impl DrainCodec for DrainOverclaimer {
        fn flush(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
            Ok(DrainProgress::Done { written: 0 })
        }

        fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
            Ok(DrainProgress::Done {
                written: output.len() + 1,
            })
        }
    }

    impl Codec for DrainOverclaimer {
        fn process(&mut self, _input: &[u8], _output: &mut [u8]) -> Result<Progress, Error> {
            Ok(Progress::InputConsumed { written: 0 })
        }
    }

    #[test]
    fn lying_drain_codec_is_an_error_not_index_corruption() {
        // Same property as `lying_inner_codec_is_an_error_not_index_corruption`,
        // but for a `finish` overclaim instead of a `process` overclaim:
        // `finish_step` validates the count before `drain_through`
        // ever uses it to set `stage_end`.
        let mut chain = Chain::new(DrainOverclaimer, identity(), vec![0u8; 4]).unwrap();
        let mut output = [0u8; 8];
        let error = chain.finish(&mut output).unwrap_err();
        assert_eq!(
            error,
            Error {
                kind: ErrorKind::ContractViolation,
                codec_subcode: Error::SUBCODE_BYTE_COUNT_CLAIM,
                consumed: 0,
                written: 0
            }
        );
    }

    #[test]
    fn an_overclaim_in_an_error_of_first_is_rejected() {
        let violation = Error {
            kind: ErrorKind::ContractViolation,
            codec_subcode: Error::SUBCODE_BYTE_COUNT_CLAIM,
            consumed: 0,
            written: 0,
        };
        let mut output = [0u8; 8];

        let mut chain = Chain::new(FailsWithOverclaim, identity(), vec![0u8; 4]).unwrap();
        let error = chain.process_bounded(b"abc", &mut output).unwrap_err();
        assert_eq!(error, violation);

        let mut chain = Chain::new(FailsWithOverclaim, identity(), vec![0u8; 4]).unwrap();
        let error = chain.finish(&mut output).unwrap_err();
        assert_eq!(error, violation);
    }

    #[test]
    fn an_overclaim_in_an_error_of_second_is_rejected() {
        let mut output = [0u8; 8];

        // `first` moves the 3 input bytes to staging. So the chain
        // reports them as consumed, but `second` writes nothing.
        let mut chain = Chain::new(identity(), FailsWithOverclaim, vec![0u8; 4]).unwrap();
        let error = chain.process_bounded(b"abc", &mut output).unwrap_err();
        assert_eq!(
            error,
            Error {
                kind: ErrorKind::ContractViolation,
                codec_subcode: Error::SUBCODE_BYTE_COUNT_CLAIM,
                consumed: 3,
                written: 0
            }
        );

        let mut chain = Chain::new(identity(), FailsWithOverclaim, vec![0u8; 4]).unwrap();
        let error = chain.finish(&mut output).unwrap_err();
        assert_eq!(
            error,
            Error {
                kind: ErrorKind::ContractViolation,
                codec_subcode: Error::SUBCODE_BYTE_COUNT_CLAIM,
                consumed: 0,
                written: 0
            }
        );
    }

    /// Fails once, echoing 1 byte of real input in the error, then
    /// behaves like a plain `Identity`. Shared by both positions:
    /// the exact byte count it fakes on failure doesn't matter to
    /// either test, only that `Chain` rebases and keeps or drops bytes in
    /// staging correctly around it.
    struct FailsOnce {
        failed: bool,
        inner: Identity,
    }

    impl DrainCodec for FailsOnce {
        fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
            self.inner.flush(output)
        }

        fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
            self.inner.finish(output)
        }
    }

    impl Codec for FailsOnce {
        fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
            if !self.failed {
                self.failed = true;
                output[..1].copy_from_slice(&input[..1]);
                return Err(Error {
                    kind: crate::ErrorKind::CorruptStream,
                    codec_subcode: 0,
                    consumed: 1,
                    written: 1,
                });
            }
            self.inner.process(input, output)
        }
    }

    /// Copies the input up to the first `marker`. At the marker, it
    /// fails with `kind` and reports the copied bytes, like
    /// `Base64Dec` does at a corrupt group. Tests use different kinds
    /// to tell the error of `first` from the error of `second`.
    struct FailsAtByte {
        marker: u8,
        kind: ErrorKind,
        codec_subcode: usize,
    }

    impl FailsAtByte {
        fn corrupt_at(marker: u8) -> Self {
            Self {
                marker,
                kind: ErrorKind::CorruptStream,
                codec_subcode: 0,
            }
        }

        fn distinct_subcode_at(marker: u8) -> Self {
            Self {
                marker,
                kind: ErrorKind::CorruptStream,
                codec_subcode: DISTINCT_SUBCODE,
            }
        }
    }

    impl DrainCodec for FailsAtByte {
        fn flush(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
            Ok(DrainProgress::Done { written: 0 })
        }

        fn finish(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
            Ok(DrainProgress::Done { written: 0 })
        }
    }

    impl Codec for FailsAtByte {
        fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
            let good = input
                .iter()
                .position(|&b| b == self.marker)
                .unwrap_or(input.len());
            let n = good.min(output.len());
            output[..n].copy_from_slice(&input[..n]);
            if n == good && n < input.len() {
                return Err(Error {
                    kind: self.kind,
                    codec_subcode: self.codec_subcode,
                    consumed: n,
                    written: n,
                });
            }
            if n == input.len() {
                Ok(Progress::InputConsumed { written: n })
            } else {
                Ok(Progress::OutputFilled { consumed: n })
            }
        }
    }

    /// Writes `text` in `flush` or in `finish`, then fails in the call
    /// that writes the last byte. It reports the bytes of that call,
    /// like `Base64Dec` does at a corrupt end.
    struct FailsWhileDraining {
        text: &'static [u8],
        emitted: usize,
    }

    impl FailsWhileDraining {
        fn drain(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
            let left = &self.text[self.emitted..];
            let n = left.len().min(output.len());
            output[..n].copy_from_slice(&left[..n]);
            self.emitted += n;
            if self.emitted == self.text.len() {
                return Err(Error {
                    kind: ErrorKind::CorruptStream,
                    codec_subcode: 0,
                    consumed: 0,
                    written: n,
                });
            }
            Ok(DrainProgress::OutputFilled)
        }
    }

    impl DrainCodec for FailsWhileDraining {
        fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
            self.drain(output)
        }

        fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
            self.drain(output)
        }
    }

    impl Codec for FailsWhileDraining {
        fn process(&mut self, _input: &[u8], _output: &mut [u8]) -> Result<Progress, Error> {
            Ok(Progress::InputConsumed { written: 0 })
        }
    }

    const DRAIN_MODES: [(DrainMode, &str); 2] =
        [(DrainMode::Flush, "flush"), (DrainMode::Finish, "finish")];

    /// Drives the chain until it fails. `sink` takes one byte per call.
    /// So the chain needs several calls to deliver the bytes, and must
    /// keep the error until then.
    ///
    /// The tests use `Pump` only to save code: it already calls the
    /// codec in a loop, commits the bytes of an error and sums the
    /// counts. The tests do not check `Pump`.
    fn process_until_error<A: Codec, B: Codec>(
        chain: Chain<A, B, Vec<u8>>,
        input: &[u8],
        sink: &mut OneByteAtATimeSink,
    ) -> DriveError<Infallible, Infallible> {
        Pump::new(chain)
            .transfer_from(&mut SliceSource::new(input), sink)
            .unwrap_err()
    }

    /// As `process_until_error`, but the chain is flushed or finished.
    /// `Pump` is used only to save code here too.
    fn drain_until_error<A: Codec, B: Codec>(
        chain: Chain<A, B, Vec<u8>>,
        mode: DrainMode,
        sink: &mut OneByteAtATimeSink,
    ) -> DriveError<Infallible, Infallible> {
        let mut pump = Pump::new(chain);
        match mode {
            DrainMode::Flush => pump.flush_to(sink).unwrap_err(),
            DrainMode::Finish => pump.finish_to(sink).unwrap_err(),
        }
    }

    /// The kind and the subcode of the codec error. The tests use the
    /// subcode to tell the error of `first` from the error of `second`.
    fn codec_error_cause(error: &DriveError<Infallible, Infallible>) -> (ErrorKind, usize) {
        match &error.kind {
            DriveErrorKind::Codec(error) => (error.kind, error.codec_subcode),
            other => panic!("not a codec error: {other:?}"),
        }
    }

    // The tests that follow cover these cases on two code paths of
    // `Chain` (`process`, and `flush`/`finish`):
    // - an error of `first`, with its valid bytes in `staging`,
    // - an error of `second` on these bytes, before the error of `first`,
    // - an error of `first`, with its valid bytes held inside `second`,
    // - an error of `second` in the flush of these held bytes.
    // The paths are separate, so each has its own test. The last case
    // has only a `process` test, because both paths use the same code
    // for it.
    //
    // In all these tests, the sink takes one byte per call.

    /// `first` fails in `process` after it wrote valid bytes. The chain
    /// passes these bytes through `second` before it reports the error.
    #[test]
    fn process_passes_output_of_first_through_before_the_error_of_first() {
        let chain = Chain::new(FailsAtByte::corrupt_at(b'!'), identity(), vec![0u8; 64]).unwrap();
        let mut sink = OneByteAtATimeSink::new();
        let error = process_until_error(chain, b"abcde!!!!", &mut sink);
        assert_eq!(codec_error_cause(&error), (ErrorKind::CorruptStream, 0));
        assert_eq!(sink.bytes, b"abcde");
        assert_eq!(error.moved.consumed, 5);
    }

    /// Like `process_passes_output_of_first_through_before_the_error_of_first`,
    /// but `first` fails in `flush` or `finish`.
    #[test]
    fn drain_passes_output_of_first_through_before_the_error_of_first() {
        for (mode, name) in DRAIN_MODES {
            let first = FailsWhileDraining {
                text: b"01234",
                emitted: 0,
            };
            let chain = Chain::new(first, identity(), vec![0u8; 64]).unwrap();
            let mut sink = OneByteAtATimeSink::new();
            let error = drain_until_error(chain, mode, &mut sink);
            assert_eq!(
                codec_error_cause(&error),
                (ErrorKind::CorruptStream, 0),
                "{name}"
            );
            assert_eq!(sink.bytes, b"01234", "{name}");
            assert_eq!(error.moved.consumed, 0, "{name}");
        }
    }

    /// `first` fails in `process`, and then `second` fails on the bytes
    /// that `first` wrote before the failure. Both errors happen. The
    /// error of `first` happened first in time, so the chain returns
    /// it. The output holds the bytes that `second` wrote before it
    /// failed.
    #[test]
    fn process_reports_the_error_of_first_when_second_fails_on_its_bytes() {
        let second = FailsAtByte::distinct_subcode_at(b'e');
        let chain = Chain::new(FailsAtByte::corrupt_at(b'!'), second, vec![0u8; 64]).unwrap();
        let mut sink = OneByteAtATimeSink::new();
        let error = process_until_error(chain, b"abcdef!!!!", &mut sink);
        assert_eq!(codec_error_cause(&error), (ErrorKind::CorruptStream, 0));
        assert_eq!(sink.bytes, b"abcd");
    }

    /// Like `process_reports_the_error_of_first_when_second_fails_on_its_bytes`,
    /// but the errors come in `flush` or `finish`.
    #[test]
    fn drain_reports_the_error_of_first_when_second_fails_on_its_bytes() {
        for (mode, name) in DRAIN_MODES {
            let first = FailsWhileDraining {
                text: b"012345",
                emitted: 0,
            };
            let second = FailsAtByte::distinct_subcode_at(b'4');
            let chain = Chain::new(first, second, vec![0u8; 64]).unwrap();
            let mut sink = OneByteAtATimeSink::new();
            let error = drain_until_error(chain, mode, &mut sink);
            assert_eq!(
                codec_error_cause(&error),
                (ErrorKind::CorruptStream, 0),
                "{name}"
            );
            assert_eq!(sink.bytes, b"0123", "{name}");
        }
    }

    /// `first` fails in `process` after it wrote valid bytes. `second`
    /// takes these bytes but holds its output back. The chain flushes
    /// `second` before it reports the error of `first`.
    #[test]
    fn process_flushes_second_before_the_error_of_first() {
        // `second` turns the "a" of `first` into "XX", held back.
        let second = HoldsOutput {
            per_input: 2,
            ..Default::default()
        };
        let chain = Chain::new(FailsAtByte::corrupt_at(b'!'), second, vec![0u8; 64]).unwrap();
        let mut sink = OneByteAtATimeSink::new();
        let error = process_until_error(chain, b"a!", &mut sink);
        assert_eq!(codec_error_cause(&error), (ErrorKind::CorruptStream, 0));
        assert_eq!(sink.bytes, b"XX");
        assert_eq!(error.moved.consumed, 1);
    }

    /// Like `process_flushes_second_before_the_error_of_first`, but
    /// `first` fails in `flush` or `finish`.
    #[test]
    fn drain_flushes_second_before_the_error_of_first() {
        for (mode, name) in DRAIN_MODES {
            let first = FailsWhileDraining {
                text: b"a",
                emitted: 0,
            };
            let second = HoldsOutput {
                per_input: 2,
                ..Default::default()
            };
            let chain = Chain::new(first, second, vec![0u8; 64]).unwrap();
            let mut sink = OneByteAtATimeSink::new();
            let error = drain_until_error(chain, mode, &mut sink);
            assert_eq!(
                codec_error_cause(&error),
                (ErrorKind::CorruptStream, 0),
                "{name}"
            );
            assert_eq!(sink.bytes, b"XX", "{name}");
            assert_eq!(error.moved.consumed, 0, "{name}");
        }
    }

    /// `first` fails in `process`. Then `second` fails in the flush of
    /// its held output. The error of `first` happened first, so the
    /// chain returns it. The output holds the bytes that `second` wrote
    /// before it failed.
    #[test]
    fn process_reports_the_error_of_first_when_the_flush_of_second_fails() {
        // `second` takes the "a" of `first` without output. Its flush
        // writes "XY", then fails with `CorruptStream`.
        let second = FailsWhileDraining {
            text: b"XY",
            emitted: 0,
        };
        let first = FailsAtByte::distinct_subcode_at(b'!');
        let chain = Chain::new(first, second, vec![0u8; 64]).unwrap();
        let mut sink = OneByteAtATimeSink::new();
        let error = process_until_error(chain, b"a!", &mut sink);
        assert_eq!(
            codec_error_cause(&error),
            (ErrorKind::CorruptStream, DISTINCT_SUBCODE)
        );
        assert_eq!(sink.bytes, b"XY");
        assert_eq!(error.moved.consumed, 1);
    }

    #[test]
    fn second_codec_error_counts_are_reported_and_the_error_is_latched() {
        let mut chain = Chain::new(
            identity(),
            FailsOnce {
                failed: false,
                inner: identity(),
            },
            vec![0; 8],
        )
        .unwrap();
        let mut output = [0; 8];

        let error = chain.process_bounded(b"abc", &mut output).unwrap_err();
        assert_eq!(
            error,
            Error {
                kind: crate::ErrorKind::CorruptStream,
                codec_subcode: 0,
                consumed: 3,
                written: 1
            }
        );
        assert_eq!(&output[..1], b"a");

        // The chain latched the error. It does not offer `bc` to
        // `second` again.
        assert_eq!(
            chain.process_bounded(b"", &mut output),
            Err(Error {
                kind: crate::ErrorKind::CorruptStream,
                codec_subcode: 0,
                consumed: 0,
                written: 0
            })
        );
    }

    /// `failures` names the codec that failed, also after the chain
    /// reported the error. Both slots have an error when `second` fails
    /// on the bytes of `first`.
    #[test]
    fn failures_tell_which_codec_failed() {
        let mut output = [0; 16];
        let from_first = Error {
            kind: ErrorKind::CorruptStream,
            codec_subcode: 0,
            consumed: 0,
            written: 0,
        };
        let from_second = Error {
            kind: ErrorKind::CorruptStream,
            codec_subcode: DISTINCT_SUBCODE,
            consumed: 0,
            written: 0,
        };

        let chain = Chain::new(identity(), identity(), vec![0; 8]).unwrap();
        assert_eq!(chain.failures(), (None, None));

        let first = FailsAtByte::corrupt_at(b'!');
        let mut chain = Chain::new(first, identity(), vec![0; 8]).unwrap();
        let _ = chain.process_bounded(b"ab!", &mut output);
        assert_eq!(chain.failures(), (Some(from_first), None));

        let second = FailsAtByte::distinct_subcode_at(b'!');
        let mut chain = Chain::new(identity(), second, vec![0; 8]).unwrap();
        let _ = chain.process_bounded(b"ab!", &mut output);
        assert_eq!(chain.failures(), (None, Some(from_second)));

        let first = FailsAtByte::corrupt_at(b'!');
        let second = FailsAtByte::distinct_subcode_at(b'b');
        let mut chain = Chain::new(first, second, vec![0; 8]).unwrap();
        let _ = chain.process_bounded(b"abc!", &mut output);
        assert_eq!(chain.failures(), (Some(from_first), Some(from_second)));
        let _ = chain.process_bounded(b"abc!", &mut output);
        assert_eq!(chain.failures(), (Some(from_first), Some(from_second)));
    }

    #[test]
    fn finish_into_empty_output_is_done_when_nothing_is_pending() {
        // A plain codec answers `Done` to `finish(&mut [])` when it
        // holds nothing. A chain must give the same answer.
        assert_eq!(
            identity().finish(&mut []),
            Ok(DrainProgress::Done { written: 0 })
        );
        let mut chain = Chain::new(identity(), identity(), vec![0u8; 16]).unwrap();
        assert_eq!(
            chain.finish(&mut []),
            Ok(DrainProgress::Done { written: 0 })
        );
    }

    #[test]
    fn flush_into_empty_output_is_done_when_nothing_is_pending() {
        // A plain codec answers `Done` to `flush(&mut [])` when it
        // holds nothing. A chain must give the same answer.
        assert_eq!(
            identity().flush(&mut []),
            Ok(DrainProgress::Done { written: 0 })
        );
        let mut chain = Chain::new(identity(), identity(), vec![0u8; 16]).unwrap();
        assert_eq!(chain.flush(&mut []), Ok(DrainProgress::Done { written: 0 }));
    }

    #[test]
    fn flush_into_empty_output_is_done_when_second_dropped_the_input() {
        // `second` takes the bytes of `first` without producing
        // output. So nothing is pending, and `flush` needs no room.
        let mut chain = Chain::new(identity(), DropEverything, vec![0u8; 16]).unwrap();
        assert_eq!(
            chain.process_bounded(b"abc", &mut []),
            Ok(BoundaryAwareProgress::InputConsumed { written: 0 })
        );
        assert_eq!(chain.flush(&mut []), Ok(DrainProgress::Done { written: 0 }));
    }

    #[test]
    fn a_sink_that_the_output_fills_exactly_is_not_exhausted() {
        let input = b"hello";
        let mut buffer = [0u8; 5];
        let chain = Chain::new(identity(), identity(), vec![0u8; 16]).unwrap();
        let counts = stream_to_stream(
            &mut SliceSource::new(input),
            chain,
            &mut SliceSink::new(&mut buffer),
        )
        .unwrap();
        assert_eq!(counts.written, 5);
        assert_eq!(&buffer, input);
    }

    #[test]
    fn process_consumes_input_that_needs_no_output_when_output_is_empty() {
        // A plain `DropEverything` accepts the input with no room in
        // `output`. A chain with `DropEverything` as `first` must too.
        let mut chain = Chain::new(DropEverything, identity(), vec![0u8; 16]).unwrap();
        assert_eq!(
            chain.process_bounded(b"abc", &mut []),
            Ok(BoundaryAwareProgress::InputConsumed { written: 0 })
        );
    }

    #[test]
    fn process_consumes_input_that_second_drops_when_output_is_empty() {
        // `DropEverything` is `second`. `first` is `identity`, so it
        // writes the input into `staging`. `second` takes those bytes
        // and writes no output, so it needs no room in `output`. The
        // chain must consume the input.
        let mut chain = Chain::new(identity(), DropEverything, vec![0u8; 16]).unwrap();
        assert_eq!(
            chain.process_bounded(b"abc", &mut []),
            Ok(BoundaryAwareProgress::InputConsumed { written: 0 })
        );
    }

    #[test]
    fn a_full_sink_does_not_exhaust_a_chain_that_needs_no_output() {
        let chain = Chain::new(DropEverything, identity(), vec![0u8; 16]).unwrap();
        let counts = stream_to_stream(
            &mut SplitSource {
                bytes: b"abcdef",
                pos: 0,
                chunk_size: 2,
            },
            chain,
            &mut SliceSink::new(&mut []),
        )
        .unwrap();
        assert_eq!(counts.consumed, 6);
        assert_eq!(counts.written, 0);
    }

    #[test]
    fn finish_into_empty_output_is_output_filled_when_first_holds_a_trailer() {
        let first = HoldsOutput {
            trailer: b"END",
            ..HoldsOutput::default()
        };
        let mut chain = Chain::new(first, identity(), vec![0u8; 16]).unwrap();
        assert_eq!(chain.finish(&mut []), Ok(DrainProgress::OutputFilled));
    }

    #[test]
    fn a_sink_too_small_for_the_trailer_of_first_is_exhausted() {
        let first = HoldsOutput {
            trailer: b"END",
            ..HoldsOutput::default()
        };
        let chain = Chain::new(first, identity(), vec![0u8; 16]).unwrap();
        let mut buffer = [0u8; 2];
        let error = stream_to_stream(
            &mut SliceSource::new(b"hello"),
            chain,
            &mut SliceSink::new(&mut buffer),
        )
        .unwrap_err();
        assert!(matches!(error.kind, DriveErrorKind::SinkExhausted));
    }

    #[test]
    fn empty_staging_buffer_errors() {
        let result = Chain::new(rot13(), rot13(), Vec::<u8>::new());
        assert_eq!(result.err(), Some(EmptyBufferError));
    }

    // ----
    // The chain keeps an error of `second`
    // ----

    /// This codec fails in its first call of any method, with no bytes
    /// moved. Then it works like `Identity`. A chain that calls it again
    /// after the error gets `Ok`. The output can look valid.
    #[derive(Default)]
    struct FailsOnFirstCall {
        inner: Identity,
        calls: usize,
    }

    impl FailsOnFirstCall {
        fn enter(&mut self) -> Result<(), Error> {
            self.calls += 1;
            if self.calls == 1 {
                Err(Error {
                    kind: ErrorKind::CorruptStream,
                    codec_subcode: 0,
                    consumed: 0,
                    written: 0,
                })
            } else {
                Ok(())
            }
        }
    }

    impl DrainCodec for FailsOnFirstCall {
        fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
            self.enter()?;
            self.inner.flush(output)
        }

        fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
            self.enter()?;
            self.inner.finish(output)
        }
    }

    impl Codec for FailsOnFirstCall {
        fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
            self.enter()?;
            self.inner.process(input, output)
        }
    }

    /// A repeated call returns this error: the kind of the first error,
    /// and no bytes moved.
    fn repeated_error() -> Error {
        Error {
            kind: ErrorKind::CorruptStream,
            codec_subcode: 0,
            consumed: 0,
            written: 0,
        }
    }

    #[test]
    fn process_repeats_an_error_of_second_and_does_not_call_it_again() {
        let mut chain = Chain::new(identity(), FailsOnFirstCall::default(), vec![0u8; 16]).unwrap();
        let mut output = [0u8; 8];

        let error = chain.process_bounded(b"abc", &mut output).unwrap_err();
        assert_eq!(error.kind, ErrorKind::CorruptStream);

        // `second` did not take the 3 bytes in `staging`. A chain
        // without the latch offers them to `second` again.
        assert_eq!(
            chain.process_bounded(b"", &mut output),
            Err(repeated_error())
        );
        let (_first, second, _staging) = chain.into_parts();
        assert_eq!(second.calls, 1, "second must not run after its error");
    }

    #[test]
    fn flush_repeats_an_error_of_second_and_does_not_call_it_again() {
        let mut chain = Chain::new(identity(), FailsOnFirstCall::default(), vec![0u8; 16]).unwrap();
        let mut output = [0u8; 8];

        let error = chain.flush(&mut output).unwrap_err();
        assert_eq!(error.kind, ErrorKind::CorruptStream);

        assert_eq!(chain.flush(&mut output), Err(repeated_error()));
        let (_first, second, _staging) = chain.into_parts();
        assert_eq!(second.calls, 1, "second must not run after its error");
    }

    #[test]
    fn finish_repeats_an_error_of_second_and_does_not_call_it_again() {
        let mut chain = Chain::new(identity(), FailsOnFirstCall::default(), vec![0u8; 16]).unwrap();
        let mut output = [0u8; 8];

        let error = chain.finish(&mut output).unwrap_err();
        assert_eq!(error.kind, ErrorKind::CorruptStream);

        assert_eq!(chain.finish(&mut output), Err(repeated_error()));
        let (_first, second, _staging) = chain.into_parts();
        assert_eq!(second.calls, 1, "second must not run after its error");
    }

    // ----
    // Boundary of `first`
    // ----

    /// `first` stops at "|" and passes the bytes before it unchanged.
    fn ends_at_bar() -> EndsAtBar<Identity> {
        EndsAtBar::default()
    }

    /// The error for a call of `process_bounded` after a boundary.
    fn after_boundary() -> Error {
        Error {
            kind: ErrorKind::ContractViolation,
            codec_subcode: Error::SUBCODE_AFTER_BOUNDARY,
            consumed: 0,
            written: 0,
        }
    }

    #[test]
    fn boundary_of_first_is_reported_at_once() {
        let mut chain = Chain::new(ends_at_bar(), Hoarder::default(), vec![0u8; 16]).unwrap();
        let mut output = [0u8; 16];

        // "ab" stays in `staging`. The chain does not drain it.
        assert_eq!(
            chain.process_bounded(b"ab|cd", &mut output),
            Ok(BoundaryAwareProgress::Boundary {
                consumed: 3,
                written: 0
            })
        );

        // `finish` sends "ab" through `second` and finishes both codecs.
        assert_eq!(
            chain.finish(&mut output),
            Ok(DrainProgress::Done { written: 2 })
        );
        assert_eq!(&output[..2], b"ab");
        assert_eq!(chain.get_ref().0.finish_calls, 1);
    }

    #[test]
    fn boundary_counts_include_earlier_passes() {
        // With a one-byte `staging`, the chain makes one pass for each
        // byte. "a" and "b" reach `output` before `first` finds "|".
        let mut chain = Chain::new(ends_at_bar(), identity(), vec![0u8; 1]).unwrap();
        let mut output = [0u8; 16];

        assert_eq!(
            chain.process_bounded(b"abc|d", &mut output),
            Ok(BoundaryAwareProgress::Boundary {
                consumed: 4,
                written: 2
            })
        );
        assert_eq!(&output[..2], b"ab");

        assert_eq!(
            chain.finish(&mut output),
            Ok(DrainProgress::Done { written: 1 })
        );
        assert_eq!(&output[..1], b"c");
    }

    #[test]
    fn boundary_is_reported_when_output_is_full() {
        let mut chain = Chain::new(ends_at_bar(), identity(), vec![0u8; 16]).unwrap();

        // With a full `output`, `first` still runs and finds "|".
        assert_eq!(
            chain.process_bounded(b"ab|", &mut []),
            Ok(BoundaryAwareProgress::Boundary {
                consumed: 3,
                written: 0
            })
        );

        let mut output = [0u8; 16];
        assert_eq!(
            chain.finish(&mut output),
            Ok(DrainProgress::Done { written: 2 })
        );
        assert_eq!(&output[..2], b"ab");
    }

    #[test]
    fn finish_after_boundary_writes_the_held_output_of_first() {
        let first = EndsAtBar {
            inner: HoldsOutput {
                per_input: 1,
                trailer: b"TAIL",
                ..Default::default()
            },
            ..Default::default()
        };
        let mut chain = Chain::new(first, identity(), vec![0u8; 16]).unwrap();
        let mut output = [0u8; 16];

        assert_eq!(
            chain.process_bounded(b"ab|", &mut output),
            Ok(BoundaryAwareProgress::Boundary {
                consumed: 3,
                written: 0
            })
        );
        assert_eq!(
            chain.finish(&mut output),
            Ok(DrainProgress::Done { written: 6 })
        );
        assert_eq!(&output[..6], b"XXTAIL");
    }

    #[test]
    fn process_after_boundary_is_a_contract_violation() {
        let mut chain = Chain::new(ends_at_bar(), identity(), vec![0u8; 16]).unwrap();
        let mut output = [0u8; 16];
        chain.process_bounded(b"ab|", &mut output).unwrap();

        assert_eq!(
            chain.process_bounded(b"cd", &mut output),
            Err(after_boundary())
        );

        // "cd" did not reach `first`. `finish` still works.
        assert_eq!(
            chain.finish(&mut output),
            Ok(DrainProgress::Done { written: 2 })
        );
        assert_eq!(&output[..2], b"ab");
    }

    #[test]
    fn flush_after_boundary_works() {
        let mut chain = Chain::new(ends_at_bar(), identity(), vec![0u8; 16]).unwrap();
        let mut output = [0u8; 16];
        chain.process_bounded(b"ab|", &mut output).unwrap();

        assert_eq!(
            chain.flush(&mut output),
            Ok(DrainProgress::Done { written: 2 })
        );
        assert_eq!(&output[..2], b"ab");

        assert_eq!(
            chain.finish(&mut output),
            Ok(DrainProgress::Done { written: 0 })
        );
        assert_eq!(chain.get_ref().0.finish_calls, 1);
    }

    #[test]
    fn stream_to_stream_stops_at_a_boundary_of_first() {
        let first = EndsAtBar {
            inner: rot13(),
            ..Default::default()
        };
        let chain = Chain::new(first, rot13(), vec![0u8; 16]).unwrap();
        let mut input = SliceSource::new(b"ab|cd");
        let mut output = VecSink::new(Vec::new());

        let counts = stream_to_stream(&mut input, chain, &mut output).unwrap();

        // "cd" stays in the source.
        assert_eq!(
            counts,
            TransferCounts {
                consumed: 3,
                written: 2
            }
        );
        assert_eq!(input.consumed(), 3);
        assert_eq!(output.into_inner(), b"ab");
    }

    // ----
    // Lending and boxing
    // ----

    #[test]
    fn stream_to_stream_takes_a_lent_chain() {
        let first = EndsAtBar {
            inner: rot13(),
            ..Default::default()
        };
        let mut chain = Chain::new(first, rot13(), vec![0u8; 16]).unwrap();
        let mut input = SliceSource::new(b"ab|cd");
        let mut output = VecSink::new(Vec::new());

        stream_to_stream(&mut input, &mut chain, &mut output).unwrap();

        // The caller still has the chain and can look into it.
        assert_eq!(chain.get_ref().0.finish_calls, 1);
        assert_eq!(output.into_inner(), b"ab");
    }

    #[test]
    fn stream_to_stream_takes_a_boxed_chain() {
        let first = EndsAtBar {
            inner: rot13(),
            ..Default::default()
        };
        let chain = Box::new(Chain::new(first, rot13(), vec![0u8; 16]).unwrap());
        let mut input = SliceSource::new(b"ab|cd");
        let mut output = VecSink::new(Vec::new());

        stream_to_stream(&mut input, chain, &mut output).unwrap();

        assert_eq!(output.into_inner(), b"ab");
    }
}
