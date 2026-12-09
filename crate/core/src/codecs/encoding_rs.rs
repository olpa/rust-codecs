//! `encoding_rs` decoders and encoders as [`Codec`]s.
//!
//! - `encoding_rs` crate: <https://crates.io/crates/encoding_rs>
//! - documentation: <https://docs.rs/encoding_rs>
//! - source: <https://github.com/hsivonen/encoding_rs>
//!
//! A decoder changes bytes in a legacy encoding to UTF-8. An encoder
//! changes UTF-8 to bytes in a legacy encoding.
//!
//! Behind the `encoding_rs` feature flag.

use ::encoding_rs::{CoderResult, Decoder, DecoderResult, Encoder, EncoderResult, Encoding};

use crate::step::FinishPhase;
use crate::{Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress, TransferCounts};

// ----
// How the conversion works
// ----
//
// Terms
//
// - Inner codec: the `encoding_rs` decoder or encoder.
// - Input atomic unit: the smallest input that the inner codec
//   converts. For the encoder, it is one UTF-8 character. A decoder
//   takes any bytes.
// - Output atomic unit: the bytes that the inner codec writes as a
//   whole, for example one character, a numeric character reference,
//   or an escape sequence.
// - Partial unit (`in_partial_unit`): an incomplete input atomic unit
//   at the end of an input. Only the encoder keeps a partial unit. A
//   decoder keeps a split byte sequence inside the `encoding_rs`
//   decoder.
// - Staged bytes (`out_staged`): output that the inner codec wrote, but
//   that did not fit into the output of the caller.
//
// Why the adapter needs the partial unit and the staged bytes
//
// To fulfill the `Codec` contract, the adapter must accept the input
// and the output split at any byte. The inner codec cannot accept
// every split:
//
// - The encoder reads `&str`. An input can end inside a UTF-8
//   character. The adapter keeps these bytes as the partial unit until
//   the next input completes the character.
// - The inner codec writes only whole output atomic units. If the next
//   output atomic unit does not fit, the inner codec stops, even if
//   some bytes of output are free. With a small output, it makes no
//   progress. The adapter then converts into the staging buffer, and
//   copies from there.
//
// Data flow
//
//   input --+-- completes the partial unit --> inner codec --> staging --> output
//           |
//           +-- the rest ---------------------> inner codec -------------> output
//           |                                        |
//           |                                        +-- overflow --> staging
//           |
//           +-- incomplete unit at the end --> partial unit
//
// One call
//
// `process` has four steps. Each step can end the call.
//
// 1. Write the staged bytes. If they do not all fit, report
//    `OutputFilled` with nothing consumed.
// 2. If there is a partial unit, take bytes from the input to complete
//    it. Convert the unit into the staging buffer, then write the
//    staged bytes. If the input ends before the unit is complete, the
//    partial unit takes all of the input.
// 3. Convert the rest of the input into the output. If the next output
//    atomic unit does not fit into the rest of the output, convert into
//    the staging buffer, and write what fits.
// 4. Keep an incomplete character at the end of the input as the
//    partial unit. Other bytes that are not valid UTF-8 give an error.
//
// Errors
//
// The adapter reports an error after the output from before the error.
// A failed step of the inner codec can leave staged bytes, for example
// the ISO-2022-JP escape sequence before an unmappable character. If
// they do not fit into the output, the call reports `OutputFilled` and
// keeps the error as pending. The next call writes the staged bytes,
// then reports the pending error.
//
// The completed partial unit always goes into the staging buffer,
// never into the output. Step 1 empties the staging buffer, and the
// output for one input atomic unit always fits into it. Thus between
// calls, the partial unit is never a complete input atomic unit.
//
// The end of the stream
//
// `finish` has three steps. Each step can end the call.
//
// 1. Write the staged bytes. If they do not all fit, report
//    `OutputFilled`.
// 2. If there is a partial unit, fail: it cannot complete any more.
// 3. Call the inner codec with empty input and `last` set. The inner
//    codec then writes the output that it still keeps, such as U+FFFD
//    for a truncated byte sequence, or the ISO-2022-JP escape sequence
//    back to ASCII. This output is small. It goes into the empty
//    staging buffer, and then into the output.
//
// The phase becomes `Finishing` exactly when the inner codec has ended
// its stream in step 3. If steps 1 or 2 end the call, the adapter stays
// open, as after `flush`. After step 3, the adapter does not call the
// inner codec again. Later `finish` calls only write the staged bytes.
//
// Example
//
// The Shift_JIS encoder. "日" is E6 97 A5 in UTF-8, and 93 FA in
// Shift_JIS. "a" is 61, "b" is 62.
//
//   Call  Input     Output size  Written  Result               Partial  Staged
//   1     61 E6     2            61       InputConsumed { 1 }  E6       -
//   2     97 A5 62  1            93       OutputFilled { 2 }   -        FA
//   3     62        2            FA 62    InputConsumed { 2 }  -        -
//
// Call 1 converts "a" and keeps the first byte of "日" as the partial
// unit. Call 2 completes "日" with two bytes, and converts it into the
// staging buffer. One byte fits into the output. The output is full,
// so "b" is not consumed. Call 3 gets "b" again. It first writes the
// staged FA, then converts "b".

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

/// The inner codec wrote no more into the staging buffer than fits
/// into the output, but it still reported that the output is full.
const SUBCODE_NO_PROGRESS: usize = 0x101;
/// The inner codec reported the end of input, but it did not read all
/// of the input.
const SUBCODE_INPUT_LEFT: usize = 0x102;
/// The inner codec stopped at a position inside a UTF-8 character.
const SUBCODE_NOT_CHAR_BOUNDARY: usize = 0x103;
/// At the end of the stream, the final output of the inner codec did
/// not fit into the empty staging buffer.
const SUBCODE_END_TOO_LONG: usize = 0x104;

fn error(kind: ErrorKind, codec_subcode: usize, consumed: usize, written: usize) -> Error {
    Error {
        kind,
        codec_subcode,
        consumed,
        written,
    }
}

/// `e` with `consumed` and `written` added to its counts. Use it for
/// an error of a call that started after earlier input and output.
fn shift_error(e: Error, consumed: usize, written: usize) -> Error {
    Error {
        consumed: consumed + e.consumed,
        written: written + e.written,
        ..e
    }
}

// ----
// Staging buffer
// ----

/// The size of the staging buffer.
///
/// `encoding_rs` writes only whole output units. It returns `OutputFull`
/// when the next output unit does not fit, even if some bytes of output
/// are free. With too small an output, it makes no progress. The
/// adapter then converts into the staging buffer and copies from it.
///
/// One step must fit into the buffer. The worst case is an encoder in
/// [`ErrorMode::Replace`]: it needs room for a numeric character
/// reference (10 bytes) and a character (4 bytes for GB18030), and
/// ISO-2022-JP adds an escape sequence (3 bytes).
///
/// The buffer takes the rest of 64 bytes after the two counters of
/// [`Staged`]: 48 bytes with 64-bit `usize`, 56 bytes with 32-bit.
/// The reason for the round size is aesthetics.
const STAGING_LEN: usize = 64 - 2 * size_of::<usize>();

/// The output that the inner codec wrote, but that did not fit into
/// the output of the caller.
#[derive(Debug, Clone)]
struct Staged {
    buf: [u8; STAGING_LEN],
    pos: usize,
    end: usize,
}

// See `STAGING_LEN`.
const _: () = assert!(size_of::<Staged>() == 64);

impl Staged {
    const fn new() -> Self {
        Self {
            buf: [0; STAGING_LEN],
            pos: 0,
            end: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.pos == self.end
    }

    /// Copy the staged bytes to the start of `out`. Return `Done` if all
    /// bytes fit, or `OutputFilled` if bytes are left.
    fn drain(&mut self, out: &mut [u8]) -> DrainProgress {
        let written = (self.end - self.pos).min(out.len());
        out[..written].copy_from_slice(&self.buf[self.pos..self.pos + written]);
        self.pos += written;
        if self.is_empty() {
            DrainProgress::Done { written }
        } else {
            DrainProgress::OutputFilled
        }
    }
}

// ----
// Partial input unit
// ----

/// The longest UTF-8 character, in bytes. The partial unit is an
/// incomplete UTF-8 character, so it always fits.
const MAX_UTF8_CHAR_LEN: usize = 4;

/// The bytes of an incomplete input unit at the end of an input. Only
/// the encoder keeps a partial unit: an incomplete UTF-8 character. A
/// decoder keeps a split byte sequence inside the `encoding_rs`
/// decoder.
#[derive(Debug, Clone)]
struct PartialUnit {
    buf: [u8; MAX_UTF8_CHAR_LEN],
    len: usize,
}

impl PartialUnit {
    const fn new() -> Self {
        Self {
            buf: [0; MAX_UTF8_CHAR_LEN],
            len: 0,
        }
    }

    fn bytes(&self) -> &[u8] {
        &self.buf[..self.len]
    }

    /// Replace the bytes with `bytes`. At most `MAX_UTF8_CHAR_LEN` bytes.
    fn set(&mut self, bytes: &[u8]) {
        self.buf[..bytes.len()].copy_from_slice(bytes);
        self.len = bytes.len();
    }

    /// Add a byte. The unit must have fewer than `MAX_UTF8_CHAR_LEN` bytes.
    fn push(&mut self, byte: u8) {
        self.buf[self.len] = byte;
        self.len += 1;
    }
}

// ----
// Inner codec
// ----

/// Why one call of the inner codec stopped.
enum InnerStop {
    InputEmpty,
    NextDoesNotFit,
    Failed {
        kind: ErrorKind,
        codec_subcode: usize,
    },
}

/// The result of one call of the inner codec.
struct InnerStep {
    stop: InnerStop,
    counts: TransferCounts,
}

impl InnerStep {
    fn new(stop: InnerStop, consumed: usize, written: usize) -> Self {
        Self {
            stop,
            counts: TransferCounts { consumed, written },
        }
    }

    fn contract_violation(codec_subcode: usize, consumed: usize, written: usize) -> Self {
        Self::new(
            InnerStop::Failed {
                kind: ErrorKind::ContractViolation,
                codec_subcode,
            },
            consumed,
            written,
        )
    }
}

/// The input of an inner codec: bytes for a decoder, UTF-8 text for an
/// encoder.
trait Input {
    /// The empty input.
    fn empty() -> &'static Self;

    fn len(&self) -> usize;

    /// The input from `offset`. `None` if `offset` is not a valid start.
    fn tail(&self, offset: usize) -> Option<&Self>;
}

impl Input for [u8] {
    fn empty() -> &'static Self {
        &[]
    }

    fn len(&self) -> usize {
        self.len()
    }

    fn tail(&self, offset: usize) -> Option<&Self> {
        self.get(offset..)
    }
}

impl Input for str {
    fn empty() -> &'static Self {
        ""
    }

    fn len(&self) -> usize {
        self.len()
    }

    /// `None` also if `offset` is inside a UTF-8 character.
    fn tail(&self, offset: usize) -> Option<&Self> {
        self.get(offset..)
    }
}

/// The bytes after the input that the inner codec can read. See
/// [`Inner::split`].
enum Tail<'a> {
    /// No bytes are left.
    Empty,
    /// The bytes are the start of an input unit. The input ends before
    /// the unit is complete.
    Incomplete(&'a [u8]),
    /// The bytes are not valid input.
    Invalid,
}

/// The part of an adapter that is specific to the inner codec: an
/// `encoding_rs` decoder or encoder, with its error mode.
trait Inner {
    /// What the inner codec reads.
    type Input: Input + ?Sized + 'static;

    /// The subcode of the error for a [`Tail::Invalid`].
    const SUBCODE_INVALID: usize;

    /// The subcode of the error for a [`Tail::Incomplete`] at the end of
    /// the stream.
    const SUBCODE_INCOMPLETE: usize;

    /// Split `bytes` into the input that the inner codec can read, and
    /// the tail.
    fn split(bytes: &[u8]) -> (&Self::Input, Tail<'_>);

    /// Call the inner codec once. `last` marks the end of the stream.
    fn step(&mut self, src: &Self::Input, dst: &mut [u8], last: bool) -> InnerStep;
}

/// If the output of the caller has no room for a whole output atomic
/// unit, the staging buffer gives the inner codec this room, so that
/// the caller makes progress.
///
/// - `staged` must be empty.
/// - `last` is the `last` flag of `encoding_rs`: the end of the stream.
/// - The counts of the result are relative to `src`, and `written`
///   counts the staged bytes.
fn step_into_staged<C: Inner>(
    inner: &mut C,
    src: &C::Input,
    last: bool,
    staged: &mut Staged,
) -> InnerStep {
    debug_assert!(
        staged.is_empty(),
        "step_into_staged: `staged` should be empty"
    );
    let step = inner.step(src, &mut staged.buf, last);
    let TransferCounts { consumed, written } = step.counts;
    if let Err(e) = check_counts(step.counts, src.len(), STAGING_LEN) {
        return InnerStep::contract_violation(e.codec_subcode, e.consumed, e.written);
    }
    staged.pos = 0;
    staged.end = written;
    match step.stop {
        InnerStop::InputEmpty => match check_input_empty(consumed, src.len(), written) {
            Ok(()) => step,
            Err(e) => InnerStep::contract_violation(e.codec_subcode, e.consumed, e.written),
        },
        InnerStop::NextDoesNotFit | InnerStop::Failed { .. } => step,
    }
}

/// Convert `input` into `output`, and the output that does not fit
/// into `staged`.
///
/// The steps:
///
/// 1. Call the inner codec with `output`. If it reads all of `input`,
///    or fills `output`, the call ends.
/// 2. Otherwise, the next output atomic unit does not fit into the rest
///    of `output`. Call the inner codec again with the rest of `input`,
///    writing into `staged`.
/// 3. Write the staged bytes into `output`. The bytes that do not fit
///    stay in `staged`.
///
/// The result has the guarantees of [`Codec::process`]: `input` is
/// fully consumed, or `output` is fully filled. Staged bytes can be
/// left only when `output` is full.
fn convert_into_output_and_staged<C: Inner>(
    inner: &mut C,
    input: &C::Input,
    output: &mut [u8],
    staged: &mut Staged,
) -> Result<Progress, Error> {
    debug_assert!(
        !output.is_empty(),
        "convert_into_output_and_staged: `output` should not be empty"
    );
    debug_assert!(
        input.len() > 0,
        "convert_into_output_and_staged: `input` should not be empty"
    );
    debug_assert!(
        staged.is_empty(),
        "convert_into_output_and_staged: `staged` should be empty"
    );
    let input_len = input.len();

    //
    // Convert into the output
    //
    let direct = inner.step(input, output, false);
    let TransferCounts { consumed, written } = direct.counts;
    check_counts(direct.counts, input_len, output.len())?;
    match direct.stop {
        InnerStop::InputEmpty => {
            check_input_empty(consumed, input_len, written)?;
            return Ok(Progress::InputConsumed { written });
        }
        InnerStop::Failed {
            kind,
            codec_subcode,
        } => return Err(error(kind, codec_subcode, consumed, written)),
        InnerStop::NextDoesNotFit => {
            if written == output.len() {
                return Ok(Progress::OutputFilled { consumed });
            }
        }
    }

    // The inner codec stopped before `output` is full: the next output
    // atomic unit does not fit into the rest of `output`. Convert the
    // unit into the staging buffer, then write what fits into
    // `output`.

    // `tail` should not fail:
    //
    // - `consumed` is within `input`, see `check_counts` above.
    // - For the encoder (`str` input), `None` means that `consumed` is
    //   inside a UTF-8 character. That is a bug in `encoding_rs`.
    //   Report it as a contract violation anyway.
    let Some(rest) = input.tail(consumed) else {
        return Err(error(
            ErrorKind::ContractViolation,
            SUBCODE_NOT_CHAR_BOUNDARY,
            consumed,
            written,
        ));
    };
    let refill = step_into_staged(inner, rest, false, staged);

    // The counts of `refill` are relative to `rest`. Its `written`
    // counts staged bytes, not bytes in `output`. Thus only `consumed`
    // adds up.
    let consumed = consumed + refill.counts.consumed;
    match refill.stop {
        InnerStop::InputEmpty => {}
        InnerStop::NextDoesNotFit => {
            // A unit that did not fit into the rest of `output` must be
            // longer than the rest.
            if staged.end <= output.len() - written {
                return Err(error(
                    ErrorKind::ContractViolation,
                    SUBCODE_NO_PROGRESS,
                    consumed,
                    written,
                ));
            }
        }
        InnerStop::Failed {
            kind,
            codec_subcode,
        } => return Err(error(kind, codec_subcode, consumed, written)),
    }

    //
    // Write the staged bytes
    //
    // The staging buffer can be empty. For example, the decoder can
    // keep the rest of the input inside, and write nothing.
    if staged.is_empty() {
        return Ok(Progress::InputConsumed { written });
    }
    match staged.drain(&mut output[written..]) {
        DrainProgress::OutputFilled => Ok(Progress::OutputFilled { consumed }),
        DrainProgress::Done { written: drained } => Ok(Progress::InputConsumed {
            written: written + drained,
        }),
    }
}

/// Fail if the inner codec reported more bytes than it got.
fn check_counts(counts: TransferCounts, input_len: usize, output_len: usize) -> Result<(), Error> {
    if counts.consumed > input_len || counts.written > output_len {
        return Err(error(
            ErrorKind::ContractViolation,
            Error::SUBCODE_BYTE_COUNT_CLAIM,
            0,
            0,
        ));
    }
    Ok(())
}

/// Fail if the inner codec reported `InputEmpty`, but did not read all
/// of the input.
fn check_input_empty(consumed: usize, input_len: usize, written: usize) -> Result<(), Error> {
    if consumed != input_len {
        return Err(error(
            ErrorKind::ContractViolation,
            SUBCODE_INPUT_LEFT,
            consumed,
            written,
        ));
    }
    Ok(())
}

// ----
// Adapter
// ----

/// The shared part of [`ToUtf8AsCodec`] and [`FromUtf8AsCodec`].
///
/// # Invariants
///
/// - Between calls, `in_partial_unit` is empty or holds an incomplete
///   unit. It never holds a complete unit, also not after an error.
/// - Only the encoder keeps a partial unit. For the decoder,
///   `in_partial_unit` is always empty.
/// - After a call that reported `InputConsumed` or `Done`, the staging
///   buffer is empty.
/// - `process` and `finish` write into the staging buffer only when it
///   is empty. Their step 1 empties it, or the call ends.
/// - The phase becomes `Finishing` exactly when the inner codec has
///   ended its stream. After that, the adapter does not call the inner
///   codec again.
/// - An error moves the stream forward. The adapter does not undo what
///   the inner codec did: the staged bytes stay, and a partial unit that
///   went into the inner codec is consumed.
/// - Between calls, a pending error has staged bytes before it, and the
///   phase is `Open`.
#[derive(Debug)]
struct Adapter<C> {
    inner: C,
    out_staged: Staged,
    /// An incomplete unit at the end of the last input.
    ///
    /// A completed unit goes into the empty staging buffer, not into
    /// `output`. If it went into `output`, a full output could leave a
    /// complete unit here. Then `process` and `finish` would need extra
    /// cases for it.
    in_partial_unit: PartialUnit,
    /// `Open` until the inner codec ends its stream, then `Finishing`
    /// until `finish` reports `Done`. Unlike in other codecs, a `finish`
    /// call that ends before the inner codec ends its stream leaves the
    /// phase `Open`.
    phase: FinishPhase,
    /// An error that waits for the staged bytes from before it. The next
    /// call writes the staged bytes, then reports the error. Its counts
    /// are zero.
    pending_error: Option<Error>,
}

impl<C: Inner> Adapter<C> {
    const fn new(inner: C) -> Self {
        Self {
            inner,
            out_staged: Staged::new(),
            in_partial_unit: PartialUnit::new(),
            phase: FinishPhase::Open,
            pending_error: None,
        }
    }

    /// Report `error` after the output from before it. The counts of
    /// `error` are relative to the current call.
    ///
    /// - Write the staged bytes into `output` after `error.written`.
    /// - If all staged bytes fit, return `error` with the new `written`.
    /// - Otherwise, keep `error` for the next call, and return `Ok`: the
    ///   caller reports that `output` is full.
    fn report_after_staged(&mut self, error: Error, output: &mut [u8]) -> Result<(), Error> {
        if self.out_staged.is_empty() {
            return Err(error);
        }
        match self.out_staged.drain(&mut output[error.written..]) {
            DrainProgress::Done { written } => Err(Error {
                written: error.written + written,
                ..error
            }),
            DrainProgress::OutputFilled => {
                self.pending_error = Some(Error {
                    consumed: 0,
                    written: 0,
                    ..error
                });
                Ok(())
            }
        }
    }

    /// Convert `input` into `output`.
    ///
    /// 1. Write the staged bytes. Then report a pending error.
    /// 2. Complete the partial unit and convert it into the staging
    ///    buffer. Then write the staged bytes.
    /// 3. Convert the rest of `input`. The output that does not fit goes
    ///    into the staging buffer.
    /// 4. Keep an incomplete unit at the end of `input` as the partial
    ///    unit, or fail on invalid input.
    ///
    /// After the call, the adapter can keep bytes for the next calls: the
    /// partial unit, and the staged bytes that did not fit into `output`.
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        self.phase.check_open()?;

        //
        // Write the staged bytes, then report a pending error
        //
        let mut written = 0;
        if !self.out_staged.is_empty() {
            let DrainProgress::Done { written: drained } = self.out_staged.drain(output) else {
                return Ok(Progress::OutputFilled { consumed: 0 });
            };
            written = drained;
        }
        if let Some(e) = self.pending_error.take() {
            return Err(Error { written, ..e });
        }

        //
        // Convert the partial unit
        //
        let mut partial_taken = 0;
        if self.in_partial_unit.len > 0 {
            let t = match self.complete_and_stage_partial_unit(input) {
                Ok(Some(t)) => t,
                Ok(None) => return Ok(Progress::InputConsumed { written }),
                Err(e) => {
                    let e = shift_error(e, 0, written);
                    self.report_after_staged(e, output)?;
                    return Ok(Progress::OutputFilled {
                        consumed: e.consumed,
                    });
                }
            };
            partial_taken = t;
        }

        //
        // Write the staged bytes of the partial unit
        //
        if !self.out_staged.is_empty() {
            let DrainProgress::Done { written: drained } =
                self.out_staged.drain(&mut output[written..])
            else {
                // `output` is full, and staged bytes are left.
                return Ok(Progress::OutputFilled {
                    consumed: partial_taken,
                });
            };
            written += drained;
        }

        //
        // Convert the rest of the input
        //
        let (rest, tail) = C::split(&input[partial_taken..]);
        let rest_len = rest.len();
        if rest_len > 0 {
            // `convert_into_output_and_staged` needs room in `output`.
            // Steps 1 and 2 can fill `output` exactly.
            if written == output.len() {
                return Ok(Progress::OutputFilled {
                    consumed: partial_taken,
                });
            }
            let progress = convert_into_output_and_staged(
                &mut self.inner,
                rest,
                &mut output[written..],
                &mut self.out_staged,
            );
            match progress {
                Ok(Progress::InputConsumed { written: w }) => written += w,
                Ok(Progress::OutputFilled { consumed }) => {
                    return Ok(Progress::OutputFilled {
                        consumed: partial_taken + consumed,
                    });
                }
                Err(e) => {
                    let e = shift_error(e, partial_taken, written);
                    self.report_after_staged(e, output)?;
                    return Ok(Progress::OutputFilled {
                        consumed: e.consumed,
                    });
                }
            }
        }

        //
        // Keep an incomplete unit, or fail
        //
        match tail {
            // All of `input` is converted.
            Tail::Empty => Ok(Progress::InputConsumed { written }),
            // Keep the incomplete unit until the next input completes it. Its
            // bytes count as consumed: the caller does not send them again.
            Tail::Incomplete(bytes) => {
                self.in_partial_unit.set(bytes);
                Ok(Progress::InputConsumed { written })
            }
            Tail::Invalid => Err(error(
                ErrorKind::CorruptStream,
                C::SUBCODE_INVALID,
                partial_taken + rest_len,
                written,
            )),
        }
    }

    /// Write the staged bytes. Then report a pending error.
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.phase.check_open()?;
        let DrainProgress::Done { written } = self.out_staged.drain(output) else {
            return Ok(DrainProgress::OutputFilled);
        };
        if let Some(e) = self.pending_error.take() {
            return Err(Error { written, ..e });
        }
        Ok(DrainProgress::Done { written })
    }

    /// End the stream.
    ///
    /// 1. Write the staged bytes. Then report a pending error.
    /// 2. Fail on a partial unit.
    /// 3. End the stream of the inner codec into the staging buffer.
    ///    Then write the staged bytes.
    ///
    /// The phase becomes `Finishing` exactly when the inner codec has
    /// ended its stream. Before that, steps 1 and 2 can end the call, and
    /// the adapter stays open, as after `flush`. After that, `finish`
    /// only writes the staged bytes.
    ///
    /// When `output` becomes full, the staged bytes stay for the next
    /// call.
    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        if self.phase.is_finished() {
            return Ok(DrainProgress::Done { written: 0 });
        }

        let mut written = 0;
        if self.phase.is_open() {
            //
            // Write the staged bytes, then report a pending error
            //
            if !self.out_staged.is_empty() {
                let DrainProgress::Done { written: drained } = self.out_staged.drain(output) else {
                    // `output` is full, and staged bytes are left.
                    return Ok(DrainProgress::OutputFilled);
                };
                written = drained;
            }
            if let Some(e) = self.pending_error.take() {
                return Err(Error { written, ..e });
            }

            //
            // End the stream of the inner codec
            //
            if let Err(e) = self.end_inner_stream() {
                self.report_after_staged(shift_error(e, 0, written), output)?;
                return Ok(DrainProgress::OutputFilled);
            }
        }

        //
        // Write the final output
        //

        // The staged bytes are the final output of the inner codec, or
        // what an earlier `finish` call left.
        if !self.out_staged.is_empty() {
            let DrainProgress::Done { written: drained } =
                self.out_staged.drain(&mut output[written..])
            else {
                // `output` is full, and staged bytes are left.
                return Ok(DrainProgress::OutputFilled);
            };
            written += drained;
        }

        self.phase.finish_done();
        Ok(DrainProgress::Done { written })
    }

    /// Fail on a partial unit, and end the stream of the inner codec into
    /// the staging buffer. The staging buffer must be empty.
    ///
    /// On success, the phase becomes `Finishing`. After an error, it
    /// stays `Open`, and the next `finish` call tries again.
    fn end_inner_stream(&mut self) -> Result<(), Error> {
        //
        // Fail on a partial unit:
        // No more input comes, so the partial unit cannot complete.
        //
        if self.in_partial_unit.len > 0 {
            return Err(error(ErrorKind::CorruptStream, C::SUBCODE_INCOMPLETE, 0, 0));
        }

        //
        // End the stream of the inner codec
        //

        // The final output is small. It always goes into the empty
        // staging buffer, also when the output of the caller is full.
        let step = step_into_staged(
            &mut self.inner,
            C::Input::empty(),
            true,
            &mut self.out_staged,
        );
        match step.stop {
            InnerStop::InputEmpty => {}
            InnerStop::NextDoesNotFit => {
                return Err(error(
                    ErrorKind::ContractViolation,
                    SUBCODE_END_TOO_LONG,
                    0,
                    0,
                ));
            }
            InnerStop::Failed {
                kind,
                codec_subcode,
            } => return Err(error(kind, codec_subcode, 0, 0)),
        }
        self.phase.start_finish();
        Ok(())
    }

    /// Complete the partial unit with bytes from `input`, and convert it
    /// into the staging buffer. The staging buffer must be empty.
    ///
    /// Return the number of bytes taken from `input`. Return `None` if
    /// `input` ends before the unit is complete. Then the partial unit
    /// holds all of `input`.
    fn complete_and_stage_partial_unit(&mut self, input: &[u8]) -> Result<Option<usize>, Error> {
        debug_assert!(
            self.in_partial_unit.len > 0,
            "complete_and_stage_partial_unit: `in_partial_unit` should not be empty"
        );

        //
        // Complete the unit, byte by byte
        //
        let mut taken: usize = 0;
        let unit = loop {
            let Some(&byte) = input.get(taken) else {
                return Ok(None);
            };
            self.in_partial_unit.push(byte);
            taken += 1;
            match C::split(self.in_partial_unit.bytes()) {
                (unit, Tail::Empty) => break unit,
                (_, Tail::Incomplete(_)) => {}
                (_, Tail::Invalid) => {
                    self.in_partial_unit.len = 0;
                    // The byte that broke the unit is not consumed.
                    return Err(error(
                        ErrorKind::CorruptStream,
                        C::SUBCODE_INVALID,
                        taken - 1,
                        0,
                    ));
                }
            }
        };

        //
        // Convert the unit into the staging buffer
        //

        // Only `process` calls `complete_and_stage_partial_unit`, so the
        // `last` flag of `encoding_rs` must be `false`.
        let step = step_into_staged(&mut self.inner, unit, false, &mut self.out_staged);

        // The unit is consumed, also after an error. The adapter does not
        // undo what the inner codec did: see `Adapter`.
        self.in_partial_unit.len = 0;
        match step.stop {
            InnerStop::InputEmpty => Ok(Some(taken)),
            // One unit fits into the empty staging buffer.
            InnerStop::NextDoesNotFit => Err(error(
                ErrorKind::ContractViolation,
                SUBCODE_NO_PROGRESS,
                taken,
                0,
            )),
            InnerStop::Failed {
                kind,
                codec_subcode,
            } => Err(error(kind, codec_subcode, taken, 0)),
        }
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

impl Inner for ToUtf8Inner {
    type Input = [u8];

    // `split` gives no `Invalid` and no `Incomplete` tail. The decoder
    // reports malformed input itself.
    const SUBCODE_INVALID: usize = SUBCODE_MALFORMED;
    const SUBCODE_INCOMPLETE: usize = SUBCODE_MALFORMED;

    /// A decoder reads any bytes. It keeps a split byte sequence itself.
    fn split(bytes: &[u8]) -> (&[u8], Tail<'_>) {
        (bytes, Tail::Empty)
    }

    fn step(&mut self, src: &[u8], dst: &mut [u8], last: bool) -> InnerStep {
        match self.mode {
            ErrorMode::Replace => {
                let (result, read, written, replaced) = self.decoder.decode_to_utf8(src, dst, last);
                self.had_replacements |= replaced;
                let stop = match result {
                    CoderResult::InputEmpty => InnerStop::InputEmpty,
                    CoderResult::OutputFull => InnerStop::NextDoesNotFit,
                };
                InnerStep::new(stop, read, written)
            }
            ErrorMode::Fatal => {
                let (result, read, written) = self
                    .decoder
                    .decode_to_utf8_without_replacement(src, dst, last);
                let stop = match result {
                    DecoderResult::InputEmpty => InnerStop::InputEmpty,
                    DecoderResult::OutputFull => InnerStop::NextDoesNotFit,
                    DecoderResult::Malformed(_, _) => InnerStop::Failed {
                        kind: ErrorKind::CorruptStream,
                        codec_subcode: SUBCODE_MALFORMED,
                    },
                };
                InnerStep::new(stop, read, written)
            }
        }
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
/// - In [`ErrorMode::Fatal`], a malformed byte sequence:
///   [`ErrorKind::CorruptStream`] with the subcode
///   [`SUBCODE_MALFORMED`]. The `consumed` field counts the bytes up to
///   the end of the malformed sequence. The next `process` call works
///   with the input after `consumed`.
/// - In [`ErrorMode::Fatal`], the input ends in the middle of a
///   sequence: `finish` fails with [`ErrorKind::CorruptStream`] and the
///   subcode [`SUBCODE_MALFORMED`].
/// - After `finish` ends the stream of the inner decoder, `process` and
///   `flush` fail with [`ErrorKind::ContractViolation`]. `encoding_rs`
///   panics if a decoder is used after the end of its stream, and this
///   error prevents that.
///
/// The adapter reports an error after it writes the output from before
/// the error. If `output` fills up first, the call reports
/// `OutputFilled`, and a later call reports the error with `consumed` 0.
#[derive(Debug)]
pub struct ToUtf8AsCodec(Adapter<ToUtf8Inner>);

impl ToUtf8AsCodec {
    /// A decoder adapter for `inner`.
    pub fn new(inner: Decoder, mode: ErrorMode) -> Self {
        Self(Adapter::new(ToUtf8Inner {
            decoder: inner,
            mode,
            had_replacements: false,
        }))
    }

    /// The inner decoder.
    pub fn get_ref(&self) -> &Decoder {
        &self.0.inner.decoder
    }

    /// The inner decoder, by value. The staged output is lost.
    pub fn into_inner(self) -> Decoder {
        self.0.inner.decoder
    }

    /// The encoding of the decoder. BOM sniffing can change it after
    /// the first bytes of input.
    pub fn encoding(&self) -> &'static Encoding {
        self.0.inner.decoder.encoding()
    }

    /// The error mode.
    pub fn mode(&self) -> ErrorMode {
        self.0.inner.mode
    }

    /// Whether the decoder wrote U+FFFD for malformed input. Only in
    /// [`ErrorMode::Replace`]. The value stays until
    /// [`clear_had_replacements`](Self::clear_had_replacements).
    pub fn had_replacements(&self) -> bool {
        self.0.inner.had_replacements
    }

    /// Reset [`had_replacements`](Self::had_replacements) to `false`.
    pub fn clear_had_replacements(&mut self) {
        self.0.inner.had_replacements = false;
    }
}

impl DrainCodec for ToUtf8AsCodec {
    /// Write the staged output. A partial character stays in the inner
    /// decoder: only more input or `finish` completes it.
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.flush(output)
    }

    /// Write the staged output, and end the stream of the inner decoder.
    ///
    /// Afterwards, `process` and `flush` will fail with
    /// [`ErrorKind::ContractViolation`].
    ///
    /// In [`ErrorMode::Replace`], an incomplete byte sequence at the end
    /// becomes U+FFFD. In [`ErrorMode::Fatal`], it is an error.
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

impl Inner for FromUtf8Inner {
    type Input = str;

    const SUBCODE_INVALID: usize = SUBCODE_INVALID_UTF8;
    const SUBCODE_INCOMPLETE: usize = SUBCODE_INCOMPLETE_UTF8;

    /// The longest valid UTF-8 prefix of `bytes`, and what comes after it.
    fn split(bytes: &[u8]) -> (&str, Tail<'_>) {
        // The first chunk of `utf8_chunks` has the longest valid prefix
        // possible, then the invalid bytes after it.
        let Some(chunk) = bytes.utf8_chunks().next() else {
            return ("", Tail::Empty);
        };
        let valid = chunk.valid();
        let invalid = chunk.invalid();
        if invalid.is_empty() {
            return (valid, Tail::Empty);
        }

        // Only a cut-off character at the end of `bytes` can complete
        // with the next input. `from_utf8` reports it with no
        // `error_len`.
        let tail = match core::str::from_utf8(bytes) {
            Err(e) if e.error_len().is_none() => Tail::Incomplete(invalid),
            Err(_) | Ok(_) => Tail::Invalid,
        };
        (valid, tail)
    }

    fn step(&mut self, src: &str, dst: &mut [u8], last: bool) -> InnerStep {
        match self.mode {
            ErrorMode::Replace => {
                let (result, read, written, replaced) =
                    self.encoder.encode_from_utf8(src, dst, last);
                self.had_unmappables |= replaced;
                let stop = match result {
                    CoderResult::InputEmpty => InnerStop::InputEmpty,
                    CoderResult::OutputFull => InnerStop::NextDoesNotFit,
                };
                InnerStep::new(stop, read, written)
            }
            ErrorMode::Fatal => {
                let (result, read, written) = self
                    .encoder
                    .encode_from_utf8_without_replacement(src, dst, last);
                let stop = match result {
                    EncoderResult::InputEmpty => InnerStop::InputEmpty,
                    EncoderResult::OutputFull => InnerStop::NextDoesNotFit,
                    EncoderResult::Unmappable(c) => {
                        self.unmappable = Some(c);
                        InnerStop::Failed {
                            kind: ErrorKind::Unsupported,
                            codec_subcode: SUBCODE_UNMAPPABLE,
                        }
                    }
                };
                InnerStep::new(stop, read, written)
            }
        }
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
/// - The input is not valid UTF-8: [`ErrorKind::CorruptStream`] with
///   the subcode [`SUBCODE_INVALID_UTF8`]. The `consumed` field points
///   to the invalid bytes. This error does not depend on the mode.
/// - The input ends in the middle of a character: `finish` fails with
///   [`ErrorKind::CorruptStream`] and the subcode
///   [`SUBCODE_INCOMPLETE_UTF8`].
/// - In [`ErrorMode::Fatal`], an unmappable character:
///   [`ErrorKind::Unsupported`] with the subcode [`SUBCODE_UNMAPPABLE`].
///   The `consumed` field counts the character. Call
///   [`unmappable`](Self::unmappable) to get it. The next `process`
///   call works with the input after `consumed`.
/// - After `finish` ends the stream of the inner encoder, `process` and
///   `flush` fail with [`ErrorKind::ContractViolation`].
///
/// The adapter reports an error after it writes the output from before
/// the error. If `output` fills up first, the call reports
/// `OutputFilled`, and a later call reports the error with `consumed` 0.
#[derive(Debug)]
pub struct FromUtf8AsCodec(Adapter<FromUtf8Inner>);

impl FromUtf8AsCodec {
    /// An encoder adapter for `inner`.
    pub fn new(inner: Encoder, mode: ErrorMode) -> Self {
        Self(Adapter::new(FromUtf8Inner {
            encoder: inner,
            mode,
            had_unmappables: false,
            unmappable: None,
        }))
    }

    /// The inner encoder.
    pub fn get_ref(&self) -> &Encoder {
        &self.0.inner.encoder
    }

    /// The inner encoder, by value. The staged output and a partial
    /// character are lost.
    pub fn into_inner(self) -> Encoder {
        self.0.inner.encoder
    }

    /// The encoding of the encoder.
    pub fn encoding(&self) -> &'static Encoding {
        self.0.inner.encoder.encoding()
    }

    /// The error mode.
    pub fn mode(&self) -> ErrorMode {
        self.0.inner.mode
    }

    /// Whether the encoder wrote a numeric character reference for an
    /// unmappable character. Only in [`ErrorMode::Replace`]. The value
    /// stays until [`clear_had_unmappables`](Self::clear_had_unmappables).
    pub fn had_unmappables(&self) -> bool {
        self.0.inner.had_unmappables
    }

    /// Reset [`had_unmappables`](Self::had_unmappables) to `false`.
    pub fn clear_had_unmappables(&mut self) {
        self.0.inner.had_unmappables = false;
    }

    /// The character of the last unmappable error. Only in
    /// [`ErrorMode::Fatal`]. The value stays until the next unmappable
    /// error or [`clear_unmappable`](Self::clear_unmappable).
    pub fn unmappable(&self) -> Option<char> {
        self.0.inner.unmappable
    }

    /// Reset [`unmappable`](Self::unmappable) to `None`.
    pub fn clear_unmappable(&mut self) {
        self.0.inner.unmappable = None;
    }
}

impl DrainCodec for FromUtf8AsCodec {
    /// Write the staged output. A partial character stays: only more
    /// input completes it.
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.0.flush(output)
    }

    /// Write the staged output, and end the stream of the inner encoder.
    ///
    /// Afterwards, `process` and `flush` will fail with
    /// [`ErrorKind::ContractViolation`].
    ///
    /// The ISO-2022-JP encoder writes the escape sequence back to ASCII
    /// here.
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

    use ::encoding_rs::{
        BIG5, EUC_JP, EUC_KR, GB18030, ISO_2022_JP, SHIFT_JIS, UTF_16LE, UTF_8, WINDOWS_1252,
    };

    use super::*;
    use crate::codecs::test_support::{OneByteAtATimeSink, SplitSource};
    use crate::sources_and_sinks::vec::VecSink;
    use crate::stream_to_stream;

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

    // ----
    // Sanity checks
    // ----

    /// "grüß" in Latin-1: `ü` is 0xFC, `ß` is 0xDF.
    const GRUSS_LATIN1: &[u8] = b"gr\xFC\xDF";

    /// The encoding for the label "latin1". The WHATWG Encoding Standard
    /// maps it to windows-1252, which is the same as Latin-1 for "grüß".
    fn latin1() -> &'static Encoding {
        Encoding::for_label(b"latin1").unwrap()
    }

    #[test]
    fn sanity_decode_latin1_to_utf8() {
        let mut dec = ToUtf8AsCodec::new(latin1().new_decoder(), ErrorMode::Fatal);
        let mut out = [0u8; 16];
        let progress = dec.process(GRUSS_LATIN1, &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 6 });
        assert_eq!(&out[..6], "grüß".as_bytes());
        assert_eq!(dec.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));
    }

    #[test]
    fn sanity_encode_utf8_to_latin1() {
        let mut enc = FromUtf8AsCodec::new(latin1().new_encoder(), ErrorMode::Fatal);
        let mut out = [0u8; 16];
        let progress = enc.process("grüß".as_bytes(), &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 4 });
        assert_eq!(&out[..4], GRUSS_LATIN1);
        assert_eq!(enc.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));
    }

    #[test]
    fn sanity_encoder_rejects_input_that_is_not_utf8() {
        // Latin-1 bytes are not valid UTF-8: 0xFC is not followed by
        // continuation bytes.
        let mut enc = FromUtf8AsCodec::new(latin1().new_encoder(), ErrorMode::Fatal);
        let mut out = [0u8; 16];
        let e = enc.process(GRUSS_LATIN1, &mut out).unwrap_err();
        assert_eq!(
            e,
            error(ErrorKind::CorruptStream, SUBCODE_INVALID_UTF8, 2, 2)
        );
        assert_eq!(&out[..2], b"gr");
    }

    // ----
    // Detailed tests
    // ----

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
    fn decode_utf16_with_bom_sniffing() {
        let mut bytes = alloc::vec![0xFF, 0xFE];
        for unit in TEXT.encode_utf16() {
            bytes.extend_from_slice(&unit.to_le_bytes());
        }
        for chunk in [1, 3, 4096] {
            let mut codec = ToUtf8AsCodec::new(WINDOWS_1252.new_decoder(), ErrorMode::Fatal);
            let output = run(&mut codec, &bytes, chunk, chunk);
            assert_eq!(output, TEXT.as_bytes(), "chunk {chunk}");
            assert_eq!(codec.encoding(), UTF_16LE);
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
            WINDOWS_1252,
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

        let mut enc = FromUtf8AsCodec::new(WINDOWS_1252.new_encoder(), ErrorMode::Replace);
        assert_eq!(run(&mut enc, "a日b".as_bytes(), 1, 1), b"a&#26085;b");
        assert!(enc.had_unmappables());
    }

    #[test]
    fn fatal_decoder_reports_malformed_input() {
        let mut dec = ToUtf8AsCodec::new(
            SHIFT_JIS.new_decoder_without_bom_handling(),
            ErrorMode::Fatal,
        );
        let mut out = [0u8; 64];
        // 0x82 0xA0 is "あ". 0x82 0x20 is malformed.
        let e = dec.process(b"ab\x82\xA0\x82\x20cd", &mut out).unwrap_err();
        assert_eq!(e.kind, ErrorKind::CorruptStream);
        assert_eq!(e.codec_subcode, SUBCODE_MALFORMED);
        assert_eq!(&out[..e.written], "abあ".as_bytes());

        // Continue after the error.
        let rest = &b"ab\x82\xA0\x82\x20cd"[e.consumed..];
        let progress = dec.process(rest, &mut out).unwrap();
        let Progress::InputConsumed { written } = progress else {
            panic!("unexpected: {progress:?}");
        };
        assert!(out[..written].ends_with(b"cd"));
    }

    #[test]
    fn fatal_decoder_rejects_a_truncated_sequence_at_finish() {
        let mut dec = ToUtf8AsCodec::new(
            SHIFT_JIS.new_decoder_without_bom_handling(),
            ErrorMode::Fatal,
        );
        let mut out = [0u8; 16];
        assert_eq!(
            dec.process(b"a\x82", &mut out),
            Ok(Progress::InputConsumed { written: 1 })
        );
        let e = dec.finish(&mut out).unwrap_err();
        assert_eq!(e.kind, ErrorKind::CorruptStream);
        assert_eq!(e.codec_subcode, SUBCODE_MALFORMED);
    }

    #[test]
    fn fatal_encoder_reports_the_unmappable_character() {
        let mut enc = FromUtf8AsCodec::new(WINDOWS_1252.new_encoder(), ErrorMode::Fatal);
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
        let mut enc = FromUtf8AsCodec::new(WINDOWS_1252.new_encoder(), ErrorMode::Fatal);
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
        let mut dec = ToUtf8AsCodec::new(
            SHIFT_JIS.new_decoder_without_bom_handling(),
            ErrorMode::Fatal,
        );
        // 0x82 0xA0 is "あ", 3 bytes in UTF-8. 0x82 0x20 is malformed.
        // "あ" does not fit into the output, so it goes into the staging
        // buffer, and then the decoder fails.
        let input = b"\x82\xA0\x82\x20";
        let mut out = [0u8; 2];
        let Ok(Progress::OutputFilled { consumed }) = dec.process(input, &mut out) else {
            panic!("the error should wait for the staged bytes");
        };
        assert!(consumed > 2, "the malformed bytes are consumed");
        assert_eq!(&out, &"あ".as_bytes()[..2]);

        let mut out = [0u8; 16];
        let e = dec.process(&input[consumed..], &mut out).unwrap_err();
        assert_eq!(e, error(ErrorKind::CorruptStream, SUBCODE_MALFORMED, 0, 1));
        assert_eq!(&out[..1], &"あ".as_bytes()[2..]);
    }

    #[test]
    fn encoder_reports_an_unmappable_character_after_the_output_before_it() {
        let mut enc = FromUtf8AsCodec::new(ISO_2022_JP.new_encoder(), ErrorMode::Fatal);
        // "日" is ESC $ B 46 7C. Before "€", the encoder writes ESC ( B
        // and then reports that "€" is unmappable.
        let input = "日€".as_bytes();
        let mut out = [0u8; 4];
        assert_eq!(
            enc.process(input, &mut out),
            Ok(Progress::OutputFilled { consumed: 6 })
        );
        assert_eq!(&out, b"\x1B$B\x46");

        let mut out = [0u8; 16];
        assert_eq!(
            enc.flush(&mut out),
            Err(error(ErrorKind::Unsupported, SUBCODE_UNMAPPABLE, 0, 4))
        );
        assert_eq!(&out[..4], b"\x7C\x1B(B");
        assert_eq!(enc.unmappable(), Some('€'));

        // The stream goes on.
        assert_eq!(
            enc.process(b"a", &mut out),
            Ok(Progress::InputConsumed { written: 1 })
        );
        assert_eq!(enc.unmappable(), Some('€'));
    }

    #[test]
    fn encoder_rejects_invalid_utf8() {
        let mut enc = FromUtf8AsCodec::new(SHIFT_JIS.new_encoder(), ErrorMode::Replace);
        let mut out = [0u8; 64];
        let e = enc.process(b"ab\xFFcd", &mut out).unwrap_err();
        assert_eq!(
            e,
            error(ErrorKind::CorruptStream, SUBCODE_INVALID_UTF8, 2, 2)
        );
        assert_eq!(&out[..2], b"ab");
    }

    #[test]
    fn encoder_rejects_invalid_utf8_after_a_split_character() {
        let mut enc = FromUtf8AsCodec::new(SHIFT_JIS.new_encoder(), ErrorMode::Replace);
        let mut out = [0u8; 64];
        assert_eq!(
            enc.process(b"a\xE6", &mut out),
            Ok(Progress::InputConsumed { written: 1 })
        );
        let e = enc.process(b"\x97x", &mut out).unwrap_err();
        assert_eq!(e.kind, ErrorKind::CorruptStream);
        assert_eq!(e.codec_subcode, SUBCODE_INVALID_UTF8);
        assert_eq!(e.consumed, 1);
    }

    #[test]
    fn encoder_writes_staged_bytes_on_empty_input() {
        let mut enc = FromUtf8AsCodec::new(SHIFT_JIS.new_encoder(), ErrorMode::Fatal);
        let mut out = [0u8; 64];
        // "日" is 0x93 0xFA in Shift_JIS. Only the first byte fits.
        assert_eq!(
            enc.process("日".as_bytes(), &mut out[..1]),
            Ok(Progress::OutputFilled { consumed: 3 })
        );
        assert_eq!(out[0], 0x93);
        assert_eq!(
            enc.process(&[], &mut out),
            Ok(Progress::InputConsumed { written: 1 })
        );
        assert_eq!(out[0], 0xFA);
    }

    #[test]
    fn encoder_rejects_an_incomplete_character_at_finish() {
        let mut enc = FromUtf8AsCodec::new(SHIFT_JIS.new_encoder(), ErrorMode::Replace);
        let mut out = [0u8; 64];
        assert_eq!(
            enc.process(b"a\xE6\x97", &mut out),
            Ok(Progress::InputConsumed { written: 1 })
        );
        assert_eq!(
            enc.finish(&mut out),
            Err(error(
                ErrorKind::CorruptStream,
                SUBCODE_INCOMPLETE_UTF8,
                0,
                0
            ))
        );
    }

    #[test]
    fn encoder_rejects_an_incomplete_character_at_each_finish() {
        let mut enc = FromUtf8AsCodec::new(SHIFT_JIS.new_encoder(), ErrorMode::Replace);
        let mut out = [0u8; 64];
        assert_eq!(
            enc.process(b"\xE6", &mut out),
            Ok(Progress::InputConsumed { written: 0 })
        );
        let incomplete = Err(error(
            ErrorKind::CorruptStream,
            SUBCODE_INCOMPLETE_UTF8,
            0,
            0,
        ));
        assert_eq!(enc.finish(&mut out), incomplete);
        assert_eq!(enc.finish(&mut out), incomplete);
    }

    #[test]
    fn encoder_holds_an_incomplete_character_when_the_output_is_exactly_full() {
        let mut enc = FromUtf8AsCodec::new(WINDOWS_1252.new_encoder(), ErrorMode::Fatal);
        let mut out = [0u8; 64];
        // "é" is 0xC3 0xA9 in UTF-8, and 0xE9 in windows-1252.
        assert_eq!(
            enc.process(b"ab\xC3", &mut out[..2]),
            Ok(Progress::InputConsumed { written: 2 })
        );
        assert_eq!(&out[..2], b"ab");
        assert_eq!(
            enc.process(b"\xA9", &mut out),
            Ok(Progress::InputConsumed { written: 1 })
        );
        assert_eq!(out[0], 0xE9);
    }

    #[test]
    fn iso_2022_jp_finish_writes_the_escape_to_ascii_byte_by_byte() {
        let mut enc = FromUtf8AsCodec::new(ISO_2022_JP.new_encoder(), ErrorMode::Fatal);
        let mut out = [0u8; 64];
        let mut pos = 0;
        let input = "日".as_bytes();
        let mut consumed = 0;
        while consumed < input.len() {
            match enc
                .process(&input[consumed..], &mut out[pos..pos + 1])
                .unwrap()
            {
                Progress::InputConsumed { written } => {
                    pos += written;
                    consumed = input.len();
                }
                Progress::OutputFilled { consumed: c } => {
                    pos += 1;
                    consumed += c;
                }
            }
        }
        loop {
            match enc.finish(&mut out[pos..pos + 1]).unwrap() {
                DrainProgress::OutputFilled => pos += 1,
                DrainProgress::Done { written } => {
                    pos += written;
                    break;
                }
            }
        }
        let (expected, _, _) = ISO_2022_JP.encode("日");
        assert_eq!(&out[..pos], &expected[..]);
        assert!(expected.ends_with(b"\x1B(B"));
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

        let mut dec = ToUtf8AsCodec::new(UTF_8.new_decoder(), ErrorMode::Replace);
        assert_eq!(dec.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));
        assert_eq!(dec.process(b"x", &mut out), Err(after_finish));
        assert_eq!(dec.flush(&mut out), Err(after_finish));
        assert_eq!(dec.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));

        let mut enc = FromUtf8AsCodec::new(SHIFT_JIS.new_encoder(), ErrorMode::Replace);
        assert_eq!(enc.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));
        assert_eq!(enc.process(b"x", &mut out), Err(after_finish));
        assert_eq!(enc.flush(&mut out), Err(after_finish));
        assert_eq!(enc.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));
    }

    #[test]
    fn encoder_completes_a_partial_character_into_the_staging_buffer() {
        let mut enc = FromUtf8AsCodec::new(SHIFT_JIS.new_encoder(), ErrorMode::Fatal);
        let mut out = [0u8; 64];
        // "日" is 0xE6 0x97 0xA5 in UTF-8, and 0x93 0xFA in Shift_JIS.
        assert_eq!(
            enc.process(b"a\xE6", &mut out),
            Ok(Progress::InputConsumed { written: 1 })
        );
        // The completed character goes to the staging buffer, even if
        // the output is empty.
        assert_eq!(
            enc.process(b"\x97\xA5b", &mut []),
            Ok(Progress::OutputFilled { consumed: 2 })
        );
        assert_eq!(
            enc.process(b"b", &mut out),
            Ok(Progress::InputConsumed { written: 3 })
        );
        assert_eq!(&out[..3], b"\x93\xFAb");
    }

    #[test]
    fn empty_output_makes_no_inner_call() {
        let mut dec = ToUtf8AsCodec::new(UTF_8.new_decoder(), ErrorMode::Replace);
        assert_eq!(
            dec.process(b"abc", &mut []),
            Ok(Progress::OutputFilled { consumed: 0 })
        );
        let mut enc = FromUtf8AsCodec::new(SHIFT_JIS.new_encoder(), ErrorMode::Replace);
        assert_eq!(
            enc.process(b"abc", &mut []),
            Ok(Progress::OutputFilled { consumed: 0 })
        );
    }
}
