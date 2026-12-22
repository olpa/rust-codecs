//! Common base for codecs with atomic units.
//!
//! This module is for codec authors, not for codec users. The full
//! description is in the source code of this module, as comments.

// # Atomic units
//
// An atomic unit is the smallest piece of data that a codec can
// convert or write as a whole. Examples:
//
// - Base64: 3 input bytes become 4 output bytes. The encoder cannot
//   convert 1 or 2 bytes in the middle of the stream, and it cannot
//   write half of an encoded group.
// - A character encoder: the input unit is one UTF-8 character, 1 to
//   4 bytes. The output unit is the character in the target encoding.
//   In some modes, it is a numeric character reference or an escape
//   sequence.
// - A character decoder: the input unit is the byte sequence of one
//   character, for example 2 bytes in Shift_JIS.
//
// # The problem
//
// The [`Codec`](crate::Codec) contract requires a codec to accept
// input and output that are split at any byte. Even a 1-byte input
// and a 1-byte output are legal. A codec with atomic units has two
// mismatches:
//
// - The input ends inside a unit. The codec cannot convert the
//   incomplete unit yet. It must keep the bytes and wait for the next
//   call.
// - The output has no room for a whole output unit. The codec cannot
//   write a part of the unit directly. It must convert the unit into
//   an internal buffer, write what fits, and keep the rest for the
//   next call.
//
// The internal buffers are the carry. Each codec with atomic units
// needs one. `AtomicUnitCarry` gives a common carry, so that each
// codec does not solve the same problems again.
//
// # The shared core is a set of invariants
//
// The buffers are the easy part. The hard part is the rules around
// them. A common base is correct only if it keeps these invariants
// for every codec that uses it:
//
// 1. **Any split is legal.** The input can end inside a unit. The
//    output can end inside a unit. Each call fully consumes the input
//    or fully fills the output.
// 2. **The result does not depend on the buffer sizes.** The same
//    input gives the same output bytes and the same error for any
//    split of the input and the output. This includes the output
//    before an error: the codec writes all output from before the
//    error, and only then reports the error. If the output becomes
//    full first, a later call reports the error.
// 3. **An error moves the stream forward.** The counts of an error
//    are exact. The next call continues after the consumed bytes.
//    The carry does not undo what the codec already did.
// 4. **The codec decides what a partial unit at the end means.** At
//    the end of the stream, no more input can complete the unit. Only
//    the codec knows if this is an error or a valid short unit.
// 5. **The conversion code cannot break the contract silently.** If
//    the conversion code reports wrong counts, or makes no progress,
//    the carry reports [`ErrorKind::ContractViolation`]. It does not
//    panic, and it does not write wrong data.
//
// # What makes a common base difficult
//
// Codecs with atomic units differ in many details. A base that fits
// one codec well can fit another codec badly. These are the
// differences that the base must handle.
//
// ## The partial unit at the end of the stream
//
// The Base64 encoder converts a short final group: it adds padding.
// A UTF-8 character encoder cannot convert an incomplete character:
// it must fail. Thus `finish` cannot have one fixed rule for a
// partial unit. The codec must give the rule.
//
// ## Who keeps the partial unit
//
// There are two possibilities:
//
// - The carry keeps the partial unit. Then the carry must know where
//   a unit ends. It asks the codec to look at the bytes and to tell
//   if they are a complete unit. This works when the bytes alone
//   define the unit, as in UTF-8 and Base64.
// - The codec keeps the partial unit. This is necessary when a unit
//   depends on the state of the codec, as in ISO-2022-JP, where
//   escape sequences change the meaning of the next bytes. Then the
//   codec reads all input, and the carry keeps no input bytes.
//
// The base must support both, or choose one. If it chooses the
// second, each codec must keep its partial unit itself again.
//
// ## Input bytes that belong to no unit
//
// The Base64 decoder ignores whitespace. A character decoder can
// remove a byte order mark. These bytes are consumed, but they are
// not a part of any unit, and they make no output. The base must
// count them correctly. It must also not scan the full input for
// each small output: then the total time becomes quadratic.
//
// ## The end of the stream inside the data
//
// In Base64, padding marks the end of the data. Input after the
// padding is an error. The codec finds the end in the data itself,
// before the caller calls `finish`. The base must let the codec stop
// at such an end, and must report the input after it correctly.
//
// ## Input that is not plain bytes
//
// A character encoder reads UTF-8 text, not bytes. The input must be
// valid UTF-8 before the encoder gets it, and the encoder must never
// stop inside a character. Other codecs read plain bytes. The base
// must support both, but it must not make the simple case (plain
// bytes) difficult.
//
// ## The size of the output carry
//
// The output carry must hold the largest output of one conversion
// step. This is not always the size of one unit. For Base64, it is 3
// or 4 bytes. For a character encoder that writes a numeric character
// reference, it can be more than 10 bytes, and an escape sequence can
// add more. Each codec must give its size. In stable Rust, a
// constant of a trait cannot set the size of an array in generic
// code. Thus the size must be a const generic parameter of the type.
//
// ## Two kinds of codec authors
//
// - One author adapts a library that already converts streams, such
//   as `encoding_rs`. The library tells when the output is full. The
//   base must check the library, because it is outside code.
// - Another author writes a new codec from a function that converts
//   whole units, such as hex or Ascii85. The input and output units
//   have fixed sizes. This author needs only the unit sizes, a
//   function for whole units, and a function for the final partial
//   unit.
//
// The base must be simple for the second author, and complete for
// the first one. If the base is hard to use for a simple codec,
// authors write their own carries again, and the problems come back.
//
// # How the carry works
//
// ## Terms
//
// - Converter: the part of a codec that converts whole units. It
//   implements [`AtomicUnitConverter`].
// - Partial unit: an incomplete input unit at the end of an input.
//   The carry keeps it until the next input completes it.
// - Staged bytes: output that the converter wrote, but that did not
//   fit into the output of the caller. The carry keeps them in the
//   staging buffer.
//
// ## Data flow
//
// ```text
// input --+-- completes the partial unit --> converter --> staging --> output
//         |
//         +-- the rest ---------------------> converter -------------> output
//         |                                       |
//         |                                       +-- overflow --> staging
//         |
//         +-- incomplete unit at the end --> partial unit
// ```
//
// `process` has four steps.
//
// 1. Write the staged bytes. Then report a pending error.
// 2. If there is a partial unit, take bytes from the input to
//    complete it. Convert the unit into the staging buffer, then write
//    the staged bytes.
// 3. Convert the input into the output. If the next output unit does
//    not fit into the output, convert into the staging buffer, and
//    write what fits.
// 4. Keep an incomplete unit at the end of the input as the partial
//    unit, or fail on invalid input.
//
// `finish` has three steps.
//
// 1. Write the staged bytes. Then report a pending error.
// 2. Give the partial unit to [`AtomicUnitConverter::end`]. The
//    converter converts it, or fails. Then the converter writes its
//    last bytes. They go into the empty staging buffer.
// 3. Write the staged bytes.
//
// ## Example
//
// A Shift_JIS character encoder. "日" is E6 97 A5 in UTF-8, and 93 FA
// in Shift_JIS. "a" is 61, "b" is 62.
//
// ```text
// Call  Input     Output size  Written  Result               Partial  Staged
// 1     61 E6     2            61       InputConsumed { 1 }  E6       -
// 2     97 A5 62  1            93       OutputFilled { 2 }   -        FA
// 3     62        2            FA 62    InputConsumed { 2 }  -        -
// ```
//
// Call 1 converts "a" and keeps the first byte of "日" as the partial
// unit. Call 2 completes "日" with two bytes, and converts it into the
// staging buffer. One byte fits into the output. The output is full,
// so "b" is not consumed. Call 3 gets "b" again. It first writes the
// staged FA, then converts "b".
//
// # Errors of the carry
//
// The carry checks what the converter reports. If a check fails, the
// carry reports [`ErrorKind::ContractViolation`] with one of these
// subcodes:
//
// - [`Error::SUBCODE_BYTE_COUNT_CLAIM`]: the converter reported more
//   bytes than it got.
// - A subcode from 0x101 to 0x1FF: see the `SUBCODE_*` constants of
//   this module.
//
// A converter must not report `ContractViolation` with a subcode from
// 0x101 to 0x1FF. The carry reserves this range.

use crate::step::FinishPhase;
use crate::{DrainProgress, Error, ErrorKind, Progress, TransferCounts};

// ----
// Subcodes
// ----

/// The converter wrote no more into the staging buffer than fits
/// into the output, but it still reported that the output is full.
pub const SUBCODE_NO_PROGRESS: usize = 0x101;
/// The converter reported the end of input, but it did not read all
/// of the input.
pub const SUBCODE_INPUT_LEFT: usize = 0x102;
/// The converter stopped at a position inside a UTF-8 character.
pub const SUBCODE_NOT_CHAR_BOUNDARY: usize = 0x103;
/// At the end of the stream, the final output of the converter did
/// not fit into the empty staging buffer.
pub const SUBCODE_END_TOO_LONG: usize = 0x104;
/// An incomplete unit does not fit into the partial unit buffer.
pub const SUBCODE_PARTIAL_TOO_LONG: usize = 0x105;

pub(crate) fn error(
    kind: ErrorKind,
    codec_subcode: usize,
    consumed: usize,
    written: usize,
) -> Error {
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

/// The staging buffer: bytes from the converter that wait for room in
/// `output`. The bytes `buf[pos..end]` are still to write.
///
/// `N` must hold the largest output of one converter step.
#[derive(Debug, Clone)]
struct Staged<const N: usize> {
    buf: [u8; N],
    pos: usize,
    end: usize,
}

impl<const N: usize> Staged<N> {
    const fn new() -> Self {
        Self {
            buf: [0; N],
            pos: 0,
            end: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.pos == self.end
    }

    fn len(&self) -> usize {
        self.end - self.pos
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

/// The bytes of an incomplete input unit at the end of an input.
///
/// `N` must hold the longest input unit.
#[derive(Debug, Clone)]
struct PartialUnit<const N: usize> {
    buf: [u8; N],
    len: usize,
}

impl<const N: usize> PartialUnit<N> {
    const fn new() -> Self {
        Self {
            buf: [0; N],
            len: 0,
        }
    }

    fn bytes(&self) -> &[u8] {
        &self.buf[..self.len]
    }

    /// Replace the bytes with `bytes`. At most `N` bytes.
    fn set(&mut self, bytes: &[u8]) {
        self.buf[..bytes.len()].copy_from_slice(bytes);
        self.len = bytes.len();
    }

    /// Add a byte. The unit must have fewer than `N` bytes.
    fn push(&mut self, byte: u8) {
        self.buf[self.len] = byte;
        self.len += 1;
    }
}

// ----
// Converter
// ----

/// Why one call of the converter stopped.
pub enum ConvertStop {
    /// The converter read all of its input.
    InputEmpty,
    /// The next output unit does not fit into the rest of the output.
    NextDoesNotFit,
    /// The converter found an error.
    Failed {
        kind: ErrorKind,
        codec_subcode: usize,
    },
}

/// The result of one call of the converter.
pub struct ConvertStep {
    stop: ConvertStop,
    counts: TransferCounts,
}

impl ConvertStep {
    /// A step that stopped for `stop`, after `consumed` input bytes and
    /// `written` output bytes.
    pub fn new(stop: ConvertStop, consumed: usize, written: usize) -> Self {
        Self {
            stop,
            counts: TransferCounts { consumed, written },
        }
    }

    /// A step that read all `consumed` bytes of its input.
    pub fn input_empty(consumed: usize, written: usize) -> Self {
        Self::new(ConvertStop::InputEmpty, consumed, written)
    }

    /// A step that stopped before the next output unit.
    pub fn next_does_not_fit(consumed: usize, written: usize) -> Self {
        Self::new(ConvertStop::NextDoesNotFit, consumed, written)
    }

    /// A step that found an error after `consumed` and `written`
    /// bytes.
    pub fn failed(kind: ErrorKind, codec_subcode: usize, consumed: usize, written: usize) -> Self {
        Self::new(
            ConvertStop::Failed {
                kind,
                codec_subcode,
            },
            consumed,
            written,
        )
    }

    fn contract_violation(codec_subcode: usize, consumed: usize, written: usize) -> Self {
        Self::failed(
            ErrorKind::ContractViolation,
            codec_subcode,
            consumed,
            written,
        )
    }
}

/// The input of a converter: bytes, or UTF-8 text.
///
/// The trait is sealed: only `[u8]` and `str` implement it.
pub trait Input: sealed::Sealed {
    /// The length in bytes.
    fn len(&self) -> usize;

    /// True if the input has no bytes.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The input from `offset`. `None` if `offset` is not a valid start.
    fn tail(&self, offset: usize) -> Option<&Self>;
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for [u8] {}
    impl Sealed for str {}
}

impl Input for [u8] {
    fn len(&self) -> usize {
        self.len()
    }

    fn tail(&self, offset: usize) -> Option<&Self> {
        self.get(offset..)
    }
}

impl Input for str {
    fn len(&self) -> usize {
        self.len()
    }

    /// `None` also if `offset` is inside a UTF-8 character.
    fn tail(&self, offset: usize) -> Option<&Self> {
        self.get(offset..)
    }
}

/// The bytes after the input that the converter can read. See
/// [`AtomicUnitConverter::split`].
pub enum Tail<'a> {
    /// No bytes are left.
    Empty,
    /// The bytes are the start of an input unit. The input ends before
    /// the unit is complete.
    Incomplete(&'a [u8]),
    /// The bytes at the start of the tail are not valid input. The
    /// slice holds these bytes only, not the bytes after them.
    Invalid(&'a [u8]),
}

/// The part of a codec that converts whole units.
///
/// The converter does not need to accept any split. The carry calls it
/// only with whole input units, and gives it an output with room for
/// the next output unit, or the staging buffer.
pub trait AtomicUnitConverter {
    /// What the converter reads.
    type Input: Input + ?Sized + 'static;

    /// The subcode of the error for a [`Tail::Invalid`].
    const SUBCODE_INVALID: usize;

    /// Split `bytes` into the input that the converter can read, and
    /// the tail.
    ///
    /// The carry calls `split` also on a partial unit, after each byte
    /// that it adds. The result can depend on the state of the
    /// converter.
    fn split<'a>(&self, bytes: &'a [u8]) -> (&'a Self::Input, Tail<'a>);

    /// Convert `src` into `dst`. Write only whole output units.
    ///
    /// - Read all of `src`: [`ConvertStop::InputEmpty`].
    /// - Stop before an output unit that does not fit into the rest of
    ///   `dst`: [`ConvertStop::NextDoesNotFit`].
    /// - Find an error: [`ConvertStop::Failed`]. The counts tell where.
    fn step(&mut self, src: &Self::Input, dst: &mut [u8]) -> ConvertStep;

    /// End the stream. `partial` is the partial unit: no more input
    /// can complete it. It can be empty. `dst` is the empty staging
    /// buffer.
    ///
    /// Convert the partial unit, or fail. Then write the last bytes of
    /// the stream, if the format has them. On success, report
    /// [`ConvertStop::InputEmpty`], with `consumed` equal to the length
    /// of `partial`.
    fn end(&mut self, partial: &[u8], dst: &mut [u8]) -> ConvertStep;
}

/// Split `bytes` into the longest valid UTF-8 prefix, and what comes
/// after it. A converter with UTF-8 input can use it as
/// [`AtomicUnitConverter::split`].
pub fn split_utf8(bytes: &[u8]) -> (&str, Tail<'_>) {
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
        Err(_) | Ok(_) => Tail::Invalid(invalid),
    };
    (valid, tail)
}

/// If the output of the caller has no room for a whole output unit,
/// the staging buffer gives the converter this room, so that the
/// caller makes progress.
///
/// - `staged` must be empty.
/// - The counts of the result are relative to `src`, and `written`
///   counts the staged bytes.
fn step_into_staged<C: AtomicUnitConverter, const S: usize>(
    converter: &mut C,
    src: &C::Input,
    staged: &mut Staged<S>,
) -> ConvertStep {
    debug_assert!(
        staged.is_empty(),
        "step_into_staged: `staged` should be empty"
    );
    let step = converter.step(src, &mut staged.buf);
    let TransferCounts { consumed, written } = step.counts;
    if let Err(e) = check_counts(step.counts, src.len(), S) {
        return ConvertStep::contract_violation(e.codec_subcode, e.consumed, e.written);
    }
    staged.pos = 0;
    staged.end = written;
    match step.stop {
        ConvertStop::InputEmpty => match check_input_empty(consumed, src.len(), written) {
            Ok(()) => step,
            Err(e) => ConvertStep::contract_violation(e.codec_subcode, e.consumed, e.written),
        },
        ConvertStop::NextDoesNotFit | ConvertStop::Failed { .. } => step,
    }
}

/// Convert `input` into `output`, and the output that does not fit
/// into `staged`.
///
/// The steps:
///
/// 1. Call the converter with `output`. If it reads all of `input`, or
///    fills `output`, the call ends.
/// 2. Otherwise, the next output unit does not fit into the rest of
///    `output`. Call the converter again with the rest of `input`,
///    writing into `staged`.
/// 3. Write the staged bytes into `output`. The bytes that do not fit
///    stay in `staged`.
///
/// The result has the guarantees of [`Codec::process`](crate::Codec::process):
/// `input` is fully consumed, or `output` is fully filled. Staged bytes
/// can be left only when `output` is full.
fn convert_into_output_and_staged<C: AtomicUnitConverter, const S: usize>(
    converter: &mut C,
    input: &C::Input,
    output: &mut [u8],
    staged: &mut Staged<S>,
) -> Result<Progress, Error> {
    debug_assert!(
        !output.is_empty(),
        "convert_into_output_and_staged: `output` should not be empty"
    );
    debug_assert!(
        !input.is_empty(),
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
    let direct = converter.step(input, output);
    let TransferCounts { consumed, written } = direct.counts;
    check_counts(direct.counts, input_len, output.len())?;
    match direct.stop {
        ConvertStop::InputEmpty => {
            check_input_empty(consumed, input_len, written)?;
            return Ok(Progress::InputConsumed { written });
        }
        ConvertStop::Failed {
            kind,
            codec_subcode,
        } => return Err(error(kind, codec_subcode, consumed, written)),
        ConvertStop::NextDoesNotFit => {
            if written == output.len() {
                return Ok(Progress::OutputFilled { consumed });
            }
        }
    }

    // The converter stopped before `output` is full: the next output
    // unit does not fit into the rest of `output`. Convert the unit
    // into the staging buffer, then write what fits into `output`.

    // `tail` should not fail:
    //
    // - `consumed` is within `input`, see `check_counts` above.
    // - For UTF-8 input, `None` means that `consumed` is inside a
    //   character. That is a bug in the converter.
    let Some(rest) = input.tail(consumed) else {
        return Err(error(
            ErrorKind::ContractViolation,
            SUBCODE_NOT_CHAR_BOUNDARY,
            consumed,
            written,
        ));
    };
    let refill = step_into_staged(converter, rest, staged);

    // The counts of `refill` are relative to `rest`. Its `written`
    // counts staged bytes, not bytes in `output`. Thus only `consumed`
    // adds up.
    let consumed = consumed + refill.counts.consumed;
    match refill.stop {
        ConvertStop::InputEmpty => {}
        ConvertStop::NextDoesNotFit => {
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
        ConvertStop::Failed {
            kind,
            codec_subcode,
        } => return Err(error(kind, codec_subcode, consumed, written)),
    }

    //
    // Write the staged bytes
    //
    // The staging buffer can be empty. For example, a converter can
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

/// Fail if the converter reported more bytes than it got.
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

/// Fail if the converter reported `InputEmpty`, but did not read all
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
// Carry
// ----

/// The carry of a codec with atomic units. It makes a converter of
/// whole units into a codec that accepts any split.
///
/// - `C`: the converter.
/// - `P`: the size of the partial unit buffer. It must hold the
///   longest input unit.
/// - `S`: the size of the staging buffer. It must hold the largest
///   output of one converter step.
///
/// # Invariants
///
/// - Between calls, the partial unit is empty or holds an incomplete
///   unit. It never holds a complete unit, not even after an error.
/// - After a call that reported `InputConsumed` or `Done`, the staging
///   buffer is empty.
/// - `process` and `finish` write into the staging buffer only when it
///   is empty. Their step 1 empties it, or the call ends.
/// - The phase becomes `Finishing` exactly when the converter has
///   ended its stream. After that, the carry does not call the
///   converter again.
/// - An error moves the stream forward. The carry does not undo what
///   the converter did: the staged bytes stay, and a partial unit that
///   went into the converter is consumed.
/// - Between calls, a pending error has staged bytes before it, and the
///   phase is `Open`.
#[derive(Debug, Clone)]
pub struct AtomicUnitCarry<C, const P: usize, const S: usize> {
    converter: C,
    /// An incomplete unit at the end of the last input.
    in_partial_unit: PartialUnit<P>,
    /// Bytes that wait for room in `output`.
    out_staged: Staged<S>,
    /// `Open` until the converter ends its stream, then `Finishing`
    /// until `finish` reports `Done`.
    phase: FinishPhase,
    /// An error that waits for the staged bytes from before it.
    pending_error: Option<Error>,
}

impl<C: AtomicUnitConverter, const P: usize, const S: usize> AtomicUnitCarry<C, P, S> {
    /// A carry around `converter`, with no partial unit and no staged
    /// bytes.
    pub const fn new(converter: C) -> Self {
        Self {
            converter,
            in_partial_unit: PartialUnit::new(),
            out_staged: Staged::new(),
            phase: FinishPhase::Open,
            pending_error: None,
        }
    }

    /// The converter.
    pub fn converter(&self) -> &C {
        &self.converter
    }

    /// The converter, to change its settings or flags.
    ///
    /// Do not convert through it. The carry state (the partial unit,
    /// the staged bytes, the phase) then becomes wrong, and no check
    /// finds it.
    pub fn converter_mut(&mut self) -> &mut C {
        &mut self.converter
    }

    /// The converter, by value. The partial unit and the staged bytes
    /// are lost.
    pub fn into_converter(self) -> C {
        self.converter
    }

    /// The number of bytes in the partial unit.
    pub fn in_partial_unit_len(&self) -> usize {
        self.in_partial_unit.len
    }

    /// The number of staged bytes.
    pub fn out_staged_len(&self) -> usize {
        self.out_staged.len()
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
    /// After the call, the carry can keep bytes for the next calls: the
    /// partial unit, and the staged bytes that did not fit into
    /// `output`.
    pub fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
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
        let (rest, tail) = self.converter.split(&input[partial_taken..]);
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
                &mut self.converter,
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
        let converted = partial_taken + rest_len;
        match tail {
            // All of `input` is converted.
            Tail::Empty => Ok(Progress::InputConsumed { written }),
            // Keep the incomplete unit until the next input completes it.
            // Its bytes count as consumed: the caller does not send them
            // again.
            Tail::Incomplete(bytes) => {
                if bytes.len() >= P {
                    return Err(error(
                        ErrorKind::ContractViolation,
                        SUBCODE_PARTIAL_TOO_LONG,
                        converted,
                        written,
                    ));
                }
                self.in_partial_unit.set(bytes);
                Ok(Progress::InputConsumed { written })
            }
            // The invalid bytes count as consumed. The next call starts
            // after them.
            Tail::Invalid(bytes) => Err(error(
                ErrorKind::CorruptStream,
                C::SUBCODE_INVALID,
                converted + bytes.len(),
                written,
            )),
        }
    }

    /// Write the staged bytes. Then report a pending error.
    pub fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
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
    /// 2. End the stream of the converter into the staging buffer. Then
    ///    write the staged bytes.
    ///
    /// The phase becomes `Finishing` exactly when the converter has
    /// ended its stream. Before that, step 1 or an error in step 2 can
    /// end the call, and the carry stays open, as after `flush`. After
    /// that, `finish` only writes the staged bytes.
    ///
    /// When `output` becomes full, the staged bytes stay for the next
    /// call.
    pub fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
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
            // End the stream of the converter
            //
            if let Err(e) = self.end_converter_stream() {
                self.report_after_staged(shift_error(e, 0, written), output)?;
                return Ok(DrainProgress::OutputFilled);
            }
        }

        //
        // Write the final output
        //

        // The staged bytes are the final output of the converter, or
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

    /// Give the partial unit to the converter, and end the stream of
    /// the converter into the staging buffer. The staging buffer must
    /// be empty.
    ///
    /// The partial unit is consumed, also after an error: no more input
    /// can complete it. On success, the phase becomes `Finishing`.
    /// After an error, it stays `Open`, and the next `finish` call
    /// tries again with no partial unit.
    fn end_converter_stream(&mut self) -> Result<(), Error> {
        debug_assert!(
            self.out_staged.is_empty(),
            "end_converter_stream: `out_staged` should be empty"
        );
        let partial_len = self.in_partial_unit.len;
        let step = self
            .converter
            .end(self.in_partial_unit.bytes(), &mut self.out_staged.buf);
        self.in_partial_unit.len = 0;
        let TransferCounts { consumed, written } = step.counts;
        check_counts(step.counts, partial_len, S)?;
        self.out_staged.pos = 0;
        self.out_staged.end = written;
        match step.stop {
            ConvertStop::InputEmpty => {
                if consumed != partial_len {
                    return Err(error(
                        ErrorKind::ContractViolation,
                        SUBCODE_INPUT_LEFT,
                        0,
                        0,
                    ));
                }
            }
            ConvertStop::NextDoesNotFit => {
                return Err(error(
                    ErrorKind::ContractViolation,
                    SUBCODE_END_TOO_LONG,
                    0,
                    0,
                ));
            }
            ConvertStop::Failed {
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
    ///
    /// The counts of an error are relative to `input`. If the converter
    /// fails before the bytes of `input` in the unit, `consumed` is 0.
    fn complete_and_stage_partial_unit(&mut self, input: &[u8]) -> Result<Option<usize>, Error> {
        debug_assert!(
            self.in_partial_unit.len > 0,
            "complete_and_stage_partial_unit: the partial unit should not be empty"
        );
        let earlier = self.in_partial_unit.len;

        //
        // Complete the unit, byte by byte
        //
        let mut taken: usize = 0;
        let unit = loop {
            let Some(&byte) = input.get(taken) else {
                return Ok(None);
            };
            if self.in_partial_unit.len == P {
                self.in_partial_unit.len = 0;
                return Err(error(
                    ErrorKind::ContractViolation,
                    SUBCODE_PARTIAL_TOO_LONG,
                    taken,
                    0,
                ));
            }
            self.in_partial_unit.push(byte);
            taken += 1;
            match self.converter.split(self.in_partial_unit.bytes()) {
                (unit, Tail::Empty) => break unit,
                (_, Tail::Incomplete(_)) => {}
                (_, Tail::Invalid(_)) => {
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
        let step = step_into_staged(&mut self.converter, unit, &mut self.out_staged);

        // The unit is consumed, also after an error. The carry does not
        // undo what the converter did: see `AtomicUnitCarry`.
        self.in_partial_unit.len = 0;
        match step.stop {
            ConvertStop::InputEmpty => Ok(Some(taken)),
            // One unit fits into the empty staging buffer.
            ConvertStop::NextDoesNotFit => Err(error(
                ErrorKind::ContractViolation,
                SUBCODE_NO_PROGRESS,
                taken,
                0,
            )),
            // The counts of the step are relative to the unit. The
            // first `earlier` bytes of the unit came in earlier calls.
            ConvertStop::Failed {
                kind,
                codec_subcode,
            } => Err(error(
                kind,
                codec_subcode,
                step.counts.consumed.saturating_sub(earlier),
                0,
            )),
        }
    }
}
