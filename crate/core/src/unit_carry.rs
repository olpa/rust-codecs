//! Common base for codecs with unit-aligned conversion.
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
// needs one. `UnitCarry` gives a common carry, so that each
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
// 5. **The carry catches the main contract violations.** If the
//    conversion code reports more bytes than the buffers hold, or
//    makes no progress, the carry reports
//    [`ErrorKind::ContractViolation`]. It does not panic. The carry
//    does not catch all violations: the conversion code must still
//    report correct counts.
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
// - Inner codec: the part of a codec that converts whole units. It
//   implements [`UnitAlignedInner`].
// - Partial unit: an incomplete input unit at the end of an input.
//   The carry keeps it until the next input completes it.
// - Staged bytes: output that the inner codec wrote, but that did not
//   fit into the output of the caller. The carry keeps them in the
//   staging buffer.
//
// ## Data flow
//
// ```text
// input --+-- completes the partial unit --> inner codec --> staging --> output
//         |
//         +-- the rest ---------------------> inner codec -------------> output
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
// 2. Give the partial unit to [`UnitAlignedInner::end`]. The
//    inner codec converts it, or fails. Then the inner codec writes its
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
// The carry checks what the inner codec reports. If a check fails, the
// carry reports [`ErrorKind::ContractViolation`] with one of these
// subcodes:
//
// - [`Error::SUBCODE_BYTE_COUNT_CLAIM`]: the inner codec reported more
//   bytes than it got.
// - A subcode from 0x101 to 0x1FF: see the `SUBCODE_*` constants of
//   this module.
//
// An inner codec must not report `ContractViolation` with a subcode from
// 0x101 to 0x1FF. The carry reserves this range.

use crate::step::FinishPhase;
use crate::{DrainProgress, Error, ErrorKind, Progress};

// ----
// Subcodes
// ----

/// The inner codec wrote no more into the staging buffer than fits
/// into the output, but it still reported that the output is full.
pub const SUBCODE_NO_PROGRESS: usize = 0x101;
/// The inner codec stopped at a position inside a UTF-8 character.
pub const SUBCODE_NOT_CHAR_BOUNDARY: usize = 0x103;
/// At the end of the stream, the final output of the inner codec did
/// not fit into the empty staging buffer.
pub const SUBCODE_END_TOO_LONG: usize = 0x104;
/// An incomplete unit does not fit into the partial unit buffer.
pub const SUBCODE_PARTIAL_TOO_LONG: usize = 0x105;
/// `split` gave a complete unit at the start of a partial unit. See
/// "A unit that can be the start of a longer unit" in
/// `CREATING-CODECS.md`.
pub const SUBCODE_PREFIX_UNIT: usize = 0x106;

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

/// The staging buffer: bytes from the inner codec that wait for room in
/// `output`. The bytes `buf[pos..end]` are still to write.
///
/// `N` must hold the largest output of one step of the inner codec.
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
// Inner codec
// ----

/// How a call of a [`UnitAlignedInner`] ended without an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitAlignedProgress {
    /// The call read all of its input and wrote `written` bytes.
    InputConsumed { written: usize },
    /// The call read `consumed` bytes and wrote `written` bytes. The
    /// next output unit does not fit into the rest of the output.
    NextDoesNotFit { consumed: usize, written: usize },
}

impl UnitAlignedProgress {
    /// The [`Progress::validated`] counterpart for [`UnitAlignedInner`].
    pub fn validated(
        self,
        input_len: usize,
        output_len: usize,
    ) -> Result<UnitAlignedProgress, Error> {
        let honest = match self {
            UnitAlignedProgress::InputConsumed { written } => written <= output_len,
            UnitAlignedProgress::NextDoesNotFit { consumed, written } => {
                consumed <= input_len && written <= output_len
            }
        };
        if honest {
            Ok(self)
        } else {
            Err(error(
                ErrorKind::ContractViolation,
                Error::SUBCODE_BYTE_COUNT_CLAIM,
                0,
                0,
            ))
        }
    }

    /// The number of bytes that the call wrote.
    fn written(self) -> usize {
        match self {
            UnitAlignedProgress::InputConsumed { written }
            | UnitAlignedProgress::NextDoesNotFit { written, .. } => written,
        }
    }
}

/// The input of an inner codec: bytes, or UTF-8 text.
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

/// The bytes after the input that the inner codec can read. See
/// [`UnitAlignedInner::split`].
pub enum Tail<'a> {
    /// No bytes are left.
    Empty,
    /// The bytes are the start of an input unit. The input ends before
    /// the unit is complete.
    Incomplete(&'a [u8]),
    /// The bytes at the start of the tail are not valid input.
    Invalid(&'a [u8]),
}

/// The inner part of a [`UnitCarry`]. It gets and gives whole units
/// only.
///
/// The inner codec does not need to accept any split. The carry calls
/// it only with whole input units, and gives it an output with room
/// for the next output unit, or the staging buffer. [`UnitCarry`]
/// makes it a [`Codec`](crate::Codec).
pub trait UnitAlignedInner {
    /// What the inner codec reads.
    type Input: Input + ?Sized + 'static;

    /// The subcode of the error for a [`Tail::Invalid`].
    const SUBCODE_INVALID: usize;

    /// Split `bytes` into the input that the inner codec can read, and
    /// the tail.
    fn split<'a>(&self, bytes: &'a [u8]) -> (&'a Self::Input, Tail<'a>);

    /// Convert `src` into `dst`. Write only whole output units.
    ///
    /// - Read all of `src`: [`UnitAlignedProgress::InputConsumed`].
    /// - Stop before an output unit that does not fit into the rest of
    ///   `dst`: [`UnitAlignedProgress::NextDoesNotFit`].
    /// - Find an error: an [`Error`]. Its counts tell where.
    fn step(&mut self, src: &Self::Input, dst: &mut [u8]) -> Result<UnitAlignedProgress, Error>;

    /// End the stream. `partial` is the partial unit: no more input
    /// can complete it. It can be empty. `dst` is the empty staging
    /// buffer.
    ///
    /// Convert the partial unit, or fail. Then write the last bytes of
    /// the stream, if the format has them. On success, report
    /// [`UnitAlignedProgress::InputConsumed`]. All output must fit
    /// into `dst`.
    fn end(&mut self, partial: &[u8], dst: &mut [u8]) -> Result<UnitAlignedProgress, Error>;
}

/// Split `bytes` into the longest valid UTF-8 prefix, and what comes
/// after it. An inner codec with UTF-8 input can use it as
/// [`UnitAlignedInner::split`].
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
/// the staging buffer gives the inner codec this room, so that the
/// caller makes progress.
///
/// - `staged` must be empty.
/// - The counts of the result are relative to `src`, and `written`
///   counts the staged bytes.
fn step_into_staged<C: UnitAlignedInner, const S: usize>(
    inner: &mut C,
    src: &C::Input,
    staged: &mut Staged<S>,
) -> Result<UnitAlignedProgress, Error> {
    debug_assert!(
        staged.is_empty(),
        "step_into_staged: `staged` should be empty"
    );
    let result = inner.step(src, &mut staged.buf);
    stage(result, src.len(), staged)
}

/// Check the counts of a call that wrote into `staged.buf`. Then mark
/// the written bytes as staged, also before an error.
fn stage<const S: usize>(
    result: Result<UnitAlignedProgress, Error>,
    input_len: usize,
    staged: &mut Staged<S>,
) -> Result<UnitAlignedProgress, Error> {
    let written = match result {
        Ok(progress) => progress.validated(input_len, S)?.written(),
        Err(e) => e.validated(input_len, S)?.written,
    };
    staged.pos = 0;
    staged.end = written;
    result
}

/// Convert `input` into `output`, and the output that does not fit
/// into `staged`.
///
/// The steps:
///
/// 1. Call the inner codec with `output`. If it reads all of `input`,
///    or fills `output`, the call ends.
/// 2. Otherwise, the next output unit does not fit into the rest of
///    `output`. Call the inner codec again with the rest of `input`,
///    writing into `staged`.
/// 3. Write the staged bytes into `output`. The bytes that do not fit
///    stay in `staged`.
///
/// The result has the guarantees of [`Codec::process`](crate::Codec::process):
/// `input` is fully consumed, or `output` is fully filled. Staged bytes
/// can be left only when `output` is full.
fn convert_into_output_and_staged<C: UnitAlignedInner, const S: usize>(
    inner: &mut C,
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
    let output_len = output.len();

    //
    // Convert into the output
    //
    let direct = match inner.step(input, output) {
        Ok(progress) => progress.validated(input_len, output_len)?,
        Err(e) => return Err(e.validated(input_len, output_len)?),
    };
    let (consumed, written) = match direct {
        UnitAlignedProgress::InputConsumed { written } => {
            return Ok(Progress::InputConsumed { written });
        }
        UnitAlignedProgress::NextDoesNotFit { consumed, written } => {
            if written == output_len {
                return Ok(Progress::OutputFilled { consumed });
            }
            (consumed, written)
        }
    };

    // The inner codec stopped before `output` is full: the next output
    // unit does not fit into the rest of `output`. Convert the unit
    // into the staging buffer, then write what fits into `output`.

    // `tail` should not fail:
    //
    // - `consumed` is within `input`, see `validated` above.
    // - For UTF-8 input, `None` means that `consumed` is inside a
    //   character. That is a bug in the inner codec.
    let Some(rest) = input.tail(consumed) else {
        return Err(error(
            ErrorKind::ContractViolation,
            SUBCODE_NOT_CHAR_BOUNDARY,
            consumed,
            written,
        ));
    };
    let refill = step_into_staged(inner, rest, staged);

    // The counts of `refill` are relative to `rest`. Its `written`
    // counts staged bytes, not bytes in `output`. Thus only `consumed`
    // adds up.
    let consumed = match refill {
        Ok(UnitAlignedProgress::InputConsumed { .. }) => consumed + rest.len(),
        Ok(UnitAlignedProgress::NextDoesNotFit {
            consumed: refilled, ..
        }) => {
            let consumed = consumed + refilled;
            // A unit that did not fit into the rest of `output` must be
            // longer than the rest.
            if staged.end <= output_len - written {
                return Err(error(
                    ErrorKind::ContractViolation,
                    SUBCODE_NO_PROGRESS,
                    consumed,
                    written,
                ));
            }
            consumed
        }
        Err(e) => {
            return Err(Error {
                consumed: consumed + e.consumed,
                written,
                ..e
            });
        }
    };

    //
    // Write the staged bytes
    //
    // The staging buffer can be empty. For example, an inner codec can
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

// ----
// Carry
// ----

/// The carry of a codec with atomic units. It makes a codec of whole
/// units into a codec that accepts any split.
///
/// - `C`: the inner codec.
/// - `P`: the size of the partial unit buffer. It must hold the
///   longest input unit.
/// - `S`: the size of the staging buffer. It must hold the largest
///   output of one step of the inner codec.
///
/// # Invariants
///
/// - Between calls, the partial unit is empty or holds an incomplete
///   unit. It never holds a complete unit, not even after an error.
/// - After a call that reported `InputConsumed` or `Done`, the staging
///   buffer is empty.
/// - `process` and `finish` write into the staging buffer only when it
///   is empty. Their step 1 empties it, or the call ends.
/// - The phase becomes `Finishing` exactly when the inner codec has
///   ended its stream. After that, the carry does not call the
///   inner codec again.
/// - An error moves the stream forward. The carry does not undo what
///   the inner codec did: the staged bytes stay, and a partial unit that
///   went into the inner codec is consumed.
/// - Between calls, a pending error has staged bytes before it, and the
///   phase is `Open`.
#[derive(Debug, Clone)]
pub struct UnitCarry<C, const P: usize, const S: usize> {
    inner: C,
    /// An incomplete unit at the end of the last input.
    in_partial_unit: PartialUnit<P>,
    /// Bytes that wait for room in `output`.
    out_staged: Staged<S>,
    /// `Open` until the inner codec ends its stream, then `Finishing`
    /// until `finish` reports `Done`.
    phase: FinishPhase,
    /// An error that waits for the staged bytes from before it.
    pending_error: Option<Error>,
}

impl<C: UnitAlignedInner, const P: usize, const S: usize> UnitCarry<C, P, S> {
    /// A carry around `inner`, with no partial unit and no staged
    /// bytes.
    pub const fn new(inner: C) -> Self {
        Self {
            inner,
            in_partial_unit: PartialUnit::new(),
            out_staged: Staged::new(),
            phase: FinishPhase::Open,
            pending_error: None,
        }
    }

    /// The inner codec.
    pub fn get_ref(&self) -> &C {
        &self.inner
    }

    /// The inner codec, to change its settings or flags.
    ///
    /// Do not convert through it. The carry state (the partial unit,
    /// the staged bytes, the phase) then becomes wrong, and no check
    /// finds it.
    pub fn get_mut(&mut self) -> &mut C {
        &mut self.inner
    }

    /// The inner codec, by value. The partial unit and the staged bytes
    /// are lost.
    pub fn into_inner(self) -> C {
        self.inner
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
    /// For performance, `process` is not one pass over `input`, but a
    /// loop over windows. A window is about as long as the free room in
    /// `output`, or the rest of `input`, if that is shorter. For each
    /// window:
    ///
    /// 1. Write the staged bytes. Then report a pending error.
    /// 2. Complete the partial unit and convert it into the staging
    ///    buffer. Then write the staged bytes.
    /// 3. Convert the rest of the window. The output that does not fit
    ///    goes into the staging buffer.
    /// 4. Keep an incomplete unit at the end of the window as the
    ///    partial unit, or fail on invalid input.
    ///
    /// The call ends when `output` is full, when all of `input` is
    /// consumed, or on an error.
    ///
    /// After the call, the carry can keep bytes for the next calls: the
    /// partial unit, and the staged bytes that did not fit into
    /// `output`.
    pub fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        let mut in_pos: usize = 0;
        let mut out_pos = 0;
        loop {
            let window = (output.len() - out_pos).saturating_add(2 * P);
            let window_end = input.len().min(in_pos.saturating_add(window));
            match self.process_window(&input[in_pos..window_end], &mut output[out_pos..]) {
                Ok(Progress::InputConsumed { written }) => {
                    out_pos += written;
                    in_pos = window_end;
                }
                Ok(Progress::OutputFilled { consumed }) => {
                    return Ok(Progress::OutputFilled {
                        consumed: in_pos + consumed,
                    });
                }
                Err(e) => return Err(shift_error(e, in_pos, out_pos)),
            }
            if in_pos == input.len() {
                return Ok(Progress::InputConsumed { written: out_pos });
            }
            // Do not take more input into the partial unit or the
            // staging buffer.
            if out_pos == output.len() {
                return Ok(Progress::OutputFilled { consumed: in_pos });
            }
        }
    }

    /// Convert one window of the input into `output`: steps 1–4 of
    /// [`Self::process`].
    ///
    /// A window is at most as long as the free room in `output`, plus
    /// two input units of `P` bytes. The two units are the unit that goes into the
    /// staging buffer, and the unit after it. Thus an error after the
    /// staged bytes comes in the same window.
    ///
    /// A window can end inside a unit. Then the carry keeps the start of
    /// the unit as the partial unit, and the next window completes it,
    /// as for any split.
    fn process_window(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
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
        let (rest, tail) = self.inner.split(&input[partial_taken..]);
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
    /// 2. End the stream of the inner codec into the staging buffer. Then
    ///    write the staged bytes.
    ///
    /// The phase becomes `Finishing` exactly when the inner codec has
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

    /// Give the partial unit to the inner codec, and end the stream of
    /// the inner codec into the staging buffer. The staging buffer must
    /// be empty.
    ///
    /// The partial unit is consumed, also after an error: no more input
    /// can complete it. On success, the phase becomes `Finishing`.
    /// After an error, it stays `Open`, and the next `finish` call
    /// tries again with no partial unit.
    fn end_inner_stream(&mut self) -> Result<(), Error> {
        debug_assert!(
            self.out_staged.is_empty(),
            "end_inner_stream: `out_staged` should be empty"
        );
        let partial_len = self.in_partial_unit.len;
        let result = self
            .inner
            .end(self.in_partial_unit.bytes(), &mut self.out_staged.buf);
        self.in_partial_unit.len = 0;
        match stage(result, partial_len, &mut self.out_staged) {
            Ok(UnitAlignedProgress::InputConsumed { .. }) => {}
            Ok(UnitAlignedProgress::NextDoesNotFit { .. }) => {
                return Err(error(
                    ErrorKind::ContractViolation,
                    SUBCODE_END_TOO_LONG,
                    0,
                    0,
                ));
            }
            Err(e) => {
                return Err(Error {
                    consumed: 0,
                    written: 0,
                    ..e
                });
            }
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
    /// The counts of an error are relative to `input`. If the inner codec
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
            match self.inner.split(self.in_partial_unit.bytes()) {
                (unit, Tail::Empty) => break unit,
                // `split` gives a complete unit at the start of the partial
                // unit. See "A unit that can be the start of a longer unit"
                // in `CREATING-CODECS.md`.
                (valid, Tail::Incomplete(_) | Tail::Invalid(_)) if !valid.is_empty() => {
                    self.in_partial_unit.len = 0;
                    return Err(error(
                        ErrorKind::ContractViolation,
                        SUBCODE_PREFIX_UNIT,
                        taken,
                        0,
                    ));
                }
                (_, Tail::Incomplete(_)) => {}
                (_, Tail::Invalid(invalid)) => {
                    // The invalid bytes count as consumed, as in
                    // `process`. The first `earlier` bytes of the unit
                    // came from the previous calls.
                    let consumed = invalid.len().saturating_sub(earlier);
                    self.in_partial_unit.len = 0;
                    return Err(error(
                        ErrorKind::CorruptStream,
                        C::SUBCODE_INVALID,
                        consumed,
                        0,
                    ));
                }
            }
        };

        //
        // Convert the unit into the staging buffer
        //
        let step = step_into_staged(&mut self.inner, unit, &mut self.out_staged);

        // The unit is consumed, also after an error. The carry does not
        // undo what the inner codec did: see `UnitCarry`.
        self.in_partial_unit.len = 0;
        match step {
            Ok(UnitAlignedProgress::InputConsumed { .. }) => Ok(Some(taken)),
            // One unit fits into the empty staging buffer.
            Ok(UnitAlignedProgress::NextDoesNotFit { .. }) => Err(error(
                ErrorKind::ContractViolation,
                SUBCODE_NO_PROGRESS,
                taken,
                0,
            )),
            // The counts of the step are relative to the unit. The
            // first `earlier` bytes of the unit came in earlier calls.
            Err(e) => Err(Error {
                consumed: e.consumed.saturating_sub(earlier),
                written: 0,
                ..e
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        error, split_utf8, Tail, UnitAlignedInner, UnitAlignedProgress, UnitCarry,
        SUBCODE_END_TOO_LONG, SUBCODE_NOT_CHAR_BOUNDARY, SUBCODE_NO_PROGRESS,
        SUBCODE_PARTIAL_TOO_LONG, SUBCODE_PREFIX_UNIT,
    };
    use crate::test_support::{Collected, DotGroupEnc, DotGroupEncInner};
    use crate::{Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress};

    /// How a [`FailingDotGroupEnc`] fails.
    #[derive(Clone, Copy)]
    enum Failure {
        /// This byte is invalid input, and it breaks the group before it.
        /// `split` gives the bytes of the broken group as
        /// [`Tail::Invalid`]. If no group is broken, it gives the byte
        /// itself.
        InvalidAt(u8),
        /// As [`Failure::InvalidAt`], but the bytes of the broken group
        /// include this byte.
        InvalidGroupAt(u8),
        /// `step` fails at the group with this byte. The error counts the
        /// group as consumed, and counts the output before it.
        StepFailsAt(u8),
        /// `end` fails if there is a partial unit.
        EndFailsOnPartial,
        /// `step` reports 1 byte more than `dst` holds.
        Overclaims,
        /// `step` always reports that the next unit does not fit, and
        /// converts nothing.
        StopsEarly,
        /// `end` reports that its output does not fit.
        EndTooLong,
        /// `split` never finds a complete unit.
        NeverComplete,
        /// `split` waits after a complete unit. This byte is a unit. At
        /// the end of the bytes, `split` gives it as incomplete. If more
        /// bytes come after it, `split` gives it as a complete unit.
        PrefixAt(u8),
    }

    /// A [`FailingDotGroupEnc`] in a carry with the buffer sizes of
    /// [`DotGroupEnc`].
    type FailingCarry =
        UnitCarry<FailingDotGroupEnc, { DotGroupEnc::IN_GROUP_LEN }, { DotGroupEnc::END_LEN }>;

    /// A [`DotGroupEnc`] inner codec that fails as `failure` tells. In all
    /// other cases, it does what `inner` does.
    struct FailingDotGroupEnc {
        inner: DotGroupEncInner,
        failure: Failure,
    }

    impl FailingDotGroupEnc {
        /// The subcode of the error of [`Failure::StepFailsAt`].
        const SUBCODE_STEP: usize = 2;
        /// The subcode of the error of [`Failure::EndFailsOnPartial`].
        const SUBCODE_END: usize = 3;

        /// A carry around a new `FailingDotGroupEnc`.
        fn carry(failure: Failure) -> FailingCarry {
            UnitCarry::new(Self {
                inner: DotGroupEncInner,
                failure,
            })
        }
    }

    impl UnitAlignedInner for FailingDotGroupEnc {
        type Input = [u8];

        const SUBCODE_INVALID: usize = 1;

        fn split<'a>(&self, bytes: &'a [u8]) -> (&'a [u8], Tail<'a>) {
            match self.failure {
                Failure::InvalidAt(marker) => {
                    if let Some(pos) = bytes.iter().position(|&b| b == marker) {
                        let start = pos / DotGroupEnc::IN_GROUP_LEN * DotGroupEnc::IN_GROUP_LEN;
                        let invalid = if pos > start {
                            &bytes[start..pos]
                        } else {
                            &bytes[pos..=pos]
                        };
                        return (&bytes[..start], Tail::Invalid(invalid));
                    }
                    self.inner.split(bytes)
                }
                Failure::InvalidGroupAt(marker) => {
                    if let Some(pos) = bytes.iter().position(|&b| b == marker) {
                        let start = pos / DotGroupEnc::IN_GROUP_LEN * DotGroupEnc::IN_GROUP_LEN;
                        return (&bytes[..start], Tail::Invalid(&bytes[start..=pos]));
                    }
                    self.inner.split(bytes)
                }
                Failure::NeverComplete => {
                    if bytes.is_empty() {
                        return (bytes, Tail::Empty);
                    }
                    (&bytes[..0], Tail::Incomplete(bytes))
                }
                Failure::PrefixAt(marker) => {
                    if bytes.first() != Some(&marker) {
                        return self.inner.split(bytes);
                    }
                    if bytes.len() == 1 {
                        return (&bytes[..0], Tail::Incomplete(bytes));
                    }
                    (&bytes[..1], Tail::Incomplete(&bytes[1..]))
                }
                Failure::StepFailsAt(_)
                | Failure::EndFailsOnPartial
                | Failure::Overclaims
                | Failure::StopsEarly
                | Failure::EndTooLong => self.inner.split(bytes),
            }
        }

        fn step(&mut self, src: &[u8], dst: &mut [u8]) -> Result<UnitAlignedProgress, Error> {
            match self.failure {
                Failure::StepFailsAt(marker) => {
                    let Some(pos) = src.iter().position(|&b| b == marker) else {
                        return self.inner.step(src, dst);
                    };
                    let start = pos / DotGroupEnc::IN_GROUP_LEN * DotGroupEnc::IN_GROUP_LEN;
                    match self.inner.step(&src[..start], dst)? {
                        UnitAlignedProgress::InputConsumed { written } => Err(Error {
                            kind: ErrorKind::CorruptStream,
                            codec_subcode: Self::SUBCODE_STEP,
                            consumed: start + DotGroupEnc::IN_GROUP_LEN,
                            written,
                        }),
                        progress @ UnitAlignedProgress::NextDoesNotFit { .. } => Ok(progress),
                    }
                }
                Failure::Overclaims => Ok(UnitAlignedProgress::InputConsumed {
                    written: dst.len() + 1,
                }),
                Failure::StopsEarly => Ok(UnitAlignedProgress::NextDoesNotFit {
                    consumed: 0,
                    written: 0,
                }),
                Failure::InvalidAt(_)
                | Failure::InvalidGroupAt(_)
                | Failure::EndFailsOnPartial
                | Failure::EndTooLong
                | Failure::NeverComplete
                | Failure::PrefixAt(_) => self.inner.step(src, dst),
            }
        }

        fn end(&mut self, partial: &[u8], dst: &mut [u8]) -> Result<UnitAlignedProgress, Error> {
            match self.failure {
                Failure::EndFailsOnPartial if !partial.is_empty() => Err(Error {
                    kind: ErrorKind::CorruptStream,
                    codec_subcode: Self::SUBCODE_END,
                    consumed: 0,
                    written: 0,
                }),
                Failure::EndTooLong => Ok(UnitAlignedProgress::NextDoesNotFit {
                    consumed: 0,
                    written: 0,
                }),
                Failure::EndFailsOnPartial
                | Failure::InvalidAt(_)
                | Failure::InvalidGroupAt(_)
                | Failure::StepFailsAt(_)
                | Failure::Overclaims
                | Failure::StopsEarly
                | Failure::NeverComplete
                | Failure::PrefixAt(_) => self.inner.end(partial, dst),
            }
        }
    }

    /// An inner codec with UTF-8 input. Each character becomes the same
    /// character and a `.`. For example, `aü` becomes `a.ü.`.
    ///
    /// If `stops_inside_chars`, `step` breaks the contract: it stops
    /// after the first byte of a character of 2 or more bytes.
    struct DotCharEnc {
        stops_inside_chars: bool,
    }

    /// The longest UTF-8 character, in bytes.
    const MAX_CHAR_LEN: usize = 4;
    /// The longest output unit: a character and a `.`.
    const MAX_DOT_CHAR_LEN: usize = MAX_CHAR_LEN + 1;

    type DotCharCarry = UnitCarry<DotCharEnc, MAX_CHAR_LEN, MAX_DOT_CHAR_LEN>;

    impl DotCharEnc {
        /// The subcode of the error for invalid UTF-8.
        const SUBCODE_INVALID_UTF8: usize = 1;

        fn carry(stops_inside_chars: bool) -> DotCharCarry {
            UnitCarry::new(Self { stops_inside_chars })
        }
    }

    impl UnitAlignedInner for DotCharEnc {
        type Input = str;

        const SUBCODE_INVALID: usize = Self::SUBCODE_INVALID_UTF8;

        fn split<'a>(&self, bytes: &'a [u8]) -> (&'a str, Tail<'a>) {
            split_utf8(bytes)
        }

        fn step(&mut self, src: &str, dst: &mut [u8]) -> Result<UnitAlignedProgress, Error> {
            let mut written = 0;
            for (consumed, c) in src.char_indices() {
                if self.stops_inside_chars && c.len_utf8() > 1 {
                    return Ok(UnitAlignedProgress::NextDoesNotFit {
                        consumed: consumed + 1,
                        written,
                    });
                }
                let len = c.len_utf8();
                if dst.len() - written < len + 1 {
                    return Ok(UnitAlignedProgress::NextDoesNotFit { consumed, written });
                }
                c.encode_utf8(&mut dst[written..]);
                dst[written + len] = b'.';
                written += len + 1;
            }
            Ok(UnitAlignedProgress::InputConsumed { written })
        }

        /// Ignore a cut-off character at the end.
        fn end(&mut self, _partial: &[u8], _dst: &mut [u8]) -> Result<UnitAlignedProgress, Error> {
            Ok(UnitAlignedProgress::InputConsumed { written: 0 })
        }
    }

    /// Encode `input` with [`DotGroupEnc`]. Give the input in chunks of
    /// `in_chunk` bytes, and an output of `out_chunk` bytes to each
    /// call.
    fn encode_split(input: &[u8], in_chunk: usize, out_chunk: usize) -> Collected {
        let mut codec = DotGroupEnc::new();
        let mut collected = Collected::new();
        let mut out = [0u8; 16];
        let out = &mut out[..out_chunk];
        for chunk in input.chunks(in_chunk) {
            let mut pos = 0;
            loop {
                match codec.process(&chunk[pos..], out).unwrap() {
                    Progress::InputConsumed { written } => {
                        collected.extend_from_slice(&out[..written]);
                        break;
                    }
                    Progress::OutputFilled { consumed } => {
                        collected.extend_from_slice(out);
                        pos += consumed;
                    }
                }
            }
        }
        loop {
            match codec.finish(out).unwrap() {
                DrainProgress::Done { written } => {
                    collected.extend_from_slice(&out[..written]);
                    return collected;
                }
                DrainProgress::OutputFilled => collected.extend_from_slice(out),
            }
        }
    }

    // ----
    // Any split
    // ----

    #[test]
    fn output_does_not_depend_on_the_splits() {
        // The 1-byte outputs also make `finish` write its 5 bytes over
        // several calls.
        let input = b"Hello, World!";
        let expected = b"Hel.lo,. Wo.rld.!__.$";
        for in_chunk in 1..=input.len() {
            for out_chunk in 1..=8 {
                let collected = encode_split(input, in_chunk, out_chunk);
                assert_eq!(
                    collected.as_slice(),
                    expected,
                    "in_chunk {in_chunk}, out_chunk {out_chunk}",
                );
            }
        }
    }

    /// Encode `input` with a [`FailingDotGroupEnc`], as
    /// [`encode_split`] does. After an error, continue after the
    /// consumed bytes.
    ///
    /// Return the output and the errors. Each error is two bytes: the
    /// position of the error in `input`, and the subcode. Positions
    /// and subcodes must be below 256.
    fn encode_split_with_errors(
        failure: Failure,
        input: &[u8],
        in_chunk: usize,
        out_chunk: usize,
    ) -> (Collected, Collected) {
        let mut carry = FailingDotGroupEnc::carry(failure);
        let mut collected = Collected::new();
        let mut errors = Collected::new();
        let record = |errors: &mut Collected, position: usize, e: Error| {
            assert_eq!(e.kind, ErrorKind::CorruptStream);
            errors.extend_from_slice(&[position as u8, e.codec_subcode as u8]);
        };
        let mut out = [0u8; 16];
        let out = &mut out[..out_chunk];
        let mut offset = 0;
        for chunk in input.chunks(in_chunk) {
            let mut pos = 0;
            loop {
                match carry.process(&chunk[pos..], out) {
                    Ok(Progress::InputConsumed { written }) => {
                        collected.extend_from_slice(&out[..written]);
                        break;
                    }
                    Ok(Progress::OutputFilled { consumed }) => {
                        collected.extend_from_slice(out);
                        pos += consumed;
                    }
                    Err(e) => {
                        collected.extend_from_slice(&out[..e.written]);
                        pos += e.consumed;
                        record(&mut errors, offset + pos, e);
                    }
                }
            }
            offset += chunk.len();
        }
        loop {
            match carry.finish(out) {
                Ok(DrainProgress::Done { written }) => {
                    collected.extend_from_slice(&out[..written]);
                    return (collected, errors);
                }
                Ok(DrainProgress::OutputFilled) => collected.extend_from_slice(out),
                Err(e) => {
                    collected.extend_from_slice(&out[..e.written]);
                    record(&mut errors, input.len(), e);
                }
            }
        }
    }

    /// Check that [`encode_split_with_errors`] gives `expected` and
    /// `expected_errors` for each split. Each error is a position in
    /// `input` and a subcode.
    fn check_errors_for_any_split(
        failure: Failure,
        input: &[u8],
        expected: &[u8],
        expected_errors: &[(u8, usize)],
    ) {
        let mut expected_error_bytes = Collected::new();
        for &(position, subcode) in expected_errors {
            expected_error_bytes.extend_from_slice(&[position, subcode as u8]);
        }
        for in_chunk in 1..=input.len() {
            for out_chunk in 1..=8 {
                let (collected, errors) =
                    encode_split_with_errors(failure, input, in_chunk, out_chunk);
                let context = format_args!("{input:?}, in_chunk {in_chunk}, out_chunk {out_chunk}");
                assert_eq!(collected.as_slice(), expected, "{context}");
                assert_eq!(
                    errors.as_slice(),
                    expected_error_bytes.as_slice(),
                    "{context}"
                );
            }
        }
    }

    #[test]
    fn step_error_does_not_depend_on_the_splits() {
        // The group "g#h" fails, and is consumed.
        check_errors_for_any_split(
            Failure::StepFailsAt(b'#'),
            b"abcdefg#hi",
            b"abc.def.i__.$",
            &[(9, FailingDotGroupEnc::SUBCODE_STEP)],
        );
    }

    #[test]
    fn invalid_input_does_not_depend_on_the_splits() {
        // "!" breaks the group "g": first "g" is invalid, then "!".
        check_errors_for_any_split(
            Failure::InvalidAt(b'!'),
            b"abcdefg!hi",
            b"abc.def.hi_.$",
            &[
                (7, FailingDotGroupEnc::SUBCODE_INVALID),
                (8, FailingDotGroupEnc::SUBCODE_INVALID),
            ],
        );
    }

    #[test]
    fn end_error_does_not_depend_on_the_splits() {
        // `end` fails on the partial unit "g".
        check_errors_for_any_split(
            Failure::EndFailsOnPartial,
            b"abcdefg",
            b"abc.def.$",
            &[(7, FailingDotGroupEnc::SUBCODE_END)],
        );
    }

    // ----
    // flush and finish
    // ----

    #[test]
    fn flush_writes_the_staged_bytes() {
        // A 1-byte output takes only "a" of "abc.". The carry stages
        // "bc.".
        let mut enc = DotGroupEnc::new();
        let mut out = [0u8; 3];
        let progress = enc.process(b"abc", &mut out[..1]).unwrap();
        assert_eq!(progress, Progress::OutputFilled { consumed: 3 });
        assert_eq!(out[0], b'a');

        assert_eq!(enc.flush(&mut []), Ok(DrainProgress::OutputFilled));
        assert_eq!(enc.flush(&mut out), Ok(DrainProgress::Done { written: 3 }));
        assert_eq!(&out, b"bc.");
    }

    #[test]
    fn flush_keeps_the_partial_unit() {
        // Only `finish` can convert the partial unit "d".
        let mut enc = DotGroupEnc::new();
        let mut out = [0u8; 8];
        let progress = enc.process(b"abcd", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 4 });
        assert_eq!(&out[..4], b"abc.");

        assert_eq!(enc.flush(&mut out), Ok(DrainProgress::Done { written: 0 }));
        assert_eq!(enc.finish(&mut out), Ok(DrainProgress::Done { written: 5 }));
        assert_eq!(&out[..5], b"d__.$");
    }

    #[test]
    fn finish_after_output_filled_does_not_need_the_rest_of_the_input() {
        // The 4-byte output takes "abc.". The carry does not consume
        // "def", and keeps no state for it.
        let mut enc = DotGroupEnc::new();
        let mut out = [0u8; 4];
        let progress = enc.process(b"abcdef", &mut out).unwrap();
        assert_eq!(progress, Progress::OutputFilled { consumed: 3 });
        assert_eq!(&out, b"abc.");

        assert_eq!(enc.flush(&mut out), Ok(DrainProgress::Done { written: 0 }));
        assert_eq!(enc.finish(&mut out), Ok(DrainProgress::Done { written: 1 }));
        assert_eq!(out[0], b'$');
    }

    #[test]
    fn calls_after_finish_do_not_reach_the_inner_codec() {
        let after_finish = error(
            ErrorKind::ContractViolation,
            Error::SUBCODE_AFTER_FINISH,
            0,
            0,
        );
        let mut enc = DotGroupEnc::new();
        let mut out = [0u8; 8];
        assert_eq!(enc.finish(&mut out), Ok(DrainProgress::Done { written: 1 }));
        assert_eq!(enc.process(b"abc", &mut out), Err(after_finish));
        assert_eq!(enc.flush(&mut out), Err(after_finish));
        assert_eq!(enc.finish(&mut out), Ok(DrainProgress::Done { written: 0 }));
    }

    // ----
    // Errors of the inner codec
    // ----

    #[test]
    fn invalid_input_counts_as_consumed() {
        // "!" breaks the group "d". First "d" is invalid, then "!".
        // Each call continues after the invalid bytes.
        let mut carry = FailingDotGroupEnc::carry(Failure::InvalidAt(b'!'));
        let mut out = [0u8; 8];
        let invalid = |consumed, written| {
            error(
                ErrorKind::CorruptStream,
                FailingDotGroupEnc::SUBCODE_INVALID,
                consumed,
                written,
            )
        };
        assert_eq!(carry.process(b"abcd!efg", &mut out), Err(invalid(4, 4)));
        assert_eq!(&out[..4], b"abc.");
        assert_eq!(carry.process(b"!efg", &mut out), Err(invalid(1, 0)));

        let progress = carry.process(b"efg", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 4 });
        assert_eq!(&out[..4], b"efg.");
    }

    #[test]
    fn invalid_byte_after_a_partial_unit_is_not_consumed() {
        // The partial unit "ab" and "!" make an invalid unit. The
        // partial unit is dropped, and "!" is not consumed. The next
        // call gets "!" again and consumes it.
        let mut carry = FailingDotGroupEnc::carry(Failure::InvalidAt(b'!'));
        let mut out = [0u8; 8];
        let invalid = |consumed| {
            error(
                ErrorKind::CorruptStream,
                FailingDotGroupEnc::SUBCODE_INVALID,
                consumed,
                0,
            )
        };
        let progress = carry.process(b"ab", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 0 });
        assert_eq!(carry.process(b"!cd", &mut out), Err(invalid(0)));
        assert_eq!(carry.process(b"!cd", &mut out), Err(invalid(1)));
        assert_eq!(carry.in_partial_unit_len(), 0);
    }

    #[test]
    fn invalid_byte_after_a_partial_unit_is_consumed_if_in_the_invalid_bytes() {
        // The partial unit "ab" and "!" make the invalid bytes "ab!".
        // The partial unit is dropped, and "!" is consumed.
        let mut carry = FailingDotGroupEnc::carry(Failure::InvalidGroupAt(b'!'));
        let mut out = [0u8; 8];
        let progress = carry.process(b"ab", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 0 });
        assert_eq!(
            carry.process(b"!cd", &mut out),
            Err(error(
                ErrorKind::CorruptStream,
                FailingDotGroupEnc::SUBCODE_INVALID,
                1,
                0,
            ))
        );
        assert_eq!(carry.in_partial_unit_len(), 0);

        // The next call starts after "!".
        let progress = carry.process(b"cd", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 0 });
        assert_eq!(carry.in_partial_unit_len(), 2);
        let progress = carry.finish(&mut out).unwrap();
        assert_eq!(progress, DrainProgress::Done { written: 5 });
        assert_eq!(&out[..5], b"cd_.$");
    }

    #[test]
    fn step_error_counts_the_output_before_it() {
        // The group "de#" fails. The error counts it as consumed, and
        // the output "abc." before it as written.
        let mut carry = FailingDotGroupEnc::carry(Failure::StepFailsAt(b'#'));
        let mut out = [0u8; 8];
        assert_eq!(
            carry.process(b"abcde#gh", &mut out),
            Err(error(
                ErrorKind::CorruptStream,
                FailingDotGroupEnc::SUBCODE_STEP,
                6,
                4
            ))
        );
        assert_eq!(&out[..4], b"abc.");

        let progress = carry.process(b"gh", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 0 });
        assert_eq!(
            carry.finish(&mut out),
            Ok(DrainProgress::Done { written: 5 })
        );
        assert_eq!(&out[..5], b"gh_.$");
    }

    #[test]
    fn step_error_in_a_completed_partial_unit_counts_only_the_new_bytes() {
        // "ab" comes in the first call, "#" completes the unit in the
        // second call. The error counts only "#" as consumed.
        let mut carry = FailingDotGroupEnc::carry(Failure::StepFailsAt(b'#'));
        let mut out = [0u8; 8];
        let progress = carry.process(b"ab", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 0 });
        assert_eq!(
            carry.process(b"#cd", &mut out),
            Err(error(
                ErrorKind::CorruptStream,
                FailingDotGroupEnc::SUBCODE_STEP,
                1,
                0
            ))
        );
    }

    /// A carry with a pending error after the staged bytes "bc.". The
    /// call before wrote "a".
    fn carry_with_a_pending_error() -> FailingCarry {
        // "abc." does not fit into the 1-byte output, so the carry
        // stages it. Then "#ef" fails.
        let mut carry = FailingDotGroupEnc::carry(Failure::StepFailsAt(b'#'));
        let mut out = [0u8; 1];
        let progress = carry.process(b"abc#ef", &mut out).unwrap();
        assert_eq!(progress, Progress::OutputFilled { consumed: 6 });
        assert_eq!(out[0], b'a');
        carry
    }

    /// The pending error of [`carry_with_a_pending_error`], after the
    /// call writes "bc.".
    const PENDING: Error = Error {
        kind: ErrorKind::CorruptStream,
        codec_subcode: FailingDotGroupEnc::SUBCODE_STEP,
        consumed: 0,
        written: 3,
    };

    #[test]
    fn process_reports_a_pending_error_after_the_staged_bytes() {
        let mut carry = carry_with_a_pending_error();
        let mut out = [0u8; 8];
        assert_eq!(carry.process(&[], &mut out), Err(PENDING));
        assert_eq!(&out[..3], b"bc.");
    }

    #[test]
    fn flush_reports_a_pending_error_after_the_staged_bytes() {
        let mut carry = carry_with_a_pending_error();
        let mut out = [0u8; 8];
        assert_eq!(carry.flush(&mut out), Err(PENDING));
        assert_eq!(&out[..3], b"bc.");
    }

    #[test]
    fn finish_reports_a_pending_error_after_the_staged_bytes() {
        let mut carry = carry_with_a_pending_error();
        let mut out = [0u8; 8];
        assert_eq!(carry.finish(&mut out), Err(PENDING));
        assert_eq!(&out[..3], b"bc.");

        // The stream is still open. The next `finish` ends it.
        assert_eq!(
            carry.finish(&mut out),
            Ok(DrainProgress::Done { written: 1 })
        );
        assert_eq!(out[0], b'$');
    }

    #[test]
    fn end_error_drops_the_partial_unit() {
        // `end` fails on the partial unit "d". The next `finish` has no
        // partial unit, and ends the stream.
        let mut carry = FailingDotGroupEnc::carry(Failure::EndFailsOnPartial);
        let mut out = [0u8; 8];
        let progress = carry.process(b"abcd", &mut out).unwrap();
        assert_eq!(progress, Progress::InputConsumed { written: 4 });
        assert_eq!(
            carry.finish(&mut out),
            Err(error(
                ErrorKind::CorruptStream,
                FailingDotGroupEnc::SUBCODE_END,
                0,
                0
            ))
        );
        assert_eq!(
            carry.finish(&mut out),
            Ok(DrainProgress::Done { written: 1 })
        );
        assert_eq!(out[0], b'$');
    }

    // ----
    // Contract violations of the inner codec
    // ----

    fn violation(subcode: usize, consumed: usize) -> Error {
        error(ErrorKind::ContractViolation, subcode, consumed, 0)
    }

    #[test]
    fn rejects_an_overclaim() {
        let mut carry = FailingDotGroupEnc::carry(Failure::Overclaims);
        let mut out = [0u8; 8];
        assert_eq!(
            carry.process(b"abc", &mut out),
            Err(violation(Error::SUBCODE_BYTE_COUNT_CLAIM, 0))
        );
    }

    #[test]
    fn rejects_no_progress() {
        let mut out = [0u8; 8];

        let mut carry = FailingDotGroupEnc::carry(Failure::StopsEarly);
        assert_eq!(
            carry.process(b"abc", &mut out),
            Err(violation(SUBCODE_NO_PROGRESS, 0))
        );

        // In a completed partial unit.
        let mut carry = FailingDotGroupEnc::carry(Failure::StopsEarly);
        assert_eq!(
            carry.process(b"ab", &mut out),
            Ok(Progress::InputConsumed { written: 0 })
        );
        assert_eq!(
            carry.process(b"c", &mut out),
            Err(violation(SUBCODE_NO_PROGRESS, 1))
        );
    }

    #[test]
    fn rejects_an_end_that_does_not_fit() {
        let mut carry = FailingDotGroupEnc::carry(Failure::EndTooLong);
        let mut out = [0u8; 8];
        assert_eq!(
            carry.finish(&mut out),
            Err(violation(SUBCODE_END_TOO_LONG, 0))
        );
    }

    #[test]
    fn rejects_a_partial_unit_that_is_too_long() {
        let mut out = [0u8; 8];

        let mut carry = FailingDotGroupEnc::carry(Failure::NeverComplete);
        assert_eq!(
            carry.process(b"abc", &mut out),
            Err(violation(SUBCODE_PARTIAL_TOO_LONG, 0))
        );

        // While the carry completes a partial unit.
        let mut carry = FailingDotGroupEnc::carry(Failure::NeverComplete);
        assert_eq!(
            carry.process(b"ab", &mut out),
            Ok(Progress::InputConsumed { written: 0 })
        );
        assert_eq!(
            carry.process(b"cd", &mut out),
            Err(violation(SUBCODE_PARTIAL_TOO_LONG, 1))
        );
    }

    #[test]
    fn rejects_a_complete_unit_in_a_partial_unit() {
        // `split` gives "#" at the end of the input as incomplete. After
        // "x", `split` gives "#" as a complete unit.
        let mut out = [0u8; 8];
        let mut carry = FailingDotGroupEnc::carry(Failure::PrefixAt(b'#'));
        assert_eq!(
            carry.process(b"#", &mut out),
            Ok(Progress::InputConsumed { written: 0 })
        );
        assert_eq!(
            carry.process(b"x", &mut out),
            Err(violation(SUBCODE_PREFIX_UNIT, 1))
        );
    }

    // ----
    // UTF-8 input
    // ----

    /// Encode `input` with a [`DotCharEnc`], as [`encode_split`] does.
    fn encode_chars_split(input: &[u8], in_chunk: usize, out_chunk: usize) -> Collected {
        let mut carry = DotCharEnc::carry(false);
        let mut collected = Collected::new();
        let mut out = [0u8; 16];
        let out = &mut out[..out_chunk];
        for chunk in input.chunks(in_chunk) {
            let mut pos = 0;
            loop {
                match carry.process(&chunk[pos..], out).unwrap() {
                    Progress::InputConsumed { written } => {
                        collected.extend_from_slice(&out[..written]);
                        break;
                    }
                    Progress::OutputFilled { consumed } => {
                        collected.extend_from_slice(out);
                        pos += consumed;
                    }
                }
            }
        }
        assert_eq!(carry.finish(out), Ok(DrainProgress::Done { written: 0 }));
        collected
    }

    #[test]
    fn utf8_output_does_not_depend_on_the_splits() {
        // Characters of 1 to 4 bytes.
        let input = "aü日😀b".as_bytes();
        let expected = "a.ü.日.😀.b.".as_bytes();
        for in_chunk in 1..=input.len() {
            for out_chunk in 1..=8 {
                let collected = encode_chars_split(input, in_chunk, out_chunk);
                assert_eq!(
                    collected.as_slice(),
                    expected,
                    "in_chunk {in_chunk}, out_chunk {out_chunk}",
                );
            }
        }
    }

    #[test]
    fn utf8_invalid_input_counts_as_consumed() {
        let mut carry = DotCharEnc::carry(false);
        let mut out = [0u8; 8];
        assert_eq!(
            carry.process(b"a\xFFb", &mut out),
            Err(error(
                ErrorKind::CorruptStream,
                DotCharEnc::SUBCODE_INVALID_UTF8,
                2,
                2
            ))
        );
        assert_eq!(&out[..2], b"a.");
        assert_eq!(
            carry.process(b"b", &mut out),
            Ok(Progress::InputConsumed { written: 2 })
        );
        assert_eq!(&out[..2], b"b.");
    }

    #[test]
    fn rejects_a_stop_inside_a_character() {
        // "a." fits into the output. Then the inner codec stops inside
        // "ü", before the output is full.
        let mut carry = DotCharEnc::carry(true);
        let mut out = [0u8; 8];
        assert_eq!(
            carry.process("aü".as_bytes(), &mut out),
            Err(error(
                ErrorKind::ContractViolation,
                SUBCODE_NOT_CHAR_BOUNDARY,
                2,
                2
            ))
        );
    }

    // ----
    // split_utf8
    // ----

    #[test]
    fn split_utf8_keeps_valid_text() {
        let (text, tail) = split_utf8("grüß".as_bytes());
        assert_eq!(text, "grüß");
        assert!(matches!(tail, Tail::Empty));
    }

    #[test]
    fn split_utf8_finds_a_cut_off_character() {
        // 0xC3 starts "ü".
        let (text, tail) = split_utf8(b"gr\xC3");
        assert_eq!(text, "gr");
        assert!(matches!(tail, Tail::Incomplete(b"\xC3")));
    }

    #[test]
    fn split_utf8_finds_invalid_bytes() {
        let (text, tail) = split_utf8(b"gr\xFFx");
        assert_eq!(text, "gr");
        assert!(matches!(tail, Tail::Invalid(b"\xFF")));

        // 0xC3 starts a character, but "x" cannot continue it.
        let (text, tail) = split_utf8(b"gr\xC3x");
        assert_eq!(text, "gr");
        assert!(matches!(tail, Tail::Invalid(b"\xC3")));
    }
}
