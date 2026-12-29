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
// Each codec with atomic units needs such buffers, and the rules
// around them. `UnitCodecBase` gives a common base, so that each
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
//    The base does not undo what the codec already did.
// 4. **The codec decides what a partial unit at the end means.** At
//    the end of the stream, no more input can complete the unit. Only
//    the codec knows if this is an error or a valid short unit.
// 5. **The base catches the main contract violations.** If the
//    conversion code reports more bytes than the buffers hold, or
//    makes no progress, the base reports
//    [`ErrorKind::ContractViolation`]. It does not panic. The base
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
// - The base keeps the partial unit. Then the base must know where
//   a unit ends. It asks the codec to look at the bytes and to tell
//   if they are a complete unit. This works when the bytes alone
//   define the unit, as in UTF-8 and Base64.
// - The codec keeps the partial unit. This is necessary when a unit
//   depends on the state of the codec, as in ISO-2022-JP, where
//   escape sequences change the meaning of the next bytes. Then the
//   codec reads all input, and the base keeps no input bytes.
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
// ## The size of the output staging buffer
//
// The output staging buffer must hold the largest output of one conversion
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
// authors write their own buffer logic again, and the problems come back.
//
// # How the base works
//
// ## Terms
//
// - Inner codec: the part of a codec that knows the format. It
//   implements [`UnitAlignedInner`].
// - Staged input: input bytes that the base keeps, because the inner
//   codec did not convert them yet. It can be an incomplete unit, a
//   unit that did not fit into the output, or the bytes after a unit
//   or after an error.
// - Staged bytes: output that the inner codec wrote, but that did not
//   fit into the output of the caller. The base keeps them in the
//   staging buffer.
//
// ## Fast path and slow path
//
// - Fast path: [`UnitAlignedInner::step`] converts whole units from
//   the input directly into the output. It stops at the first unit
//   that it cannot convert, and defers the bytes of this unit.
// - Slow path: the base keeps the deferred bytes as staged input.
//   [`UnitAlignedInner::step_staged`] converts it into the staging
//   buffer, one unit for each call. If the staged input is an
//   incomplete unit, the base adds input bytes, one for each call.
//
// ```text
// input --> step -------------------------------------------> output
//            |                                                  ^
//            +-- deferred --> staged input --> step_staged --> staging
// ```
//
// `process_bounded` runs one loop. Each pass of the loop:
//
// 1. Write the staged bytes. Then report a pending error.
// 2. If there is staged input, call `step_staged`. If it needs more
//    bytes, add the next input byte.
// 3. Otherwise, call `step`. Keep its deferred bytes as staged input.
//
// Thus `step` runs only when the staged input and the staging buffer
// are empty. The loop ends when the input is consumed, when the output
// is full, at the end of the data, or on an error.
//
// `finish` has three steps.
//
// 1. Run the loop without input, unless the data has ended. It writes
//    the staged bytes, reports a pending error, and calls
//    `step_staged`. It stops when the staged input is empty, or when
//    `step_staged` needs more bytes.
// 2. Give the rest of the staged input to [`UnitAlignedInner::end`].
//    It is an incomplete unit, or empty. The inner codec converts it,
//    or fails. Then the inner codec writes its last bytes. They go
//    into the empty staging buffer.
// 3. Write the staged bytes. Then report the error of `end`, if any.
//
// ## A unit that can be the start of a longer unit
//
// In some formats, a complete unit can also be the start of a longer
// unit. In a lenient JSON string decoder, a lone `\uD83D` becomes
// U+FFFD, but `\uD83D\uDE00` is one character. If the input ends after
// `\uD83D`, the inner codec cannot decide. It defers `\uD83D`.
//
// In the slow path, the inner codec decides when it sees enough bytes.
// If `\uD83D\uD8` comes, it converts the lone `\uD83D` and reports
// `Done` with 6 consumed bytes. The base keeps the rest, `\uD8`, as
// staged input, and the slow path continues.
//
// ## Errors in the slow path
//
// An error of `step_staged` can cover only a part of the staged
// input. In UTF-8, `E6 41` is an invalid `E6`, then a valid
// `A`. The inner codec knows that `E6` is invalid only after it sees
// `41`. The base gives the bytes after the error back to the input,
// if they came from the current input. Thus the next call starts with
// `41`, as without the split. Bytes from earlier calls stay in the
// staged input.
//
// ## The end of the data
//
// A format can end its data inside the stream. For example, `"` ends
// a JSON string, and the bytes after it belong to the caller. The
// inner codec reports the end with `Boundary`, from `step` or from
// `step_staged`. `consumed` includes the end marker: the inner codec
// detects the marker, so it consumes it. Some formats have no marker.
// For example, a run of digits ends at the first other byte. Such a
// byte only shows the end. It belongs to the caller, and is not
// consumed.
//
// The base gives the staged bytes after `consumed` back to the caller,
// as after an error, and reports [`BoundaryAwareProgress::Boundary`].
// The staged output from before the end waits for `finish`.
//
// The base can give back only the bytes of the current call. Thus the
// inner codec follows two rules:
//
// - Report the end as soon as you see it. `step` does not defer bytes
//   past an end. `step_staged` reports `Boundary` when the end is in
//   the staged input, not `NeedMore` or `Done`.
// - See the end with at most one byte after `consumed`. The slow path
//   adds one byte for each `NeedMore`, so the last byte is from the
//   current call.
//
// A codec without an end in its data wraps the base in
// [`BoundaryAwareCodecAsCodec`](crate::BoundaryAwareCodecAsCodec).
//
// ## Example
//
// A Shift_JIS character encoder. "日" is E6 97 A5 in UTF-8, and 93 FA
// in Shift_JIS. "a" is 61, "b" is 62.
//
// ```text
// Call  Input     Output size  Written  Result               Staged in  Staged out
// 1     61 E6     2            61       InputConsumed { 1 }  E6         -
// 2     97 A5 62  1            93       OutputFilled { 2 }   -          FA
// 3     62        2            FA 62    InputConsumed { 2 }  -          -
// ```
//
// Call 1 converts "a". Then `step` defers E6: the first
// byte of "日". Call 2 adds 97 and A5 to the staged input, one byte at
// a time. Then `step_staged` converts "日" into the staging
// buffer. One byte fits into the output. The output is full, so "b" is
// not consumed. Call 3 gets "b" again. It first writes the staged FA,
// then converts "b".
//
// # Errors of the base
//
// The base checks what the inner codec reports. If a check fails, the
// base reports [`ErrorKind::ContractViolation`] with one of these
// subcodes:
//
// - [`Error::SUBCODE_BYTE_COUNT_CLAIM`]: the inner codec reported more
//   bytes than it got.
// - A subcode from 0x101 to 0x1FF: see the `SUBCODE_*` constants of
//   this module.
//
// An inner codec must not report `ContractViolation` with a subcode from
// 0x101 to 0x1FF. The base reserves this range.

use crate::step::FinishPhase;
use crate::{
    BoundaryAwareCodec, BoundaryAwareProgress, DrainCodec, DrainProgress, Error, ErrorKind,
};

// ----
// Subcodes
// ----

/// The inner codec made no progress. `step` reported 0 for all its
/// counts, or `step_staged` reported `Done` with 0 consumed
/// bytes.
pub const SUBCODE_NO_PROGRESS: usize = 0x101;
/// A unit does not fit into the buffer of the staged input. `step`
/// defers more bytes than the buffer holds, or `step_staged` needs more
/// bytes when the buffer is full.
pub const SUBCODE_UNIT_TOO_LONG: usize = 0x105;
/// `step_staged` reported a boundary, and bytes from an earlier call are
/// after the end. The base cannot give them back to the caller. `step`
/// deferred bytes past an end, or `step_staged` reported `NeedMore`
/// for bytes with an end.
pub const SUBCODE_DEFERRED_PAST_BOUNDARY: usize = 0x106;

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

// ----
// Staging buffer
// ----

/// A staging buffer: bytes that the base keeps between two steps. The
/// bytes `buf[pos..end]` are staged. Always `pos <= end <= N`.
///
/// The base has two of them:
///
/// - The staged input: input bytes that the inner codec did not convert
///   yet. `N` must hold the longest input unit.
/// - The staged output: bytes from the inner codec that wait for room
///   in `output`. `N` must hold the largest output of one unit.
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

    fn as_slice(&self) -> &[u8] {
        &self.buf[self.pos..self.end]
    }

    fn clear(&mut self) {
        self.pos = 0;
        self.end = 0;
    }

    /// Mark the first `written` bytes of `buf` as staged. At most `N`
    /// bytes: a larger count is cut to `N`.
    fn commit(&mut self, written: usize) {
        debug_assert!(written <= N, "Staged::commit: {written} > {N}");
        self.pos = 0;
        self.end = written.min(N);
    }

    /// Replace the staged bytes with `bytes`. At most `N` bytes: the
    /// bytes after the first `N` are lost.
    fn copy_from(&mut self, bytes: &[u8]) {
        debug_assert!(bytes.len() <= N, "Staged::copy_from: {} > {N}", bytes.len());
        let n = bytes.len().min(N);
        self.buf[..n].copy_from_slice(&bytes[..n]);
        self.commit(n);
    }

    /// Add a byte at the end. There must be fewer than `N` bytes: if the
    /// buffer is full, the byte is lost.
    fn push(&mut self, byte: u8) {
        debug_assert!(self.len() < N, "Staged::push: the buffer is full");
        if self.end == N {
            self.buf.copy_within(self.pos..self.end, 0);
            self.end -= self.pos;
            self.pos = 0;
        }
        if self.end < N {
            self.buf[self.end] = byte;
            self.end += 1;
        }
    }

    /// Remove the first `n` bytes. At most `len` bytes: a larger count
    /// is cut to `len`.
    fn drop_front(&mut self, n: usize) {
        debug_assert!(n <= self.len(), "Staged::drop_front: {n} > {}", self.len());
        self.pos += n.min(self.len());
    }

    /// Remove the last `n` bytes. At most `len` bytes: a larger count is
    /// cut to `len`.
    fn drop_back(&mut self, n: usize) {
        debug_assert!(n <= self.len(), "Staged::drop_back: {n} > {}", self.len());
        self.end -= n.min(self.len());
    }

    /// Copy the staged bytes to the start of `out`. Return `Done` if all
    /// bytes fit, or `OutputFilled` if bytes are left.
    fn drain(&mut self, out: &mut [u8]) -> DrainProgress {
        let written = self.len().min(out.len());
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
// Inner codec
// ----

/// How a call of [`UnitAlignedInner::step`] ended without an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepProgress {
    /// The call converted the first `consumed` bytes of the input, and
    /// wrote `written` bytes.
    Converted {
        consumed: usize,
        written: usize,
        /// The length of the unit after `consumed` that the `step` call
        /// could not convert. The slow path converts it.
        ///
        /// Not the count of the rest of `input`: the bytes after this
        /// unit stay input for the next `step` call.
        deferred: usize,
    },
    /// The data of the stream ends after the first `consumed` bytes of
    /// the input. They include the end marker. The call wrote `written`
    /// bytes. The bytes after `consumed` are not part of the stream.
    Boundary { consumed: usize, written: usize },
}

/// How a call of [`UnitAlignedInner::step_staged`] ended
/// without an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedProgress {
    /// The staged input is the start of a unit. The inner codec cannot
    /// decide yet.
    NeedMore,
    /// The call converted the first `consumed` bytes of the staged
    /// input, and wrote `written` bytes.
    Done { consumed: usize, written: usize },
    /// The data of the stream ends after the first `consumed` bytes of
    /// the staged input. They include the end marker. The call wrote
    /// `written` bytes. The bytes after `consumed` are not part of the
    /// stream.
    Boundary { consumed: usize, written: usize },
}

impl StepProgress {
    /// Check the counts of a `step` call that got `input_len` bytes of
    /// input and `output_len` bytes of output. `max_deferred` is the size
    /// of the buffer of the staged input. Return the subcode of the
    /// contract violation.
    fn check(&self, input_len: usize, output_len: usize, max_deferred: usize) -> Result<(), usize> {
        match *self {
            StepProgress::Converted {
                consumed,
                written,
                deferred,
            } => {
                let honest = written <= output_len
                    && consumed
                        .checked_add(deferred)
                        .is_some_and(|n| n <= input_len);
                if !honest {
                    return Err(Error::SUBCODE_BYTE_COUNT_CLAIM);
                }
                if consumed == 0 && written == 0 && deferred == 0 {
                    return Err(SUBCODE_NO_PROGRESS);
                }
                if deferred > max_deferred {
                    return Err(SUBCODE_UNIT_TOO_LONG);
                }
                Ok(())
            }
            StepProgress::Boundary { consumed, written } => {
                if consumed > input_len || written > output_len {
                    return Err(Error::SUBCODE_BYTE_COUNT_CLAIM);
                }
                Ok(())
            }
        }
    }
}

impl StagedProgress {
    /// Check the counts of a `step_staged` call that got `staged_len`
    /// bytes of staged input and `output_len` bytes of output. Return
    /// the subcode of the contract violation.
    fn check(&self, staged_len: usize, output_len: usize) -> Result<(), usize> {
        match *self {
            StagedProgress::NeedMore => Ok(()),
            StagedProgress::Done { consumed, written } => {
                if consumed > staged_len || written > output_len {
                    Err(Error::SUBCODE_BYTE_COUNT_CLAIM)
                } else if consumed == 0 {
                    Err(SUBCODE_NO_PROGRESS)
                } else {
                    Ok(())
                }
            }
            StagedProgress::Boundary { consumed, written } => {
                if consumed > staged_len || written > output_len {
                    Err(Error::SUBCODE_BYTE_COUNT_CLAIM)
                } else {
                    Ok(())
                }
            }
        }
    }
}

/// The inner part of a [`UnitCodecBase`]. It knows the format.
///
/// The inner codec does not need to accept any split. The base gives
/// it the units that do not fit into the input or the output one at a
/// time, and gives it the staging buffer for their output.
/// [`UnitCodecBase`] makes it a [`BoundaryAwareCodec`].
pub trait UnitAlignedInner {
    /// Convert whole units from `input` into `output`. This is the fast
    /// path.
    ///
    /// `input` and `output` are not empty. Stop at the first unit that
    /// you cannot convert, and defer its bytes:
    ///
    /// - the unit that does not fit into the rest of `output`,
    /// - the bad bytes,
    /// - or the rest of `input`, if it ends inside a unit.
    ///
    /// If you keep your own partial unit, you do not know where your
    /// units end. When your next output does not fit, defer one byte.
    ///
    /// Rules:
    ///
    /// - You can stop before the end of `input`, also when `output` has
    ///   room. The base then calls `step` again. For example, you can
    ///   check only a part of `input` in one call.
    /// - Do not report 0 for all counts.
    /// - The work of a call is in proportion to `consumed`. Do not scan
    ///   all of `input` for a small output: then the total time
    ///   becomes quadratic.
    /// - You can report bad input with an [`Error`]. Write the output
    ///   from before the error first. The counts of the error are
    ///   exact. As an alternative, defer the bad bytes, and
    ///   report them in `step_staged`.
    /// - If the data of the stream ends in `input`, report
    ///   [`StepProgress::Boundary`], with the end marker in `consumed`.
    ///   Do not defer bytes past an end that you can see: the base
    ///   cannot give such bytes back to the caller after a later
    ///   boundary.
    fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error>;

    /// Convert at most one unit from the start of `staged` into
    /// `output`. This is the slow path.
    ///
    /// `staged` is the staged input. It is not empty. `output` is the
    /// empty staging buffer.
    ///
    /// - [`StagedProgress::NeedMore`]: `staged` is the start of a
    ///   unit, and you cannot decide yet. The base adds a byte, and
    ///   calls again.
    /// - [`StagedProgress::Done`]: you converted the first `consumed`
    ///   bytes, at least 1. The base keeps the rest, and calls again.
    ///   This is how you handle a unit that can be the start of a
    ///   longer unit.
    /// - [`StagedProgress::Boundary`]: the data of the stream ends
    ///   after the first `consumed` bytes, with the end marker in them.
    ///   The base gives the rest back to the caller. When the end is in
    ///   `staged`, report `Boundary`, not `NeedMore` or `Done`. See the
    ///   end with at most one byte after `consumed`: the base cannot
    ///   give older bytes back.
    /// - An [`Error`]: its `consumed` bytes are bad. The bytes after
    ///   them are not part of the error. Its `written` bytes are the
    ///   output from before the error.
    fn step_staged(&mut self, staged: &[u8], output: &mut [u8]) -> Result<StagedProgress, Error>;

    /// End the stream. `partial` is the rest of the staged input: an
    /// incomplete unit, for which `step_staged` reported `NeedMore`. No
    /// more input can complete it. It can be empty. `output` is the
    /// empty staging buffer.
    ///
    /// Convert the partial unit, or fail. Then write the last bytes of
    /// the stream, if the format has them. All output must fit into
    /// `output`. Return the number of bytes written.
    fn end(&mut self, partial: &[u8], output: &mut [u8]) -> Result<usize, Error>;
}

/// The longest UTF-8 character, in bytes.
const MAX_UTF8_CHAR_LEN: usize = 4;

/// The start of some bytes as UTF-8 text. See [`utf8_start`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Utf8Start<'a> {
    /// Whole characters. Empty only if the bytes are empty.
    Text(&'a str),
    /// The bytes are the start of a character. The character is not
    /// complete.
    Incomplete,
    /// The first `n` bytes are not valid UTF-8.
    Invalid(usize),
}

/// The valid UTF-8 text at the start of `bytes`. For an inner codec
/// with UTF-8 input.
///
/// The text has at most `max` bytes, or one character if `max` is
/// smaller. Thus the work is in proportion to `max`.
pub fn utf8_start(bytes: &[u8], max: usize) -> Utf8Start<'_> {
    // With at least `MAX_UTF8_CHAR_LEN` bytes, the piece holds the
    // first character, if it is complete.
    let piece = &bytes[..bytes.len().min(max.max(MAX_UTF8_CHAR_LEN))];
    let Some(chunk) = piece.utf8_chunks().next() else {
        return Utf8Start::Text("");
    };
    if !chunk.valid().is_empty() {
        return Utf8Start::Text(chunk.valid());
    }

    // `invalid` is at the start of `bytes`. A character that is cut
    // off at the end of `bytes` can complete with more input.
    // `from_utf8` reports it with no `error_len`.
    let invalid = chunk.invalid();
    let cut_off = invalid.len() == bytes.len()
        && core::str::from_utf8(invalid).is_err_and(|e| e.error_len().is_none());
    if cut_off {
        Utf8Start::Incomplete
    } else {
        Utf8Start::Invalid(invalid.len())
    }
}

// ----
// Base
// ----

/// The base of a codec with atomic units. It makes a codec of whole
/// units into a [`BoundaryAwareCodec`] that accepts any split.
///
/// - `C`: the inner codec.
/// - `P`: the size of the buffer of the staged input. It must hold the
///   longest input unit.
/// - `S`: the size of the staging buffer. It must hold the largest
///   output of one unit, and the output of [`UnitAlignedInner::end`].
///
/// A codec without an in-band end wraps the base in
/// [`BoundaryAwareCodecAsCodec`](crate::BoundaryAwareCodecAsCodec) to
/// become a [`Codec`](crate::Codec).
///
/// # Invariants
///
/// - The base calls `step` only when the staged input and the staging
///   buffer are empty.
/// - The base calls `step_staged` and `end` only when the
///   staging buffer is empty.
/// - After a call that reported `InputConsumed` or `Done`, the staging
///   buffer is empty.
/// - The phase becomes `Finishing` exactly when the inner codec has
///   ended its stream. After that, the base does not call the
///   inner codec again.
/// - An error moves the stream forward. The base does not undo what
///   the inner codec did: the staged bytes stay.
/// - Between calls, a pending error has staged bytes before it, and the
///   phase is `Open`.
#[derive(Debug, Clone)]
pub struct UnitCodecBase<C, const P: usize, const S: usize> {
    inner: C,
    /// Input bytes that the inner codec cannot convert yet.
    in_staged: Staged<P>,
    /// Bytes that wait for room in `output`.
    out_staged: Staged<S>,
    /// `Open` until the inner codec ends its stream, then `Finishing`
    /// until `finish` reports `Done`.
    phase: FinishPhase,
    /// An error that waits for the staged bytes from before it. Its
    /// counts are not used: the call that reports it sets them.
    pending_error: Option<Error>,
    /// The inner codec reported the end of the data. After it, the
    /// base does not convert input.
    at_boundary: bool,
}

/// The answer of the inner codec in the slow path, checked by
/// [`UnitCodecBase::slow_step`].
struct SlowStep {
    /// The number of bytes to remove from the start of the staged input.
    consumed: usize,
    /// The number of bytes that the inner codec wrote into the staging
    /// buffer.
    written: usize,
    result: SlowResult,
}

/// How the slow path ended.
enum SlowResult {
    /// The staged input needs one more input byte.
    NeedMore,
    /// A unit is converted.
    Converted,
    /// The data of the stream ends after the converted bytes.
    Boundary,
    /// An error of the inner codec, or a contract violation.
    Failed(Error),
}

impl<C: UnitAlignedInner, const P: usize, const S: usize> UnitCodecBase<C, P, S> {
    /// A base around `inner`, with no staged input and no staged
    /// bytes.
    pub const fn new(inner: C) -> Self {
        Self {
            inner,
            in_staged: Staged::new(),
            out_staged: Staged::new(),
            phase: FinishPhase::Open,
            pending_error: None,
            at_boundary: false,
        }
    }

    /// The inner codec.
    pub fn get_ref(&self) -> &C {
        &self.inner
    }

    /// The inner codec, to change its settings or flags.
    ///
    /// Do not convert through it. The state of the base (the staged input,
    /// the staged bytes, the phase) then becomes wrong, and no check
    /// finds it.
    pub fn get_mut(&mut self) -> &mut C {
        &mut self.inner
    }

    /// The inner codec, by value. The staged input and the staged bytes
    /// are lost.
    pub fn into_inner(self) -> C {
        self.inner
    }

    /// The number of bytes of staged input.
    pub fn in_staged_len(&self) -> usize {
        self.in_staged.len()
    }

    /// The number of staged bytes.
    pub fn out_staged_len(&self) -> usize {
        self.out_staged.len()
    }

    /// Keep a contract violation as the pending error. The staged input
    /// is lost.
    fn violation(&mut self, subcode: usize) {
        self.fail(error(ErrorKind::ContractViolation, subcode, 0, 0));
    }

    /// Keep `e` as the pending error. If `e` is a contract violation,
    /// the staged input is lost.
    fn fail(&mut self, e: Error) {
        if e.kind == ErrorKind::ContractViolation {
            self.in_staged.clear();
        }
        self.pending_error = Some(e);
    }

    /// Give the staged input to the inner codec, and check its answer.
    /// The staging buffer must be empty.
    ///
    /// The inner codec writes into the staging buffer, but the base
    /// does not change: the caller applies the counts. A contract
    /// violation has the counts 0.
    fn slow_step(&mut self) -> SlowStep {
        debug_assert!(
            self.out_staged.is_empty(),
            "slow_step: `out_staged` should be empty"
        );
        let staged_len = self.in_staged.len();
        let result = self
            .inner
            .step_staged(self.in_staged.as_slice(), &mut self.out_staged.buf);
        let step = |consumed, written, result| SlowStep {
            consumed,
            written,
            result,
        };
        let violation = |subcode| {
            let e = error(ErrorKind::ContractViolation, subcode, 0, 0);
            step(0, 0, SlowResult::Failed(e))
        };
        match result {
            Ok(progress) => {
                if let Err(subcode) = progress.check(staged_len, S) {
                    return violation(subcode);
                }
                match progress {
                    StagedProgress::NeedMore => step(0, 0, SlowResult::NeedMore),
                    StagedProgress::Done { consumed, written } => {
                        step(consumed, written, SlowResult::Converted)
                    }
                    StagedProgress::Boundary { consumed, written } => {
                        step(consumed, written, SlowResult::Boundary)
                    }
                }
            }
            Err(e) => match e.validated(staged_len, S) {
                Ok(e) => step(e.consumed, e.written, SlowResult::Failed(e)),
                Err(violation) => step(0, 0, SlowResult::Failed(violation)),
            },
        }
    }

    /// Write the staged bytes into `output`. Then report a pending
    /// error, with 0 consumed bytes.
    fn write_pending(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        let DrainProgress::Done { written } = self.out_staged.drain(output) else {
            return Ok(DrainProgress::OutputFilled);
        };
        if let Some(e) = self.pending_error.take() {
            return Err(Error {
                consumed: 0,
                written,
                ..e
            });
        }
        Ok(DrainProgress::Done { written })
    }

    /// Give the rest of the staged input to the inner codec, and end the
    /// stream of the inner codec into the staging buffer. The staging
    /// buffer must be empty.
    ///
    /// The staged input is consumed, also after an error: no more input
    /// can complete it. On success, the phase becomes `Finishing`.
    /// After an error, the output from before the error is staged, the
    /// error is pending, and the phase stays `Open`. The next `finish`
    /// call tries again with no staged input.
    fn end_inner_stream(&mut self) {
        debug_assert!(
            self.out_staged.is_empty(),
            "end_inner_stream: `out_staged` should be empty"
        );
        let partial_len = self.in_staged.len();
        let result = self
            .inner
            .end(self.in_staged.as_slice(), &mut self.out_staged.buf);
        self.in_staged.clear();
        match result {
            Ok(written) if written > S => self.violation(Error::SUBCODE_BYTE_COUNT_CLAIM),
            Ok(written) => {
                self.out_staged.commit(written);
                self.phase.start_finish();
            }
            Err(e) => match e.validated(partial_len, S) {
                Ok(e) => {
                    self.out_staged.commit(e.written);
                    self.fail(e);
                }
                Err(violation) => self.fail(violation),
            },
        }
    }
}

impl<C: UnitAlignedInner, const P: usize, const S: usize> DrainCodec for UnitCodecBase<C, P, S> {
    /// Write the staged bytes. Then report a pending error.
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.phase.check_open()?;
        self.write_pending(output)
    }

    /// End the stream.
    ///
    /// 1. Without a boundary: convert without input. This writes the
    ///    staged bytes, reports a pending error, and converts the staged
    ///    input until it is empty or the inner codec needs more bytes.
    /// 2. Write the staged bytes. After a boundary, the output from
    ///    before the end can still wait.
    /// 3. End the stream of the inner codec into the staging buffer. An
    ///    error becomes the pending error.
    /// 4. Write the staged bytes. Then report a pending error.
    ///
    /// The phase becomes `Finishing` exactly when the inner codec has
    /// ended its stream. Before that, steps 1 and 2 or an error in step
    /// 3 can end the call, and the base stays open, as after `flush`.
    /// After that, `finish` only writes the staged bytes.
    ///
    /// When `output` becomes full, the staged bytes stay for the next
    /// call.
    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        if self.phase.is_finished() {
            return Ok(DrainProgress::Done { written: 0 });
        }

        let mut written = 0;
        if self.phase.is_open() && !self.at_boundary {
            match self.process_bounded(&[], output)? {
                BoundaryAwareProgress::OutputFilled { .. } => {
                    return Ok(DrainProgress::OutputFilled);
                }
                BoundaryAwareProgress::InputConsumed { written: w }
                | BoundaryAwareProgress::Boundary { written: w, .. } => written = w,
            }
        }

        // At most two passes: after `end_inner_stream`, the phase is
        // `Finishing`, or an error is pending.
        loop {
            match self.write_pending(&mut output[written..]) {
                Ok(DrainProgress::Done { written: drained }) => written += drained,
                Ok(DrainProgress::OutputFilled) => return Ok(DrainProgress::OutputFilled),
                Err(e) => {
                    return Err(Error {
                        written: written + e.written,
                        ..e
                    });
                }
            }
            if !self.phase.is_open() {
                self.phase.finish_done();
                return Ok(DrainProgress::Done { written });
            }
            self.end_inner_stream();
        }
    }
}

impl<C: UnitAlignedInner, const P: usize, const S: usize> BoundaryAwareCodec
    for UnitCodecBase<C, P, S>
{
    /// Convert `input` into `output`.
    ///
    /// The call runs a loop. Each pass of the loop:
    ///
    /// 1. Write the staged bytes. Then report a pending error.
    /// 2. If there is staged input, convert one unit of it into the
    ///    staging buffer. If the staged input needs more bytes, add the
    ///    next input byte.
    /// 3. Otherwise, convert the input into the output. Keep the
    ///    deferred bytes as staged input.
    ///
    /// The call ends when `output` is full, when all of `input` is
    /// consumed, at the end of the data, or on an error.
    ///
    /// After the call, the base can keep bytes for the next calls: the
    /// staged input, and the staged bytes that did not fit into
    /// `output`.
    ///
    /// After a boundary, a call reports `ContractViolation` with
    /// [`Error::SUBCODE_AFTER_BOUNDARY`].
    fn process_bounded(
        &mut self,
        input: &[u8],
        output: &mut [u8],
    ) -> Result<BoundaryAwareProgress, Error> {
        self.phase.check_open()?;
        if self.at_boundary {
            return Err(error(
                ErrorKind::ContractViolation,
                Error::SUBCODE_AFTER_BOUNDARY,
                0,
                0,
            ));
        }
        let mut in_pos = 0;
        let mut out_pos = 0;
        // The slow path can take bytes from `input` that come after bad
        // bytes or after the end of the data. The base gives them back to
        // the caller.
        let mut max_give_back_this_call = 0;
        loop {
            //
            // Write the staged bytes, then report a pending error
            //
            if !self.out_staged.is_empty() || self.pending_error.is_some() {
                match self.write_pending(&mut output[out_pos..]) {
                    Ok(DrainProgress::Done { written }) => out_pos += written,
                    Ok(DrainProgress::OutputFilled) => {
                        return Ok(BoundaryAwareProgress::OutputFilled { consumed: in_pos });
                    }
                    Err(e) => {
                        return Err(Error {
                            consumed: in_pos,
                            written: out_pos + e.written,
                            ..e
                        });
                    }
                }
            }

            //
            // Slow path: convert the staged input
            //
            if !self.in_staged.is_empty() {
                let step = self.slow_step();
                self.in_staged.drop_front(step.consumed);
                self.out_staged.commit(step.written);
                max_give_back_this_call = max_give_back_this_call.min(self.in_staged.len());
                match step.result {
                    SlowResult::NeedMore => {
                        if self.in_staged.len() == P {
                            self.violation(SUBCODE_UNIT_TOO_LONG);
                            continue;
                        }
                    }
                    SlowResult::Converted => continue,
                    SlowResult::Boundary => {
                        // The staged input now holds the bytes after the
                        // end. By the rule for boundaries, all of them came
                        // from this call: give them back. If not, the inner
                        // codec broke the rule.
                        if self.in_staged.len() > max_give_back_this_call {
                            self.violation(SUBCODE_DEFERRED_PAST_BOUNDARY);
                            continue;
                        }
                        self.in_staged.drop_back(max_give_back_this_call);
                        in_pos -= max_give_back_this_call;
                        self.at_boundary = true;
                        return Ok(BoundaryAwareProgress::Boundary {
                            consumed: in_pos,
                            written: out_pos,
                        });
                    }
                    SlowResult::Failed(e) => {
                        // The top of the loop reports the error, after
                        // the staged output from before it. The bytes
                        // after the error that came from `input` go back
                        // to the caller. A contract violation clears the
                        // staged input: then nothing goes back.
                        self.fail(e);
                        max_give_back_this_call = max_give_back_this_call.min(self.in_staged.len());
                        self.in_staged.drop_back(max_give_back_this_call);
                        in_pos -= max_give_back_this_call;
                        max_give_back_this_call = 0;
                        continue;
                    }
                }
            }

            //
            // Take more input
            //
            if in_pos == input.len() {
                return Ok(BoundaryAwareProgress::InputConsumed { written: out_pos });
            }
            if !self.in_staged.is_empty() {
                // The slow path needs one more byte.
                self.in_staged.push(input[in_pos]);
                in_pos += 1;
                max_give_back_this_call += 1;
                continue;
            }
            // `step` needs room for its output.
            if out_pos == output.len() {
                return Ok(BoundaryAwareProgress::OutputFilled { consumed: in_pos });
            }

            //
            // Fast path: convert the input into the output
            //
            let rest = &input[in_pos..];
            let room = output.len() - out_pos;
            match self.inner.step(rest, &mut output[out_pos..]) {
                Ok(progress) => {
                    if let Err(subcode) = progress.check(rest.len(), room, P) {
                        self.violation(subcode);
                        continue;
                    }
                    match progress {
                        StepProgress::Converted {
                            consumed,
                            written,
                            deferred,
                        } => {
                            in_pos += consumed;
                            out_pos += written;
                            if deferred > 0 {
                                self.in_staged.copy_from(&input[in_pos..in_pos + deferred]);
                                in_pos += deferred;
                                max_give_back_this_call = deferred;
                            }
                        }
                        StepProgress::Boundary { consumed, written } => {
                            self.at_boundary = true;
                            return Ok(BoundaryAwareProgress::Boundary {
                                consumed: in_pos + consumed,
                                written: out_pos + written,
                            });
                        }
                    }
                }
                Err(e) => match e.validated(rest.len(), room) {
                    Ok(e) => {
                        in_pos += e.consumed;
                        out_pos += e.written;
                        self.fail(e);
                    }
                    Err(violation) => self.fail(violation),
                },
            }

            // The loop ends:
            // - The staged output is eventually written.
            // - The staged input is eventually converted by the slow path.
            // - The fast path makes progress if `step` makes progress. It
            //   must: otherwise the base reports `SUBCODE_NO_PROGRESS`.
        }
    }
}

crate::forward_boundary_aware!(
    [C: UnitAlignedInner, const P: usize, const S: usize] UnitCodecBase<C, P, S>
);

#[cfg(test)]
mod tests {
    use super::{
        error, utf8_start, StagedProgress, StepProgress, UnitAlignedInner, UnitCodecBase,
        Utf8Start, SUBCODE_DEFERRED_PAST_BOUNDARY, SUBCODE_NO_PROGRESS, SUBCODE_UNIT_TOO_LONG,
    };
    use crate::test_support::{Collected, DotGroupEnc, DotGroupEncInner};
    use crate::{
        BoundaryAwareCodec, BoundaryAwareProgress, Codec, DrainCodec, DrainProgress, Error,
        ErrorKind, Progress,
    };

    /// How a [`FailingDotGroupEnc`] fails.
    #[derive(Clone, Copy)]
    enum Failure {
        /// This byte is invalid input. The bytes of its group before it
        /// are also invalid, but they are a separate error. `step` defers
        /// the bytes up to the byte.
        InvalidAt(u8),
        /// As [`Failure::InvalidAt`], but the bytes of the group before
        /// the byte and the byte are one error.
        InvalidGroupAt(u8),
        /// The group with this byte fails. The error counts the group as
        /// consumed, and counts the output before it.
        StepFailsAt(u8),
        /// The group with this byte is written, then it fails. `step`
        /// defers the group, so that the error comes after
        /// staged bytes.
        WritesThenFailsAt(u8),
        /// `end` fails if there is a partial unit.
        EndFailsOnPartial,
        /// `step` and `step_staged` report more bytes than they
        /// got. `step` does it only for input of a group or more.
        Overclaims,
        /// `step` converts nothing, and `step_staged` reports
        /// `Done` with 0 bytes. `step` does it only for input of a group
        /// or more.
        StopsEarly,
        /// `end` reports more bytes than its output holds.
        EndOverclaims,
        /// `step` defers all input, and
        /// `step_staged` always needs more bytes.
        NeverComplete,
    }

    /// A [`FailingDotGroupEnc`] in a base with the buffer sizes of
    /// [`DotGroupEnc`].
    type FailingBase =
        UnitCodecBase<FailingDotGroupEnc, { DotGroupEnc::IN_GROUP_LEN }, { DotGroupEnc::END_LEN }>;

    /// The length of an input group of [`DotGroupEnc`].
    const GROUP: usize = DotGroupEnc::IN_GROUP_LEN;

    /// A [`DotGroupEnc`] inner codec that fails as `failure` tells. In all
    /// other cases, it does what `inner` does.
    struct FailingDotGroupEnc {
        inner: DotGroupEncInner,
        failure: Failure,
    }

    impl FailingDotGroupEnc {
        /// The subcode of the errors of [`Failure::InvalidAt`] and
        /// [`Failure::InvalidGroupAt`].
        const SUBCODE_INVALID: usize = 1;
        /// The subcode of the errors of [`Failure::StepFailsAt`] and
        /// [`Failure::WritesThenFailsAt`].
        const SUBCODE_STEP: usize = 2;
        /// The subcode of the error of [`Failure::EndFailsOnPartial`].
        const SUBCODE_END: usize = 3;

        /// A base around a new `FailingDotGroupEnc`.
        fn base(failure: Failure) -> FailingBase {
            UnitCodecBase::new(Self {
                inner: DotGroupEncInner,
                failure,
            })
        }

        fn invalid(consumed: usize) -> Error {
            error(ErrorKind::CorruptStream, Self::SUBCODE_INVALID, consumed, 0)
        }
    }

    impl UnitAlignedInner for FailingDotGroupEnc {
        fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error> {
            match self.failure {
                Failure::InvalidAt(marker)
                | Failure::InvalidGroupAt(marker)
                | Failure::StepFailsAt(marker)
                | Failure::WritesThenFailsAt(marker) => {
                    let Some(pos) = input.iter().position(|&b| b == marker) else {
                        return self.inner.step(input, output);
                    };
                    let start = pos / GROUP * GROUP;
                    let before = self.inner.step(&input[..start], output)?;
                    let StepProgress::Converted {
                        consumed, written, ..
                    } = before
                    else {
                        return Ok(before);
                    };
                    if consumed < start {
                        return Ok(before);
                    }
                    match self.failure {
                        Failure::InvalidAt(_) | Failure::InvalidGroupAt(_) => {
                            Ok(StepProgress::Converted {
                                consumed: start,
                                written,
                                deferred: pos + 1 - start,
                            })
                        }
                        // The group is not complete yet.
                        Failure::StepFailsAt(_) if input.len() - start < GROUP => {
                            Ok(StepProgress::Converted {
                                consumed: start,
                                written,
                                deferred: input.len() - start,
                            })
                        }
                        Failure::StepFailsAt(_) => Err(error(
                            ErrorKind::CorruptStream,
                            Self::SUBCODE_STEP,
                            start + GROUP,
                            written,
                        )),
                        Failure::WritesThenFailsAt(_) => Ok(StepProgress::Converted {
                            consumed: start,
                            written,
                            deferred: GROUP.min(input.len() - start),
                        }),
                        Failure::EndFailsOnPartial
                        | Failure::Overclaims
                        | Failure::StopsEarly
                        | Failure::EndOverclaims
                        | Failure::NeverComplete => unreachable!(),
                    }
                }
                Failure::Overclaims if input.len() >= GROUP => Ok(StepProgress::Converted {
                    consumed: 0,
                    written: output.len() + 1,
                    deferred: 0,
                }),
                Failure::StopsEarly if input.len() >= GROUP => Ok(StepProgress::Converted {
                    consumed: 0,
                    written: 0,
                    deferred: 0,
                }),
                Failure::NeverComplete => Ok(StepProgress::Converted {
                    consumed: 0,
                    written: 0,
                    deferred: input.len(),
                }),
                Failure::Overclaims
                | Failure::StopsEarly
                | Failure::EndFailsOnPartial
                | Failure::EndOverclaims => self.inner.step(input, output),
            }
        }

        fn step_staged(
            &mut self,
            staged: &[u8],
            output: &mut [u8],
        ) -> Result<StagedProgress, Error> {
            match self.failure {
                Failure::InvalidAt(marker) => match staged.iter().position(|&b| b == marker) {
                    Some(0) => Err(Self::invalid(1)),
                    Some(pos) => Err(Self::invalid(pos)),
                    None => self.inner.step_staged(staged, output),
                },
                Failure::InvalidGroupAt(marker) => match staged.iter().position(|&b| b == marker) {
                    Some(pos) => Err(Self::invalid(pos + 1)),
                    None => self.inner.step_staged(staged, output),
                },
                Failure::StepFailsAt(marker) | Failure::WritesThenFailsAt(marker)
                    if staged.len() >= GROUP && staged[..GROUP].contains(&marker) =>
                {
                    let written = match self.failure {
                        Failure::WritesThenFailsAt(_) => {
                            match self.inner.step_staged(staged, output)? {
                                StagedProgress::Done { written, .. } => written,
                                StagedProgress::NeedMore | StagedProgress::Boundary { .. } => {
                                    unreachable!()
                                }
                            }
                        }
                        Failure::StepFailsAt(_)
                        | Failure::InvalidAt(_)
                        | Failure::InvalidGroupAt(_)
                        | Failure::EndFailsOnPartial
                        | Failure::Overclaims
                        | Failure::StopsEarly
                        | Failure::EndOverclaims
                        | Failure::NeverComplete => 0,
                    };
                    Err(error(
                        ErrorKind::CorruptStream,
                        Self::SUBCODE_STEP,
                        GROUP,
                        written,
                    ))
                }
                Failure::Overclaims if staged.len() >= GROUP => Ok(StagedProgress::Done {
                    consumed: staged.len() + 1,
                    written: 0,
                }),
                Failure::StopsEarly if staged.len() >= GROUP => Ok(StagedProgress::Done {
                    consumed: 0,
                    written: 0,
                }),
                Failure::NeverComplete => Ok(StagedProgress::NeedMore),
                Failure::StepFailsAt(_)
                | Failure::WritesThenFailsAt(_)
                | Failure::Overclaims
                | Failure::StopsEarly
                | Failure::EndFailsOnPartial
                | Failure::EndOverclaims => self.inner.step_staged(staged, output),
            }
        }

        fn end(&mut self, partial: &[u8], output: &mut [u8]) -> Result<usize, Error> {
            match self.failure {
                Failure::EndFailsOnPartial if !partial.is_empty() => {
                    Err(error(ErrorKind::CorruptStream, Self::SUBCODE_END, 0, 0))
                }
                Failure::EndOverclaims => Ok(output.len() + 1),
                Failure::EndFailsOnPartial
                | Failure::InvalidAt(_)
                | Failure::InvalidGroupAt(_)
                | Failure::StepFailsAt(_)
                | Failure::WritesThenFailsAt(_)
                | Failure::Overclaims
                | Failure::StopsEarly
                | Failure::NeverComplete => self.inner.end(partial, output),
            }
        }
    }

    /// An inner codec with a unit that can be the start of a longer
    /// unit, as a lone surrogate in JSON. Each unit becomes `W` bytes:
    ///
    /// - `HL` becomes `*`.
    /// - `H` without `L` after it becomes `?`.
    /// - `!` is invalid. `step` defers it.
    /// - `.` is the end marker. It ends the data, and is consumed.
    /// - `|` only shows the end. It ends the data, and is not consumed.
    /// - Other bytes stay the same.
    ///
    /// For example, with `W` = 2, `aHL` becomes `aa**`.
    struct PairEnc<const W: usize>;

    /// The longest input unit: `HL`.
    const PAIR_LEN: usize = 2;

    /// The subcode of the error for `!`.
    const PAIR_SUBCODE_INVALID: usize = 1;

    type PairBase<const W: usize> = UnitCodecBase<PairEnc<W>, PAIR_LEN, W>;

    /// The unit at the start of some bytes of [`PairEnc`].
    enum PairUnit {
        /// The length and the output byte of the unit.
        Out(usize, u8),
        /// More bytes can change the unit.
        Incomplete,
        /// The end of the data. The length of the end marker: 1 for
        /// `.`, 0 for `|`.
        End(usize),
    }

    impl<const W: usize> PairEnc<W> {
        fn base() -> PairBase<W> {
            UnitCodecBase::new(PairEnc)
        }

        /// The length of the end marker if `byte` ends the data.
        fn end_len(byte: u8) -> Option<usize> {
            match byte {
                b'.' => Some(1),
                b'|' => Some(0),
                _ => None,
            }
        }

        /// Classify the unit at the start of `bytes`. `bytes` is not
        /// empty.
        fn classify(bytes: &[u8], at_end: bool) -> Result<PairUnit, Error> {
            if let Some(len) = Self::end_len(bytes[0]) {
                return Ok(PairUnit::End(len));
            }
            match bytes[0] {
                b'!' => Err(error(ErrorKind::CorruptStream, PAIR_SUBCODE_INVALID, 1, 0)),
                b'H' => match bytes.get(1) {
                    Some(b'L') => Ok(PairUnit::Out(2, b'*')),
                    Some(_) => Ok(PairUnit::Out(1, b'?')),
                    None if at_end => Ok(PairUnit::Out(1, b'?')),
                    None => Ok(PairUnit::Incomplete),
                },
                other => Ok(PairUnit::Out(1, other)),
            }
        }
    }

    impl<const W: usize> UnitAlignedInner for PairEnc<W> {
        fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error> {
            let mut consumed = 0;
            let mut written = 0;
            while consumed < input.len() {
                let defer = move |deferred| StepProgress::Converted {
                    consumed,
                    written,
                    deferred,
                };
                match Self::classify(&input[consumed..], false) {
                    Ok(PairUnit::Out(len, out)) => {
                        if output.len() - written < W {
                            return Ok(defer(len));
                        }
                        output[written..written + W].fill(out);
                        consumed += len;
                        written += W;
                    }
                    Ok(PairUnit::Incomplete) => return Ok(defer(input.len() - consumed)),
                    Ok(PairUnit::End(len)) => {
                        return Ok(StepProgress::Boundary {
                            consumed: consumed + len,
                            written,
                        });
                    }
                    Err(_) => return Ok(defer(1)),
                }
            }
            Ok(StepProgress::Converted {
                consumed,
                written,
                deferred: 0,
            })
        }

        /// Convert one unit. If the end follows it, report the unit and
        /// the end in one result.
        fn step_staged(
            &mut self,
            staged: &[u8],
            output: &mut [u8],
        ) -> Result<StagedProgress, Error> {
            match Self::classify(staged, false)? {
                PairUnit::Out(consumed, out) => {
                    output[..W].fill(out);
                    if let Some(len) = staged.get(consumed).copied().and_then(Self::end_len) {
                        return Ok(StagedProgress::Boundary {
                            consumed: consumed + len,
                            written: W,
                        });
                    }
                    Ok(StagedProgress::Done {
                        consumed,
                        written: W,
                    })
                }
                PairUnit::Incomplete => Ok(StagedProgress::NeedMore),
                PairUnit::End(len) => Ok(StagedProgress::Boundary {
                    consumed: len,
                    written: 0,
                }),
            }
        }

        /// The partial unit is a lone `H`, or empty: the base gives
        /// only the bytes for which the slow path needs more.
        fn end(&mut self, partial: &[u8], output: &mut [u8]) -> Result<usize, Error> {
            if partial.is_empty() {
                return Ok(0);
            }
            assert_eq!(partial, b"H", "`end` must get only a lone `H`");
            output[..W].fill(b'?');
            Ok(W)
        }
    }

    /// An inner codec that breaks the rule for boundaries. `step` defers
    /// up to 2 bytes. `step_staged` needs 2 bytes, and then reports the
    /// end before them.
    struct LateEnd;

    impl UnitAlignedInner for LateEnd {
        fn step(&mut self, input: &[u8], _output: &mut [u8]) -> Result<StepProgress, Error> {
            Ok(StepProgress::Converted {
                consumed: 0,
                written: 0,
                deferred: input.len().min(2),
            })
        }

        fn step_staged(
            &mut self,
            staged: &[u8],
            _output: &mut [u8],
        ) -> Result<StagedProgress, Error> {
            if staged.len() < 2 {
                return Ok(StagedProgress::NeedMore);
            }
            Ok(StagedProgress::Boundary {
                consumed: 0,
                written: 0,
            })
        }

        fn end(&mut self, _partial: &[u8], _output: &mut [u8]) -> Result<usize, Error> {
            Ok(0)
        }
    }

    /// An inner codec with UTF-8 input. Each character becomes the same
    /// character and a `.`. For example, `aü` becomes `a.ü.`. Invalid
    /// UTF-8 is an error.
    struct DotCharEnc;

    /// The longest UTF-8 character, in bytes.
    const MAX_CHAR_LEN: usize = 4;
    /// The longest output unit: a character and a `.`.
    const MAX_DOT_CHAR_LEN: usize = MAX_CHAR_LEN + 1;

    type DotCharBase = UnitCodecBase<DotCharEnc, MAX_CHAR_LEN, MAX_DOT_CHAR_LEN>;

    impl DotCharEnc {
        /// The subcode of the error for invalid UTF-8.
        const SUBCODE_INVALID_UTF8: usize = 1;

        fn base() -> DotCharBase {
            UnitCodecBase::new(Self)
        }

        fn invalid(consumed: usize) -> Error {
            error(
                ErrorKind::CorruptStream,
                Self::SUBCODE_INVALID_UTF8,
                consumed,
                0,
            )
        }

        /// Convert the characters of `text` into `output`, while they
        /// fit. Return the counts and the length of the character that
        /// does not fit.
        fn convert(text: &str, output: &mut [u8]) -> StepProgress {
            let mut written = 0;
            for (consumed, c) in text.char_indices() {
                let len = c.len_utf8();
                if output.len() - written < len + 1 {
                    return StepProgress::Converted {
                        consumed,
                        written,
                        deferred: len,
                    };
                }
                c.encode_utf8(&mut output[written..]);
                output[written + len] = b'.';
                written += len + 1;
            }
            StepProgress::Converted {
                consumed: text.len(),
                written,
                deferred: 0,
            }
        }
    }

    impl UnitAlignedInner for DotCharEnc {
        fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error> {
            match utf8_start(input, output.len()) {
                Utf8Start::Text(text) => Ok(Self::convert(text, output)),
                Utf8Start::Incomplete => Ok(StepProgress::Converted {
                    consumed: 0,
                    written: 0,
                    deferred: input.len(),
                }),
                Utf8Start::Invalid(n) => Err(Self::invalid(n)),
            }
        }

        fn step_staged(
            &mut self,
            staged: &[u8],
            output: &mut [u8],
        ) -> Result<StagedProgress, Error> {
            match utf8_start(staged, MAX_CHAR_LEN) {
                Utf8Start::Text(text) => {
                    let first = text.chars().next().map_or(0, char::len_utf8);
                    let StepProgress::Converted {
                        consumed, written, ..
                    } = Self::convert(&text[..first], output)
                    else {
                        unreachable!()
                    };
                    Ok(StagedProgress::Done { consumed, written })
                }
                Utf8Start::Incomplete => Ok(StagedProgress::NeedMore),
                Utf8Start::Invalid(n) => Err(Self::invalid(n)),
            }
        }

        /// Ignore a cut-off character at the end.
        fn end(&mut self, _partial: &[u8], _output: &mut [u8]) -> Result<usize, Error> {
            Ok(0)
        }
    }

    /// Convert `input` with `base`. Give the input in chunks of
    /// `in_chunk` bytes, and an output of `out_chunk` bytes to each
    /// call. After an error, continue after the consumed bytes. After a
    /// boundary, stop giving input, and finish.
    ///
    /// Return the output and the errors. Each error is two bytes: the
    /// position of the error in `input`, and the subcode. A boundary is
    /// recorded as an error with the subcode [`BOUNDARY`]. Positions
    /// and subcodes must be below 256.
    fn convert_split<C: UnitAlignedInner, const P: usize, const S: usize>(
        mut base: UnitCodecBase<C, P, S>,
        input: &[u8],
        in_chunk: usize,
        out_chunk: usize,
    ) -> (Collected, Collected) {
        let mut collected = Collected::new();
        let mut errors = Collected::new();
        let record = |errors: &mut Collected, position: usize, e: Error| {
            assert_eq!(e.kind, ErrorKind::CorruptStream);
            errors.extend_from_slice(&[position as u8, e.codec_subcode as u8]);
        };
        let mut out = [0u8; 16];
        let out = &mut out[..out_chunk];
        let mut offset = 0;
        'input: for chunk in input.chunks(in_chunk) {
            let mut pos = 0;
            loop {
                match base.process_bounded(&chunk[pos..], out) {
                    Ok(BoundaryAwareProgress::InputConsumed { written }) => {
                        collected.extend_from_slice(&out[..written]);
                        break;
                    }
                    Ok(BoundaryAwareProgress::Boundary { consumed, written }) => {
                        collected.extend_from_slice(&out[..written]);
                        let position = offset + pos + consumed;
                        errors.extend_from_slice(&[position as u8, BOUNDARY as u8]);
                        break 'input;
                    }
                    Ok(BoundaryAwareProgress::OutputFilled { consumed }) => {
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
            match base.finish(out) {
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

    /// Check that [`convert_split`] gives `expected` and
    /// `expected_errors` for each split. Each error is a position in
    /// `input` and a subcode. `new_base` makes a new base for each
    /// split.
    /// The subcode that [`convert_split`] records for a boundary.
    const BOUNDARY: usize = 0xFF;

    fn check_any_split<C: UnitAlignedInner, const P: usize, const S: usize>(
        new_base: impl Fn() -> UnitCodecBase<C, P, S>,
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
                let (collected, errors) = convert_split(new_base(), input, in_chunk, out_chunk);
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

    // ----
    // Any split
    // ----

    #[test]
    fn output_does_not_depend_on_the_splits() {
        // The 1-byte outputs also make `finish` write its 5 bytes over
        // several calls.
        check_any_split(
            || UnitCodecBase::<_, GROUP, { DotGroupEnc::END_LEN }>::new(DotGroupEncInner),
            b"Hello, World!",
            b"Hel.lo,. Wo.rld.!__.$",
            &[],
        );
    }

    #[test]
    fn step_error_does_not_depend_on_the_splits() {
        // The group "g#h" fails, and is consumed.
        check_any_split(
            || FailingDotGroupEnc::base(Failure::StepFailsAt(b'#')),
            b"abcdefg#hi",
            b"abc.def.i__.$",
            &[(9, FailingDotGroupEnc::SUBCODE_STEP)],
        );
    }

    #[test]
    fn error_after_output_does_not_depend_on_the_splits() {
        // The group "g#h" is written, then fails.
        check_any_split(
            || FailingDotGroupEnc::base(Failure::WritesThenFailsAt(b'#')),
            b"abcdefg#hi",
            b"abc.def.g#h.i__.$",
            &[(9, FailingDotGroupEnc::SUBCODE_STEP)],
        );
    }

    #[test]
    fn invalid_input_does_not_depend_on_the_splits() {
        // "!" breaks the group "g": first "g" is invalid, then "!".
        check_any_split(
            || FailingDotGroupEnc::base(Failure::InvalidAt(b'!')),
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
        check_any_split(
            || FailingDotGroupEnc::base(Failure::EndFailsOnPartial),
            b"abcdefg",
            b"abc.def.$",
            &[(7, FailingDotGroupEnc::SUBCODE_END)],
        );
    }

    #[test]
    fn prefix_units_do_not_depend_on_the_splits() {
        // "HH" is a lone "H", then "H" as the start of the next unit.
        // "H!" is a lone "H", then the invalid "!". The last "H" is a
        // lone "H" at the end of the stream.
        check_any_split(
            PairEnc::<1>::base,
            b"aHLbHHLH!cH",
            b"a*b?*?c?",
            &[(9, PAIR_SUBCODE_INVALID)],
        );
    }

    #[test]
    fn many_prefix_units_do_not_depend_on_the_splits() {
        check_any_split(PairEnc::<1>::base, b"HHHHHL", b"????*", &[]);
    }

    #[test]
    fn wide_prefix_units_do_not_depend_on_the_splits() {
        // Each unit becomes 2 bytes. A 1-byte output then takes only a
        // part of the staged unit.
        check_any_split(
            PairEnc::<2>::base,
            b"aHLbHHLH!cH",
            b"aa**bb??**??cc??",
            &[(9, PAIR_SUBCODE_INVALID)],
        );
        check_any_split(PairEnc::<2>::base, b"HHHHHL", b"????????**", &[]);
    }

    #[test]
    fn finish_converts_the_staged_input_before_the_end() {
        // "HX" is a lone "H", then "X". The 1-byte output takes only
        // "?" of "??", so "X" stays as staged input. `finish` must
        // convert "X" itself, and give `end` only what is left.
        let mut base = PairEnc::<2>::base();
        let mut out = [0u8; 8];
        let progress = base.process_bounded(b"H", &mut out).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::InputConsumed { written: 0 }
        );
        let progress = base.process_bounded(b"X", &mut out[..1]).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::OutputFilled { consumed: 1 }
        );
        assert_eq!(&out[..1], b"?");
        assert_eq!(base.in_staged_len(), 1);

        let progress = base.finish(&mut out).unwrap();
        assert_eq!(progress, DrainProgress::Done { written: 3 });
        assert_eq!(&out[..3], b"?XX");
    }

    // ----
    // Boundary
    // ----

    #[test]
    fn boundaries_do_not_depend_on_the_splits() {
        // "." is the end marker: it is consumed.
        check_any_split(PairEnc::<1>::base, b"aH.x", b"a?", &[(3, BOUNDARY)]);
        check_any_split(PairEnc::<1>::base, b"aHL.HL", b"a*", &[(4, BOUNDARY)]);
        check_any_split(PairEnc::<1>::base, b"H.", b"?", &[(2, BOUNDARY)]);
        check_any_split(PairEnc::<1>::base, b".a", b"", &[(1, BOUNDARY)]);
        check_any_split(PairEnc::<2>::base, b"aH.x", b"aa??", &[(3, BOUNDARY)]);
        check_any_split(PairEnc::<2>::base, b"aHL.HL", b"aa**", &[(4, BOUNDARY)]);
        // "|" only shows the end: it is not consumed.
        check_any_split(PairEnc::<1>::base, b"aH|x", b"a?", &[(2, BOUNDARY)]);
        check_any_split(PairEnc::<1>::base, b"H|", b"?", &[(1, BOUNDARY)]);
        check_any_split(PairEnc::<1>::base, b"|a", b"", &[(0, BOUNDARY)]);
        check_any_split(PairEnc::<2>::base, b"aH|x", b"aa??", &[(2, BOUNDARY)]);
    }

    #[test]
    fn boundary_from_the_slow_path_leaves_the_staged_output_for_finish() {
        // "H" waits for the next byte. The next byte makes it a lone
        // "H", and ends the data. "." is consumed. "|" goes back to the
        // caller. The output "??" waits for `finish`.
        for (input, consumed) in [(b".x", 1), (b"|x", 0)] {
            let mut base = PairEnc::<2>::base();
            let mut out = [0u8; 8];
            let progress = base.process_bounded(b"H", &mut out).unwrap();
            assert_eq!(
                progress,
                BoundaryAwareProgress::InputConsumed { written: 0 }
            );
            let progress = base.process_bounded(input, &mut out).unwrap();
            assert_eq!(
                progress,
                BoundaryAwareProgress::Boundary {
                    consumed,
                    written: 0
                }
            );
            assert_eq!(base.in_staged_len(), 0);
            assert_eq!(base.out_staged_len(), 2);

            assert_eq!(base.finish(&mut out[..1]), Ok(DrainProgress::OutputFilled));
            assert_eq!(&out[..1], b"?");
            assert_eq!(
                base.finish(&mut out),
                Ok(DrainProgress::Done { written: 1 })
            );
            assert_eq!(&out[..1], b"?");
        }
    }

    #[test]
    fn process_after_a_boundary_is_a_violation() {
        let mut base = PairEnc::<1>::base();
        let mut out = [0u8; 8];
        let progress = base.process_bounded(b"a.b", &mut out).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::Boundary {
                consumed: 2,
                written: 1
            }
        );
        assert_eq!(
            base.process_bounded(b"b", &mut out),
            Err(violation(Error::SUBCODE_AFTER_BOUNDARY, 0))
        );
        assert_eq!(base.flush(&mut out), Ok(DrainProgress::Done { written: 0 }));
        assert_eq!(
            base.finish(&mut out),
            Ok(DrainProgress::Done { written: 0 })
        );
    }

    #[test]
    fn rejects_bytes_deferred_past_a_boundary() {
        // "a" is staged by the first call. The end comes before it, but
        // the base cannot give "a" back.
        let mut base = UnitCodecBase::<LateEnd, 2, 1>::new(LateEnd);
        let mut out = [0u8; 8];
        let progress = base.process_bounded(b"a", &mut out).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::InputConsumed { written: 0 }
        );
        assert_eq!(
            base.process_bounded(b"b", &mut out),
            Err(violation(SUBCODE_DEFERRED_PAST_BOUNDARY, 1))
        );
        assert_eq!(base.in_staged_len(), 0);
    }

    // ----
    // flush and finish
    // ----

    #[test]
    fn flush_writes_the_staged_bytes() {
        // A 1-byte output takes only "a" of "abc.". The base stages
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
    fn output_filled_can_take_a_unit_that_does_not_fit() {
        // The 4-byte output takes "abc.". `step` defers "def", and the
        // base converts it into the staging buffer. Thus the call
        // consumes "def", and `flush` writes "def.".
        let mut enc = DotGroupEnc::new();
        let mut out = [0u8; 4];
        let progress = enc.process(b"abcdef", &mut out).unwrap();
        assert_eq!(progress, Progress::OutputFilled { consumed: 6 });
        assert_eq!(&out, b"abc.");

        assert_eq!(enc.flush(&mut out), Ok(DrainProgress::Done { written: 4 }));
        assert_eq!(&out, b"def.");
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
        let mut base = FailingDotGroupEnc::base(Failure::InvalidAt(b'!'));
        let mut out = [0u8; 8];
        let invalid = |consumed, written| {
            error(
                ErrorKind::CorruptStream,
                FailingDotGroupEnc::SUBCODE_INVALID,
                consumed,
                written,
            )
        };
        assert_eq!(
            base.process_bounded(b"abcd!efg", &mut out),
            Err(invalid(4, 4))
        );
        assert_eq!(&out[..4], b"abc.");
        assert_eq!(base.process_bounded(b"!efg", &mut out), Err(invalid(1, 0)));

        let progress = base.process_bounded(b"efg", &mut out).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::InputConsumed { written: 4 }
        );
        assert_eq!(&out[..4], b"efg.");
    }

    #[test]
    fn byte_after_an_invalid_partial_unit_goes_back_to_the_input() {
        // The partial unit "ab" and "!" make an invalid unit. The error
        // covers "ab". "!" goes back to the input: the error does not
        // count it as consumed. The next call gets "!" again and
        // consumes it.
        let mut base = FailingDotGroupEnc::base(Failure::InvalidAt(b'!'));
        let mut out = [0u8; 8];
        let invalid = |consumed| {
            error(
                ErrorKind::CorruptStream,
                FailingDotGroupEnc::SUBCODE_INVALID,
                consumed,
                0,
            )
        };
        let progress = base.process_bounded(b"ab", &mut out).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::InputConsumed { written: 0 }
        );
        assert_eq!(base.process_bounded(b"!cd", &mut out), Err(invalid(0)));
        assert_eq!(base.in_staged_len(), 0);
        assert_eq!(base.process_bounded(b"!cd", &mut out), Err(invalid(1)));
        assert_eq!(base.in_staged_len(), 0);
    }

    #[test]
    fn byte_after_a_partial_unit_is_consumed_if_in_the_invalid_bytes() {
        // The partial unit "ab" and "!" make the invalid bytes "ab!".
        // The partial unit is dropped, and "!" is consumed.
        let mut base = FailingDotGroupEnc::base(Failure::InvalidGroupAt(b'!'));
        let mut out = [0u8; 8];
        let progress = base.process_bounded(b"ab", &mut out).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::InputConsumed { written: 0 }
        );
        assert_eq!(
            base.process_bounded(b"!cd", &mut out),
            Err(error(
                ErrorKind::CorruptStream,
                FailingDotGroupEnc::SUBCODE_INVALID,
                1,
                0,
            ))
        );
        assert_eq!(base.in_staged_len(), 0);

        // The next call starts after "!".
        let progress = base.process_bounded(b"cd", &mut out).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::InputConsumed { written: 0 }
        );
        assert_eq!(base.in_staged_len(), 2);
        let progress = base.finish(&mut out).unwrap();
        assert_eq!(progress, DrainProgress::Done { written: 5 });
        assert_eq!(&out[..5], b"cd_.$");
    }

    #[test]
    fn step_error_counts_the_output_before_it() {
        // The group "de#" fails. The error counts it as consumed, and
        // the output "abc." before it as written.
        let mut base = FailingDotGroupEnc::base(Failure::StepFailsAt(b'#'));
        let mut out = [0u8; 8];
        assert_eq!(
            base.process_bounded(b"abcde#gh", &mut out),
            Err(error(
                ErrorKind::CorruptStream,
                FailingDotGroupEnc::SUBCODE_STEP,
                6,
                4
            ))
        );
        assert_eq!(&out[..4], b"abc.");

        let progress = base.process_bounded(b"gh", &mut out).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::InputConsumed { written: 0 }
        );
        assert_eq!(
            base.finish(&mut out),
            Ok(DrainProgress::Done { written: 5 })
        );
        assert_eq!(&out[..5], b"gh_.$");
    }

    #[test]
    fn error_in_a_completed_partial_unit_counts_only_the_new_bytes() {
        // "ab" comes in the first call, "#" completes the unit in the
        // second call. The error counts only "#" as consumed.
        let mut base = FailingDotGroupEnc::base(Failure::StepFailsAt(b'#'));
        let mut out = [0u8; 8];
        let progress = base.process_bounded(b"ab", &mut out).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::InputConsumed { written: 0 }
        );
        assert_eq!(
            base.process_bounded(b"#cd", &mut out),
            Err(error(
                ErrorKind::CorruptStream,
                FailingDotGroupEnc::SUBCODE_STEP,
                1,
                0
            ))
        );
    }

    /// A base with a pending error after the staged bytes "#c.". The
    /// call before wrote "a".
    fn base_with_a_pending_error() -> FailingBase {
        // The group "a#c" is written into the staging buffer, then it
        // fails. Only "a" fits into the 1-byte output.
        let mut base = FailingDotGroupEnc::base(Failure::WritesThenFailsAt(b'#'));
        let mut out = [0u8; 1];
        let progress = base.process_bounded(b"a#c", &mut out).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::OutputFilled { consumed: 3 }
        );
        assert_eq!(out[0], b'a');
        base
    }

    /// The pending error of [`base_with_a_pending_error`], after the
    /// call writes "#c.".
    const PENDING: Error = Error {
        kind: ErrorKind::CorruptStream,
        codec_subcode: FailingDotGroupEnc::SUBCODE_STEP,
        consumed: 0,
        written: 3,
    };

    #[test]
    fn process_reports_a_pending_error_after_the_staged_bytes() {
        let mut base = base_with_a_pending_error();
        let mut out = [0u8; 8];
        assert_eq!(base.process_bounded(&[], &mut out), Err(PENDING));
        assert_eq!(&out[..3], b"#c.");
    }

    #[test]
    fn flush_reports_a_pending_error_after_the_staged_bytes() {
        let mut base = base_with_a_pending_error();
        let mut out = [0u8; 8];
        assert_eq!(base.flush(&mut out), Err(PENDING));
        assert_eq!(&out[..3], b"#c.");
    }

    #[test]
    fn finish_reports_a_pending_error_after_the_staged_bytes() {
        let mut base = base_with_a_pending_error();
        let mut out = [0u8; 8];
        assert_eq!(base.finish(&mut out), Err(PENDING));
        assert_eq!(&out[..3], b"#c.");

        // The stream is still open. The next `finish` ends it.
        assert_eq!(
            base.finish(&mut out),
            Ok(DrainProgress::Done { written: 1 })
        );
        assert_eq!(out[0], b'$');
    }

    #[test]
    fn end_error_drops_the_partial_unit() {
        // `end` fails on the partial unit "d". The next `finish` has no
        // partial unit, and ends the stream.
        let mut base = FailingDotGroupEnc::base(Failure::EndFailsOnPartial);
        let mut out = [0u8; 8];
        let progress = base.process_bounded(b"abcd", &mut out).unwrap();
        assert_eq!(
            progress,
            BoundaryAwareProgress::InputConsumed { written: 4 }
        );
        assert_eq!(
            base.finish(&mut out),
            Err(error(
                ErrorKind::CorruptStream,
                FailingDotGroupEnc::SUBCODE_END,
                0,
                0
            ))
        );
        assert_eq!(
            base.finish(&mut out),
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
        let mut out = [0u8; 8];

        let mut base = FailingDotGroupEnc::base(Failure::Overclaims);
        assert_eq!(
            base.process_bounded(b"abc", &mut out),
            Err(violation(Error::SUBCODE_BYTE_COUNT_CLAIM, 0))
        );

        // In a completed partial unit.
        let mut base = FailingDotGroupEnc::base(Failure::Overclaims);
        assert_eq!(
            base.process_bounded(b"ab", &mut out),
            Ok(BoundaryAwareProgress::InputConsumed { written: 0 })
        );
        assert_eq!(
            base.process_bounded(b"c", &mut out),
            Err(violation(Error::SUBCODE_BYTE_COUNT_CLAIM, 1))
        );
        assert_eq!(base.in_staged_len(), 0);
    }

    #[test]
    fn rejects_no_progress() {
        let mut out = [0u8; 8];

        let mut base = FailingDotGroupEnc::base(Failure::StopsEarly);
        assert_eq!(
            base.process_bounded(b"abc", &mut out),
            Err(violation(SUBCODE_NO_PROGRESS, 0))
        );

        // In a completed partial unit.
        let mut base = FailingDotGroupEnc::base(Failure::StopsEarly);
        assert_eq!(
            base.process_bounded(b"ab", &mut out),
            Ok(BoundaryAwareProgress::InputConsumed { written: 0 })
        );
        assert_eq!(
            base.process_bounded(b"c", &mut out),
            Err(violation(SUBCODE_NO_PROGRESS, 1))
        );
    }

    #[test]
    fn rejects_an_end_overclaim() {
        let mut base = FailingDotGroupEnc::base(Failure::EndOverclaims);
        let mut out = [0u8; 8];
        assert_eq!(
            base.finish(&mut out),
            Err(violation(Error::SUBCODE_BYTE_COUNT_CLAIM, 0))
        );
    }

    #[test]
    fn rejects_a_unit_that_is_too_long() {
        let mut out = [0u8; 8];

        // The deferred bytes do not fit into the buffer of the staged input.
        let mut base = FailingDotGroupEnc::base(Failure::NeverComplete);
        assert_eq!(
            base.process_bounded(b"abcd", &mut out),
            Err(violation(SUBCODE_UNIT_TOO_LONG, 0))
        );

        // The deferred bytes fill the buffer, and the inner codec needs more.
        let mut base = FailingDotGroupEnc::base(Failure::NeverComplete);
        assert_eq!(
            base.process_bounded(b"abc", &mut out),
            Err(violation(SUBCODE_UNIT_TOO_LONG, 3))
        );

        // While the base completes a partial unit.
        let mut base = FailingDotGroupEnc::base(Failure::NeverComplete);
        assert_eq!(
            base.process_bounded(b"ab", &mut out),
            Ok(BoundaryAwareProgress::InputConsumed { written: 0 })
        );
        assert_eq!(
            base.process_bounded(b"cd", &mut out),
            Err(violation(SUBCODE_UNIT_TOO_LONG, 1))
        );
        assert_eq!(base.in_staged_len(), 0);
    }

    /// An inner codec that fills the output, and defers all input.
    struct FillsAndDefersAll;

    impl UnitAlignedInner for FillsAndDefersAll {
        fn step(&mut self, input: &[u8], output: &mut [u8]) -> Result<StepProgress, Error> {
            output.fill(b'x');
            Ok(StepProgress::Converted {
                consumed: 0,
                written: output.len(),
                deferred: input.len(),
            })
        }

        fn step_staged(
            &mut self,
            _staged: &[u8],
            _output: &mut [u8],
        ) -> Result<StagedProgress, Error> {
            Ok(StagedProgress::NeedMore)
        }

        fn end(&mut self, _partial: &[u8], _output: &mut [u8]) -> Result<usize, Error> {
            Ok(0)
        }
    }

    #[test]
    fn rejects_a_unit_that_is_too_long_when_the_output_is_full() {
        // The base takes the deferred bytes also when the output is full.
        let mut base = UnitCodecBase::<FillsAndDefersAll, 2, 1>::new(FillsAndDefersAll);
        let mut out = [0u8; 1];
        assert_eq!(
            base.process_bounded(b"abc", &mut out),
            Err(violation(SUBCODE_UNIT_TOO_LONG, 0))
        );
    }

    // ----
    // UTF-8 input
    // ----

    #[test]
    fn utf8_output_does_not_depend_on_the_splits() {
        // Characters of 1 to 4 bytes.
        check_any_split(
            DotCharEnc::base,
            "aü日😀b".as_bytes(),
            "a.ü.日.😀.b.".as_bytes(),
            &[],
        );
    }

    #[test]
    fn utf8_errors_do_not_depend_on_the_splits() {
        // 0xC3 starts "ü", but "x" cannot continue it. 0xFF is never
        // valid.
        check_any_split(
            DotCharEnc::base,
            b"a\xC3x\xFF\xC3\xBC",
            "a.x.ü.".as_bytes(),
            &[
                (2, DotCharEnc::SUBCODE_INVALID_UTF8),
                (4, DotCharEnc::SUBCODE_INVALID_UTF8),
            ],
        );
    }

    #[test]
    fn utf8_invalid_input_counts_as_consumed() {
        let mut base = DotCharEnc::base();
        let mut out = [0u8; 8];
        assert_eq!(
            base.process_bounded(b"a\xFFb", &mut out),
            Err(Error {
                written: 2,
                ..DotCharEnc::invalid(2)
            })
        );
        assert_eq!(&out[..2], b"a.");
        assert_eq!(
            base.process_bounded(b"b", &mut out),
            Ok(BoundaryAwareProgress::InputConsumed { written: 2 })
        );
        assert_eq!(&out[..2], b"b.");
    }

    #[test]
    fn utf8_byte_after_a_cut_off_character_goes_back_to_the_input() {
        // 0xC3 starts "ü", but "x" cannot continue it. The error covers
        // 0xC3, which came in the first call. Thus it counts no byte of
        // the second call. The next call gets "x" again.
        let mut base = DotCharEnc::base();
        let mut out = [0u8; 8];
        assert_eq!(
            base.process_bounded(b"\xC3", &mut out),
            Ok(BoundaryAwareProgress::InputConsumed { written: 0 })
        );
        assert_eq!(
            base.process_bounded(b"x", &mut out),
            Err(DotCharEnc::invalid(0))
        );
        assert_eq!(base.in_staged_len(), 0);
        assert_eq!(
            base.process_bounded(b"x", &mut out),
            Ok(BoundaryAwareProgress::InputConsumed { written: 2 })
        );
        assert_eq!(&out[..2], b"x.");
    }

    // ----
    // utf8_start
    // ----

    #[test]
    fn utf8_start_keeps_valid_text() {
        assert_eq!(utf8_start("grüß".as_bytes(), 16), Utf8Start::Text("grüß"));
        assert_eq!(utf8_start(b"", 16), Utf8Start::Text(""));
    }

    #[test]
    fn utf8_start_stops_at_max() {
        // "ü" has 2 bytes. With `max` 3, it does not fit after "g".
        assert_eq!(utf8_start("gü日".as_bytes(), 3), Utf8Start::Text("gü"));
        // The piece has at least 4 bytes.
        assert_eq!(utf8_start("güx".as_bytes(), 2), Utf8Start::Text("güx"));
        // One character, also if `max` is smaller.
        assert_eq!(utf8_start("日本".as_bytes(), 1), Utf8Start::Text("日"));
    }

    #[test]
    fn utf8_start_stops_before_bad_bytes() {
        assert_eq!(utf8_start(b"gr\xFFx", 16), Utf8Start::Text("gr"));
        assert_eq!(utf8_start(b"gr\xC3", 16), Utf8Start::Text("gr"));
    }

    #[test]
    fn utf8_start_finds_a_cut_off_character() {
        // 0xC3 starts "ü".
        assert_eq!(utf8_start(b"\xC3", 16), Utf8Start::Incomplete);
        // 0xF0 0x9F starts "😀".
        assert_eq!(utf8_start(b"\xF0\x9F", 1), Utf8Start::Incomplete);
    }

    #[test]
    fn utf8_start_finds_invalid_bytes() {
        assert_eq!(utf8_start(b"\xFFx", 16), Utf8Start::Invalid(1));
        // 0xC3 starts a character, but "x" cannot continue it.
        assert_eq!(utf8_start(b"\xC3x", 16), Utf8Start::Invalid(1));
        // 0xF0 0x9F starts a character, but "x" cannot continue it.
        assert_eq!(utf8_start(b"\xF0\x9Fx", 1), Utf8Start::Invalid(2));
    }
}
