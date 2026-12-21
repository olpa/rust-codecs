//! Common base for codecs with atomic units.
//!
//! # Atomic units
//!
//! An atomic unit is the smallest piece of data that a codec can
//! convert or write as a whole. Examples:
//!
//! - Base64: 3 input bytes become 4 output bytes. The encoder cannot
//!   convert 1 or 2 bytes in the middle of the stream, and it cannot
//!   write half of an encoded group.
//! - A character encoder: the input unit is one UTF-8 character, 1 to
//!   4 bytes. The output unit is the character in the target encoding.
//!   In some modes, it is a numeric character reference or an escape
//!   sequence.
//! - A character decoder: the input unit is the byte sequence of one
//!   character, for example 2 bytes in Shift_JIS.
//!
//! # The problem
//!
//! The [`Codec`](crate::Codec) contract requires a codec to accept
//! input and output that are split at any byte. Even a 1-byte input
//! and a 1-byte output are legal. A codec with atomic units has two
//! mismatches:
//!
//! - The input ends inside a unit. The codec cannot convert the
//!   incomplete unit yet. It must keep the bytes and wait for the next
//!   call.
//! - The output has no room for a whole output unit. The codec cannot
//!   write a part of the unit directly. It must convert the unit into
//!   an internal buffer, write what fits, and keep the rest for the
//!   next call.
//!
//! The internal buffers are the carry. Each codec with atomic units
//! needs one. `AtomicUnitCarry` gives a common carry, so that each
//! codec does not solve the same problems again.
//!
//! # The shared core is a set of invariants
//!
//! The buffers are the easy part. The hard part is the rules around
//! them. A common base is correct only if it keeps these invariants
//! for every codec that uses it:
//!
//! 1. **Any split is legal.** The input can end inside a unit. The
//!    output can end inside a unit. Each call fully consumes the input
//!    or fully fills the output.
//! 2. **The result does not depend on the buffer sizes.** The same
//!    input gives the same output bytes and the same error for any
//!    split of the input and the output. This includes the output
//!    before an error: the codec writes all output from before the
//!    error, and only then reports the error. If the output becomes
//!    full first, a later call reports the error.
//! 3. **An error moves the stream forward.** The counts of an error
//!    are exact. The next call continues after the consumed bytes.
//!    The carry does not undo what the codec already did.
//! 4. **The codec decides what a partial unit at the end means.** At
//!    the end of the stream, no more input can complete the unit. Only
//!    the codec knows if this is an error or a valid short unit.
//! 5. **The conversion code cannot break the contract silently.** If
//!    the conversion code reports wrong counts, or makes no progress,
//!    the carry reports
//!    [`ErrorKind::ContractViolation`](crate::ErrorKind::ContractViolation).
//!    It does not panic, and it does not write wrong data.
//!
//! # What makes a common base difficult
//!
//! Codecs with atomic units differ in many details. A base that fits
//! one codec well can fit another codec badly. These are the
//! differences that the base must handle.
//!
//! ## The partial unit at the end of the stream
//!
//! The Base64 encoder converts a short final group: it adds padding.
//! A UTF-8 character encoder cannot convert an incomplete character:
//! it must fail. Thus `finish` cannot have one fixed rule for a
//! partial unit. The codec must give the rule.
//!
//! ## Who keeps the partial unit
//!
//! There are two possibilities:
//!
//! - The carry keeps the partial unit. Then the carry must know where
//!   a unit ends. It asks the codec to look at the bytes and to tell
//!   if they are a complete unit. This works when the bytes alone
//!   define the unit, as in UTF-8 and Base64.
//! - The codec keeps the partial unit. This is necessary when a unit
//!   depends on the state of the codec, as in ISO-2022-JP, where
//!   escape sequences change the meaning of the next bytes. Then the
//!   codec reads all input, and the carry keeps no input bytes.
//!
//! The base must support both, or choose one. If it chooses the
//! second, each codec must keep its partial unit itself again.
//!
//! ## Input bytes that belong to no unit
//!
//! The Base64 decoder ignores whitespace. A character decoder can
//! remove a byte order mark. These bytes are consumed, but they are
//! not a part of any unit, and they make no output. The base must
//! count them correctly. It must also not scan the full input for
//! each small output: then the total time becomes quadratic.
//!
//! ## The end of the stream inside the data
//!
//! In Base64, padding marks the end of the data. Input after the
//! padding is an error. The codec finds the end in the data itself,
//! before the caller calls `finish`. The base must let the codec stop
//! at such an end, and must report the input after it correctly.
//!
//! ## Input that is not plain bytes
//!
//! A character encoder reads UTF-8 text, not bytes. The input must be
//! valid UTF-8 before the encoder gets it, and the encoder must never
//! stop inside a character. Other codecs read plain bytes. The base
//! must support both, but it must not make the simple case (plain
//! bytes) difficult.
//!
//! ## The size of the output carry
//!
//! The output carry must hold the largest output of one conversion
//! step. This is not always the size of one unit. For Base64, it is 3
//! or 4 bytes. For a character encoder that writes a numeric character
//! reference, it can be more than 10 bytes, and an escape sequence can
//! add more. Each codec must give its size. In stable Rust, a
//! constant of a trait cannot set the size of an array in generic
//! code. Thus the size must be a const generic parameter of the type.
//!
//! ## Two kinds of codec authors
//!
//! - One author adapts a library that already converts streams, such
//!   as `encoding_rs`. The library tells when the output is full. The
//!   base must check the library, because it is outside code.
//! - Another author writes a new codec from a function that converts
//!   whole units, such as hex or Ascii85. The input and output units
//!   have fixed sizes. This author needs only the unit sizes, a
//!   function for whole units, and a function for the final partial
//!   unit.
//!
//! The base must be simple for the second author, and complete for
//! the first one. If the base is hard to use for a simple codec,
//! authors write their own carries again, and the problems come back.
