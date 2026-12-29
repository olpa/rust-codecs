# Creating a codec

## The simplest codec

A codec is a `struct` with two trait implementations:

- `Codec` for `process`, and
- `DrainCodec` for `flush` and `finish`.

In the simplest case, a transform has no internal state and no trailer
to write. Then `process` does the work, and `flush` and `finish` are no-ops.
`core/src/codecs/rot13.rs` is essentially that:

```rust
use rust_codecs_core::{Codec, DrainCodec, DrainProgress, Error, Progress};

fn rot13_byte(b: u8) -> u8 {
    match b {
        b'A'..=b'M' | b'a'..=b'm' => b + 13,
        b'N'..=b'Z' | b'n'..=b'z' => b - 13,
        _ => b,
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Rot13;

impl Codec for Rot13 {
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        for (out, &inp) in output.iter_mut().zip(input) {
            *out = rot13_byte(inp);
        }
        if input.len() <= output.len() {
            Ok(Progress::InputConsumed { written: input.len() })
        } else {
            Ok(Progress::OutputFilled { consumed: output.len() })
        }
    }
}

impl DrainCodec for Rot13 {
    fn flush(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
        Ok(DrainProgress::Done { written: 0 })
    }

    fn finish(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
        Ok(DrainProgress::Done { written: 0 })
    }
}
```

## The contract: fully consume, or fully fill

There is one rule every `process` call must obey. Each call either
consumes all of `input`, or fills all of `output`.

`Progress` is an enum with exactly those two variants. No other
outcome can be reported. If the codec consumes all of `input` and
fills all of `output`, both `InputConsumed` and `OutputFilled` are
correct. A driver must process the two variants in the same way.

Why this matters: it avoids a class of bugs. Earlier, `Progress` was
more relaxed. It had two fields, `consumed` and `written`. The driver
code (`CodecReader`, `CodecWriter`, `stream_to_stream`, `Chain`) grew
too complicated. It had many corner cases that were hard to reason
about. Moving some of that complexity to the codec side keeps the
driver simple. This helps the crate, and it helps anyone who writes
their own driver.

## A codec that cannot finish an atomic unit mid-buffer: staging buffers

Base64 shows why the contract above is not always easy to meet. Base64
turns 3-byte groups of input into 4-byte groups of output. It can only
produce output in whole 4-byte groups. It can only consume input in
whole 3-byte groups.

Two mismatches follow:

- If `input` ends mid-group, `process` cannot consume the trailing 1
  or 2 bytes yet. A partial group has nothing valid to produce. So
  `process` must keep those bytes and wait for more input on the next
  call.
- If `output` has no room for a whole encoded group, `process` cannot
  write a partial group either. It must render the group somewhere
  else, pass as much as fits, and keep the rest for the next call.

Base64 solves both with small internal buffers sized to one atomic
unit: a staging buffer of 3 bytes on the input side, and one of 4
bytes on the output side (`UnitCodecBase` in
`core/src/unit_codec_base.rs`).

`UnitCodecBase::process_bounded` uses them in a fixed order:

1. drain whatever the output staging buffer already holds into
   `output`
2. complete the staged input; if a full group just completed, encode
   it into the output staging buffer
3. transform the rest of the input directly; keep a group that does
   not fit, or an incomplete group, as staged input

The general rule: a codec with an atomic transform unit needs staging
buffers. This makes every input or output buffer size legal, even a
1-byte input or output slice.

### A unit that can be the start of a longer unit

In some formats, a complete unit can also be the start of a longer
unit. Examples:

- JSON strings that accept lone surrogates: `\uD83D\uDE00` is one
  character (an emoji). A lone `\uD83D` becomes U+FFFD.
- HTML entities: `&not` is "¬", but `&notin;` is "∉".

If the input ends after such a unit, `UnitAlignedInner::step` cannot
decide. It defers the unit, and `UnitCodecBase` keeps it as
staged input. Then `UnitAlignedInner::step_staged` gets the next
bytes, one at a time. When it can decide, it converts the short unit
and reports `StagedProgress::Done` with the length of the short unit. `UnitCodecBase` keeps the rest as the start of the next unit.

## `finish` is not always a no-op

`Rot13::finish` above does nothing because ROT13 has no trailing
state.

Base64 is the counter-example: `finish` writes the format's padding.

Only whole 3-byte groups pass through `Base64Enc::process`. A stream
whose length is not a multiple of 3 always ends with 1 or 2 bytes
still in the staged input when the caller signals end-of-input. No more
input follows to complete that group. The base64 format defines what
to do: pad the short group with `=` bytes. This keeps the decoded
length correct.

The general rule: if a format has a trailer, a checksum, or padding
rules, `finish` is not optional.

## `flush` can write held output

`flush` gives the codec an opportunity to write the output that it
holds internally. The codec decides how much to write. The stream does
not end.

Base64 again: `Base64Enc::flush` writes what the output staging buffer
holds. A partial group in the staged input stays. Only `finish` can encode it,
because the encoding needs padding.

## Boundary-aware codecs

A `BoundaryAwareCodec` is like a `Codec`, but its `process_bounded` can also
report `BoundaryAwareProgress::Boundary`. This means the input of the logical
stream ended right here, inside this `input` slice. Bytes past that
point belong to whatever comes next.

If the format has an end marker, such as the closing quote of a string
or the trailer of a gzip member, the codec consumes it: `consumed`
includes the marker. The codec detects the marker, so the caller does
not need to know it. A byte that only shows the end, such as the first
non-digit after a number, belongs to the next data. The codec does not
consume it.

One example is parsing a token embedded in a larger stream.
`core/tests/tokenizer.rs` is the worked example: a small hand-written
parser drives a `BoundaryAwareCodec` one step at a time instead of
running it through `stream_to_stream` end to end.

Every `Codec` already has a `BoundaryAwareCodec` implementation (it
never returns `Boundary`). Drivers on the input side (`CodecReader`,
`stream_to_stream`) accept either kind, without change.

## Lending a codec as `&mut`

A driver takes ownership of the codec that it gets. To keep the
codec, the caller lends it as `&mut`:

```rust
let mut checksum = ChecksumCodec::default();
stream_to_stream(&mut source, &mut checksum, &mut sink)?;
let value = checksum.value();
```

For a plain `Codec`, you do not need to do anything. The crate
implements `Codec` and `DrainCodec` for `&mut C`.

The crate cannot provide a `BoundaryAwareCodec` impl for `&mut C`. It
would conflict with the blanket impl that makes every `Codec` a
`BoundaryAwareCodec`.

For a concrete `BoundaryAwareCodec` type, call the macro
`forward_boundary_aware!` in your crate:

```rust
rust_codecs_core::forward_boundary_aware!(MyBoundaryAwareCodec);
```

The macro adds the impls for `&mut MyBoundaryAwareCodec` and, with
the feature `alloc`, for `Box<MyBoundaryAwareCodec>`.

If you forget the impl, the compiler error can mislead you. It says
that `Codec` is not implemented for `MyBoundaryAwareCodec`. Do not
implement `Codec`. Call the macro instead.

## Reporting errors

Report an error as close as possible to the place where it happened.
For this, use the `Error` fields `consumed` and `written` to tell a
driver the position of the failure. A good driver passes the written
bytes on and only then reports the error.

To help with troubleshooting, you can set `codec_subcode` to identify
the cause of the failure. A generic driver does not interpret the
subcode and only prints it.
