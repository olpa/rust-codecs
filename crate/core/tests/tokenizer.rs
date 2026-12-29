//! A proof of concept: parse using early-stop codecs.
//!
//! [`QuoteEnd`] copies bytes unchanged until it finds a `"`. It treats
//! the quote as an in-band end, and consumes it, as the protocol asks
//! for an end marker. It records that it found the quote.
//!
//! This example is simple. It does not handle escapes.

#![cfg(feature = "alloc")]

use core::convert::Infallible;

use rust_codecs_core::sources_and_sinks::slice::SliceSource;
use rust_codecs_core::sources_and_sinks::vec::VecSink;
use rust_codecs_core::{
    stream_to_stream, BoundaryAwareCodec, BoundaryAwareProgress, DrainCodec, DrainProgress,
    DriveError, Error, Source,
};

/// Copy bytes until a `"`, and consume the quote.
#[derive(Default)]
struct QuoteEnd {
    /// The codec found the closing quote.
    found_quote: bool,
}

impl DrainCodec for QuoteEnd {
    fn flush(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
        Ok(DrainProgress::Done { written: 0 })
    }

    fn finish(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
        Ok(DrainProgress::Done { written: 0 })
    }
}

impl BoundaryAwareCodec for QuoteEnd {
    fn process_bounded(
        &mut self,
        input: &[u8],
        output: &mut [u8],
    ) -> Result<BoundaryAwareProgress, Error> {
        let quote_pos = input.iter().position(|&b| b == b'"');
        let available = quote_pos.unwrap_or(input.len());
        let n = available.min(output.len());
        output[..n].copy_from_slice(&input[..n]);
        if n < available {
            // Output ran out before the quote, or before the end of input.
            Ok(BoundaryAwareProgress::OutputFilled { consumed: n })
        } else if quote_pos.is_some() {
            // Reached the quote. It is the end marker: consume it.
            self.found_quote = true;
            Ok(BoundaryAwareProgress::Boundary {
                consumed: n + 1,
                written: n,
            })
        } else {
            // Consumed all input. No quote found.
            Ok(BoundaryAwareProgress::InputConsumed { written: n })
        }
    }
}

// Lets the tokenizer lend a `QuoteEnd` to the driver, and read
// `found_quote` after the drive.
rust_codecs_core::forward_boundary_aware!(QuoteEnd);

/// Run `codec` over the rest of `source`. Collect the output into a
/// `String`. Unlike `rust_codecs_core::sources_and_sinks::vec::encode_string`,
/// which builds its own `SliceSource` from a borrowed `&str`, this
/// drives an existing, shared `source`, so it does not own it or its
/// read position.
fn drive_to_string<S: Source>(
    source: &mut S,
    codec: impl BoundaryAwareCodec,
) -> Result<String, DriveError<S::Error, Infallible>> {
    let mut sink = VecSink::default();
    stream_to_stream(source, codec, &mut sink)?;
    Ok(String::from_utf8(sink.into_inner()).unwrap())
}

/// What the tokenizer below reads next.
#[derive(Clone, Copy)]
enum State {
    /// Plain text outside quotes.
    Span,
    /// Plain text inside quotes.
    String,
}

/// Split `input` into spans, strings and quotes.
///
/// Each step drives a [`QuoteEnd`] over the text up to the next quote.
/// The codec consumes the quote. If it found one, the tokenizer adds a
/// quote token, and switches between span and string. If it did not,
/// the input ended.
///
/// There is no manual position tracking. Each step reads `source`
/// starting right where the previous step stopped.
fn tokenize(input: &[u8]) -> Vec<(&'static str, String)> {
    let mut source = SliceSource::new(input);
    let mut tokens = Vec::new();
    let mut state = State::Span;

    while source.chunk().unwrap().is_some() {
        let mut codec = QuoteEnd::default();
        let text = drive_to_string(&mut source, &mut codec).unwrap();
        let (kind, next) = match state {
            State::Span => ("span", State::String),
            State::String => ("string", State::Span),
        };
        tokens.push((kind, text));
        if !codec.found_quote {
            break;
        }
        tokens.push(("quote", "\"".to_string()));
        state = next;
    }
    tokens
}

fn tokens(expected: &[(&'static str, &str)]) -> Vec<(&'static str, String)> {
    expected
        .iter()
        .map(|&(kind, text)| (kind, text.to_string()))
        .collect()
}

#[test]
fn tokenize_string_array_literal() {
    let input = br#"let a = ["s1", "s2", "s3"];"#;
    let expected = tokens(&[
        ("span", "let a = ["),
        ("quote", "\""),
        ("string", "s1"),
        ("quote", "\""),
        ("span", ", "),
        ("quote", "\""),
        ("string", "s2"),
        ("quote", "\""),
        ("span", ", "),
        ("quote", "\""),
        ("string", "s3"),
        ("quote", "\""),
        ("span", "];"),
    ]);
    assert_eq!(tokenize(input), expected);
}

#[test]
fn closing_quote_at_the_end_differs_from_no_closing_quote() {
    let closed = tokens(&[
        ("span", "x"),
        ("quote", "\""),
        ("string", "s"),
        ("quote", "\""),
    ]);
    assert_eq!(tokenize(br#"x"s""#), closed);
    let unclosed = tokens(&[("span", "x"), ("quote", "\""), ("string", "s")]);
    assert_eq!(tokenize(br#"x"s"#), unclosed);
}
