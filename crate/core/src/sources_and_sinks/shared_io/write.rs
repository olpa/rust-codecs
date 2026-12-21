// The functions here are trivial.
// - Technical goal: a caller forwards execution to one of them, so
//   that the codec part of a caller (a `Write::write`/`finish`/`flush`
//   method) is only one line.
// - Reason: implementors of an io backend don't need to learn the
//   gory details of what to call in which order, and don't need to
//   copy-paste the drain/finalize sequencing across backends.

use core::convert::Infallible;

use crate::sources_and_sinks::slice::SliceSource;
use crate::stream::{Pump, PumpDrain, PumpStop};
use crate::{Codec, DrainCodec, DriveError, DriveErrorKind, Sink};

/// Drive `pump` from `buf`, writing transformed bytes into `output`.
/// Returns the number of bytes consumed from `buf`.
///
/// This is the transport-independent core of a `Write::write` impl.
///
/// The `Write` contract says: if `write` returns an error, it took no
/// bytes of `buf`. Therefore, if an error happens after the function
/// took bytes of `buf`, then `pump_write` returns the number of bytes
/// taken, and reports the error on the next call.
///
/// A sink error can be temporary, for example `WouldBlock` or
/// `TimedOut`. To continue after such an error, pass the same `output`
/// to the next call. The sink still offers the bytes that the failed
/// commit did not send, and the next call sends them first.
///
/// After [`pump_finish`], the function takes no bytes. It returns
/// `DriveErrorKind::Codec` with the kind `ErrorKind::ContractViolation`.
pub fn pump_write<O: Sink + ?Sized, C: Codec>(
    pump: &mut Pump<C>,
    output: &mut O,
    buf: &[u8],
) -> Result<usize, DriveError<Infallible, O::Error>> {
    let mut input = SliceSource::new(buf);
    match pump.transfer_from(&mut input, output) {
        Ok(PumpStop::SinkExhausted) if input.consumed() == 0 => {
            // A `Write` caller reads `Ok(0)` for a non-empty `buf` as
            // end of stream. Return the full-sink error instead.
            return Err(pump.drive_error(DriveErrorKind::SinkExhausted));
        }
        Ok(PumpStop::SourceExhausted | PumpStop::SinkExhausted | PumpStop::InputEnded) => {}
        Err(error) if input.consumed() == 0 => return Err(error),
        Err(error) => match error.kind {
            DriveErrorKind::Codec(_) => {
                // `Pump::transfer_step` latched the error. The next call returns it.
            }
            DriveErrorKind::Sink(_) => {
                // The error is not latched. The next call sends the pending
                // bytes first, so it meets the error again if the sink
                // still fails.
            }
            DriveErrorKind::NoProgress => {
                // The stall is not latched. The next call gets the same
                // input, so it stalls again before it takes bytes.
            }
            DriveErrorKind::Source(never) => match never {},
            DriveErrorKind::SinkExhausted => {
                // `transfer_from` reports a full sink as
                // `Ok(PumpStop::SinkExhausted)`, not as this error.
            }
        },
    }
    Ok(input.consumed())
}

/// Flush the codec into `output`. The codec decides how much of its
/// held output to write. The codec stream does not end.
///
/// This is the transport-independent core of a `Write::flush` impl.
///
/// To continue after a temporary sink error, see [`pump_write`].
///
/// # Errors
///
/// - If `output` is full before the codec is done, the function
///   returns `DriveErrorKind::SinkExhausted`.
/// - After [`pump_finish`], the function returns
///   `DriveErrorKind::Codec` with the kind `ErrorKind::ContractViolation`.
/// - The function returns all errors from `pump` and from `output`
///   without change.
pub fn pump_flush<O: Sink + ?Sized, C: DrainCodec>(
    pump: &mut Pump<C>,
    output: &mut O,
) -> Result<(), DriveError<Infallible, O::Error>> {
    match pump.flush_to(output)? {
        PumpDrain::Done => Ok(()),
        PumpDrain::SinkExhausted => Err(pump.drive_error(DriveErrorKind::SinkExhausted)),
    }
}

/// Drain all the bytes that the codec must still write into
/// `output`. The codec stream ends.
///
/// This is the transport-independent core of a `finish` method.
/// That method consumes the wrapper and gives back its endpoint.
///
/// To continue after a temporary sink error, see [`pump_write`].
///
/// # Errors
///
/// - If `output` is full before the codec is done, the function
///   returns `DriveErrorKind::SinkExhausted`.
/// - The function returns all errors from `pump` and from `output`
///   without change.
pub fn pump_finish<O: Sink + ?Sized, C: DrainCodec>(
    pump: &mut Pump<C>,
    output: &mut O,
) -> Result<(), DriveError<Infallible, O::Error>> {
    match pump.finish_to(output)? {
        PumpDrain::Done => Ok(()),
        PumpDrain::SinkExhausted => Err(pump.drive_error(DriveErrorKind::SinkExhausted)),
    }
}

#[cfg(test)]
mod tests {
    use super::{pump_finish, pump_flush, pump_write};
    use crate::sources_and_sinks::shared_io::ScratchSink;
    use crate::sources_and_sinks::slice::SliceSink;
    use crate::stream::Pump;
    use crate::test_support::{Collected, HoldsOutput, Stalls};
    use crate::{CommitError, DriveErrorKind, Error, ErrorKind, Sink, TransferCounts};
    use core::convert::Infallible;

    #[test]
    fn reports_sink_exhausted_instead_of_silently_truncating_the_trailer() {
        let mut pump = Pump::new(HoldsOutput {
            trailer: b"YQ==",
            ..Default::default()
        });
        let mut buf = [0u8; 1];
        let mut sink = SliceSink::new(&mut buf);

        // Regression: `pump_finish` discarded `finish_to`'s result
        // and always returned `Ok(())`. The trailer is 4 bytes, the
        // sink holds 1. Draining did not finish. `pump_finish` must
        // report that, not return success.
        let result = pump_finish(&mut pump, &mut sink);
        let error = result.unwrap_err();
        assert!(matches!(error.kind, DriveErrorKind::SinkExhausted));
        assert_eq!(
            error.moved,
            TransferCounts {
                consumed: 0,
                written: 1,
            }
        );
    }

    #[test]
    fn flush_delivers_already_produced_output_without_finalizing_the_codec() {
        let mut pump = Pump::new(HoldsOutput {
            per_input: 3,
            trailer: b"F",
            ..Default::default()
        });
        let mut bytes = *b"aaaaaaaa";
        let (consumed, written) = {
            let mut sink = SliceSink::new(&mut bytes);
            let consumed = pump_write(&mut pump, &mut sink, b"a").unwrap();
            (consumed, sink.written())
        };
        // The codec holds its output, so the write delivers nothing
        // yet. If not, the flush below proves nothing.
        assert_eq!(consumed, 1);
        assert_eq!(written, 0);
        assert_eq!(bytes, *b"aaaaaaaa");

        {
            // The write delivered no bytes, so a new sink can start
            // at the same position.
            let mut sink = SliceSink::new(&mut bytes);

            // `pump_flush` must drain the codec's held output,
            // without finalizing it.
            pump_flush(&mut pump, &mut sink).unwrap();
        }
        assert_eq!(bytes, *b"XXXaaaaa");
    }

    // The codec passes the first 4 bytes and fails on the next ones. The
    // sink is too small for all of `buf`, so the first step commits its
    // 4 bytes before the second step fails. A `Write::write` that
    // returns an error must have taken no bytes. So `pump_write` must
    // report the progress as `Ok(4)`. The latched error comes on the
    // next call.
    #[test]
    fn a_codec_error_after_progress_is_reported_by_the_next_call() {
        use crate::identity::identity;
        use crate::test_support::FailsAfterInner;

        let mut pump = Pump::new(FailsAfterInner {
            inner: identity(),
            ok_calls: 1,
            calls: 0,
            codec_subcode: 0,
        });
        let mut bytes = [0u8; 4];
        let mut sink = SliceSink::new(&mut bytes);

        let first = pump_write(&mut pump, &mut sink, b"01234567");
        assert_eq!(first.unwrap(), 4);

        let second = pump_write(&mut pump, &mut sink, b"4567").unwrap_err();
        assert!(matches!(second.kind, DriveErrorKind::Codec(_)));
    }

    // The codec passes three 4-byte chunks and fails on the fourth. The
    // failing call moves its 4 bytes too. The error must count the
    // whole stream: 16 bytes in and 16 out, not only the last write. A
    // repeat of the call gives the same totals.
    #[test]
    fn a_codec_error_counts_the_whole_stream() {
        use crate::identity::identity;
        use crate::test_support::FailsAfterInner;

        let mut pump = Pump::new(FailsAfterInner {
            inner: identity(),
            ok_calls: 3,
            calls: 0,
            codec_subcode: 0,
        });
        let mut bytes = [0u8; 16];
        let mut sink = SliceSink::new(&mut bytes);

        let mut error = None;
        for piece in b"01234567890123456789".chunks(4) {
            if let Err(e) = pump_write(&mut pump, &mut sink, piece) {
                error = Some(e);
                break;
            }
        }

        let error = error.expect("the fourth piece must fail");
        assert!(matches!(error.kind, DriveErrorKind::Codec(_)));
        assert_eq!(
            error.moved,
            TransferCounts {
                consumed: 16,
                written: 16,
            }
        );

        let again = pump_write(&mut pump, &mut sink, b"6789").unwrap_err();
        assert!(matches!(again.kind, DriveErrorKind::Codec(_)));
        assert_eq!(again.moved, error.moved);
    }

    // The sink holds 2 bytes. The first write takes them, and that is
    // a normal short write. The second write can take nothing. It must
    // report `SinkExhausted`, not `Ok(0)`.
    #[test]
    fn write_to_a_full_sink_reports_sink_exhausted_not_ok_zero() {
        use crate::identity::identity;

        let mut pump = Pump::new(identity());
        let mut bytes = [0u8; 2];
        let mut sink = SliceSink::new(&mut bytes);

        let first = pump_write(&mut pump, &mut sink, b"abc");
        assert_eq!(first.unwrap(), 2);

        let second = pump_write(&mut pump, &mut sink, b"c").unwrap_err();
        assert!(matches!(second.kind, DriveErrorKind::SinkExhausted));
        assert_eq!(
            second.moved,
            TransferCounts {
                consumed: 2,
                written: 2,
            }
        );
    }

    #[test]
    fn write_and_flush_fail_after_finish() {
        let mut pump = Pump::new(HoldsOutput {
            per_input: 1,
            ..Default::default()
        });
        let mut bytes = [0u8; 8];
        let mut sink = SliceSink::new(&mut bytes);
        pump_write(&mut pump, &mut sink, b"a").unwrap();
        pump_finish(&mut pump, &mut sink).unwrap();
        let total = pump.total();

        let after_finish = DriveErrorKind::Codec(Error {
            kind: ErrorKind::ContractViolation,
            codec_subcode: Error::SUBCODE_AFTER_FINISH,
            consumed: 0,
            written: 0,
        });
        let error = pump_write(&mut pump, &mut sink, b"b").unwrap_err();
        assert_eq!(error.kind, after_finish);
        let error = pump_flush(&mut pump, &mut sink).unwrap_err();
        assert_eq!(error.kind, after_finish);

        pump_finish(&mut pump, &mut sink).unwrap();
        assert_eq!(pump.total(), total);
        assert_eq!(sink.written(), 1);
    }

    /// Breaks the `Sink::spare` contract on purpose: after 2 bytes,
    /// `spare` returns an empty slice instead of `None`. The drivers
    /// report the empty slice as a stall (`NoProgress`).
    struct StallsAfterTwoBytes {
        bytes: [u8; 2],
        written: usize,
    }

    impl Sink for StallsAfterTwoBytes {
        type Error = Infallible;

        fn spare(&mut self) -> Result<Option<&mut [u8]>, Self::Error> {
            Ok(Some(&mut self.bytes[self.written..]))
        }

        fn commit(&mut self, amount: usize) -> Result<(), CommitError<Self::Error>> {
            self.written += amount;
            Ok(())
        }
    }

    // Issue #20. The first step takes "ab", the second step stalls. A
    // `Write::write` that returns an error must have taken no bytes. So
    // `pump_write` must report `Ok(2)`. The next call stalls before it
    // takes bytes, so it returns the error.
    #[test]
    fn a_stall_after_progress_is_reported_by_the_next_call() {
        use crate::identity::identity;

        let mut pump = Pump::new(identity());
        let mut sink = StallsAfterTwoBytes {
            bytes: [0; 2],
            written: 0,
        };

        // Act
        let first = pump_write(&mut pump, &mut sink, b"abcd");
        let second = pump_write(&mut pump, &mut sink, b"cd");

        assert_eq!(first.unwrap(), 2);
        let error = second.unwrap_err();
        assert!(matches!(error.kind, DriveErrorKind::NoProgress));
        assert_eq!(
            error.moved,
            TransferCounts {
                consumed: 2,
                written: 2,
            }
        );
        assert_eq!(&sink.bytes, b"ab");
    }

    // Issue #20. The writer takes "a", then stalls. The caller follows
    // the `Write` contract: after `Ok(n)` it continues after `n` bytes,
    // and after an error it sends the same bytes again. The destination
    // must get "abc", not "aabc".
    #[test]
    fn write_after_a_stall_neither_repeats_nor_loses_output() {
        use crate::identity::identity;

        let mut pump = Pump::new(identity());
        let mut output = ScratchSink::new(Stalls::new(1, 1), [0u8; 8]).unwrap();

        // Act
        let mut buf = &b"abc"[..];
        while !buf.is_empty() {
            match pump_write(&mut pump, &mut output, buf) {
                Ok(n) => {
                    assert!(n > 0, "a write of a non-empty buf returned Ok(0)");
                    buf = &buf[n..];
                }
                Err(error) => assert!(matches!(error.kind, DriveErrorKind::Sink("would-block"))),
            }
        }
        pump_finish(&mut pump, &mut output).unwrap();

        assert_eq!(output.get_ref().received(), b"abc");
    }

    // Issue #20. The writer takes the first 3 bytes of the trailer, then
    // stalls. The caller calls `pump_finish` again. The destination must
    // get the whole trailer.
    #[test]
    fn finish_again_after_a_stall_writes_the_whole_trailer() {
        let mut pump = Pump::new(HoldsOutput {
            trailer: b"abcd",
            ..Default::default()
        });
        let mut output = ScratchSink::new(Stalls::new(3, 1), [0u8; 8]).unwrap();

        // Act
        let first = pump_finish(&mut pump, &mut output);
        let mut received_after_error = Collected::new();
        received_after_error.extend_from_slice(output.get_ref().received());
        pump_finish(&mut pump, &mut output).unwrap();

        assert!(matches!(
            first.unwrap_err().kind,
            DriveErrorKind::Sink("would-block")
        ));
        assert_eq!(received_after_error.as_slice(), b"abc");
        assert_eq!(output.get_ref().received(), b"abcd");
    }

    // Issue #20. The codec holds its output until `flush`. The writer
    // takes "X" of "XXX", then stalls. A second `pump_flush` must send
    // the rest.
    #[test]
    fn flush_again_after_a_stall_writes_the_held_output() {
        let mut pump = Pump::new(HoldsOutput {
            per_input: 1,
            ..Default::default()
        });
        let mut output = ScratchSink::new(Stalls::new(1, 1), [0u8; 8]).unwrap();
        assert_eq!(pump_write(&mut pump, &mut output, b"abc").unwrap(), 3);

        // Act
        let first = pump_flush(&mut pump, &mut output);
        pump_flush(&mut pump, &mut output).unwrap();

        assert!(matches!(
            first.unwrap_err().kind,
            DriveErrorKind::Sink("would-block")
        ));
        assert_eq!(output.get_ref().received(), b"XXX");
    }

    // Issue #20. The writer takes 1 byte, then stalls, two times. The
    // second stall happens while the pump sends the bytes that the first
    // stall left. The output and the counts must be complete after the
    // third call.
    #[test]
    fn a_second_stall_while_sending_the_pending_bytes_loses_nothing() {
        use crate::identity::identity;

        let mut pump = Pump::new(identity());
        let mut output = ScratchSink::new(Stalls::new(1, 2), [0u8; 8]).unwrap();
        assert_eq!(pump_write(&mut pump, &mut output, b"abcd").unwrap(), 4);

        // Act
        let first = pump_finish(&mut pump, &mut output);
        pump_finish(&mut pump, &mut output).unwrap();

        assert!(matches!(
            first.unwrap_err().kind,
            DriveErrorKind::Sink("would-block")
        ));
        assert_eq!(output.get_ref().received(), b"abcd");
        assert_eq!(
            pump.total(),
            TransferCounts {
                consumed: 4,
                written: 4,
            }
        );
    }
}
