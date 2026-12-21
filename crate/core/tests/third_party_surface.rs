//! This file proves that `rust_codecs_core`'s public traits form a
//! usable surface from outside the crate. A third party can implement
//! `Source`, `Sink`, `Codec`, and `BoundaryAwareCodec`. It can also
//! drive them through `Pump`, `shared_io`, and `stream_to_stream`,
//! using only the public API. It can lend a codec as `&mut` and keep
//! it after the drive. It can choose a source or a sink at run time
//! and give it to the drivers as a trait object.
//!
//! This is not a correctness test. It builds real objects and makes
//! one call on each. Each call sits behind `black_box`, so the
//! compiler cannot optimize the construction away. The test checks
//! nothing about the resulting bytes.

use core::convert::Infallible;
use core::hint::black_box;

use rust_codecs_core::sources_and_sinks::shared_io::{
    boundary_aware_pump_read, pump_finish, pump_flush, pump_write,
};
use rust_codecs_core::sources_and_sinks::slice::{SliceSink, SliceSource};
use rust_codecs_core::{
    stream_to_stream, BoundaryAwareCodec, BoundaryAwareProgress, Codec, CommitError, DrainCodec,
    DrainProgress, DriveError, Error, Progress, Pump, Sink, Source,
};

const DUMMY: &[u8] = b"dummy";

/// A dummy `Source`. It does nothing but return a fixed slice.
struct DummySource;

impl Source for DummySource {
    type Error = Infallible;

    fn chunk(&mut self) -> Result<Option<&[u8]>, Infallible> {
        Ok(Some(b"dummy"))
    }

    fn consume(&mut self, _amount: usize) {}
}

/// A dummy `Sink`. It does nothing.
struct DummySink;

impl Sink for DummySink {
    type Error = Infallible;

    fn spare(&mut self) -> Result<Option<&mut [u8]>, Infallible> {
        Ok(None)
    }

    fn commit(&mut self, _amount: usize) -> Result<(), CommitError<Infallible>> {
        Ok(())
    }
}

/// A dummy `Codec`. It transforms nothing, but it correctly signals
/// the end of its stream through `finish`. It is a plain `Codec`, so
/// the crate's blanket impl also makes it a `BoundaryAwareCodec`. This
/// one type can drive both `DummyReaderWrapper` and
/// `DummyWriterWrapper`.
struct DummyCodec;

impl DrainCodec for DummyCodec {
    fn flush(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
        Ok(DrainProgress::Done { written: 0 })
    }

    fn finish(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
        Ok(DrainProgress::Done { written: 0 })
    }
}

impl Codec for DummyCodec {
    fn process(&mut self, _input: &[u8], _output: &mut [u8]) -> Result<Progress, Error> {
        Ok(Progress::InputConsumed { written: 0 })
    }
}

/// A dummy `BoundaryAwareCodec`. It signals the logical end of its
/// stream in-band, on its first call, instead of only through
/// `finish`. It cannot also implement `Codec`, since that would
/// conflict with the crate's blanket impl. So only
/// `DummyReaderWrapper` can drive it.
struct DummyBoundaryCodec;

impl DrainCodec for DummyBoundaryCodec {
    fn flush(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
        Ok(DrainProgress::Done { written: 0 })
    }

    fn finish(&mut self, _output: &mut [u8]) -> Result<DrainProgress, Error> {
        Ok(DrainProgress::Done { written: 0 })
    }
}

impl BoundaryAwareCodec for DummyBoundaryCodec {
    fn process_bounded(
        &mut self,
        input: &[u8],
        _output: &mut [u8],
    ) -> Result<BoundaryAwareProgress, Error> {
        Ok(BoundaryAwareProgress::Boundary {
            consumed: input.len(),
            written: 0,
        })
    }
}

// Lets a caller lend `DummyBoundaryCodec` as `&mut` or box it. The
// crate cannot give `&mut C` a `BoundaryAwareCodec` impl for all types,
// because of the blanket impl. So the author of a
// `BoundaryAwareCodec`-only type calls this macro. The `DrainCodec`
// part comes from the crate.
rust_codecs_core::forward_boundary_aware!(DummyBoundaryCodec);

/// A `Read`-shaped wrapper. It proxies to `Pump` through
/// `shared_io::boundary_aware_pump_read`, the same way
/// `std_io`'s and `embedded_io`'s `CodecReader` do.
struct DummyReaderWrapper<I: Source, C: BoundaryAwareCodec> {
    input: I,
    pump: Pump<C>,
}

impl<I: Source, C: BoundaryAwareCodec> DummyReaderWrapper<I, C> {
    fn new(input: I, codec: C) -> Self {
        Self {
            input,
            pump: Pump::new(codec),
        }
    }

    fn read(&mut self, buf: &mut [u8]) -> Result<usize, DriveError<I::Error, Infallible>> {
        boundary_aware_pump_read(&mut self.pump, &mut self.input, buf)
    }
}

/// A `Write`-shaped wrapper. It proxies to `Pump` through
/// `shared_io`'s `pump_write` and `pump_finish`, the same way
/// `std_io`'s and `embedded_io`'s `CodecWriter` do.
struct DummyWriterWrapper<O: Sink, C: Codec> {
    output: O,
    pump: Pump<C>,
}

impl<O: Sink, C: Codec> DummyWriterWrapper<O, C> {
    fn new(output: O, codec: C) -> Self {
        Self {
            output,
            pump: Pump::new(codec),
        }
    }

    fn write(&mut self, buf: &[u8]) -> Result<usize, DriveError<Infallible, O::Error>> {
        pump_write(&mut self.pump, &mut self.output, buf)
    }

    fn finish(mut self) -> Result<O, DriveError<Infallible, O::Error>> {
        pump_finish(&mut self.pump, &mut self.output)?;
        Ok(self.output)
    }
}

/// A `Source` that feeds `DummyReaderWrapper`.
struct DummyReader {
    pos: usize,
}

impl DummyReader {
    fn new() -> Self {
        Self { pos: 0 }
    }
}

impl Source for DummyReader {
    type Error = Infallible;

    fn chunk(&mut self) -> Result<Option<&[u8]>, Infallible> {
        Ok(if self.pos < DUMMY.len() {
            Some(&DUMMY[self.pos..])
        } else {
            None
        })
    }

    fn consume(&mut self, amount: usize) {
        self.pos += amount;
    }
}

/// A `Sink` that receives `DummyWriterWrapper`'s output.
struct DummyWriter {
    buf: [u8; DUMMY.len()],
    len: usize,
    offered: usize,
}

impl DummyWriter {
    fn new() -> Self {
        Self {
            buf: [0; DUMMY.len()],
            len: 0,
            offered: 0,
        }
    }
}

impl Sink for DummyWriter {
    type Error = Infallible;

    fn spare(&mut self) -> Result<Option<&mut [u8]>, Infallible> {
        if self.len == self.buf.len() {
            return Ok(None);
        }
        let spare = &mut self.buf[self.len..];
        self.offered = spare.len();
        Ok(Some(spare))
    }

    fn commit(&mut self, amount: usize) -> Result<(), CommitError<Infallible>> {
        self.len += amount;
        self.offered -= amount;
        Ok(())
    }
}

#[test]
fn public_interfaces_are_instantiatable() {
    let mut source = DummySource;
    black_box(source.chunk().unwrap());
    source.consume(0);

    let mut sink = DummySink;
    black_box(sink.spare().unwrap());
    sink.commit(0).unwrap();

    let mut plain_reader = DummyReaderWrapper::new(DummyReader::new(), DummyCodec);
    let mut out = [0u8; DUMMY.len()];
    black_box(plain_reader.read(&mut out).unwrap());

    let mut boundary_reader = DummyReaderWrapper::new(DummyReader::new(), DummyBoundaryCodec);
    black_box(boundary_reader.read(&mut out).unwrap());

    let mut writer = DummyWriterWrapper::new(DummyWriter::new(), DummyCodec);
    black_box(writer.write(DUMMY).unwrap());
    black_box(writer.finish().unwrap());
}

#[cfg(feature = "alloc")]
#[test]
fn a_plain_codec_can_be_boxed() {
    let mut out = [0u8; DUMMY.len()];

    let boxed: Box<dyn Codec> = Box::new(DummyCodec);
    let mut writer = DummyWriterWrapper::new(DummyWriter::new(), boxed);
    black_box(writer.write(DUMMY).unwrap());
    black_box(writer.finish().unwrap());

    let boxed: Box<dyn Codec> = Box::new(DummyCodec);
    let mut reader = DummyReaderWrapper::new(DummyReader::new(), boxed);
    black_box(reader.read(&mut out).unwrap());
}

#[test]
fn a_plain_codec_can_be_lent_as_mut() {
    let mut plain_codec = DummyCodec;
    let mut writer = DummyWriterWrapper::new(DummyWriter::new(), &mut plain_codec);
    black_box(writer.write(DUMMY).unwrap());
    black_box(writer.finish().unwrap());
    black_box(plain_codec.finish(&mut []).unwrap());
}

#[test]
fn a_plain_codec_can_be_lent_as_mut_dyn() {
    let mut codec = DummyCodec;
    let lent: &mut dyn Codec = &mut codec;
    let mut writer = DummyWriterWrapper::new(DummyWriter::new(), lent);
    black_box(writer.write(DUMMY).unwrap());
    black_box(writer.finish().unwrap());
    black_box(codec.finish(&mut []).unwrap());
}

#[test]
fn a_plain_codec_can_move_to_a_thread() {
    let mut writer = DummyWriterWrapper::new(DummyWriter::new(), DummyCodec);
    std::thread::spawn(move || {
        black_box(writer.write(DUMMY).unwrap());
        black_box(writer.finish().unwrap());
    })
    .join()
    .unwrap();
}

#[test]
fn a_lent_plain_codec_can_move_to_a_scoped_thread() {
    let mut codec = DummyCodec;
    std::thread::scope(|scope| {
        let lent: &mut (dyn Codec + Send) = &mut codec;
        scope.spawn(move || {
            let mut writer = DummyWriterWrapper::new(DummyWriter::new(), lent);
            black_box(writer.write(DUMMY).unwrap());
            black_box(writer.finish().unwrap());
        });
    });
    black_box(codec.finish(&mut []).unwrap());
}

#[cfg(feature = "alloc")]
#[test]
fn a_boxed_plain_codec_can_move_to_a_thread() {
    let boxed: Box<dyn Codec + Send + Sync> = Box::new(DummyCodec);
    std::thread::spawn(move || {
        let mut writer = DummyWriterWrapper::new(DummyWriter::new(), boxed);
        black_box(writer.write(DUMMY).unwrap());
        black_box(writer.finish().unwrap());
    })
    .join()
    .unwrap();
}

#[cfg(feature = "alloc")]
#[test]
fn a_boundary_aware_codec_can_be_boxed() {
    let mut out = [0u8; DUMMY.len()];

    let boxed: Box<dyn BoundaryAwareCodec> = Box::new(DummyBoundaryCodec);
    let mut reader = DummyReaderWrapper::new(DummyReader::new(), boxed);
    black_box(reader.read(&mut out).unwrap());

    let boxed: Box<dyn BoundaryAwareCodec> = Box::new(DummyBoundaryCodec);
    black_box(stream_to_stream(&mut DummyReader::new(), boxed, &mut DummyWriter::new()).unwrap());
}

#[test]
fn a_boundary_aware_codec_can_be_lent_as_mut() {
    let mut out = [0u8; DUMMY.len()];

    let mut boundary_codec = DummyBoundaryCodec;
    let mut reader = DummyReaderWrapper::new(DummyReader::new(), &mut boundary_codec);
    black_box(reader.read(&mut out).unwrap());
    black_box(
        stream_to_stream(
            &mut DummyReader::new(),
            &mut boundary_codec,
            &mut DummyWriter::new(),
        )
        .unwrap(),
    );
    black_box(boundary_codec.finish(&mut []).unwrap());
}

#[test]
fn a_boundary_aware_codec_can_be_lent_as_mut_dyn() {
    let mut out = [0u8; DUMMY.len()];

    let mut codec = DummyBoundaryCodec;
    let lent: &mut dyn BoundaryAwareCodec = &mut codec;
    let mut reader = DummyReaderWrapper::new(DummyReader::new(), lent);
    black_box(reader.read(&mut out).unwrap());

    let lent: &mut dyn BoundaryAwareCodec = &mut codec;
    black_box(stream_to_stream(&mut DummyReader::new(), lent, &mut DummyWriter::new()).unwrap());
    black_box(codec.finish(&mut []).unwrap());
}

#[test]
fn a_boundary_aware_codec_can_move_to_a_thread() {
    let mut reader = DummyReaderWrapper::new(DummyReader::new(), DummyBoundaryCodec);
    std::thread::spawn(move || {
        let mut out = [0u8; DUMMY.len()];
        black_box(reader.read(&mut out).unwrap());
    })
    .join()
    .unwrap();
}

#[test]
fn a_lent_boundary_aware_codec_can_move_to_a_scoped_thread() {
    let mut codec = DummyBoundaryCodec;
    std::thread::scope(|scope| {
        let lent: &mut (dyn BoundaryAwareCodec + Send) = &mut codec;
        scope.spawn(move || {
            black_box(
                stream_to_stream(&mut DummyReader::new(), lent, &mut DummyWriter::new()).unwrap(),
            );
        });
    });
    black_box(codec.finish(&mut []).unwrap());
}

#[cfg(feature = "alloc")]
#[test]
fn a_boxed_boundary_aware_codec_can_move_to_a_thread() {
    let boxed: Box<dyn BoundaryAwareCodec + Send> = Box::new(DummyBoundaryCodec);
    std::thread::spawn(move || {
        black_box(
            stream_to_stream(&mut DummyReader::new(), boxed, &mut DummyWriter::new()).unwrap(),
        );
    })
    .join()
    .unwrap();

    let boxed: Box<dyn BoundaryAwareCodec + Send + Sync> = Box::new(DummyBoundaryCodec);
    std::thread::spawn(move || {
        black_box(
            stream_to_stream(&mut DummyReader::new(), boxed, &mut DummyWriter::new()).unwrap(),
        );
    })
    .join()
    .unwrap();
}

#[test]
fn a_sink_can_be_chosen_at_run_time() {
    for to_dummy in [true, false] {
        let mut dummy_writer = DummyWriter::new();
        let mut buffer = [0u8; DUMMY.len()];
        let mut slice_sink = SliceSink::new(&mut buffer);
        let sink: &mut dyn Sink<Error = Infallible> = if to_dummy {
            &mut dummy_writer
        } else {
            &mut slice_sink
        };
        black_box(stream_to_stream(&mut DummyReader::new(), DummyCodec, sink).unwrap());
    }
}

#[test]
fn a_source_can_be_chosen_at_run_time() {
    for from_dummy in [true, false] {
        let mut dummy_reader = DummyReader::new();
        let mut slice_source = SliceSource::new(DUMMY);
        let source: &mut dyn Source<Error = Infallible> = if from_dummy {
            &mut dummy_reader
        } else {
            &mut slice_source
        };
        black_box(stream_to_stream(source, DummyCodec, &mut DummyWriter::new()).unwrap());
    }
}

#[test]
fn the_shared_io_drivers_accept_dyn_sources_and_sinks() {
    let mut out = [0u8; DUMMY.len()];

    let mut dummy_writer = DummyWriter::new();
    let sink: &mut dyn Sink<Error = Infallible> = &mut dummy_writer;
    let mut pump = Pump::new(DummyCodec);
    black_box(pump_write(&mut pump, sink, DUMMY).unwrap());
    pump_flush(&mut pump, sink).unwrap();
    pump_finish(&mut pump, sink).unwrap();

    let mut dummy_reader = DummyReader::new();
    let source: &mut dyn Source<Error = Infallible> = &mut dummy_reader;
    let mut pump = Pump::new(DummyCodec);
    black_box(boundary_aware_pump_read(&mut pump, source, &mut out).unwrap());
}

#[test]
fn a_source_and_a_sink_can_be_lent_as_mut_dyn() {
    let mut out = [0u8; DUMMY.len()];

    let mut dummy_reader = DummyReader::new();
    let lent: &mut dyn Source<Error = Infallible> = &mut dummy_reader;
    let mut reader = DummyReaderWrapper::new(lent, DummyCodec);
    black_box(reader.read(&mut out).unwrap());

    let mut dummy_writer = DummyWriter::new();
    let lent: &mut dyn Sink<Error = Infallible> = &mut dummy_writer;
    let mut writer = DummyWriterWrapper::new(lent, DummyCodec);
    black_box(writer.write(DUMMY).unwrap());
    black_box(writer.finish().unwrap());
    black_box(dummy_writer.spare().unwrap());
}

#[cfg(feature = "alloc")]
#[test]
fn a_source_and_a_sink_can_be_boxed() {
    let mut out = [0u8; DUMMY.len()];

    let boxed: Box<dyn Source<Error = Infallible>> = Box::new(DummyReader::new());
    let mut reader = DummyReaderWrapper::new(boxed, DummyCodec);
    black_box(reader.read(&mut out).unwrap());

    let boxed: Box<dyn Sink<Error = Infallible>> = Box::new(DummyWriter::new());
    let mut writer = DummyWriterWrapper::new(boxed, DummyCodec);
    black_box(writer.write(DUMMY).unwrap());
    black_box(writer.finish().unwrap());
}

#[cfg(all(feature = "alloc", feature = "embedded-io"))]
#[test]
fn the_embedded_io_backend_accepts_boxed_readers_and_writers() {
    use rust_codecs_core::sources_and_sinks::embedded_io::{
        BufReadSource, EmbeddedSink, EmbeddedSource,
    };

    let mut out = [0u8; DUMMY.len()];

    let boxed: Box<dyn embedded_io::Read<Error = Infallible>> = Box::new(DUMMY);
    let mut source = EmbeddedSource::new(boxed, [0u8; DUMMY.len()]).unwrap();
    black_box(source.chunk().unwrap());

    let boxed: Box<dyn embedded_io::BufRead<Error = Infallible>> = Box::new(DUMMY);
    let mut source = BufReadSource::new(boxed);
    black_box(source.chunk().unwrap());

    let boxed: Box<dyn embedded_io::Write<Error = embedded_io::SliceWriteError> + '_> =
        Box::new(&mut out[..]);
    let mut sink = EmbeddedSink::new(boxed, [0u8; DUMMY.len()]).unwrap();
    black_box(sink.spare().unwrap());
}
