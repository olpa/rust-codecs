use std::io::{BufRead, Read, Write};

use crate::sources_and_sinks::shared_io::{
    retry_write_all, EintrFillBuf, EintrRead, LendingSource, RetryingWrite, ScratchSink,
    ScratchSource,
};
use crate::{CommitError, Sink, Source};

fn is_interrupted(e: &std::io::Error) -> bool {
    e.kind() == std::io::ErrorKind::Interrupted
}

/// Wraps a `std::io::Read`, recognizing `Interrupted`.
#[derive(Debug)]
struct StdReader<R>(R);

impl<R: Read> EintrRead for StdReader<R> {
    type Error = std::io::Error;

    fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        self.0.read(buf)
    }

    fn is_interrupted(err: &Self::Error) -> bool {
        is_interrupted(err)
    }
}

/// A `Source` over `std::io::Read`, reading into an owned scratch
/// buffer.
#[derive(Debug)]
pub struct StdSource<R, S>(ScratchSource<StdReader<R>, S>);

impl<R: Read, S: AsMut<[u8]>> StdSource<R, S> {
    /// Build a `StdSource`.
    ///
    /// # Errors
    ///
    /// Fails on an empty `buffer`.
    pub fn new(inner: R, buffer: S) -> Result<Self, crate::EmptyBufferError> {
        Ok(Self(ScratchSource::new(StdReader(inner), buffer)?))
    }

    pub fn get_ref(&self) -> &R {
        &self.0.get_ref().0
    }

    pub fn get_mut(&mut self) -> &mut R {
        &mut self.0.get_mut().0
    }

    /// Reclaim the reader, discarding the scratch buffer and any
    /// unconsumed bytes still in it.
    pub fn into_inner(self) -> R {
        self.0.into_inner().0
    }

    /// Reclaim both the reader and the scratch buffer. If the buffer
    /// holds unconsumed bytes, treat them as lost.
    pub fn into_parts(self) -> (R, S) {
        let (reader, buffer) = self.0.into_parts();
        (reader.0, buffer)
    }
}

impl<R, S: AsRef<[u8]>> StdSource<R, S> {
    /// The bytes that the reader pulled into the scratch buffer and that
    /// the caller did not `consume` yet.
    pub fn pending(&self) -> &[u8] {
        self.0.pending()
    }
}

impl<R: Read, S: AsMut<[u8]>> Source for StdSource<R, S> {
    type Error = std::io::Error;

    fn chunk(&mut self) -> Result<Option<&[u8]>, Self::Error> {
        self.0.chunk()
    }

    fn consume(&mut self, amount: usize) {
        self.0.consume(amount);
    }
}

/// Wraps a `std::io::BufRead`, recognizing `Interrupted`.
#[derive(Debug)]
struct StdBufReader<R>(R);

impl<R: BufRead> EintrFillBuf for StdBufReader<R> {
    type Error = std::io::Error;

    fn fill_buf(&mut self) -> Result<&[u8], Self::Error> {
        self.0.fill_buf()
    }

    fn is_interrupted(err: &Self::Error) -> bool {
        is_interrupted(err)
    }

    fn consume(&mut self, amount: usize) {
        self.0.consume(amount);
    }
}

/// A `Source` over `std::io::BufRead`, using the `BufRead`'s buffer
/// directly to expose input as `u8` slices.
#[derive(Debug)]
pub struct BufReadSource<R>(LendingSource<StdBufReader<R>>);

impl<R: BufRead> BufReadSource<R> {
    pub fn new(inner: R) -> Self {
        Self(LendingSource::new(StdBufReader(inner)))
    }

    pub fn get_ref(&self) -> &R {
        &self.0.get_ref().0
    }

    pub fn get_mut(&mut self) -> &mut R {
        &mut self.0.get_mut().0
    }

    /// Return the wrapped reader. Unlike `StdSource::into_inner`,
    /// nothing is lost — there's no scratch buffer to discard.
    pub fn into_inner(self) -> R {
        self.0.into_inner().0
    }
}

impl<R: BufRead> Source for BufReadSource<R> {
    type Error = std::io::Error;

    fn chunk(&mut self) -> Result<Option<&[u8]>, Self::Error> {
        self.0.chunk()
    }

    fn consume(&mut self, amount: usize) {
        self.0.consume(amount);
    }
}

/// Wraps a `std::io::Write`, retrying via `retry_write_all`. It does
/// not use `std::io::Write::write_all`, because that function does not
/// tell how many bytes it wrote before an error.
#[derive(Debug)]
struct StdWriter<W>(W);

impl<W: Write> RetryingWrite for StdWriter<W> {
    type Error = std::io::Error;

    fn retrying_write_all(&mut self, buf: &[u8]) -> Result<(), CommitError<Self::Error>> {
        retry_write_all(&mut self.0, W::write, buf, is_interrupted, || {
            std::io::ErrorKind::WriteZero.into()
        })
    }
}

/// A `Sink` over `std::io::Write`, staging writes in an owned scratch
/// buffer.
#[derive(Debug)]
pub struct StdSink<W, S>(ScratchSink<StdWriter<W>, S>);

impl<W: Write, S: AsMut<[u8]>> StdSink<W, S> {
    /// Build a `StdSink`.
    ///
    /// # Errors
    ///
    /// Fails on an empty `buffer`.
    pub fn new(inner: W, buffer: S) -> Result<Self, crate::EmptyBufferError> {
        Ok(Self(ScratchSink::new(StdWriter(inner), buffer)?))
    }

    pub fn get_ref(&self) -> &W {
        &self.0.get_ref().0
    }

    pub fn get_mut(&mut self) -> &mut W {
        &mut self.0.get_mut().0
    }

    /// Reclaim the writer, discarding the scratch buffer and any
    /// uncommitted staged bytes.
    pub fn into_inner(self) -> W {
        self.0.into_inner().0
    }

    /// Reclaim both the writer and the scratch buffer. If the buffer
    /// holds uncommitted bytes, treat them as lost.
    pub fn into_parts(self) -> (W, S) {
        let (writer, buffer) = self.0.into_parts();
        (writer.0, buffer)
    }
}

impl<W: Write, S: AsMut<[u8]>> Sink for StdSink<W, S> {
    type Error = std::io::Error;

    fn spare(&mut self) -> Result<Option<&mut [u8]>, Self::Error> {
        self.0.spare()
    }

    fn commit(&mut self, amount: usize) -> Result<(), CommitError<Self::Error>> {
        self.0.commit(amount)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::{is_interrupted, StdSink, StdSource};
    use crate::identity::identity;
    use crate::stream_to_stream;
    use crate::Sink;

    #[test]
    fn is_interrupted_recognizes_the_std_io_kind() {
        assert!(is_interrupted(&std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "eintr"
        )));
        assert!(!is_interrupted(&std::io::Error::other("boom")));
    }

    /// Takes 1 byte per call. Then it returns `WouldBlock`.
    struct OneByteThenWouldBlock {
        received: Vec<u8>,
    }

    impl std::io::Write for OneByteThenWouldBlock {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if !self.received.is_empty() {
                return Err(std::io::ErrorKind::WouldBlock.into());
            }
            self.received.push(buf[0]);
            Ok(1)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    // Issue #20. The writer takes "a" of "abc", then fails. The error of
    // `commit` must report the 1 byte that reached the writer.
    #[test]
    fn std_sink_commit_reports_the_bytes_written_before_an_error() {
        let writer = OneByteThenWouldBlock {
            received: Vec::new(),
        };
        let mut output = StdSink::new(writer, [0u8; 8]).unwrap();
        output.spare().unwrap().unwrap()[..3].copy_from_slice(b"abc");

        // Act
        let error = output.commit(3).unwrap_err();

        assert_eq!(error.committed, 1);
        assert_eq!(error.error.kind(), std::io::ErrorKind::WouldBlock);
        assert_eq!(output.get_ref().received, b"a");
    }

    #[test]
    fn std_source_feeds_std_sink_end_to_end() {
        let mut input = StdSource::new(Cursor::new(b"std to std".as_slice()), [0u8; 3]).unwrap();
        let mut output = StdSink::new(Vec::new(), [0u8; 3]).unwrap();
        stream_to_stream(&mut input, identity(), &mut output).unwrap();
        assert_eq!(output.into_inner(), b"std to std");
    }
}
