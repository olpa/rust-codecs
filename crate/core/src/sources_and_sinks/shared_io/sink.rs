use super::retry::EintrWrite;
use crate::{CommitError, EmptyBufferError, Sink};

/// A `Sink` over any [`EintrWrite`], staging writes in an owned
/// scratch buffer.
pub struct ScratchSink<W, S> {
    inner: W,
    buffer: S,
    /// The length of the offer, from the start of `buffer`.
    offered: usize,
    /// The bytes of the offer that are already sent. The rest of the
    /// offer is `buffer[sent..offered]`.
    sent: usize,
}

/// It shows the number of offered and sent bytes, but not the bytes.
impl<W: core::fmt::Debug, S> core::fmt::Debug for ScratchSink<W, S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ScratchSink")
            .field("inner", &self.inner)
            .field("offered", &self.offered)
            .field("sent", &self.sent)
            .finish_non_exhaustive()
    }
}

impl<W: EintrWrite, S: AsMut<[u8]>> ScratchSink<W, S> {
    /// Build a `ScratchSink`.
    ///
    /// # Errors
    ///
    /// Fails on an empty `buffer`.
    pub fn new(inner: W, mut buffer: S) -> Result<Self, EmptyBufferError> {
        if buffer.as_mut().is_empty() {
            return Err(EmptyBufferError);
        }
        Ok(Self {
            inner,
            buffer,
            offered: 0,
            sent: 0,
        })
    }

    pub fn get_ref(&self) -> &W {
        &self.inner
    }

    pub fn get_mut(&mut self) -> &mut W {
        &mut self.inner
    }

    /// Reclaim the writer, and discard the scratch buffer. The bytes of
    /// the offer that were not sent are lost: the bytes not handed to
    /// `commit`, and the bytes that a failed `commit` did not send.
    pub fn into_inner(self) -> W {
        self.inner
    }

    /// Reclaim both the writer and the scratch buffer. If the buffer
    /// holds uncommitted bytes, treat them as lost.
    pub fn into_parts(self) -> (W, S) {
        (self.inner, self.buffer)
    }
}

impl<W: EintrWrite, S: AsMut<[u8]>> Sink for ScratchSink<W, S> {
    type Error = W::Error;

    fn spare(&mut self) -> Result<Option<&mut [u8]>, Self::Error> {
        let buf = self.buffer.as_mut();
        self.offered = buf.len();
        self.sent = 0;
        Ok(Some(buf))
    }

    fn commit(&mut self, amount: usize) -> Result<(), CommitError<Self::Error>> {
        let rest = self.offered - self.sent;
        debug_assert!(
            amount <= rest,
            "commit({amount}) exceeds the {rest} bytes still offered by spare()"
        );
        let end = self.sent + amount.min(rest);
        let result = self
            .inner
            .retry_write_all(&self.buffer.as_mut()[self.sent..end]);
        // On error, the state is as after `commit(committed)`.
        self.sent = match &result {
            Ok(()) => end,
            Err(error) => (self.sent + error.committed).min(end),
        };
        result
    }
}

#[cfg(test)]
mod tests {
    use super::{EintrWrite, ScratchSink};
    use crate::{CommitError, Sink};

    /// A writer double that records the bytes it gets, to prove that
    /// `ScratchSink` actually reaches the wrapped writer. Panics if a
    /// test writes more than 32 bytes.
    ///
    /// If `fail_after` is `Some(k)`, the writer writes at most `k`
    /// bytes. Then one `write` fails, and the writer works normally
    /// again.
    #[derive(Default)]
    struct RecordingWriter {
        bytes: [u8; 32],
        written: usize,
        fail_after: Option<usize>,
    }

    impl RecordingWriter {
        fn fails_after(k: usize) -> Self {
            Self {
                fail_after: Some(k),
                ..Self::default()
            }
        }

        fn received(&self) -> &[u8] {
            &self.bytes[..self.written]
        }
    }

    impl EintrWrite for RecordingWriter {
        type Error = &'static str;

        fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            let take = match self.fail_after {
                Some(0) => {
                    self.fail_after = None;
                    return Err("would-block");
                }
                Some(k) => {
                    let take = k.min(buf.len());
                    self.fail_after = Some(k - take);
                    take
                }
                None => buf.len(),
            };
            let end = self.written + take;
            self.bytes[self.written..end].copy_from_slice(&buf[..take]);
            self.written = end;
            Ok(take)
        }

        fn is_interrupted(_err: &Self::Error) -> bool {
            false
        }

        fn zero_write_error() -> Self::Error {
            "zero-write"
        }
    }

    // The writer takes "ab" of "abcde", then fails. The state is as
    // after `commit(2)`, so "cde" stays offered. The next commit sends
    // it.
    #[test]
    fn commit_after_an_error_sends_the_rest_of_the_offer() {
        let mut output = ScratchSink::new(RecordingWriter::fails_after(2), [0u8; 8]).unwrap();
        output.spare().unwrap().unwrap()[..5].copy_from_slice(b"abcde");

        // Act
        let error = output.commit(5).unwrap_err();
        output.commit(3).unwrap();

        assert_eq!(error, CommitError::new(2, "would-block"));
        assert_eq!(output.get_ref().received(), b"abcde");
    }

    // After an error, `spare` ends the offer. The bytes that were not
    // sent are dropped.
    #[test]
    fn spare_after_an_error_drops_the_rest_of_the_offer() {
        let mut output = ScratchSink::new(RecordingWriter::fails_after(2), [0u8; 8]).unwrap();
        output.spare().unwrap().unwrap()[..5].copy_from_slice(b"abcde");
        output.commit(5).unwrap_err();

        // Act
        output.spare().unwrap().unwrap()[..2].copy_from_slice(b"xy");
        output.commit(2).unwrap();

        assert_eq!(output.get_ref().received(), b"abxy");
    }

    // The rest of the offer stays offered after a successful commit
    // too. A second commit without `spare` sends the next bytes.
    #[test]
    fn commit_after_a_success_sends_the_next_bytes_of_the_offer() {
        let mut output = ScratchSink::new(RecordingWriter::default(), [0u8; 8]).unwrap();
        output.spare().unwrap().unwrap()[..5].copy_from_slice(b"abcde");

        // Act
        output.commit(2).unwrap();
        output.commit(3).unwrap();

        assert_eq!(output.get_ref().received(), b"abcde");
    }

    #[test]
    fn spare_offers_the_whole_buffer() {
        let mut output = ScratchSink::new(RecordingWriter::default(), [0u8; 6]).unwrap();
        assert_eq!(output.spare().unwrap().unwrap().len(), 6);
    }

    #[test]
    fn spare_without_commit_is_reissuable() {
        let mut output = ScratchSink::new(RecordingWriter::default(), [0u8; 6]).unwrap();
        let first_len = output.spare().unwrap().unwrap().len();
        let second_len = output.spare().unwrap().unwrap().len();
        assert_eq!(first_len, second_len);
    }

    #[test]
    fn commit_writes_only_the_committed_prefix_through() {
        let mut output = ScratchSink::new(RecordingWriter::default(), [0u8; 8]).unwrap();
        let spare = output.spare().unwrap().unwrap();
        spare[..5].copy_from_slice(b"abcde");
        output.commit(3).unwrap();
        let inner = output.get_ref();
        assert_eq!(&inner.bytes[..inner.written], b"abc");
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic]
    fn commit_more_than_offered_panics_in_debug() {
        let mut output = ScratchSink::new(RecordingWriter::default(), [0u8; 4]).unwrap();
        output.spare().unwrap();
        output.commit(5).unwrap();
    }

    #[test]
    #[cfg(not(debug_assertions))]
    fn commit_more_than_offered_clamps_in_release() {
        let mut output = ScratchSink::new(RecordingWriter::default(), [0u8; 4]).unwrap();
        output.spare().unwrap();
        output.commit(5).unwrap();
        let inner = output.get_ref();
        assert_eq!(inner.written, 4);
    }
}
