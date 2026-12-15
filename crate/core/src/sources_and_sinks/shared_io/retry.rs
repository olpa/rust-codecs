// Backend-independent traits for raw I/O, and their retry logic.
//
// Each trait has its own `is_interrupted` function. An `IsInterrupted`
// trait on the error types does not work. It needs a blanket impl for
// all `embedded_io::Error` types and a concrete impl for
// `std::io::Error`. These impls cannot exist together: a future
// `embedded_io` release can implement its `Error` trait for
// `std::io::Error`, and then the impls overlap. A backend implements
// the traits below on its own wrapper type, so this problem does not
// occur.

use crate::CommitError;

/// A reader that retries interrupted reads.
pub trait EintrRead {
    type Error;

    fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error>;

    /// Whether `err` means "the call was interrupted, try again".
    fn is_interrupted(err: &Self::Error) -> bool;

    /// Call `read` until it returns a count or an error that is not
    /// "interrupted". Return that count or that error.
    fn retry_read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        retry_on_interrupted(|| self.read(buf), Self::is_interrupted)
    }
}

/// A buffered reader that retries interrupted fills.
pub trait EintrFillBuf {
    type Error;

    /// Like `std::io::BufRead::fill_buf`/`embedded_io::BufRead::fill_buf`.
    /// As in both, refill the buffer only "if it is empty": while
    /// unconsumed bytes remain, return them and do not fail.
    fn fill_buf(&mut self) -> Result<&[u8], Self::Error>;

    /// Whether `err` means "the call was interrupted, try again".
    fn is_interrupted(err: &Self::Error) -> bool;

    /// Like `std::io::BufRead::consume`/`embedded_io::BufRead::consume`.
    fn consume(&mut self, amount: usize);

    /// Call `fill_buf` until it returns a buffer or an error that is not
    /// "interrupted". Return that buffer or that error.
    fn retry_fill_buf(&mut self) -> Result<&[u8], Self::Error> {
        loop {
            match self.fill_buf() {
                Ok([]) => {
                    // Return the empty buffer, and do not call
                    // `fill_buf` again. An empty buffer is not always
                    // the end of the input: a file or a pipe can grow.
                    // The caller must see the empty buffer.
                    return Ok(&[]);
                }
                Ok(_) => {
                    // The borrow checker does not let the loop return
                    // this buffer (RFC 2094, NLL problem case #3). So
                    // the method calls `fill_buf` again after the loop.
                    break;
                }
                Err(e) if Self::is_interrupted(&e) => continue,
                Err(e) => return Err(e),
            }
        }
        // This call does not read new bytes. `fill_buf` refills the
        // buffer only "if it is empty", so it returns the same bytes.
        self.fill_buf()
    }
}

/// A writer that retries interrupted writes.
pub trait EintrWrite {
    type Error;

    fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error>;

    /// Whether `err` means "the call was interrupted, try again".
    fn is_interrupted(err: &Self::Error) -> bool;

    /// The error for a `write` that returns 0 for a buffer that is
    /// not empty.
    fn zero_write_error() -> Self::Error;

    /// Write all of `buf`. Call `write` again after an "interrupted"
    /// error.
    ///
    /// Unlike `std::io::Write::write_all`, the error gives the count of
    /// bytes of `buf` that were written before the error, in
    /// [`CommitError::committed`].
    fn retry_write_all(&mut self, buf: &[u8]) -> Result<(), CommitError<Self::Error>> {
        let mut sent = 0;
        while sent < buf.len() {
            match retry_on_interrupted(|| self.write(&buf[sent..]), Self::is_interrupted) {
                Ok(0) => return Err(CommitError::new(sent, Self::zero_write_error())),
                Ok(n) => sent += n,
                Err(error) => return Err(CommitError::new(sent, error)),
            }
        }
        Ok(())
    }
}

/// Call `attempt` until it returns a value or an error that is not
/// "interrupted". Return that value or that error.
fn retry_on_interrupted<T, E>(
    mut attempt: impl FnMut() -> Result<T, E>,
    is_interrupted: impl Fn(&E) -> bool,
) -> Result<T, E> {
    loop {
        match attempt() {
            Ok(value) => return Ok(value),
            Err(e) if is_interrupted(&e) => continue,
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{EintrFillBuf, EintrRead, EintrWrite};
    use crate::codecs::test_support::Collected;
    use crate::CommitError;

    fn is_interrupted(e: &&str) -> bool {
        *e == "eintr"
    }

    /// Yields `data` one byte per real call, alternating an
    /// `Interrupted` error in between every two real calls (real,
    /// eintr, real, eintr, ...).
    struct FlakyBytes<'a> {
        remaining: &'a [u8],
        interrupt_next: bool,
    }

    impl<'a> FlakyBytes<'a> {
        fn new(data: &'a [u8]) -> Self {
            Self {
                remaining: data,
                interrupt_next: false,
            }
        }
    }

    impl EintrRead for FlakyBytes<'_> {
        type Error = &'static str;

        fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
            if self.interrupt_next {
                self.interrupt_next = false;
                return Err("eintr");
            }
            self.interrupt_next = true;
            let Some((&byte, rest)) = self.remaining.split_first() else {
                return Ok(0);
            };
            self.remaining = rest;
            buf[0] = byte;
            Ok(1)
        }

        fn is_interrupted(err: &Self::Error) -> bool {
            is_interrupted(err)
        }
    }

    #[test]
    fn retry_read_reads_hello_through_eintr() {
        let mut source = FlakyBytes::new(b"hello");
        let mut got = Collected::new();
        let mut byte = [0u8; 1];
        while source.retry_read(&mut byte).unwrap() == 1 {
            got.extend_from_slice(&byte);
        }
        assert_eq!(got.as_slice(), b"hello");
    }

    /// The `fill_buf`-shaped counterpart to [`FlakyBytes`]: a fetched
    /// byte is held as "pending" and handed back on every call until
    /// `consume` clears it, since a real `fill_buf` doesn't forget an
    /// unconsumed byte just because it's asked for again — only
    /// fetching a *new* byte can hit an `Interrupted`.
    struct FlakyFillBuf<'a> {
        remaining: &'a [u8],
        pending: Option<u8>,
        interrupt_next: bool,
        attempts: usize,
        one: [u8; 1],
    }

    impl<'a> FlakyFillBuf<'a> {
        fn new(data: &'a [u8]) -> Self {
            Self {
                remaining: data,
                pending: None,
                interrupt_next: false,
                attempts: 0,
                one: [0],
            }
        }
    }

    impl EintrFillBuf for FlakyFillBuf<'_> {
        type Error = &'static str;

        fn fill_buf(&mut self) -> Result<&[u8], Self::Error> {
            let byte = match self.pending {
                Some(byte) => byte,
                None => {
                    self.attempts += 1;
                    if self.interrupt_next {
                        self.interrupt_next = false;
                        return Err("eintr");
                    }
                    self.interrupt_next = true;
                    let Some((&byte, rest)) = self.remaining.split_first() else {
                        return Ok(&[]);
                    };
                    self.remaining = rest;
                    self.pending = Some(byte);
                    byte
                }
            };
            self.one[0] = byte;
            Ok(&self.one[..])
        }

        fn is_interrupted(err: &Self::Error) -> bool {
            is_interrupted(err)
        }

        fn consume(&mut self, amount: usize) {
            if amount > 0 {
                self.pending = None;
            }
        }
    }

    #[test]
    fn retry_fill_buf_reads_hello_through_eintr() {
        let mut source = FlakyFillBuf::new(b"hello");
        let mut got = Collected::new();
        loop {
            let len = {
                let buf = source.retry_fill_buf().unwrap();
                if buf.is_empty() {
                    break;
                }
                got.extend_from_slice(buf);
                buf.len()
            };
            source.consume(len);
        }
        assert_eq!(got.as_slice(), b"hello");
    }

    #[test]
    fn retry_fill_buf_returns_empty_immediately_at_eof() {
        // An empty `Ok` is EOF, not "try again": returned straight
        // from the loop, without the extra re-fetch call a non-empty
        // result needs.
        let mut source = FlakyFillBuf::new(b"");
        let buf = source.retry_fill_buf().unwrap();
        assert!(buf.is_empty());
        assert_eq!(source.attempts, 1);
    }

    /// Accepts one byte of whatever `buf` offers per real call,
    /// alternating an `Interrupted` error in between every two real
    /// calls, the same pattern as [`FlakyBytes`].
    struct FlakyWriter {
        written: Collected,
        interrupt_next: bool,
    }

    impl FlakyWriter {
        fn new() -> Self {
            Self {
                written: Collected::new(),
                interrupt_next: false,
            }
        }
    }

    impl EintrWrite for FlakyWriter {
        type Error = &'static str;

        fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            if self.interrupt_next {
                self.interrupt_next = false;
                return Err("eintr");
            }
            self.interrupt_next = true;
            self.written.extend_from_slice(&buf[..1]);
            Ok(1)
        }

        fn is_interrupted(err: &Self::Error) -> bool {
            is_interrupted(err)
        }

        fn zero_write_error() -> Self::Error {
            "unreachable"
        }
    }

    #[test]
    fn retry_write_all_writes_hello_through_eintr() {
        let mut sink = FlakyWriter::new();
        sink.retry_write_all(b"hello").unwrap();
        assert_eq!(sink.written.as_slice(), b"hello");
    }

    /// A writer that always writes 0 bytes.
    struct AlwaysZero;

    impl EintrWrite for AlwaysZero {
        type Error = &'static str;

        fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            assert!(!buf.is_empty());
            Ok(0)
        }

        fn is_interrupted(err: &Self::Error) -> bool {
            is_interrupted(err)
        }

        fn zero_write_error() -> Self::Error {
            "zero-write"
        }
    }

    #[test]
    fn retry_write_all_escalates_a_zero_length_write_to_the_given_error() {
        let result = AlwaysZero.retry_write_all(b"x");
        assert_eq!(result, Err(CommitError::new(0, "zero-write")));
    }

    /// A writer that writes 1 byte for each call. After 2 bytes, it
    /// fails.
    struct TwoThenFail {
        written: usize,
    }

    impl EintrWrite for TwoThenFail {
        type Error = &'static str;

        fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            if self.written == 2 {
                return Err("would-block");
            }
            self.written += 1;
            Ok(buf.len().min(1))
        }

        fn is_interrupted(err: &Self::Error) -> bool {
            is_interrupted(err)
        }

        fn zero_write_error() -> Self::Error {
            "unreachable"
        }
    }

    // The writer takes 2 bytes, then fails. The error must report the
    // 2 bytes, so that the caller knows what reached the destination.
    #[test]
    fn retry_write_all_reports_the_bytes_written_before_an_error() {
        let result = TwoThenFail { written: 0 }.retry_write_all(b"abc");
        assert_eq!(result, Err(CommitError::new(2, "would-block")));
    }
}
