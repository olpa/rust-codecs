//! Test harness for chaining codecs: folds `--readers` into one `Chain`
//! and `--writers` into another, then copies stdin through the readers,
//! through the writers, to stdout.
//!
//! ```text
//! echo hello | cargo run -p cli -- --readers identity identity rot13 --writers rot13 rot13 identity
//! ```
//!
//! Reader codecs apply in the order listed (first listed runs on the raw
//! bytes first). Writer codecs also apply in the order listed (first
//! listed runs first, closest to the incoming bytes, before reaching
//! stdout).

use std::io::{self, BufRead, Read, Write};

use rust_codecs_core::compcol::{
    CompcolDecoderAsBoundaryAwareCodec, CompcolEncoderAsBoundaryAwareCodec, FlushMode,
};
use rust_codecs_core::encoding_rs::{ErrorMode, FromUtf8AsCodec, ToUtf8AsCodec};
use rust_codecs_core::sources_and_sinks::std_io::{
    BufReadCodecReader, BufReadSource, CodecWriter, StdSink,
};
use rust_codecs_core::{
    stream_to_stream, BoundaryAwareCodec, BoundaryAwareCodecAsCodec, BoundaryAwareProgress, Chain,
    Codec, DrainCodec, DrainProgress, Error, ErrorKind, Progress,
};

/// Staging buffer size for each link in a `--readers`/`--writers` chain.
const STAGING: usize = 4 * 1024;

/// A codec name paired with its constructor.
type CodecEntry = (&'static str, fn() -> Box<dyn Codec>);

/// Single source of truth for known codec names: `make_codec`, the
/// "unknown codec" error, and `--help`'s codec list all read from
/// this instead of repeating the name list.
const CODECS: &[CodecEntry] = &[
    ("identity", || {
        Box::new(rust_codecs_core::identity::identity())
    }),
    ("rot13", || Box::new(rust_codecs_core::rot13::rot13())),
    ("base64-enc", || {
        Box::new(rust_codecs_core::base64_enc::base64_enc())
    }),
    ("base64-dec", || {
        Box::new(rust_codecs_core::base64_dec::base64_dec())
    }),
    ("json-enc", || {
        Box::new(rust_codecs_core::json_enc::json_enc())
    }),
];

/// Prefix of all compcol codec names: `compcol-gzip-enc`.
const COMPCOL_PREFIX: &str = "compcol-";
/// Suffix that selects a compcol encoder: `compcol-gzip-enc`.
const COMPCOL_ENC: &str = "-enc";
/// Suffix that selects a compcol decoder: `compcol-gzip-dec`.
const COMPCOL_DEC: &str = "-dec";

/// Build a codec from a compcol algorithm, named
/// `compcol-<algorithm>-enc` or `compcol-<algorithm>-dec`. `None` if the
/// name does not have this form or compcol has no such encoder or
/// decoder (some algorithms only decode).
///
/// The encoder writes the whole stream at the end of input (`finish`).
/// The decoder expects one stream. See [`SingleStream`].
fn make_compcol_codec(name: &str) -> Option<Box<dyn Codec>> {
    let name = name.strip_prefix(COMPCOL_PREFIX)?;
    if let Some(algorithm) = name.strip_suffix(COMPCOL_ENC) {
        let encoder = compcol_encoder(algorithm)?;
        return Some(Box::new(BoundaryAwareCodecAsCodec::new(
            CompcolEncoderAsBoundaryAwareCodec::new(encoder, FlushMode::Skip),
        )));
    }
    if let Some(algorithm) = name.strip_suffix(COMPCOL_DEC) {
        let decoder = compcol::factory::decoder_by_name(algorithm)?;
        return Some(Box::new(SingleStream::new(
            CompcolDecoderAsBoundaryAwareCodec::new(decoder),
        )));
    }
    None
}

/// A decoder as a [`Codec`], for an input with one stream.
///
/// A compcol decoder reports a boundary at the end of the stream. If
/// the boundary is at the end of the input, this adapter reports it as
/// the normal end. If data follows the boundary, `process` returns an
/// error of the kind [`ErrorKind::CorruptStream`] with the subcode
/// [`SUBCODE_DATA_AFTER_STREAM`].
///
/// After the boundary, the adapter does not call `process_bounded`
/// again. A later call with empty input succeeds. A later call with
/// data returns the same error, with `consumed` and `written` zero.
struct SingleStream<C> {
    inner: C,
    /// The inner codec reported a boundary.
    ended: bool,
}

/// The subcode for data after the end of the stream in [`SingleStream`].
const SUBCODE_DATA_AFTER_STREAM: usize = 1;

impl<C> SingleStream<C> {
    fn new(inner: C) -> Self {
        Self {
            inner,
            ended: false,
        }
    }
}

/// The error for data after the end of the stream.
fn data_after_stream(consumed: usize, written: usize) -> Error {
    Error {
        kind: ErrorKind::CorruptStream,
        codec_subcode: SUBCODE_DATA_AFTER_STREAM,
        consumed,
        written,
    }
}

impl<C: DrainCodec> DrainCodec for SingleStream<C> {
    fn flush(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.inner.flush(output)
    }

    fn finish(&mut self, output: &mut [u8]) -> Result<DrainProgress, Error> {
        self.inner.finish(output)
    }
}

impl<C: BoundaryAwareCodec> Codec for SingleStream<C> {
    fn process(&mut self, input: &[u8], output: &mut [u8]) -> Result<Progress, Error> {
        if self.ended {
            if input.is_empty() {
                return Ok(Progress::InputConsumed { written: 0 });
            }
            return Err(data_after_stream(0, 0));
        }
        match self.inner.process_bounded(input, output)? {
            BoundaryAwareProgress::InputConsumed { written } => {
                Ok(Progress::InputConsumed { written })
            }
            BoundaryAwareProgress::OutputFilled { consumed } => {
                Ok(Progress::OutputFilled { consumed })
            }
            BoundaryAwareProgress::Boundary { consumed, written } => {
                self.ended = true;
                if consumed == input.len() {
                    Ok(Progress::InputConsumed { written })
                } else {
                    Err(data_after_stream(consumed, written))
                }
            }
        }
    }
}

/// The compcol encoder for `algorithm`, or `None` if there is none.
///
/// The factory also returns an encoder for decode-only algorithms
/// (`quantum`, `rar5`, ...), but that encoder fails every call with
/// `Unsupported`. Finishing a fresh encoder tells the two apart: a real
/// one writes an empty stream.
fn compcol_encoder(algorithm: &str) -> Option<Box<dyn compcol::Encoder>> {
    use compcol::Encoder as _;
    let mut probe = compcol::factory::encoder_by_name(algorithm)?;
    if let Err(compcol::Error::Unsupported) = probe.finish(&mut [0u8; STAGING]) {
        return None;
    }
    compcol::factory::encoder_by_name(algorithm)
}

/// Names of all compcol codecs, `compcol-<algorithm>-enc` and
/// `compcol-<algorithm>-dec`,
/// for each algorithm that has an encoder or a decoder.
fn compcol_codec_names() -> Vec<String> {
    let mut names = Vec::new();
    for algorithm in compcol::factory::names() {
        if compcol_encoder(algorithm).is_some() {
            names.push(format!("{COMPCOL_PREFIX}{algorithm}{COMPCOL_ENC}"));
        }
        if compcol::factory::decoder_by_name(algorithm).is_some() {
            names.push(format!("{COMPCOL_PREFIX}{algorithm}{COMPCOL_DEC}"));
        }
    }
    names
}

/// Prefix of all encoding_rs codec names: `encoding:shift_jis-dec`.
const ENCODING_PREFIX: &str = "encoding:";
/// Suffix that selects an encoding_rs encoder: `encoding:shift_jis-enc`.
const ENCODING_ENC: &str = "-enc";
/// Optional mode suffix: `encoding:shift_jis-dec:fatal` fails on what
/// the codec cannot convert.
const ENCODING_FATAL: &str = ":fatal";
/// Optional mode suffix: `encoding:shift_jis-dec:replace` replaces what
/// the codec cannot convert. This is the default without a suffix.
const ENCODING_REPLACE: &str = ":replace";
/// Suffix that selects an encoding_rs decoder: `encoding:shift_jis-dec`.
const ENCODING_DEC: &str = "-dec";

/// All encodings of encoding_rs. encoding_rs has no such list, so the
/// list is here. `--list` uses it.
const ENCODINGS: &[&encoding_rs::Encoding] = &[
    encoding_rs::BIG5,
    encoding_rs::EUC_JP,
    encoding_rs::EUC_KR,
    encoding_rs::GB18030,
    encoding_rs::GBK,
    encoding_rs::IBM866,
    encoding_rs::ISO_2022_JP,
    encoding_rs::ISO_8859_2,
    encoding_rs::ISO_8859_3,
    encoding_rs::ISO_8859_4,
    encoding_rs::ISO_8859_5,
    encoding_rs::ISO_8859_6,
    encoding_rs::ISO_8859_7,
    encoding_rs::ISO_8859_8,
    encoding_rs::ISO_8859_8_I,
    encoding_rs::ISO_8859_10,
    encoding_rs::ISO_8859_13,
    encoding_rs::ISO_8859_14,
    encoding_rs::ISO_8859_15,
    encoding_rs::ISO_8859_16,
    encoding_rs::KOI8_R,
    encoding_rs::KOI8_U,
    encoding_rs::MACINTOSH,
    encoding_rs::REPLACEMENT,
    encoding_rs::SHIFT_JIS,
    encoding_rs::UTF_16BE,
    encoding_rs::UTF_16LE,
    encoding_rs::UTF_8,
    encoding_rs::WINDOWS_874,
    encoding_rs::WINDOWS_1250,
    encoding_rs::WINDOWS_1251,
    encoding_rs::WINDOWS_1252,
    encoding_rs::WINDOWS_1253,
    encoding_rs::WINDOWS_1254,
    encoding_rs::WINDOWS_1255,
    encoding_rs::WINDOWS_1256,
    encoding_rs::WINDOWS_1257,
    encoding_rs::WINDOWS_1258,
    encoding_rs::X_MAC_CYRILLIC,
    encoding_rs::X_USER_DEFINED,
];

/// Build a codec from an encoding label, named `encoding:<label>-enc`
/// or `encoding:<label>-dec`, with an optional `:fatal` or `:replace`
/// suffix. `None` if the name does not have this form, or encoding_rs
/// does not know the label.
///
/// The label is any WHATWG label, for example `latin1` or `sjis`. Case
/// does not matter.
///
/// The decoder removes a BOM of its own encoding. By default (and with
/// `:replace`) both directions replace what they cannot convert: the
/// decoder writes U+FFFD, the encoder writes an HTML numeric character
/// reference. With `:fatal`, they fail with an error instead.
///
/// There is no encoder for an encoding that encoding_rs cannot write
/// (UTF-16LE, UTF-16BE, replacement). For these, `new_encoder` gives a
/// UTF-8 encoder, so the name is rejected.
fn make_encoding_codec(name: &str) -> Option<Box<dyn Codec>> {
    let name = name.strip_prefix(ENCODING_PREFIX)?;
    let (name, mode) = if let Some(rest) = name.strip_suffix(ENCODING_FATAL) {
        (rest, ErrorMode::Fatal)
    } else if let Some(rest) = name.strip_suffix(ENCODING_REPLACE) {
        (rest, ErrorMode::Replace)
    } else {
        (name, ErrorMode::Replace)
    };
    if let Some(label) = name.strip_suffix(ENCODING_ENC) {
        let encoding = encoding_rs::Encoding::for_label(label.as_bytes())?;
        if encoding.output_encoding() != encoding {
            return None;
        }
        return Some(Box::new(FromUtf8AsCodec::new(encoding.new_encoder(), mode)));
    }
    if let Some(label) = name.strip_suffix(ENCODING_DEC) {
        let encoding = encoding_rs::Encoding::for_label(label.as_bytes())?;
        return Some(Box::new(ToUtf8AsCodec::new(
            encoding.new_decoder_with_bom_removal(),
            mode,
        )));
    }
    None
}

/// Names of all encoding_rs codecs, `encoding:<name>-enc` and
/// `encoding:<name>-dec`, with the lowercase name of each encoding.
fn encoding_codec_names() -> Vec<String> {
    let mut names = Vec::new();
    for encoding in ENCODINGS {
        let name = encoding.name().to_ascii_lowercase();
        if encoding.output_encoding() == *encoding {
            names.push(format!("{ENCODING_PREFIX}{name}{ENCODING_ENC}"));
        }
        names.push(format!("{ENCODING_PREFIX}{name}{ENCODING_DEC}"));
    }
    names
}

/// The own codec names, then the compcol and encoding_rs codec names.
fn all_codec_names() -> Vec<String> {
    CODECS
        .iter()
        .map(|(name, _)| name.to_string())
        .chain(compcol_codec_names())
        .chain(encoding_codec_names())
        .collect()
}

fn usage() -> String {
    let names = CODECS
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(", ");
    let compcol_names = compcol::factory::names().join(", ");
    format!(
        "\
Test harness for chaining codecs: folds --readers into one Chain and
--writers into another, then copies stdin through the readers, through
the writers, to stdout.

Usage:
  cargo run -p cli -- [--engine copy|stream] [--buffering full|chunk|char] [--readers CODEC...] [--writers CODEC...]
  cargo run -p cli -- --list

Codecs: {names}

Compcol codecs: compcol-ALGORITHM-enc compresses, compcol-ALGORITHM-dec
decompresses (not every algorithm has both; --list prints the exact
names).
The encoder writes the whole stream at the end of input. The decoder
reads one stream (gzip, xz and bzip2 also read concatenated streams).
Algorithms: {compcol_names}

Encoding codecs: encoding:LABEL-dec converts from the encoding to UTF-8,
encoding:LABEL-enc converts from UTF-8 to the encoding. LABEL is any
WHATWG encoding label, for example utf-16le, latin1 or sjis. The decoder
writes U+FFFD for malformed input. The encoder writes an HTML numeric
character reference, such as &#26085;, for a character that the encoding
does not have. Append :fatal to the name (encoding:latin1-enc:fatal) to
fail with an error instead; :replace is the default. UTF-16LE, UTF-16BE
and replacement have no encoder.

Options:
  --list   print every codec name, one per line, and exit

--engine selects which copy path drives the chain: `copy` (default)
wraps the chain in BufReadCodecReader/CodecWriter and drives it with
std::io::copy; `stream` drives the same chain directly via
stream_to_stream over BufReadSource/StdSink, with no Read/Write adapter
in between. BufReadCodecReader's read() returns as soon as a pull from the
wrapped reader produced output, instead of chasing a full buffer. So
it does not wait for enough input to fill std::io::copy's buffer on
an interactive pipe (e.g. a terminal). A codec that holds bytes back,
for example base64 with an incomplete group, can still delay its
output until more input arrives.

--buffering selects when output reaches stdout:
  full   collects the output and writes it in large blocks. Use it for
         pipes and files.
  chunk  (default) flushes stdout after each write of the chain. Output
         that the codecs produced appears at once, also when it has no
         newline (base64, json-enc). The terminal still sends input
         line by line.
  char   does the same as chunk and also turns off line buffering on a
         terminal (echo stays on). Each key press goes through the codecs
         at once. The terminal is restored on exit and on Ctrl-C. Ctrl-D
         still ends the input (it is translated to EOF).
In all modes, a codec that holds bytes back (base64 with an incomplete
group) writes them only when more input arrives or at the end of input.

Reader codecs apply in the order listed (first listed runs on the raw
bytes first). Writer codecs also apply in the order listed (first
listed runs first, closest to the incoming bytes, before reaching
stdout).

Examples:
  echo hello | cargo run -p cli -- --readers identity identity rot13 --writers rot13 rot13 identity
  echo hello | cargo run -p cli -- --readers compcol-gzip-enc --writers compcol-gzip-dec
  echo 日本語 | cargo run -p cli -- --readers encoding:sjis-enc --writers encoding:sjis-dec
"
    )
}

fn make_codec(name: &str) -> Result<Box<dyn Codec>, String> {
    CODECS
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, ctor)| ctor())
        .or_else(|| make_compcol_codec(name))
        .or_else(|| make_encoding_codec(name))
        .ok_or_else(|| {
            let names = all_codec_names().join(", ");
            format!("unknown codec {name:?} (expected one of: {names})")
        })
}

enum Mode {
    None,
    Readers,
    Writers,
}

/// Which copy path drives the composed reader/writer chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Engine {
    /// `BufReadCodecReader`/`CodecWriter` (a `Read`/`Write` adapter
    /// pair) driven by `std::io::copy`.
    Copy,
    /// `BufReadSource`/`StdSink` driven directly by `stream_to_stream`,
    /// with no `Read`/`Write` adapter in between.
    Stream,
}

/// When output reaches stdout, and how the terminal sends input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Buffering {
    /// Stdout in a `BufWriter`: large writes, a flush at the end.
    Full,
    /// Flush stdout after each write of the chain.
    Chunk,
    /// `Chunk`, and the terminal sends each key press at once.
    Char,
}

/// Parsed command line.
#[derive(Debug)]
struct Args {
    engine: Engine,
    readers: Vec<String>,
    writers: Vec<String>,
    /// `--buffering`: when output reaches stdout.
    buffering: Buffering,
}

fn parse_args(args: impl Iterator<Item = String>) -> Result<Args, String> {
    let mut mode = Mode::None;
    let mut engine = Engine::Copy;
    let mut buffering = Buffering::Chunk;
    let mut readers = Vec::new();
    let mut writers = Vec::new();
    let mut args = args.peekable();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--engine" => {
                let value = args
                    .next()
                    .ok_or_else(|| "--engine requires a value (copy or stream)".to_string())?;
                engine = match value.as_str() {
                    "copy" => Engine::Copy,
                    "stream" => Engine::Stream,
                    other => {
                        return Err(format!(
                            "unknown engine {other:?} (expected copy or stream)"
                        ))
                    }
                };
            }
            "--buffering" => {
                let value = args.next().ok_or_else(|| {
                    "--buffering requires a value (full, chunk or char)".to_string()
                })?;
                buffering = match value.as_str() {
                    "full" => Buffering::Full,
                    "chunk" => Buffering::Chunk,
                    "char" => Buffering::Char,
                    other => {
                        return Err(format!(
                            "unknown buffering {other:?} (expected full, chunk or char)"
                        ))
                    }
                };
            }
            "--readers" => mode = Mode::Readers,
            "--writers" => mode = Mode::Writers,
            _ => match mode {
                Mode::None => {
                    return Err(format!(
                        "unexpected argument {arg:?} before --readers/--writers"
                    ))
                }
                Mode::Readers => readers.push(arg),
                Mode::Writers => writers.push(arg),
            },
        }
    }
    Ok(Args {
        engine,
        readers,
        writers,
        buffering,
    })
}

/// Fold `names` into a single `Codec`, first name applied first, closest
/// to the raw bytes. The last codec is the base of the fold. An empty
/// list gives a transparent `identity()`.
fn compose(names: &[String]) -> Result<Box<dyn Codec>, String> {
    let mut codecs = names.iter().rev().map(|name| make_codec(name));
    let mut composed = match codecs.next() {
        Some(codec) => codec?,
        None => return Ok(Box::new(rust_codecs_core::identity::identity())),
    };
    for codec in codecs {
        composed = Box::new(
            Chain::new(codec?, composed, vec![0u8; STAGING])
                .expect("STAGING is non-zero")
                .into_plain_codec(),
        );
    }
    Ok(composed)
}

fn run_io<R: BufRead, W: Write>(
    reader_names: &[String],
    writer_names: &[String],
    input: R,
    output: W,
) -> Result<W, String> {
    let reader_codec = compose(reader_names)?;
    let writer_codec = compose(writer_names)?;

    let mut reader = BufReadCodecReader::new(input, reader_codec);
    let mut writer =
        CodecWriter::new(output, writer_codec, vec![0u8; STAGING]).expect("STAGING is non-zero");

    io::copy(&mut reader, &mut writer).map_err(|e| e.to_string())?;
    let (mut output, _) = writer.finish().map_err(|e| e.to_string())?;
    output.flush().map_err(|e| e.to_string())?;
    Ok(output)
}

/// Same end-to-end behavior as `run_io`, but drives the composed codec
/// directly via `stream_to_stream` over `BufReadSource`/`StdSink` instead
/// of wrapping it in `BufReadCodecReader`/`CodecWriter` and driving it with
/// `std::io::copy`. The reader names and the writer names make one list,
/// because `stream_to_stream` drives one codec between one `Source` and
/// one `Sink`.
fn run_io_stream<R: BufRead, W: Write>(
    reader_names: &[String],
    writer_names: &[String],
    input: R,
    output: W,
) -> Result<W, String> {
    let names: Vec<String> = reader_names.iter().chain(writer_names).cloned().collect();
    let codec = compose(&names)?;

    let mut source = BufReadSource::new(input);
    let mut sink = StdSink::new(output, vec![0u8; STAGING]).expect("STAGING is non-zero");

    stream_to_stream(&mut source, codec, &mut sink).map_err(|e| error_chain(&e))?;
    let mut output = sink.into_inner();
    output.flush().map_err(|e| e.to_string())?;
    Ok(output)
}

/// Print an error and all its sources, separated by ": ".
fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(inner) = source {
        text.push_str(": ");
        text.push_str(&inner.to_string());
        source = inner.source();
    }
    text
}

/// Flushes after every write. `io::stdout()` is a `LineWriter`, which
/// holds bytes back until a newline, defeating per-character output.
struct FlushEachWrite<W: Write>(W);

impl<W: Write> Write for FlushEachWrite<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.0.write(buf)?;
        self.0.flush()?;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

fn run(args: impl Iterator<Item = String>) -> Result<(), String> {
    let Args {
        engine,
        readers,
        writers,
        buffering,
    } = parse_args(args)?;
    let input = io::stdin().lock();
    match buffering {
        Buffering::Full => {
            let output = io::BufWriter::new(io::stdout());
            drive(engine, &readers, &writers, input, output)
        }
        Buffering::Chunk => {
            let output = FlushEachWrite(io::stdout());
            drive(engine, &readers, &writers, input, output)
        }
        Buffering::Char => {
            // Keep the guard alive until the end of `run`: it restores the tty.
            let tty = eager_tty::EagerTty::enable();
            let output = FlushEachWrite(io::stdout());
            if tty.is_some() {
                // In non-canonical mode Ctrl-D is a plain 0x04 byte, so
                // translate it to EOF here.
                drive(engine, &readers, &writers, EofOnCtrlD::new(input), output)
            } else {
                drive(engine, &readers, &writers, input, output)
            }
        }
    }
}

fn drive<R: BufRead, W: Write>(
    engine: Engine,
    readers: &[String],
    writers: &[String],
    input: R,
    output: W,
) -> Result<(), String> {
    match engine {
        Engine::Copy => run_io(readers, writers, input, output).map(drop),
        Engine::Stream => run_io_stream(readers, writers, input, output).map(drop),
    }
}

/// Ends the input at the first Ctrl-D (0x04) byte. A tty in
/// non-canonical mode delivers Ctrl-D as an ordinary byte instead of
/// signalling EOF, so this restores the usual way to end input.
struct EofOnCtrlD<R> {
    inner: R,
    done: bool,
}

impl<R> EofOnCtrlD<R> {
    const CTRL_D: u8 = 0x04;

    fn new(inner: R) -> Self {
        Self { inner, done: false }
    }
}

impl<R: BufRead> Read for EofOnCtrlD<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let n = {
            let buf = self.fill_buf()?;
            let n = buf.len().min(out.len());
            out[..n].copy_from_slice(&buf[..n]);
            n
        };
        self.consume(n);
        Ok(n)
    }
}

impl<R: BufRead> BufRead for EofOnCtrlD<R> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.done {
            return Ok(&[]);
        }
        // Two short borrows: returning the first one on one path and
        // mutating `inner` on another is rejected by the borrow checker.
        let pos = self
            .inner
            .fill_buf()?
            .iter()
            .position(|&b| b == Self::CTRL_D);
        match pos {
            Some(0) => {
                self.done = true;
                self.inner.consume(1);
                Ok(&[])
            }
            Some(i) => Ok(&self.inner.fill_buf()?[..i]),
            None => self.inner.fill_buf(),
        }
    }

    fn consume(&mut self, amount: usize) {
        self.inner.consume(amount);
    }
}

/// Puts the terminal on stdin into non-canonical mode (echo stays on) for the
/// lifetime of the guard, so each key press reaches the program at once. A no-op when stdin is not a tty
/// (or off unix). The old settings come back on drop and on
/// SIGINT/SIGTERM.
#[cfg(unix)]
mod eager_tty {
    use std::cell::UnsafeCell;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Saved(UnsafeCell<libc::termios>);
    // SAFETY: written once before `SAVED_SET` is published, then only read.
    unsafe impl Sync for Saved {}
    static SAVED: Saved = Saved(UnsafeCell::new(unsafe { std::mem::zeroed() }));
    static SAVED_SET: AtomicBool = AtomicBool::new(false);

    pub struct EagerTty;

    extern "C" fn restore_and_die(signum: libc::c_int) {
        // Async-signal-safe calls only.
        unsafe {
            restore();
            libc::signal(signum, libc::SIG_DFL);
            libc::raise(signum);
        }
    }

    unsafe fn restore() {
        if SAVED_SET.load(Ordering::Acquire) {
            libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, SAVED.0.get());
        }
    }

    impl EagerTty {
        pub fn enable() -> Option<Self> {
            // SAFETY: plain termios calls on fd 0; `SAVED` is written
            // before the handlers that read it are installed.
            unsafe {
                if libc::isatty(libc::STDIN_FILENO) != 1 {
                    return None;
                }
                let mut t: libc::termios = std::mem::zeroed();
                if libc::tcgetattr(libc::STDIN_FILENO, &mut t) != 0 {
                    return None;
                }
                *SAVED.0.get() = t;
                SAVED_SET.store(true, Ordering::Release);
                libc::signal(
                    libc::SIGINT,
                    restore_and_die as *const () as libc::sighandler_t,
                );
                libc::signal(
                    libc::SIGTERM,
                    restore_and_die as *const () as libc::sighandler_t,
                );
                t.c_lflag &= !libc::ICANON;
                t.c_cc[libc::VMIN] = 1;
                t.c_cc[libc::VTIME] = 0;
                if libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &t) != 0 {
                    return None;
                }
            }
            Some(Self)
        }
    }

    impl Drop for EagerTty {
        fn drop(&mut self) {
            // SAFETY: see `enable`.
            unsafe { restore() }
        }
    }
}

#[cfg(not(unix))]
mod eager_tty {
    pub struct EagerTty;
    impl EagerTty {
        pub fn enable() -> Option<Self> {
            None
        }
    }
}

/// Installs a no-op `SIGUSR1` handler so the retry-on-`EINTR` path in
/// `BufReadSource` (see
/// `core/src/sources_and_sinks/std_io/adapter.rs`) can be exercised
/// against a real blocking read: send the running process `SIGUSR1`
/// (`kill -USR1 <pid>`) while it's waiting on stdin.
///
/// Without a caught handler, `SIGUSR1`'s default disposition is to
/// terminate the process, so it would never reach the retry logic at
/// all.
///
/// The handler is installed with `sigaction` and without
/// `SA_RESTART`. glibc's `signal()` sets `SA_RESTART`, and then the
/// kernel restarts the interrupted `read` itself, so user space never
/// sees `EINTR`.
#[cfg(unix)]
fn install_sigusr1_handler() {
    extern "C" fn no_op(_signum: libc::c_int) {}
    // SAFETY: `action` is zeroed, then its mask is set to empty and its
    // handler to a plain C function that does nothing, which is safe to
    // run in a signal handler context. `sa_flags` stays 0, so no
    // `SA_RESTART`.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = no_op as *const () as libc::sighandler_t;
        libc::sigemptyset(&mut action.sa_mask);
        if libc::sigaction(libc::SIGUSR1, &action, std::ptr::null_mut()) == -1 {
            eprintln!(
                "warning: cannot install the SIGUSR1 handler: {}",
                std::io::Error::last_os_error()
            );
        }
    }
}

#[cfg(not(unix))]
fn install_sigusr1_handler() {}

fn main() {
    install_sigusr1_handler();

    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print!("{}", usage());
        return;
    }
    if args.iter().any(|a| a == "--list") {
        for name in all_codec_names() {
            println!("{name}");
        }
        return;
    }

    if let Err(err) = run(args.into_iter()) {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::io::{Cursor, Write};
    use std::rc::Rc;

    use rust_codecs_core::rot13::rot13;
    use rust_codecs_core::sources_and_sinks::vec::{VecSink, VecSource};
    use rust_codecs_core::stream_to_stream;

    use super::{
        all_codec_names, compose, make_codec, parse_args, run_io, run_io_stream, Buffering, Engine,
    };

    fn collect(codec: impl rust_codecs_core::Codec, bytes: &[u8]) -> Vec<u8> {
        let mut input = VecSource::new(bytes.to_vec());
        let mut output = VecSink::default();
        stream_to_stream(&mut input, codec, &mut output).unwrap();
        output.into_inner()
    }

    fn names(words: &[&str]) -> Vec<String> {
        words.iter().map(|w| w.to_string()).collect()
    }

    #[test]
    fn end_to_end_round_trip_from_module_doc() {
        // --readers identity identity rot13 nets out to a single rot13
        // on the raw bytes; --writers rot13 rot13 identity nets out to
        // the identity (the two rot13s cancel) — so the whole pipeline
        // is equivalent to running the input through rot13 once.
        let reader_names = names(&["identity", "identity", "rot13"]);
        let writer_names = names(&["rot13", "rot13", "identity"]);
        let input = b"hello";

        let output = run_io(
            &reader_names,
            &writer_names,
            Cursor::new(input.to_vec()),
            Vec::new(),
        )
        .unwrap();

        let expected = collect(rot13(), input);
        assert_eq!(output, expected);
    }

    #[test]
    fn stream_engine_matches_copy_engine() {
        // Same pipeline as `end_to_end_round_trip_from_module_doc`,
        // driven through `stream_to_stream`/`BufReadSource`/`StdSink`
        // instead of `std::io::copy`/`BufReadCodecReader`/`CodecWriter` — both
        // engines must agree on the bytes they produce.
        let reader_names = names(&["identity", "identity", "rot13"]);
        let writer_names = names(&["rot13", "rot13", "identity"]);
        let input = b"hello";

        let copy_output = run_io(
            &reader_names,
            &writer_names,
            Cursor::new(input.to_vec()),
            Vec::new(),
        )
        .unwrap();
        let stream_output = run_io_stream(
            &reader_names,
            &writer_names,
            Cursor::new(input.to_vec()),
            Vec::new(),
        )
        .unwrap();

        assert_eq!(stream_output, copy_output);
    }

    #[test]
    fn parse_args_reads_engine_flag() {
        let a =
            parse_args(names(&["--engine", "stream", "--readers", "rot13"]).into_iter()).unwrap();
        assert_eq!(a.engine, Engine::Stream);
        assert_eq!(a.readers, names(&["rot13"]));
        assert!(a.writers.is_empty());
        assert_eq!(a.buffering, Buffering::Chunk);

        let a = parse_args(names(&["--readers", "rot13"]).into_iter()).unwrap();
        assert_eq!(a.engine, Engine::Copy);
    }

    #[test]
    fn parse_args_reads_buffering_flag() {
        for (value, expected) in [
            ("full", Buffering::Full),
            ("chunk", Buffering::Chunk),
            ("char", Buffering::Char),
        ] {
            let a = parse_args(names(&["--buffering", value, "--writers", "rot13"]).into_iter())
                .unwrap();
            assert_eq!(a.buffering, expected);
            assert_eq!(a.writers, names(&["rot13"]));
        }
    }

    #[test]
    fn parse_args_rejects_unknown_buffering() {
        let err = parse_args(names(&["--buffering", "bogus"]).into_iter()).unwrap_err();
        assert!(err.contains("bogus"));
        let err = parse_args(names(&["--buffering"]).into_iter()).unwrap_err();
        assert!(err.contains("requires a value"));
    }

    #[test]
    fn parse_args_rejects_unknown_engine() {
        let err = parse_args(names(&["--engine", "bogus"]).into_iter()).unwrap_err();
        assert!(err.contains("bogus"));
    }

    #[test]
    fn ctrl_d_ends_input() {
        let mut r = super::EofOnCtrlD::new(Cursor::new(b"ab\x04cd".to_vec()));
        let mut out = Vec::new();
        std::io::Read::read_to_end(&mut r, &mut out).unwrap();
        assert_eq!(out, b"ab");

        // Ctrl-D as the very first byte: immediate EOF.
        let mut r = super::EofOnCtrlD::new(Cursor::new(b"\x04ab".to_vec()));
        let mut out = Vec::new();
        std::io::Read::read_to_end(&mut r, &mut out).unwrap();
        assert!(out.is_empty());
    }

    #[test]
    fn compose_handles_one_name_and_no_names() {
        let input = b"Hello, World! 123";

        let one = compose(&names(&["rot13"])).unwrap();
        assert_eq!(collect(one, input), collect(rot13(), input));

        let none = compose(&[]).unwrap();
        assert_eq!(collect(none, input), input);
    }

    /// A `Write` sink that shares its buffer via `Rc<RefCell<_>>`, so a
    /// clone kept by the test can inspect what's arrived without going
    /// through `CodecWriter::finish` (which consumes the writer).
    #[derive(Clone, Default)]
    struct SharedSink(Rc<RefCell<Vec<u8>>>);

    impl Write for SharedSink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.borrow_mut().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn writer_stack_is_interactive() {
        // `--writers rot13 identity` runs through a `Chain` in
        // `compose`. After one write and a flush, the sink has the
        // transformed bytes, and `finish` was not called.
        //
        // `rot13` holds no bytes back, so the write alone delivers them.
        // This test does not show that `flush` delivers held bytes. The
        // core test `flush_delivers_already_produced_output_without_finalizing_the_codec`
        // checks that.
        let writer_codec = compose(&names(&["rot13", "identity"])).unwrap();
        let sink = SharedSink::default();
        let mut writer = rust_codecs_core::sources_and_sinks::std_io::CodecWriter::new(
            sink.clone(),
            writer_codec,
            vec![0u8; 64],
        )
        .unwrap();

        writer.write_all(b"hi\n").unwrap();
        writer.flush().unwrap();

        let expected = collect(rot13(), b"hi\n");
        assert_eq!(sink.0.borrow().as_slice(), expected.as_slice());
    }

    #[test]
    fn compcol_encoder_matches_across_both_engines() {
        // The encoder never signals Boundary, so it works as a plain Codec.
        let input = b"hello, hello, hello, compcol";
        for enc in ["compcol-gzip-enc", "compcol-zstd-enc"] {
            let readers = names(&[enc]);
            let copy_output =
                run_io(&readers, &[], Cursor::new(input.to_vec()), Vec::new()).unwrap();
            let stream_output =
                run_io_stream(&readers, &[], Cursor::new(input.to_vec()), Vec::new()).unwrap();
            assert_eq!(copy_output, stream_output, "{enc}: copy vs stream");
        }
    }

    #[test]
    fn compcol_decoder_holding_bytes_at_finish_in_one_chain() {
        // In one `Chain`, the decoder fills the output while it still
        // holds decoded bytes, and then `finish` gets an empty output.
        // compcol's `lzx` failed on that until the adapter stopped
        // passing an empty output to compcol.
        let input: Vec<u8> = (0..5000u32)
            .map(|i| {
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
                    [(i.wrapping_mul(2_654_435_761) >> 26) as usize]
            })
            .collect();
        let output = run_io_stream(
            &names(&["compcol-lzx-enc", "compcol-lzx-dec"]),
            &[],
            Cursor::new(input.clone()),
            Vec::new(),
        )
        .unwrap();
        assert_eq!(output, input);
    }

    #[test]
    fn compcol_decoder_accepts_a_boundary_at_the_end_of_the_input() {
        // These decoders report the stream end from `decode`, before
        // `finish`. The adapter reports it as `Boundary`.
        let input = b"hello, hello, hello, compcol";
        for algorithm in ["zlib", "zstd", "deflate", "brotli"] {
            let readers = names(&[
                &format!("compcol-{algorithm}-enc"),
                &format!("compcol-{algorithm}-dec"),
            ]);
            let copy_output =
                run_io(&readers, &[], Cursor::new(input.to_vec()), Vec::new()).unwrap();
            assert_eq!(copy_output, input, "{algorithm}: copy");
            let stream_output =
                run_io_stream(&readers, &[], Cursor::new(input.to_vec()), Vec::new()).unwrap();
            assert_eq!(stream_output, input, "{algorithm}: stream");
        }
    }

    #[test]
    fn compcol_decoder_rejects_data_after_the_stream() {
        let mut compressed = run_io(
            &names(&["compcol-zlib-enc"]),
            &[],
            Cursor::new(b"hello".to_vec()),
            Vec::new(),
        )
        .unwrap();
        compressed.extend_from_slice(b"junk");
        let err = run_io(
            &names(&["compcol-zlib-dec"]),
            &[],
            Cursor::new(compressed),
            Vec::new(),
        )
        .unwrap_err();
        assert!(err.contains("CorruptStream"), "{err}");
    }

    #[test]
    fn compcol_encoder_output_is_compressed() {
        let output = run_io(
            &names(&["compcol-gzip-enc"]),
            &[],
            Cursor::new(b"hello".to_vec()),
            Vec::new(),
        )
        .unwrap();
        assert_eq!(&output[..2], &[0x1f, 0x8b], "gzip magic");
    }

    #[test]
    fn every_listed_codec_name_builds() {
        let all = all_codec_names();
        assert!(all.iter().any(|n| n == "compcol-gzip-enc"));
        assert!(all.iter().any(|n| n == "compcol-gzip-dec"));
        for name in &all {
            assert!(make_codec(name).is_ok(), "{name}");
        }
    }

    #[test]
    fn unknown_compcol_names_are_rejected() {
        // `quantum` is decode-only in compcol.
        assert!(make_codec("compcol-quantum-dec").is_ok());
        for name in [
            "gzip-enc",
            "compcol-gzip",
            "compcol-nosuch-enc",
            "compcol-nosuch-dec",
            "compcol--enc",
            "compcol-quantum-enc",
        ] {
            let err = make_codec(name).err().unwrap();
            assert!(err.contains(name), "{err}");
        }
    }

    #[test]
    fn encoding_round_trip() {
        let text = "Hello, 日本語のテキスト";
        for label in ["shift_jis", "iso-2022-jp", "gb18030", "euc-kr"] {
            let output = run_io(
                &names(&[&format!("encoding:{label}-enc")]),
                &names(&[&format!("encoding:{label}-dec")]),
                Cursor::new(text.as_bytes().to_vec()),
                Vec::new(),
            )
            .unwrap();
            assert_eq!(output, text.as_bytes(), "{label}");
        }
    }

    #[test]
    fn encoding_encoder_writes_the_legacy_bytes() {
        let output = run_io(
            &names(&["encoding:latin1-enc"]),
            &[],
            Cursor::new("é€日".as_bytes().to_vec()),
            Vec::new(),
        )
        .unwrap();
        assert_eq!(output, b"\xE9\x80&#26085;");
    }

    #[test]
    fn fatal_encoder_fails_on_an_unmappable_character() {
        let err = run_io(
            &names(&["encoding:latin1-enc:fatal"]),
            &[],
            Cursor::new("é€日".as_bytes().to_vec()),
            Vec::new(),
        )
        .unwrap_err();
        assert!(!err.is_empty());
    }

    #[test]
    fn fatal_decoder_fails_on_malformed_input() {
        let run = |name: &str| {
            run_io(
                &[],
                &names(&[name]),
                Cursor::new(b"ok\xFFok".to_vec()),
                Vec::new(),
            )
        };
        assert!(run("encoding:utf-8-dec:fatal").is_err());
        assert_eq!(
            run("encoding:utf-8-dec").unwrap(),
            "ok\u{FFFD}ok".as_bytes()
        );
        assert_eq!(
            run("encoding:utf-8-dec:replace").unwrap(),
            "ok\u{FFFD}ok".as_bytes()
        );
    }

    #[test]
    fn fatal_suffix_keeps_the_name_rules() {
        assert!(make_codec("encoding:sjis-dec:fatal").is_ok());
        assert!(make_codec("encoding:sjis-enc:replace").is_ok());
        for name in [
            "encoding:utf-16le-enc:fatal",
            "encoding:sjis-dec:bogus",
            "encoding:sjis:fatal",
            "encoding:sjis-dec:fatal:fatal",
            "encoding::fatal",
        ] {
            assert!(make_codec(name).is_err(), "{name}");
        }
    }

    #[test]
    fn unknown_encoding_names_are_rejected() {
        assert!(make_codec("encoding:utf-16le-dec").is_ok());
        assert!(make_codec("encoding:SJIS-dec").is_ok());
        for name in [
            "encoding:utf-16le-enc",
            "encoding:replacement-enc",
            "encoding:nosuch-dec",
            "encoding:sjis",
            "encoding:-dec",
        ] {
            let err = make_codec(name).err().unwrap();
            assert!(err.contains(name), "{err}");
        }
    }
}
