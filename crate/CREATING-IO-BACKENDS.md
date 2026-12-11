# Creating an I/O backend

The traits `Source` and `Sink` abstract a custom byte transport. This is the
only part you must implement.

Optionally, if your transport provides counterparts of `std::io::Read`/`Write`
or `std::io::BufRead`, add a way to wrap them with a `Codec`. This produces
a new `Read`/`Write`.

## `Source`/`Sink`

```rust
pub trait Source {
    type Error;
    fn chunk(&mut self) -> Result<Option<&[u8]>, Self::Error>;
    fn consume(&mut self, amount: usize);
}

pub trait Sink {
    type Error;
    fn spare(&mut self) -> Result<Option<&mut [u8]>, Self::Error>;
    fn commit(&mut self, amount: usize) -> Result<(), CommitError<Self::Error>>;
}
```

`chunk` and `spare` return a borrowed window into storage that the
adapter itself owns.

### `chunk`/`consume`

A caller calls `consume` to say how many bytes of the chunk it used.
The next `chunk` returns at least the unconsumed bytes. More data can
follow them.

`chunk` returns `None` at the end of input. It never returns `Some` of
an empty slice. Return `None` instead.

### `spare`/`commit`

A caller calls `commit` to say how many bytes of the space it filled.
The next `spare` returns space for new bytes.

A caller can call `spare` again without committing first. The adapter
may then return the same span again. Bytes already written into it but
not committed may be overwritten.

`spare` returns `None` when there is no room left. It never returns
`Some` of an empty slice. Return `None` instead.

If `commit(n)` fails after it sent `k` bytes, the other `n - k` bytes
stay offered and unchanged. A later `commit(m)` with `m <= n - k`
commits the next `m` of them. A call to `spare` ends the offer: the
bytes that were not sent are dropped, and `spare` lends space as usual.
The error gives `k` in `CommitError::committed`.

### `shared_io`

A custom `Source`/`Sink` can be a thin wrapper over `shared_io`'s
template implementation, which provides:

- scratch buffer management
- retry on interrupted reads and writes

## `Read`/`Write`

This part is more boilerplate code, but straightforward.

The shared work lives in `Pump` and the `pump_*` functions.
Your wrapper is again a thin shell around them.

For a `BoundaryAwareCodec`, the reader stops pulling input at the
codec's in-band end. Then it drains the codec with `finish`. Then it
reports EOF. The shared code already gives you this behavior. You do
not need to implement anything extra. It is mentioned here because
this behavior is not obvious in advance.

Nothing else about this is a surprise. Follow `std_io`/`embedded_io`
as a template. Do not forget the buffered version.
