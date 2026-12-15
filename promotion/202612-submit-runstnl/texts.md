Title: Generalizing streaming byte transformations: discoveries along the way

`rust-codecs` is a common interface for streaming byte transformations. It started from the need to handle different encoding schemes, such as escaping and base64, in a uniform way. While working on it, I stumbled upon a general solution for byte transformations, and validated it by adapting several existing codecs, including compression algorithms and character encodings.

TODO: about drivers
Chaining
stream_to_stream for any any Source and Sink (bundled are std::io, embedded_io, Vec, slice)
io-specific wrappers over input and output streams (std::io, embedded_io)

The resulting interface is zero-copy, `no_std`-friendly, and decoupled from I/O. Write a codec once, and it works with `std::io`, `embedded-io`, in-memory buffers, and in chains with other codecs.

Rather than an API walkthrough, the talk is a tour of the design decisions I never expected to make, and why I made them, plus a glimpse of what else becomes possible.

----

About the author:

Oleg is a software engineer with a background in mathematics and systems programming. His products, such as bbAntiSpam, TeXML, and CALS tables for LaTeX, earned a loyal following. Today he writes Rust: he's the author of the streaming JSON crates `rjiter` and `scan_json`, and is building Ailets, a streaming runtime for AI agents. Away from the keyboard, he enjoys time with his family, swimming, jogging, and chess.

