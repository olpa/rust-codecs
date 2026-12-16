Title: Generalizing streaming byte transformations: discoveries along the way

`rust-codecs` is a common interface for streaming byte transformations. It started from the need to handle different encoding schemes, such as escaping and base64, in a uniform way. While working on it, I stumbled upon a general solution for byte transformations, and validated it by adapting several existing codecs, including compression algorithms and character encodings.

The resulting core is zero-copy, allocation-free, `no_std`-friendly, and decoupled from I/O. On top of it, drivers do the plumbing: they chain codecs together and move bytes from any source to any sink. Shared building blocks are available for writing new codecs and I/O backends.

Rather than an API walkthrough, the talk is a tour of the design decisions I never expected to make, and why I made them, plus a glimpse of what else becomes possible.

----

About the author:

Oleg is a software engineer with a background in mathematics and systems programming. His products, such as bbAntiSpam, TeXML, and CALS tables for LaTeX, earned a loyal following. Today he writes Rust: he's the author of the streaming JSON crates `rjiter` and `scan_json`, and is building Ailets, a streaming runtime for AI agents. Away from the keyboard, he enjoys time with his family, swimming, jogging, and chess.

