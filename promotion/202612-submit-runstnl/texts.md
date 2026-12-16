Title: Generalizing streaming byte transformations: discoveries along the way

`rust-codecs` is a common interface for streaming byte transformations. It started from the need to handle different encoding schemes, such as escaping and base64, in a uniform way. While working on it, I stumbled upon a solution general enough for any byte transformation, and validated it by adapting several existing codecs, including compression algorithms and character encodings.

Keeping the core zero-copy, allocation-free, and decoupled from I/O turned out to be harder than expected, and shaped the design in ways I didn't foresee. Rather than an API walkthrough, the talk is a tour of those decisions, plus a glimpse of what else becomes possible.

The crate itself provides the core interfaces and, on top of them, drivers that do the plumbing: they chain codecs together and move bytes from any source to any sink. Shared building blocks are available for writing new codecs and I/O backends.

----

About the author:

Oleg is a software engineer with a background in mathematics and systems programming. His products, such as bbAntiSpam, TeXML, and CALS tables for LaTeX, earned a loyal following. Today he writes Rust: he's the author of the streaming JSON crates `rjiter` and `scan_json`, and is building Ailets, a streaming runtime for AI agents. Away from the keyboard, he enjoys time with his family, swimming, jogging, and chess.

