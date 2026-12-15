Title: Generalizing streaming byte transformations: discoveries along the way

It started as a need for a common interface to different encoding schemes, such as escaping and base64, in my streaming JSON crates. While working on it, I stumbled upon a general solution for any streaming byte transformation, and proved it by adapting existing implementations of compression algorithms and character encodings.

The resulting interface is small, zero-copy, and `no_std`-friendly. Write a codec once, and it works with `std::io`, `embedded-io`, in-memory buffers, and in chains with other codecs.

Rather than an API walkthrough, the talk is a tour of the design decisions I never expected to make, and why I made them, plus a glimpse of what else becomes possible.

----

About the author:

Oleg is a software engineer with a background in mathematics and systems programming. His products, such as bbAntiSpam, TeXML, and CALS tables for LaTeX, earned a loyal following. Today he writes Rust: he's the author of the streaming JSON crates `rjiter` and `scan_json`, and is building Ailets, a streaming runtime for AI agents. Away from the keyboard, he enjoys time with his family, swimming, jogging, and chess.

