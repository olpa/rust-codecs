Title: Generalizing streaming byte transformations: discoveries along the way

I'm the author of the streaming JSON crates `rjiter` (parsing) and `scan_json` (transformation). They do their job, but the bigger picture always bothered me: there was a generic solution waiting to be found.

While exploring, I stumbled upon interfaces that felt right not only for my original use case, but for streaming byte transformations in general, with zero-copy and `no_std` where possible. Since then, I've adapted existing base64 and compression implementations to them, and I now consider the design stable.

Rather than an API walkthrough, the talk is a tour of the design decisions I never expected to make, and why I made them, plus a glimpse of what else becomes possible. I'd like to get your feedback before releasing version 1.0.0.

----

About the author:

Oleg is a software engineer with a background in mathematics and systems programming. His products, such as bbAntiSpam, TeXML, and CALS tables for LaTeX, earned a loyal following. Today he writes Rust: he's the author of the streaming JSON crates `rjiter` and `scan_json`, and is building Ailets, a streaming runtime for AI agents. Away from the keyboard, he enjoys time with his family, swimming, jogging, and chess.

