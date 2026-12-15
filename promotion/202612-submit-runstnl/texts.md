Title: Generalizing streaming byte transformations: discoveries along the way

I'm the author of the streaming JSON crates `rjiter` (parsing) and `scan_json` (transformation). They do their job, but the bigger picture always bothered me: there was a generic solution waiting to be found.

While exploring, I stumbled upon interfaces that felt right not only for my original use case, but for streaming byte transformations in general, with zero-copy and `no_std` where possible. Since then, I've adapted existing base64 and compression implementations to them, and I now consider the design stable.

Rather than an API walkthrough, the talk is a tour of the design decisions I never expected to make, and why I made them, plus a glimpse of what else becomes possible. I'd like to get your feedback before releasing version 1.0.0.

----

Oleg is a software engineer with background in mathematics and system programming. He has a history of niche but successful products such as bbAntiSpam or TeXML and CALS tables for LaTeX. Now, with Ailets, he explores streaming AI agentic runtime. When not programming, he devotes time to the family, leisure sports like swimming and jogging, and plays chess.

