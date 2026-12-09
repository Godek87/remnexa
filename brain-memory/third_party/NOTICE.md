# Apache-2.0 source acknowledgement

A small source-filter rule in `domain/selection.py` is adapted from Apache-2.0 code; its license text is preserved in `third_party/Hy-Memory-LICENSE`.

# RememberStack source acknowledgement

Brain Memory adapts parts of RememberStack by WriteIt.ai (Apache-2.0, snapshot `remember-stack-main`, v0.22.9). Brain Memory is not affiliated with or endorsed by WriteIt.ai; "RememberStack" is their trademark and is not used as a name here.

- `domain/passages.py` adapts `core/blockizer.py` and `core/chunker.py`. Changes: heading-tree sections instead of the model-assisted structure parser, Brain contracts, no storage dependency.
- `domain/grounding.py` adapts the grounding gate of `workers/e2.py`. Changes: every claim token is checked, Russian functional words, multi-quote spans, typed rejections.

The Apache-2.0 license text is in `third_party/RememberStack-LICENSE`.
