# Hy Memory source acknowledgement

Brain Memory references the owner-supplied Hy-Memory source snapshot (version 2.0.1 in its manifest). The small source-filter rule in `domain/selection.py` is adapted from `hy_memory/utils/source_filter.py`; the activity-strength formula follows `hy_memory/pipelines/_retrieval/strength.py`. Origin paths and SHA-256 pins are in `research/hy-source-pins.json`. The supplied LICENSE is preserved verbatim alongside this notice. No full SDK, model weights or MemHub UI are redistributed.

Brain-specific differences: strict typed inputs, explicit aware clock, invalid budget rejected, every source and supporting record rechecked, no inference-to-fact promotion, no source-filter-derived authority.

# RememberStack source acknowledgement

Brain Memory adapts parts of RememberStack by WriteIt.ai (Apache-2.0, snapshot `remember-stack-main`, v0.22.9). Brain Memory is not affiliated with or endorsed by WriteIt.ai; "RememberStack" is their trademark and is not used as a name here.

- `domain/passages.py` adapts `core/blockizer.py` and `core/chunker.py`. Changes: heading-tree sections instead of the model-assisted structure parser, Brain contracts, no storage dependency.
- `domain/grounding.py` adapts the grounding gate of `workers/e2.py`. Changes: every claim token is checked, Russian functional words, multi-quote spans, typed rejections.

The Apache-2.0 license text is in `third_party/RememberStack-LICENSE`.
